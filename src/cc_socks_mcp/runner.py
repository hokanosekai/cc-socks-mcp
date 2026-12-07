"""Headless `claude -p` subagent runner and background job manager."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cc_socks_mcp.config import VALID_PERMISSION_MODES, Config
from cc_socks_mcp.sessions import SessionStore

_PROMPT_PREVIEW_CHARS = 120
_DEFAULT_TERMINATE_GRACE_SECONDS = 3.0


class LiveSessionResumeError(ValueError):
    """Raised when attempting to non-fork resume a currently live Claude session."""


class RunnerError(RuntimeError):
    """Raised when spawning, monitoring, or looking up a `claude -p` run fails."""


@dataclass
class _BackgroundJob:
    """Tracked state for a background `claude -p` subprocess."""

    job_id: str
    proc: subprocess.Popen[bytes]
    cwd: str
    profile: str | None
    permission_mode: str
    prompt_preview: str
    auto_forked: bool
    started_at: float
    finished_at: float | None = None
    status: str = "running"
    exit_code: int | None = None
    parsed_output: dict[str, Any] | None = None
    error: str | None = None
    done_event: threading.Event = field(default_factory=threading.Event)
    monitor_thread: threading.Thread | None = None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of this job."""
        data: dict[str, Any] = {
            "job_id": self.job_id,
            "status": self.status,
            "pid": self.proc.pid,
            "cwd": self.cwd,
            "profile": self.profile,
            "permission_mode": self.permission_mode,
            "prompt_preview": self.prompt_preview,
            "auto_forked": self.auto_forked,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "exit_code": self.exit_code,
        }
        if self.parsed_output is not None:
            for key in (
                "session_id",
                "result",
                "is_error",
                "num_turns",
                "duration_ms",
                "stderr",
                "raw_stdout",
            ):
                if key in self.parsed_output:
                    data[key] = self.parsed_output[key]
        if self.error is not None:
            data["error"] = self.error
        return data


def _prompt_preview(prompt: str) -> str:
    collapsed = " ".join(prompt.split())
    if len(collapsed) <= _PROMPT_PREVIEW_CHARS:
        return collapsed
    return collapsed[: _PROMPT_PREVIEW_CHARS - 3] + "..."


def _send_pg_signal(pid: int, sig: int) -> None:
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass


def _terminate_sync_process_group(proc: subprocess.Popen[bytes], grace_seconds: float) -> None:
    if proc.returncode is None:
        _send_pg_signal(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=max(0.0, grace_seconds))
        except subprocess.TimeoutExpired:
            _send_pg_signal(proc.pid, signal.SIGKILL)
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass

    try:
        proc.communicate(timeout=1.0)
    except subprocess.TimeoutExpired:
        _send_pg_signal(proc.pid, signal.SIGKILL)
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass


def _parse_claude_output(
    stdout_bytes: bytes,
    stderr_bytes: bytes,
    exit_code: int,
    *,
    auto_forked: bool,
) -> dict[str, Any]:
    stdout_text = stdout_bytes.decode("utf-8", errors="replace")
    stderr_text = stderr_bytes.decode("utf-8", errors="replace")
    stripped = stdout_text.strip()

    if stripped:
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, dict):
            payload = dict(parsed)
            payload["exit_code"] = exit_code
            payload["is_error"] = bool(parsed.get("is_error")) or (exit_code != 0)
            payload["stderr"] = stderr_text
            payload["auto_forked"] = auto_forked
            return payload

    return {
        "session_id": None,
        "result": stdout_text,
        "raw_stdout": stdout_text,
        "stderr": stderr_text,
        "exit_code": exit_code,
        "is_error": exit_code != 0,
        "auto_forked": auto_forked,
    }


class ClaudeRunner:
    """Runs headless `claude -p` sessions synchronously or as tracked background jobs."""

    def __init__(self, config: Config, sessions: SessionStore) -> None:
        self.config = config
        self.sessions = sessions
        self._lock = threading.Lock()
        self._jobs: dict[str, _BackgroundJob] = {}

    def _validate_and_build_command(
        self,
        *,
        prompt: str,
        cwd: str,
        profile: str | None,
        model: str | None,
        permission_mode: str | None,
        allowed_tools: list[str] | None,
        max_turns: int | None,
        append_system_prompt: str | None,
        resume_session_id: str | None,
        fork_session: bool | None,
        timeout_seconds: int,
    ) -> tuple[list[str], str, str | None, str, bool]:
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must be a non-empty string")

        if not isinstance(cwd, str) or not cwd.strip():
            raise ValueError("cwd must be a non-empty directory path")
        cwd_path = Path(os.path.expanduser(cwd))
        if not cwd_path.is_dir():
            raise ValueError(f"cwd does not exist or is not a directory: {cwd!r}")

        effective_profile = profile if profile is not None else self.config.default_profile
        profile_args: list[str] = []
        if effective_profile is not None:
            if effective_profile not in self.config.profiles:
                available = ", ".join(sorted(self.config.profiles)) or "(none)"
                raise ValueError(
                    f"Unknown profile {effective_profile!r}; available profiles: {available}"
                )
            profile_args = list(self.config.profiles[effective_profile])

        effective_mode = (
            permission_mode if permission_mode is not None else self.config.default_permission_mode
        )
        if effective_mode not in VALID_PERMISSION_MODES:
            valid = ", ".join(sorted(VALID_PERMISSION_MODES))
            raise ValueError(
                f"Invalid permission_mode {effective_mode!r}; expected one of: {valid}"
            )

        if max_turns is not None and (isinstance(max_turns, bool) or max_turns <= 0):
            raise ValueError("max_turns must be a positive integer")

        if isinstance(timeout_seconds, bool) or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a positive integer")

        if model is not None and (not isinstance(model, str) or not model.strip()):
            raise ValueError("model must be a non-empty string")

        cleaned_tools: list[str] | None = None
        if allowed_tools is not None:
            cleaned_tools = []
            for tool in allowed_tools:
                if not isinstance(tool, str) or not tool.strip():
                    raise ValueError("allowed_tools entries must be non-empty strings")
                cleaned_tools.append(tool.strip())

        if fork_session and not resume_session_id:
            raise ValueError("fork_session=True requires resume_session_id")

        cleaned_resume_id: str | None = None
        auto_forked = False
        effective_fork = False
        if resume_session_id is not None:
            if not isinstance(resume_session_id, str) or not resume_session_id.strip():
                raise ValueError("resume_session_id must be a non-empty string")
            cleaned_resume_id = resume_session_id.strip()
            if self.sessions.is_session_live(cleaned_resume_id):
                if fork_session is False:
                    raise LiveSessionResumeError(
                        f"Session {cleaned_resume_id!r} is currently live; use "
                        "send_to_live_session to message it or pass fork_session=True to fork."
                    )
                if fork_session is None:
                    effective_fork = True
                    auto_forked = True
                else:
                    effective_fork = True
            else:
                effective_fork = bool(fork_session)

        claude_bin = os.path.expanduser(self.config.claude_bin)
        argv: list[str] = [
            claude_bin,
            *profile_args,
            "-p",
            prompt,
            "--output-format",
            "json",
            "--permission-mode",
            effective_mode,
        ]
        if model is not None:
            argv.extend(["--model", model.strip()])
        if cleaned_tools:
            argv.extend(["--allowedTools", ",".join(cleaned_tools)])
        if max_turns is not None:
            argv.extend(["--max-turns", str(max_turns)])
        if append_system_prompt:
            argv.extend(["--append-system-prompt", append_system_prompt])
        if cleaned_resume_id is not None:
            argv.extend(["--resume", cleaned_resume_id])
            if effective_fork:
                argv.append("--fork-session")

        return argv, str(cwd_path), effective_profile, effective_mode, auto_forked

    def _spawn(self, argv: list[str], cwd: str) -> subprocess.Popen[bytes]:
        try:
            return subprocess.Popen(
                argv,
                cwd=cwd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
            )
        except OSError as exc:
            raise RunnerError(f"Failed to start {argv[0]!r}: {exc}") from exc

    def _monitor_job(self, job: _BackgroundJob) -> None:
        try:
            stdout_bytes, stderr_bytes = job.proc.communicate()
            exit_code = job.proc.returncode if job.proc.returncode is not None else -1
            parsed = _parse_claude_output(
                stdout_bytes,
                stderr_bytes,
                exit_code,
                auto_forked=job.auto_forked,
            )
            now = time.time()
            with self._lock:
                job.exit_code = exit_code
                job.parsed_output = parsed
                if job.finished_at is None:
                    job.finished_at = now
                if job.status == "running":
                    job.status = "failed" if parsed.get("is_error") else "completed"
        except Exception as exc:  # pragma: no cover - defensive fallback
            now = time.time()
            with self._lock:
                if job.finished_at is None:
                    job.finished_at = now
                if job.status == "running":
                    job.status = "failed"
                job.error = str(exc)
        finally:
            job.done_event.set()

    def _stop_background_jobs(self, jobs: list[_BackgroundJob], grace_seconds: float) -> None:
        if not jobs:
            return
        for job in jobs:
            if not job.done_event.is_set():
                _send_pg_signal(job.proc.pid, signal.SIGTERM)

        deadline = time.monotonic() + max(0.0, grace_seconds)
        for job in jobs:
            if job.done_event.is_set():
                continue
            remaining = max(0.0, deadline - time.monotonic())
            job.done_event.wait(timeout=remaining)

        for job in jobs:
            if not job.done_event.is_set():
                _send_pg_signal(job.proc.pid, signal.SIGKILL)

        for job in jobs:
            job.done_event.wait(timeout=2.0)
            if job.monitor_thread is not None:
                job.monitor_thread.join(timeout=2.0)

    def start_session(
        self,
        *,
        prompt: str,
        cwd: str,
        profile: str | None = None,
        model: str | None = None,
        permission_mode: str | None = None,
        allowed_tools: list[str] | None = None,
        max_turns: int | None = None,
        append_system_prompt: str | None = None,
        resume_session_id: str | None = None,
        fork_session: bool | None = None,
        background: bool = False,
        timeout_seconds: int = 300,
    ) -> dict[str, Any]:
        """Run a headless `claude -p` session synchronously or in the background."""
        argv, resolved_cwd, effective_profile, effective_mode, auto_forked = (
            self._validate_and_build_command(
                prompt=prompt,
                cwd=cwd,
                profile=profile,
                model=model,
                permission_mode=permission_mode,
                allowed_tools=allowed_tools,
                max_turns=max_turns,
                append_system_prompt=append_system_prompt,
                resume_session_id=resume_session_id,
                fork_session=fork_session,
                timeout_seconds=timeout_seconds,
            )
        )

        proc = self._spawn(argv, resolved_cwd)

        if not background:
            try:
                stdout_bytes, stderr_bytes = proc.communicate(timeout=timeout_seconds)
            except subprocess.TimeoutExpired as exc:
                _terminate_sync_process_group(proc, _DEFAULT_TERMINATE_GRACE_SECONDS)
                raise RunnerError(f"claude -p timed out after {timeout_seconds}s") from exc
            except BaseException:
                _terminate_sync_process_group(proc, _DEFAULT_TERMINATE_GRACE_SECONDS)
                raise

            exit_code = proc.returncode if proc.returncode is not None else -1
            return _parse_claude_output(
                stdout_bytes,
                stderr_bytes,
                exit_code,
                auto_forked=auto_forked,
            )

        job_id = uuid.uuid4().hex[:12]
        job = _BackgroundJob(
            job_id=job_id,
            proc=proc,
            cwd=resolved_cwd,
            profile=effective_profile,
            permission_mode=effective_mode,
            prompt_preview=_prompt_preview(prompt),
            auto_forked=auto_forked,
            started_at=time.time(),
        )
        thread = threading.Thread(
            target=self._monitor_job,
            args=(job,),
            daemon=True,
            name=f"cc-socks-job-{job_id}",
        )
        job.monitor_thread = thread
        with self._lock:
            self._jobs[job_id] = job
            thread.start()
            return job.to_dict()

    def list_jobs(self, status_filter: str | None = None) -> list[dict[str, Any]]:
        """List tracked background jobs, optionally filtered by status."""
        with self._lock:
            jobs = [
                job.to_dict()
                for job in self._jobs.values()
                if status_filter is None or job.status == status_filter
            ]
        jobs.sort(key=lambda item: item["started_at"], reverse=True)
        return jobs

    def get_job(self, job_id: str, wait_seconds: float = 0.0) -> dict[str, Any]:
        """Return the state of a tracked background job, optionally waiting for completion."""
        if wait_seconds < 0:
            raise ValueError("wait_seconds must be >= 0")

        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise RunnerError(f"Unknown job_id: {job_id!r}")

        if wait_seconds > 0 and not job.done_event.is_set():
            job.done_event.wait(timeout=wait_seconds)

        with self._lock:
            return job.to_dict()

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        """Cancel a running background job by terminating its process group."""
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise RunnerError(f"Unknown job_id: {job_id!r}")
            if job.status != "running":
                return job.to_dict()
            job.status = "cancelled"
            if job.finished_at is None:
                job.finished_at = time.time()

        self._stop_background_jobs([job], grace_seconds=_DEFAULT_TERMINATE_GRACE_SECONDS)
        with self._lock:
            return job.to_dict()

    def shutdown(self, grace_seconds: float = 3.0) -> None:
        """Terminate all running background job process groups cleanly."""
        if grace_seconds < 0:
            raise ValueError("grace_seconds must be >= 0")

        with self._lock:
            to_stop = [
                job
                for job in self._jobs.values()
                if job.status == "running" or not job.done_event.is_set()
            ]
            shutdown_targets = [job for job in to_stop if job.status == "running"]

        self._stop_background_jobs(to_stop, grace_seconds=grace_seconds)

        now = time.time()
        with self._lock:
            for job in shutdown_targets:
                if job.status != "cancelled":
                    job.status = "terminated"
                    if job.finished_at is None:
                        job.finished_at = now
