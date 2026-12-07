from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pytest

from cc_socks_mcp.config import Config
from cc_socks_mcp.runner import ClaudeRunner, LiveSessionResumeError, RunnerError
from cc_socks_mcp.sessions import SessionStore


def _make_config(
    tmp_path: Path,
    claude_bin: str | Path,
    *,
    profiles: dict[str, tuple[str, ...]] | None = None,
    default_profile: str | None = None,
    default_permission_mode: str = "acceptEdits",
) -> Config:
    claude_dir = tmp_path / ".claude"
    (claude_dir / "sessions").mkdir(parents=True, exist_ok=True)
    return Config(
        claude_dir=claude_dir,
        claude_bin=str(claude_bin),
        profiles=profiles if profiles is not None else {},
        default_profile=default_profile,
        peer_name="test-peer",
        socket_dir=tmp_path / "socks",
        register_peer=False,
        default_permission_mode=default_permission_mode,
    )


def _write_fake_claude(path: Path, body: str) -> Path:
    script = f"#!{sys.executable}\n{body}"
    path.write_text(script, encoding="utf-8")
    path.chmod(0o755)
    return path


def _register_live_session(claude_dir: Path, *, pid: int, session_id: str) -> None:
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True, exist_ok=True)
    (sessions_dir / f"{pid}.json").write_text(
        json.dumps(
            {
                "pid": pid,
                "sessionId": session_id,
                "cwd": str(claude_dir.parent),
                "name": f"live-{session_id}",
            }
        ),
        encoding="utf-8",
    )


def _is_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_until_dead(pid: int, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _is_pid_alive(pid):
            return True
        time.sleep(0.02)
    return not _is_pid_alive(pid)


def test_start_session_sync_builds_args_with_profile_and_default_permission(tmp_path):
    argv_log = tmp_path / "argv.json"
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        f"""
import json, sys
from pathlib import Path
Path({str(argv_log)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
print(json.dumps({{
    "session_id": "s1",
    "result": "ok",
    "is_error": False,
    "num_turns": 1,
    "duration_ms": 42,
}}))
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()

    cfg = _make_config(
        tmp_path,
        fake_bin,
        profiles={"work": ("--setting-sources", "project")},
        default_permission_mode="acceptEdits",
    )
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    res = runner.start_session(prompt="hello world", cwd=str(workdir), profile="work")

    recorded_argv = json.loads(argv_log.read_text(encoding="utf-8"))
    assert recorded_argv == [
        "--setting-sources",
        "project",
        "-p",
        "hello world",
        "--output-format",
        "json",
        "--permission-mode",
        "acceptEdits",
    ]
    assert res["session_id"] == "s1"
    assert res["result"] == "ok"
    assert res["is_error"] is False
    assert res["num_turns"] == 1
    assert res["duration_ms"] == 42
    assert res["exit_code"] == 0


def test_start_session_live_resume_auto_forks_and_refuses_explicit_false(tmp_path):
    argv_log = tmp_path / "argv.json"
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        f"""
import json, sys
from pathlib import Path
Path({str(argv_log)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
print(json.dumps({{"session_id": "s-forked", "result": "forked", "is_error": False}}))
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()

    cfg = _make_config(tmp_path, fake_bin)
    _register_live_session(cfg.claude_dir, pid=os.getpid(), session_id="live-1")
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    res = runner.start_session(
        prompt="continue",
        cwd=str(workdir),
        resume_session_id="live-1",
        fork_session=None,
    )
    recorded_argv = json.loads(argv_log.read_text(encoding="utf-8"))
    assert "--resume" in recorded_argv
    idx = recorded_argv.index("--resume")
    assert recorded_argv[idx + 1] == "live-1"
    assert "--fork-session" in recorded_argv
    assert res["auto_forked"] is True

    with pytest.raises(LiveSessionResumeError, match="send_to_live_session"):
        runner.start_session(
            prompt="continue",
            cwd=str(workdir),
            resume_session_id="live-1",
            fork_session=False,
        )


def test_background_job_lifecycle_and_cancel(tmp_path):
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import time
time.sleep(60)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()

    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    try:
        started = runner.start_session(prompt="long task", cwd=str(workdir), background=True)
        job_id = started["job_id"]
        pid = started["pid"]
        assert started["status"] == "running"
        assert _is_pid_alive(pid)

        running_jobs = runner.list_jobs(status_filter="running")
        assert [j["job_id"] for j in running_jobs] == [job_id]

        cancelled = runner.cancel_job(job_id)
        assert cancelled["status"] == "cancelled"
        assert _wait_until_dead(pid)
        assert runner.list_jobs(status_filter="running") == []
        assert runner.get_job(job_id)["status"] == "cancelled"
    finally:
        runner.shutdown(grace_seconds=0.3)


def test_shutdown_terminates_running_background_jobs(tmp_path):
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import time
time.sleep(60)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()

    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    started = runner.start_session(prompt="sleep forever", cwd=str(workdir), background=True)
    job_id = started["job_id"]
    pid = started["pid"]
    assert _is_pid_alive(pid)

    runner.shutdown(grace_seconds=0.3)

    assert _wait_until_dead(pid)
    assert runner.get_job(job_id)["status"] == "terminated"


def test_start_session_optional_flags_and_tilde_claude_bin(tmp_path, monkeypatch):
    home_dir = tmp_path / "home"
    bin_dir = home_dir / "bin"
    bin_dir.mkdir(parents=True)
    argv_log = tmp_path / "argv.json"
    _write_fake_claude(
        bin_dir / "claude",
        f"""
import json, sys
from pathlib import Path
Path({str(argv_log)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
print(json.dumps({{"session_id": "s2", "result": "done", "is_error": False}}))
""",
    )
    monkeypatch.setenv("HOME", str(home_dir))

    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(
        tmp_path,
        "~/bin/claude",
        profiles={"alt": ("--flag-a",)},
        default_profile="alt",
        default_permission_mode="default",
    )
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    res = runner.start_session(
        prompt="audit",
        cwd=str(workdir),
        model="sonnet",
        permission_mode="plan",
        allowed_tools=["Read", "Grep"],
        max_turns=5,
        append_system_prompt="Be concise.",
        resume_session_id="saved-1",
    )

    recorded_argv = json.loads(argv_log.read_text(encoding="utf-8"))
    assert recorded_argv == [
        "--flag-a",
        "-p",
        "audit",
        "--output-format",
        "json",
        "--permission-mode",
        "plan",
        "--model",
        "sonnet",
        "--allowedTools",
        "Read,Grep",
        "--max-turns",
        "5",
        "--append-system-prompt",
        "Be concise.",
        "--resume",
        "saved-1",
    ]
    assert res["auto_forked"] is False
    assert res["result"] == "done"


def test_start_session_validation_errors(tmp_path):
    fake_bin = _write_fake_claude(tmp_path / "fake_claude", "print('{}')")
    workdir = tmp_path / "work"
    workdir.mkdir()
    file_path = tmp_path / "not_a_dir.txt"
    file_path.write_text("hi", encoding="utf-8")

    cfg = _make_config(tmp_path, fake_bin, profiles={"p1": ()})
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    with pytest.raises(ValueError, match="prompt"):
        runner.start_session(prompt="   ", cwd=str(workdir))
    with pytest.raises(ValueError, match="cwd"):
        runner.start_session(prompt="hi", cwd=str(tmp_path / "missing"))
    with pytest.raises(ValueError, match="cwd"):
        runner.start_session(prompt="hi", cwd=str(file_path))
    with pytest.raises(ValueError, match="profile"):
        runner.start_session(prompt="hi", cwd=str(workdir), profile="unknown")
    with pytest.raises(ValueError, match="permission_mode"):
        runner.start_session(prompt="hi", cwd=str(workdir), permission_mode="yolo")
    with pytest.raises(ValueError, match="max_turns"):
        runner.start_session(prompt="hi", cwd=str(workdir), max_turns=0)
    with pytest.raises(ValueError, match="timeout_seconds"):
        runner.start_session(prompt="hi", cwd=str(workdir), timeout_seconds=0)

    missing_bin_cfg = _make_config(tmp_path, tmp_path / "does_not_exist")
    missing_runner = ClaudeRunner(missing_bin_cfg, SessionStore(missing_bin_cfg.claude_dir))
    with pytest.raises(RunnerError):
        missing_runner.start_session(prompt="hi", cwd=str(workdir))


def test_start_session_non_json_fallback_and_nonzero_exit(tmp_path):
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import sys
print("plain stdout output")
print("something went wrong", file=sys.stderr)
sys.exit(2)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    res = runner.start_session(prompt="hi", cwd=str(workdir))
    assert res["exit_code"] == 2
    assert res["is_error"] is True
    assert "plain stdout output" in res["result"]
    assert "something went wrong" in res["stderr"]


def test_start_session_sync_timeout_kills_process_group(tmp_path):
    pid_file = tmp_path / "child.pid"
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        f"""
import os, subprocess, sys, time
from pathlib import Path
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path({str(pid_file)!r}).write_text(str(child.pid), encoding="utf-8")
time.sleep(60)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    with pytest.raises(RunnerError, match="timed out"):
        runner.start_session(prompt="hang", cwd=str(workdir), timeout_seconds=1)

    assert pid_file.exists()
    child_pid = int(pid_file.read_text(encoding="utf-8"))
    assert _wait_until_dead(child_pid)


def test_background_job_completes_and_get_job_waits(tmp_path):
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import json, time
time.sleep(0.1)
print(json.dumps({"session_id": "bg-1", "result": "finished", "is_error": False}))
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    try:
        started = runner.start_session(prompt="quick bg", cwd=str(workdir), background=True)
        job_id = started["job_id"]
        done = runner.get_job(job_id, wait_seconds=3.0)
        assert done["status"] == "completed"
        assert done["exit_code"] == 0
        assert done["session_id"] == "bg-1"
        assert done["result"] == "finished"
        assert [j["job_id"] for j in runner.list_jobs(status_filter="completed")] == [job_id]

        with pytest.raises(RunnerError, match="Unknown job_id"):
            runner.get_job("missing-job")
        with pytest.raises(RunnerError, match="Unknown job_id"):
            runner.cancel_job("missing-job")
    finally:
        runner.shutdown(grace_seconds=0.3)


def test_background_job_failure_and_sigkill_escalation(tmp_path):
    fail_bin = _write_fake_claude(
        tmp_path / "fail_claude",
        """
import sys
print("bad", file=sys.stderr)
sys.exit(3)
""",
    )
    ready_file = tmp_path / "stubborn.ready"
    stubborn_bin = _write_fake_claude(
        tmp_path / "stubborn_claude",
        f"""
import signal, time
from pathlib import Path
signal.signal(signal.SIGTERM, signal.SIG_IGN)
Path({str(ready_file)!r}).write_text("ready", encoding="utf-8")
time.sleep(60)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()

    fail_runner = ClaudeRunner(
        _make_config(tmp_path, fail_bin), SessionStore(tmp_path / ".claude")
    )
    try:
        started = fail_runner.start_session(prompt="fail", cwd=str(workdir), background=True)
        done = fail_runner.get_job(started["job_id"], wait_seconds=3.0)
        assert done["status"] == "failed"
        assert done["exit_code"] == 3
    finally:
        fail_runner.shutdown(grace_seconds=0.2)

    stubborn_runner = ClaudeRunner(
        _make_config(tmp_path, stubborn_bin), SessionStore(tmp_path / ".claude")
    )
    started = stubborn_runner.start_session(prompt="stubborn", cwd=str(workdir), background=True)
    pid = started["pid"]
    deadline = time.monotonic() + 2.0
    while not ready_file.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    assert ready_file.exists()
    stubborn_runner.shutdown(grace_seconds=0.15)
    assert _wait_until_dead(pid)
    assert stubborn_runner.get_job(started["job_id"])["status"] == "terminated"


def test_start_session_sync_terminates_process_group_on_base_exception(tmp_path, monkeypatch):
    pid_file = tmp_path / "sync_grandchild.pid"
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        f"""
import subprocess, sys, time
from pathlib import Path
child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
Path({str(pid_file)!r}).write_text(str(child.pid), encoding="utf-8")
time.sleep(60)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    spawned_pids: list[int] = []
    orig_spawn = runner._spawn

    def _wrapped_spawn(argv: list[str], cwd: str):
        proc = orig_spawn(argv, cwd)
        spawned_pids.append(proc.pid)
        orig_communicate = proc.communicate
        raised = False

        def _interrupt_communicate(*args, **kwargs):
            nonlocal raised
            if not raised:
                raised = True
                deadline = time.monotonic() + 2.0
                while not pid_file.exists() and time.monotonic() < deadline:
                    time.sleep(0.02)
                if pid_file.exists():
                    raise SystemExit(0)
            return orig_communicate(*args, **kwargs)

        monkeypatch.setattr(proc, "communicate", _interrupt_communicate)
        return proc

    monkeypatch.setattr(runner, "_spawn", _wrapped_spawn)

    with pytest.raises(SystemExit):
        runner.start_session(prompt="interrupted", cwd=str(workdir), timeout_seconds=10)

    assert spawned_pids
    assert pid_file.exists()
    grandchild_pid = int(pid_file.read_text(encoding="utf-8"))
    assert _wait_until_dead(spawned_pids[0])
    assert _wait_until_dead(grandchild_pid)


def test_shutdown_interrupted_retries_and_transitions_status_after_stop(tmp_path, monkeypatch):
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import time
time.sleep(60)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    started = runner.start_session(prompt="retry shutdown", cwd=str(workdir), background=True)
    job_id = started["job_id"]
    pid = started["pid"]

    orig_stop = runner._stop_background_jobs
    calls = 0

    def _flaky_stop(jobs, grace_seconds):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("interrupted mid-shutdown")
        return orig_stop(jobs, grace_seconds=grace_seconds)

    monkeypatch.setattr(runner, "_stop_background_jobs", _flaky_stop)

    with pytest.raises(RuntimeError, match="interrupted mid-shutdown"):
        runner.shutdown(grace_seconds=0.3)

    assert runner.get_job(job_id)["status"] == "running"
    assert _is_pid_alive(pid)

    runner.shutdown(grace_seconds=0.3)
    assert _wait_until_dead(pid)
    assert runner.get_job(job_id)["status"] == "terminated"


def test_start_session_resume_session_id_whitespace_triggers_live_guard(tmp_path):
    argv_log = tmp_path / "argv.json"
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        f"""
import json, sys
from pathlib import Path
Path({str(argv_log)!r}).write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
print(json.dumps({{"session_id": "forked-ws", "result": "ok", "is_error": False}}))
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    _register_live_session(cfg.claude_dir, pid=os.getpid(), session_id="live-ws-1")
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    with pytest.raises(LiveSessionResumeError, match="live-ws-1"):
        runner.start_session(
            prompt="try non-fork",
            cwd=str(workdir),
            resume_session_id="  live-ws-1  ",
            fork_session=False,
        )

    res = runner.start_session(
        prompt="auto fork padded",
        cwd=str(workdir),
        resume_session_id="  live-ws-1  ",
    )
    assert res["auto_forked"] is True
    argv = json.loads(argv_log.read_text(encoding="utf-8"))
    assert "--resume" in argv
    assert argv[argv.index("--resume") + 1] == "live-ws-1"
    assert "--fork-session" in argv


def test_nonzero_exit_code_forces_is_error_even_when_json_says_false(tmp_path):
    fake_bin = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import json, sys
print(json.dumps({"session_id": "s-err", "result": "partial", "is_error": False}))
sys.exit(2)
""",
    )
    workdir = tmp_path / "work"
    workdir.mkdir()
    cfg = _make_config(tmp_path, fake_bin)
    runner = ClaudeRunner(cfg, SessionStore(cfg.claude_dir))

    sync_res = runner.start_session(prompt="fail with json", cwd=str(workdir))
    assert sync_res["exit_code"] == 2
    assert sync_res["is_error"] is True

    try:
        bg_started = runner.start_session(
            prompt="fail bg with json", cwd=str(workdir), background=True
        )
        bg_done = runner.get_job(bg_started["job_id"], wait_seconds=3.0)
        assert bg_done["status"] == "failed"
        assert bg_done["exit_code"] == 2
        assert bg_done["is_error"] is True
    finally:
        runner.shutdown(grace_seconds=0.2)
