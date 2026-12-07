"""Session registry scanner, saved session indexer, and transcript reader/watcher."""

from __future__ import annotations

import json
import os
import stat
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_HEAD_CHUNK_BYTES = 32 * 1024
_TAIL_CHUNK_BYTES = 64 * 1024
_TRUNCATION_SUFFIX = "... [truncated]"


class AmbiguousTargetError(ValueError):
    """Raised when a live session target matches more than one active session."""


class TargetNotFoundError(LookupError):
    """Raised when a session or transcript target cannot be resolved."""


@dataclass(frozen=True)
class LiveSession:
    """Metadata for a Claude Code session registered in `<claude_dir>/sessions/<pid>.json`."""

    pid: int
    session_id: str
    name: str | None
    cwd: str | None
    status: str | None
    version: str | None
    peer_protocol: int | None
    messaging_socket_path: str | None
    started_at: int | None
    updated_at: int | None
    kind: str | None
    alive: bool
    socket_exists: bool

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable dict excluding any `.key` or token data."""
        return {
            "pid": self.pid,
            "session_id": self.session_id,
            "name": self.name,
            "cwd": self.cwd,
            "status": self.status,
            "version": self.version,
            "peer_protocol": self.peer_protocol,
            "messaging_socket_path": self.messaging_socket_path,
            "started_at": self.started_at,
            "updated_at": self.updated_at,
            "kind": self.kind,
            "alive": self.alive,
            "socket_exists": self.socket_exists,
        }


@dataclass(frozen=True)
class SavedSession:
    """Indexed metadata for a saved `.jsonl` session under `<claude_dir>/projects/`."""

    session_id: str
    project_dir: str
    jsonl_path: Path
    cwd: str | None
    custom_title: str | None
    git_branch: str | None
    last_prompt: str | None
    modified_at: float
    size_bytes: int
    is_live: bool

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation of this saved session."""
        return {
            "session_id": self.session_id,
            "project_dir": self.project_dir,
            "jsonl_path": str(self.jsonl_path),
            "cwd": self.cwd,
            "custom_title": self.custom_title,
            "git_branch": self.git_branch,
            "last_prompt": self.last_prompt,
            "modified_at": self.modified_at,
            "size_bytes": self.size_bytes,
            "is_live": self.is_live,
        }


@dataclass(frozen=True)
class TranscriptTurn:
    """A single normalized conversation turn parsed from a `.jsonl` transcript."""

    role: str
    timestamp: str | None
    text: str
    tool_uses: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation of this transcript turn."""
        return {
            "role": self.role,
            "timestamp": self.timestamp,
            "text": self.text,
            "tool_uses": list(self.tool_uses),
        }


def _optional_str(value: Any) -> str | None:
    if isinstance(value, str):
        return value
    return None


def _optional_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _is_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _socket_exists(socket_path: str | None) -> bool:
    if not socket_path:
        return False
    try:
        mode = Path(socket_path).stat().st_mode
    except OSError:
        return False
    return stat.S_ISSOCK(mode)


def _matches_cwd(cwd: str | None, cwd_filter: str | None) -> bool:
    if cwd_filter is None or not cwd_filter.strip():
        return True
    if not cwd:
        return False
    norm_cwd = Path(os.path.normpath(os.path.expanduser(cwd)))
    norm_filter = Path(os.path.normpath(os.path.expanduser(cwd_filter.strip())))
    return norm_cwd == norm_filter or norm_cwd.is_relative_to(norm_filter)


def _truncate_text(text: str, max_chars: int) -> str:
    if max_chars <= 0 or len(text) <= max_chars:
        return text
    if max_chars <= len(_TRUNCATION_SUFFIX):
        return text[:max_chars]
    return text[: max_chars - len(_TRUNCATION_SUFFIX)] + _TRUNCATION_SUFFIX


def _extract_turn_from_record(
    record: dict[str, Any],
    *,
    include_tools: bool,
    max_chars: int,
) -> TranscriptTurn | None:
    record_type = record.get("type")
    if record_type not in ("user", "assistant"):
        return None

    message = record.get("message")
    if not isinstance(message, dict):
        return None

    role = message.get("role") or record_type
    if role not in ("user", "assistant"):
        return None

    timestamp = _optional_str(record.get("timestamp"))
    content = message.get("content")

    text_parts: list[str] = []
    tool_uses: list[str] = []

    if isinstance(content, str):
        if content:
            text_parts.append(content)
    elif isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            block_type = block.get("type")
            if block_type == "text":
                text_val = block.get("text")
                if isinstance(text_val, str) and text_val:
                    text_parts.append(text_val)
            elif block_type == "tool_use":
                name = block.get("name")
                tool_uses.append(name if isinstance(name, str) and name else "unknown_tool")
            elif block_type == "image":
                text_parts.append("[image]")
            elif block_type == "tool_result" and include_tools:
                label = "[tool_result error]" if block.get("is_error") else "[tool_result]"
                text_parts.append(label)
    else:
        return None

    joined_text = _truncate_text("\n".join(text_parts), max_chars)
    if not joined_text and (not include_tools or not tool_uses):
        return None

    return TranscriptTurn(
        role=role,
        timestamp=timestamp,
        text=joined_text,
        tool_uses=tool_uses,
    )


def _iter_jsonl_lines(lines: Iterable[str]) -> Iterable[dict[str, Any]]:
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            yield obj


def _iter_jsonl_objects(raw_bytes: bytes) -> Iterable[dict[str, Any]]:
    text = raw_bytes.decode("utf-8", errors="replace")
    return _iter_jsonl_lines(text.splitlines())


def _scan_saved_session_metadata(path: Path, size_bytes: int) -> dict[str, str | None]:
    meta: dict[str, str | None] = {
        "session_id": path.stem,
        "cwd": None,
        "custom_title": None,
        "git_branch": None,
        "last_prompt": None,
    }
    fallback_user_prompt: str | None = None

    with path.open("rb") as fh:
        if size_bytes <= _HEAD_CHUNK_BYTES + _TAIL_CHUNK_BYTES:
            chunks: list[bytes] = [fh.read()]
        else:
            chunks = [fh.read(_HEAD_CHUNK_BYTES)]
            tail_start = size_bytes - _TAIL_CHUNK_BYTES
            fh.seek(tail_start - 1)
            prev_byte = fh.read(1)
            tail_bytes = fh.read(_TAIL_CHUNK_BYTES)
            if prev_byte != b"\n":
                _, _, tail_bytes = tail_bytes.partition(b"\n")
            if tail_bytes:
                chunks.append(tail_bytes)

    for chunk in chunks:
        for obj in _iter_jsonl_objects(chunk):
            sid = _optional_str(obj.get("sessionId"))
            if sid:
                meta["session_id"] = sid

            cwd = _optional_str(obj.get("cwd"))
            if cwd:
                meta["cwd"] = cwd

            branch = _optional_str(obj.get("gitBranch"))
            if branch:
                meta["git_branch"] = branch

            rec_type = obj.get("type")
            if rec_type == "custom-title":
                title = _optional_str(obj.get("customTitle"))
                if title and title.strip():
                    meta["custom_title"] = title.strip()
            elif rec_type == "last-prompt":
                prompt = _optional_str(obj.get("lastPrompt"))
                if prompt is None:
                    prompt = _optional_str(obj.get("prompt"))
                if prompt and prompt.strip():
                    meta["last_prompt"] = prompt.strip()
            elif rec_type == "user":
                turn = _extract_turn_from_record(obj, include_tools=False, max_chars=500)
                if turn is not None and turn.text:
                    fallback_user_prompt = turn.text

    if meta["last_prompt"] is None and fallback_user_prompt is not None:
        meta["last_prompt"] = fallback_user_prompt
    return meta


class SessionStore:
    """Discovers live/saved Claude Code sessions and reads/watches `.jsonl` transcripts."""

    def __init__(self, claude_dir: Path, own_pid: int | None = None) -> None:
        self.claude_dir = Path(claude_dir)
        self.own_pid = own_pid

    def list_live_sessions(
        self,
        cwd_filter: str | None = None,
        include_stale: bool = False,
        include_self: bool = False,
    ) -> list[LiveSession]:
        """Scan `<claude_dir>/sessions/*.json` and return discovered sessions."""
        sessions_dir = self.claude_dir / "sessions"
        if not sessions_dir.is_dir():
            return []

        try:
            candidates = list(sessions_dir.glob("*.json"))
        except OSError:
            return []

        results: list[LiveSession] = []
        for path in candidates:
            try:
                raw = path.read_text(encoding="utf-8")
                data = json.loads(raw)
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue

            if not isinstance(data, dict):
                continue

            pid = _optional_int(data.get("pid"))
            if pid is None and path.stem.isascii() and path.stem.isdigit():
                pid = int(path.stem)
            if pid is None:
                continue

            session_id = _optional_str(data.get("sessionId"))
            if not session_id:
                continue

            if not include_self and self.own_pid is not None and pid == self.own_pid:
                continue

            cwd = _optional_str(data.get("cwd"))
            if not _matches_cwd(cwd, cwd_filter):
                continue

            messaging_socket_path = _optional_str(data.get("messagingSocketPath"))
            alive = _is_pid_alive(pid)
            if not include_stale and not alive:
                continue

            results.append(
                LiveSession(
                    pid=pid,
                    session_id=session_id,
                    name=_optional_str(data.get("name")),
                    cwd=cwd,
                    status=_optional_str(data.get("status")),
                    version=_optional_str(data.get("version")),
                    peer_protocol=_optional_int(data.get("peerProtocol")),
                    messaging_socket_path=messaging_socket_path,
                    started_at=_optional_int(data.get("startedAt")),
                    updated_at=_optional_int(data.get("updatedAt")),
                    kind=_optional_str(data.get("kind")),
                    alive=alive,
                    socket_exists=_socket_exists(messaging_socket_path),
                )
            )

        results.sort(
            key=lambda s: (-(s.updated_at or s.started_at or 0), s.pid),
        )
        return results

    def resolve_live_session(self, target: str | int) -> LiveSession:
        """Resolve a live session by PID, session_id, or name."""
        sessions = self.list_live_sessions(include_stale=False, include_self=False)
        if not sessions:
            raise TargetNotFoundError(f"No live session found matching {target!r}")

        matches: list[LiveSession] = []
        if isinstance(target, int) and not isinstance(target, bool):
            matches = [s for s in sessions if s.pid == target]
        elif isinstance(target, str):
            stripped = target.strip()
            if not stripped:
                raise TargetNotFoundError(f"No live session found matching {target!r}")
            if stripped.isascii() and stripped.isdigit():
                pid_val = int(stripped)
                matches = [s for s in sessions if s.pid == pid_val]
            if not matches:
                matches = [s for s in sessions if s.session_id == stripped]
            if not matches:
                matches = [s for s in sessions if s.name == stripped]

        if not matches:
            raise TargetNotFoundError(f"No live session found matching {target!r}")
        if len(matches) > 1:
            details = ", ".join(f"{m.pid} (session_id={m.session_id})" for m in matches)
            raise AmbiguousTargetError(
                f"Ambiguous live session target {target!r}: matches {details}"
            )
        return matches[0]

    def is_session_live(self, session_id: str) -> bool:
        """Return True if `session_id` belongs to an active non-stale live session."""
        if not session_id:
            return False
        return any(
            s.session_id == session_id
            for s in self.list_live_sessions(include_stale=False, include_self=False)
        )

    def list_saved_sessions(
        self,
        cwd_filter: str | None = None,
        query: str | None = None,
        limit: int = 20,
    ) -> list[SavedSession]:
        """List saved `.jsonl` sessions sorted by mtime descending."""
        if limit <= 0:
            return []

        projects_dir = self.claude_dir / "projects"
        if not projects_dir.is_dir():
            return []

        entries: list[tuple[Path, os.stat_result]] = []
        try:
            for path in projects_dir.glob("*/*.jsonl"):
                try:
                    st = path.stat()
                except OSError:
                    continue
                entries.append((path, st))
        except OSError:
            return []

        entries.sort(key=lambda item: item[1].st_mtime, reverse=True)
        live_ids = {
            s.session_id for s in self.list_live_sessions(include_stale=False, include_self=False)
        }
        normalized_query = query.strip().lower() if query and query.strip() else None

        results: list[SavedSession] = []
        for path, st in entries:
            try:
                meta = _scan_saved_session_metadata(path, st.st_size)
            except OSError:
                continue

            cwd = meta["cwd"]
            if not _matches_cwd(cwd, cwd_filter):
                continue

            session_id = meta["session_id"] or path.stem
            project_dir = path.parent.name
            custom_title = meta["custom_title"]
            git_branch = meta["git_branch"]
            last_prompt = meta["last_prompt"]

            if normalized_query is not None:
                haystack = (custom_title, last_prompt, cwd, git_branch, session_id, project_dir)
                if not any(
                    field_val and normalized_query in field_val.lower() for field_val in haystack
                ):
                    continue

            results.append(
                SavedSession(
                    session_id=session_id,
                    project_dir=project_dir,
                    jsonl_path=path,
                    cwd=cwd,
                    custom_title=custom_title,
                    git_branch=git_branch,
                    last_prompt=last_prompt,
                    modified_at=st.st_mtime,
                    size_bytes=st.st_size,
                    is_live=session_id in live_ids,
                )
            )
            if len(results) >= limit:
                break

        return results

    def _find_jsonl_by_session_id(self, session_id: str) -> Path | None:
        if not session_id or "/" in session_id or "\\" in session_id or session_id in (".", ".."):
            return None

        projects_dir = self.claude_dir / "projects"
        if not projects_dir.is_dir():
            return None

        matches: list[tuple[float, Path]] = []
        try:
            for path in projects_dir.glob("*/*.jsonl"):
                if path.stem != session_id:
                    continue
                try:
                    mtime = path.stat().st_mtime
                except OSError:
                    continue
                matches.append((mtime, path))
        except OSError:
            return None

        if not matches:
            return None
        matches.sort(key=lambda item: item[0], reverse=True)
        return matches[0][1]

    def find_transcript_path(self, target: str | int) -> tuple[str, Path]:
        """Resolve a target (`session_id`, live `name`, or live `pid`) to `(session_id, path)`."""
        try:
            live = self.resolve_live_session(target)
        except TargetNotFoundError:
            live = None

        if live is not None:
            path = self._find_jsonl_by_session_id(live.session_id)
            if path is None:
                raise TargetNotFoundError(
                    f"Transcript file not found for live session {live.session_id!r}"
                )
            return live.session_id, path

        if isinstance(target, str):
            stripped = target.strip()
            path = self._find_jsonl_by_session_id(stripped)
            if path is not None:
                return stripped, path

        raise TargetNotFoundError(f"No session or transcript found for target {target!r}")

    def read_transcript(
        self,
        target: str | int,
        limit: int = 25,
        include_tools: bool = False,
        tail: bool = True,
        max_chars_per_turn: int = 2000,
    ) -> dict[str, Any]:
        """Read and summarize conversation turns from a session's `.jsonl` transcript."""
        session_id, path = self.find_transcript_path(target)

        total_turns = 0
        tail_buffer: deque[TranscriptTurn] | None = (
            deque(maxlen=limit) if tail and limit > 0 else None
        )
        head_turns: list[TranscriptTurn] = []

        try:
            with path.open("r", encoding="utf-8", errors="replace") as fh:
                for obj in _iter_jsonl_lines(fh):
                    turn = _extract_turn_from_record(
                        obj,
                        include_tools=include_tools,
                        max_chars=max_chars_per_turn,
                    )
                    if turn is None:
                        continue
                    total_turns += 1
                    if limit <= 0:
                        continue
                    if tail_buffer is not None:
                        tail_buffer.append(turn)
                    elif len(head_turns) < limit:
                        head_turns.append(turn)
        except OSError as exc:
            raise TargetNotFoundError(
                f"Transcript file unreadable for session {session_id!r}: {exc}"
            ) from exc

        selected: list[TranscriptTurn] = (
            list(tail_buffer) if tail_buffer is not None else head_turns
        )

        serialized_turns: list[dict[str, Any]] = []
        for turn in selected:
            item: dict[str, Any] = {
                "role": turn.role,
                "timestamp": turn.timestamp,
                "text": turn.text,
            }
            if include_tools:
                item["tool_uses"] = list(turn.tool_uses)
            serialized_turns.append(item)

        return {
            "session_id": session_id,
            "jsonl_path": str(path),
            "total_turns": total_turns,
            "truncated": total_turns > len(serialized_turns),
            "turns": serialized_turns,
        }

    def transcript_offset(self, session_id: str) -> tuple[Path | None, int]:
        """Snapshot the current `.jsonl` path and byte offset for `session_id`."""
        path = self._find_jsonl_by_session_id(session_id)
        if path is None:
            return None, 0
        try:
            return path, path.stat().st_size
        except OSError:
            return None, 0

    def read_new_assistant_turn(
        self,
        jsonl_path: Path,
        start_offset: int,
        max_chars: int = 4000,
    ) -> TranscriptTurn | None:
        """Read bytes past `start_offset` and return the latest new assistant turn with text."""
        offset = max(0, start_offset)
        try:
            with jsonl_path.open("rb") as fh:
                fh.seek(0, os.SEEK_END)
                file_size = fh.tell()
                if file_size <= offset:
                    return None
                fh.seek(offset)
                chunk = fh.read()
        except OSError:
            return None

        latest_turn: TranscriptTurn | None = None
        for obj in _iter_jsonl_objects(chunk):
            turn = _extract_turn_from_record(obj, include_tools=True, max_chars=max_chars)
            if turn is not None and turn.role == "assistant" and turn.text:
                latest_turn = turn

        return latest_turn
