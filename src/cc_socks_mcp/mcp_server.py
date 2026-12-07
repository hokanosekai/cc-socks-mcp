"""Stdio JSON-RPC 2.0 MCP server bridging cc-socks peer sockets and headless claude -p."""

from __future__ import annotations

import json
import math
import threading
import time
from collections.abc import Callable
from typing import Any, TextIO

from cc_socks_mcp import __version__
from cc_socks_mcp.config import VALID_PERMISSION_MODES, Config
from cc_socks_mcp.runner import ClaudeRunner, LiveSessionResumeError, RunnerError
from cc_socks_mcp.sessions import (
    AmbiguousTargetError,
    LiveSession,
    SessionStore,
    TargetNotFoundError,
)
from cc_socks_mcp.transport.cc_socks import (
    VALID_PRIORITIES,
    CcSocksTransport,
    PeerMessage,
    PeerTransportError,
    UnsupportedProtocolError,
    matches_from_target,
)

SUPPORTED_PROTOCOL_VERSIONS: tuple[str, ...] = (
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
)

JSONRPC_PARSE_ERROR = -32700
JSONRPC_INVALID_REQUEST = -32600
JSONRPC_METHOD_NOT_FOUND = -32601
JSONRPC_INVALID_PARAMS = -32602
JSONRPC_INTERNAL_ERROR = -32603

_REPLY_POLL_INTERVAL_SECONDS = 0.2

_TARGET_SCHEMA: dict[str, Any] = {
    "oneOf": [
        {"type": "string"},
        {"type": "integer"},
    ],
    "description": "Target session identifier: live session name, session_id, or integer PID.",
}

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "list_live_sessions",
        "description": (
            "List currently running interactive Claude Code sessions registered in "
            "<claude_dir>/sessions/."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "cwd_filter": {
                    "type": "string",
                    "description": "Optional directory prefix filter on session cwd.",
                },
                "include_stale": {
                    "type": "boolean",
                    "default": False,
                    "description": "Include session files whose PID is no longer alive.",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "list_saved_sessions",
        "description": (
            "Browse or search historical saved Claude Code .jsonl sessions under "
            "<claude_dir>/projects/ sorted by most recently modified."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "cwd_filter": {
                    "type": "string",
                    "description": "Optional directory prefix filter on session cwd.",
                },
                "query": {
                    "type": "string",
                    "description": (
                        "Optional case-insensitive substring match across title, last prompt, "
                        "cwd, branch, and session ID."
                    ),
                },
                "limit": {
                    "type": "integer",
                    "default": 20,
                    "description": "Maximum number of saved sessions to return.",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "read_session_transcript",
        "description": (
            "Read recent or initial conversation turns from a live or saved Claude Code "
            "session's .jsonl transcript."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": _TARGET_SCHEMA,
                "limit": {
                    "type": "integer",
                    "default": 25,
                    "description": "Maximum number of conversation turns to return.",
                },
                "include_tools": {
                    "type": "boolean",
                    "default": False,
                    "description": "Include tool use summaries and tool_result markers.",
                },
                "tail": {
                    "type": "boolean",
                    "default": True,
                    "description": "When true, return the most recent turns; otherwise earliest.",
                },
                "max_chars_per_turn": {
                    "type": "integer",
                    "default": 2000,
                    "description": "Maximum characters per turn text before truncation.",
                },
            },
            "required": ["target"],
            "additionalProperties": False,
        },
    },
    {
        "name": "send_to_live_session",
        "description": (
            "Deliver a verbatim user message to a running Claude Code terminal over its "
            "peerProtocol v1 Unix domain socket, optionally waiting for a peer socket or "
            "transcript reply."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target": _TARGET_SCHEMA,
                "message": {
                    "type": "string",
                    "description": "Verbatim message text to deliver to the live session.",
                },
                "priority": {
                    "type": "string",
                    "enum": sorted(VALID_PRIORITIES),
                    "default": "next",
                    "description": "Peer delivery priority: now, next, or later.",
                },
                "wait_for_reply": {
                    "type": "boolean",
                    "default": False,
                    "description": (
                        "Wait for a reply via our peer socket inbox or a new assistant turn "
                        "appended to the target's .jsonl transcript."
                    ),
                },
                "timeout_seconds": {
                    "type": "number",
                    "default": 60,
                    "description": "Maximum seconds to wait when wait_for_reply is true.",
                },
            },
            "required": ["target", "message"],
            "additionalProperties": False,
        },
    },
    {
        "name": "read_inbox",
        "description": (
            "Read incoming peer messages received on this MCP server's local cc-socks listener."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_target": {
                    "oneOf": [
                        {"type": "string"},
                        {"type": "integer"},
                    ],
                    "description": (
                        "Optional sender filter (live session name/PID/session_id, socket path, "
                        "or substring)."
                    ),
                },
                "since_seq": {
                    "type": "integer",
                    "default": 0,
                    "description": "Only return messages with sequence number greater than this.",
                },
                "clear": {
                    "type": "boolean",
                    "default": False,
                    "description": "Remove matched messages from the inbox after reading.",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "start_session",
        "description": (
            "Start a headless `claude -p` subagent session synchronously or as a tracked "
            "background job, optionally resuming or forking a saved session."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "Prompt text for the headless Claude Code run.",
                },
                "cwd": {
                    "type": "string",
                    "description": "Working directory where the session will execute.",
                },
                "profile": {
                    "type": "string",
                    "description": "Optional profile name from CC_SOCKS_PROFILES.",
                },
                "model": {
                    "type": "string",
                    "description": "Optional Claude model override.",
                },
                "permission_mode": {
                    "type": "string",
                    "enum": sorted(VALID_PERMISSION_MODES),
                    "description": "Optional --permission-mode override.",
                },
                "allowed_tools": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional list of allowed tool names.",
                },
                "max_turns": {
                    "type": "integer",
                    "description": "Optional maximum agentic turns.",
                },
                "append_system_prompt": {
                    "type": "string",
                    "description": "Optional text appended to the system prompt.",
                },
                "resume_session_id": {
                    "type": "string",
                    "description": "Optional session ID to resume or fork.",
                },
                "fork_session": {
                    "type": "boolean",
                    "description": (
                        "Fork when resuming; auto-enabled if resuming a live session unless "
                        "explicitly false (which is rejected)."
                    ),
                },
                "background": {
                    "type": "boolean",
                    "default": False,
                    "description": "Run asynchronously as a tracked background job.",
                },
                "timeout_seconds": {
                    "type": "integer",
                    "default": 300,
                    "description": "Timeout in seconds for synchronous runs.",
                },
            },
            "required": ["prompt", "cwd"],
            "additionalProperties": False,
        },
    },
    {
        "name": "list_jobs",
        "description": "List tracked background `start_session` jobs.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "status_filter": {
                    "type": "string",
                    "description": (
                        "Optional status filter (e.g. running, completed, failed, cancelled, "
                        "terminated)."
                    ),
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "get_job",
        "description": "Fetch status and output of a background job, optionally waiting.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "job_id": {
                    "type": "string",
                    "description": "Tracked background job ID.",
                },
                "wait_seconds": {
                    "type": "number",
                    "default": 0,
                    "description": "Optional seconds to wait for job completion before returning.",
                },
            },
            "required": ["job_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "cancel_job",
        "description": "Cancel a running background job by terminating its process group.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "job_id": {
                    "type": "string",
                    "description": "Tracked background job ID to cancel.",
                },
            },
            "required": ["job_id"],
            "additionalProperties": False,
        },
    },
]

_TOOL_ERROR_TYPES = (
    ValueError,
    LookupError,
    TargetNotFoundError,
    AmbiguousTargetError,
    UnsupportedProtocolError,
    PeerTransportError,
    LiveSessionResumeError,
    RunnerError,
    OSError,
)


def _error_response(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": code,
            "message": message,
        },
    }


def _result_response(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": result,
    }


def _tool_text_result(payload: dict[str, Any], *, is_error: bool = False) -> dict[str, Any]:
    return {
        "content": [
            {
                "type": "text",
                "text": json.dumps(payload, indent=2),
            }
        ],
        "isError": is_error,
    }


def _optional_str(args: dict[str, Any], key: str) -> str | None:
    val = args.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise ValueError(f"{key} must be a string")
    return val


def _require_str(args: dict[str, Any], key: str, *, allow_empty: bool = False) -> str:
    val = args.get(key)
    if not isinstance(val, str) or (not allow_empty and len(val) == 0):
        raise ValueError(f"{key} must be a non-empty string")
    return val


def _optional_bool(args: dict[str, Any], key: str, default: bool) -> bool:
    val = args.get(key)
    if val is None:
        return default
    if not isinstance(val, bool):
        raise ValueError(f"{key} must be a boolean")
    return val


def _optional_nullable_bool(args: dict[str, Any], key: str) -> bool | None:
    val = args.get(key)
    if val is None:
        return None
    if not isinstance(val, bool):
        raise ValueError(f"{key} must be a boolean")
    return val


def _optional_int(args: dict[str, Any], key: str, default: int) -> int:
    val = args.get(key)
    if val is None:
        return default
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"{key} must be an integer")
    return val


def _optional_nullable_int(args: dict[str, Any], key: str) -> int | None:
    val = args.get(key)
    if val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValueError(f"{key} must be an integer")
    return val


def _optional_float(args: dict[str, Any], key: str, default: float) -> float:
    val = args.get(key)
    if val is None:
        return default
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValueError(f"{key} must be a number")
    out = float(val)
    if not math.isfinite(out):
        raise ValueError(f"{key} must be a finite number")
    return out


def _optional_target(args: dict[str, Any], key: str) -> str | int | None:
    val = args.get(key)
    if val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, (str, int)):
        raise ValueError(f"{key} must be a string or integer")
    return val


def _require_target(args: dict[str, Any], key: str = "target") -> str | int:
    val = args.get(key)
    if isinstance(val, bool) or not isinstance(val, (str, int)):
        raise ValueError(f"{key} must be a string or integer")
    if isinstance(val, str) and not val.strip():
        raise ValueError(f"{key} must be a non-empty string or integer")
    return val


def _optional_str_list(args: dict[str, Any], key: str) -> list[str] | None:
    val = args.get(key)
    if val is None:
        return None
    if not isinstance(val, list) or not all(isinstance(item, str) for item in val):
        raise ValueError(f"{key} must be an array of strings")
    return list(val)


class CcSocksMcpServer:
    """Zero-dependency stdio JSON-RPC 2.0 MCP server for cc-socks and headless claude -p."""

    def __init__(
        self,
        config: Config,
        sessions: SessionStore | None = None,
        transport: CcSocksTransport | None = None,
        runner: ClaudeRunner | None = None,
    ) -> None:
        self.config = config
        self.transport = transport if transport is not None else CcSocksTransport(config)
        self.sessions = (
            sessions
            if sessions is not None
            else SessionStore(config.claude_dir, own_pid=self.transport.pid)
        )
        self.runner = runner if runner is not None else ClaudeRunner(config, self.sessions)
        self._shutdown_lock = threading.Lock()
        self._tool_handlers: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
            "list_live_sessions": self._tool_list_live_sessions,
            "list_saved_sessions": self._tool_list_saved_sessions,
            "read_session_transcript": self._tool_read_session_transcript,
            "send_to_live_session": self._tool_send_to_live_session,
            "read_inbox": self._tool_read_inbox,
            "start_session": self._tool_start_session,
            "list_jobs": self._tool_list_jobs,
            "get_job": self._tool_get_job,
            "cancel_job": self._tool_cancel_job,
        }

    def shutdown(self) -> None:
        """Idempotently shut down background runner jobs and close the peer socket listener."""
        with self._shutdown_lock:
            try:
                self.runner.shutdown()
            finally:
                self.transport.close()

    def handle_request(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        """Handle a single decoded JSON-RPC 2.0 request/notification dict."""
        if not isinstance(msg, dict):
            return _error_response(None, JSONRPC_INVALID_REQUEST, "Request must be a JSON object")

        is_notification = "id" not in msg
        req_id = msg.get("id")

        if "jsonrpc" in msg and msg.get("jsonrpc") != "2.0":
            if is_notification:
                return None
            return _error_response(req_id, JSONRPC_INVALID_REQUEST, "Unsupported jsonrpc version")

        method = msg.get("method")
        if not isinstance(method, str) or not method:
            if is_notification:
                return None
            return _error_response(req_id, JSONRPC_INVALID_REQUEST, "Missing or invalid method")

        if is_notification:
            return None

        params = msg.get("params")
        if params is not None and not isinstance(params, dict):
            return _error_response(req_id, JSONRPC_INVALID_PARAMS, "params must be a JSON object")
        params_dict: dict[str, Any] = params if params is not None else {}

        if method == "initialize":
            return _result_response(req_id, self._handle_initialize(params_dict))

        if method == "ping":
            return _result_response(req_id, {})

        if method == "tools/list":
            return _result_response(req_id, {"tools": TOOL_DEFINITIONS})

        if method == "tools/call":
            return self._handle_tools_call(req_id, params_dict)

        return _error_response(req_id, JSONRPC_METHOD_NOT_FOUND, f"Method not found: {method}")

    def _handle_initialize(self, params: dict[str, Any]) -> dict[str, Any]:
        requested = params.get("protocolVersion")
        if isinstance(requested, str) and requested in SUPPORTED_PROTOCOL_VERSIONS:
            negotiated = requested
        else:
            negotiated = SUPPORTED_PROTOCOL_VERSIONS[0]
        return {
            "protocolVersion": negotiated,
            "capabilities": {
                "tools": {"listChanged": False},
            },
            "serverInfo": {
                "name": "cc-socks-mcp",
                "version": __version__,
            },
        }

    def _handle_tools_call(self, req_id: Any, params: dict[str, Any]) -> dict[str, Any]:
        tool_name = params.get("name")
        if not isinstance(tool_name, str) or not tool_name:
            return _error_response(req_id, JSONRPC_INVALID_PARAMS, "Missing or invalid tool name")

        handler = self._tool_handlers.get(tool_name)
        if handler is None:
            return _error_response(req_id, JSONRPC_INVALID_PARAMS, f"Unknown tool: {tool_name}")

        raw_args = params.get("arguments")
        if raw_args is None:
            arguments: dict[str, Any] = {}
        elif isinstance(raw_args, dict):
            arguments = raw_args
        else:
            return _error_response(
                req_id, JSONRPC_INVALID_PARAMS, "Tool arguments must be a JSON object"
            )

        try:
            payload = handler(arguments)
        except _TOOL_ERROR_TYPES as exc:
            return _result_response(
                req_id,
                _tool_text_result(
                    {"error": str(exc), "error_type": type(exc).__name__},
                    is_error=True,
                ),
            )
        except Exception as exc:  # pragma: no cover - defensive fallback
            return _error_response(req_id, JSONRPC_INTERNAL_ERROR, f"Internal error: {exc}")

        return _result_response(req_id, _tool_text_result(payload, is_error=False))

    def _tool_list_live_sessions(self, args: dict[str, Any]) -> dict[str, Any]:
        cwd_filter = _optional_str(args, "cwd_filter")
        include_stale = _optional_bool(args, "include_stale", False)
        live_sessions = self.sessions.list_live_sessions(
            cwd_filter=cwd_filter,
            include_stale=include_stale,
        )
        return {
            "sessions": [session.to_dict() for session in live_sessions],
            "count": len(live_sessions),
        }

    def _tool_list_saved_sessions(self, args: dict[str, Any]) -> dict[str, Any]:
        cwd_filter = _optional_str(args, "cwd_filter")
        query = _optional_str(args, "query")
        limit = _optional_int(args, "limit", 20)
        saved_sessions = self.sessions.list_saved_sessions(
            cwd_filter=cwd_filter,
            query=query,
            limit=limit,
        )
        return {
            "sessions": [session.to_dict() for session in saved_sessions],
            "count": len(saved_sessions),
        }

    def _tool_read_session_transcript(self, args: dict[str, Any]) -> dict[str, Any]:
        target = _require_target(args, "target")
        limit = _optional_int(args, "limit", 25)
        include_tools = _optional_bool(args, "include_tools", False)
        tail = _optional_bool(args, "tail", True)
        max_chars_per_turn = _optional_int(args, "max_chars_per_turn", 2000)
        return self.sessions.read_transcript(
            target=target,
            limit=limit,
            include_tools=include_tools,
            tail=tail,
            max_chars_per_turn=max_chars_per_turn,
        )

    def _lookup_target_status(self, live: LiveSession) -> str | None:
        current = self.sessions.list_live_sessions(include_stale=True)
        for session in current:
            if session.pid == live.pid:
                return session.status
        for session in current:
            if session.session_id == live.session_id:
                return session.status
        return None

    def _tool_send_to_live_session(self, args: dict[str, Any]) -> dict[str, Any]:
        target = _require_target(args, "target")
        message = _require_str(args, "message")
        raw_priority = _optional_str(args, "priority")
        priority = "next" if raw_priority is None else raw_priority
        if priority not in VALID_PRIORITIES:
            valid = ", ".join(sorted(VALID_PRIORITIES))
            raise ValueError(f"Invalid priority {priority!r}; expected one of: {valid}")
        wait_for_reply = _optional_bool(args, "wait_for_reply", False)
        timeout_seconds = _optional_float(args, "timeout_seconds", 60.0)
        if timeout_seconds < 0:
            raise ValueError("timeout_seconds must be >= 0")

        live = self.sessions.resolve_live_session(target)

        since_seq = 0
        jsonl_path = None
        start_offset = 0
        if wait_for_reply:
            since_seq = self.transport.latest_seq()
            jsonl_path, start_offset = self.sessions.transcript_offset(live.session_id)

        delivery = self.transport.send_message(live, message, priority=priority)
        if not wait_for_reply:
            return delivery

        deadline = time.monotonic() + timeout_seconds
        while True:
            remaining = deadline - time.monotonic()
            step = min(_REPLY_POLL_INTERVAL_SECONDS, max(0.0, remaining))

            peer_msg = self.transport.wait_for_inbox_reply(
                from_session_id=live.session_id,
                from_socket_path=live.messaging_socket_path,
                since_seq=since_seq,
                timeout_seconds=step,
            )
            if peer_msg is not None:
                return {
                    **delivery,
                    "reply_source": "peer_socket",
                    "reply": peer_msg.content,
                    "reply_msg_id": peer_msg.msg_id,
                    "reply_seq": peer_msg.seq,
                }

            if jsonl_path is None:
                found_path, _ = self.sessions.transcript_offset(live.session_id)
                if found_path is not None:
                    jsonl_path = found_path
                    start_offset = 0

            if jsonl_path is not None:
                turn = self.sessions.read_new_assistant_turn(jsonl_path, start_offset)
                if turn is not None:
                    return {
                        **delivery,
                        "reply_source": "transcript",
                        "reply": turn.text,
                        "reply_timestamp": turn.timestamp,
                        "tool_uses": list(turn.tool_uses),
                    }

            if time.monotonic() >= deadline:
                break

        current_status = self._lookup_target_status(live)
        return {
            **delivery,
            "reply_source": "timeout",
            "reply": None,
            "target_status": current_status,
        }

    def _read_inbox_for_live_session(
        self,
        live: LiveSession,
        *,
        since_seq: int,
        clear: bool,
    ) -> list[PeerMessage]:
        candidates: list[str] = [live.session_id]
        if live.messaging_socket_path:
            candidates.append(live.messaging_socket_path)
        candidates.append(str(live.pid))

        return self.transport.read_inbox(
            from_target=None,
            since_seq=since_seq,
            clear=clear,
            predicate=lambda msg: any(matches_from_target(msg, key) for key in candidates),
        )

    def _read_inbox_by_substring(
        self,
        needle_raw: str,
        *,
        since_seq: int,
        clear: bool,
    ) -> list[PeerMessage]:
        needle = needle_raw.strip().lower()
        return self.transport.read_inbox(
            from_target=None,
            since_seq=since_seq,
            clear=clear,
            predicate=lambda msg: (
                needle in (msg.session_id or "").lower() or needle in msg.from_uri.lower()
            ),
        )

    def _tool_read_inbox(self, args: dict[str, Any]) -> dict[str, Any]:
        from_target = _optional_target(args, "from_target")
        since_seq = _optional_int(args, "since_seq", 0)
        if since_seq < 0:
            raise ValueError("since_seq must be >= 0")
        clear = _optional_bool(args, "clear", False)

        if from_target is None or (isinstance(from_target, str) and not from_target.strip()):
            messages = self.transport.read_inbox(
                from_target=None,
                since_seq=since_seq,
                clear=clear,
            )
        else:
            try:
                live = self.sessions.resolve_live_session(from_target)
            except TargetNotFoundError:
                live = None

            if live is not None:
                messages = self._read_inbox_for_live_session(
                    live,
                    since_seq=since_seq,
                    clear=clear,
                )
            elif isinstance(from_target, int):
                messages = self.transport.read_inbox(
                    from_target=str(from_target),
                    since_seq=since_seq,
                    clear=clear,
                )
            else:
                messages = self._read_inbox_by_substring(
                    from_target,
                    since_seq=since_seq,
                    clear=clear,
                )

        return {
            "messages": [msg.to_dict() for msg in messages],
            "count": len(messages),
            "latest_seq": self.transport.latest_seq(),
        }

    def _tool_start_session(self, args: dict[str, Any]) -> dict[str, Any]:
        prompt = _require_str(args, "prompt")
        cwd = _require_str(args, "cwd")
        profile = _optional_str(args, "profile")
        model = _optional_str(args, "model")
        permission_mode = _optional_str(args, "permission_mode")
        allowed_tools = _optional_str_list(args, "allowed_tools")
        max_turns = _optional_nullable_int(args, "max_turns")
        append_system_prompt = _optional_str(args, "append_system_prompt")
        resume_session_id = _optional_str(args, "resume_session_id")
        fork_session = _optional_nullable_bool(args, "fork_session")
        background = _optional_bool(args, "background", False)
        timeout_seconds = _optional_int(args, "timeout_seconds", 300)

        return self.runner.start_session(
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
            background=background,
            timeout_seconds=timeout_seconds,
        )

    def _tool_list_jobs(self, args: dict[str, Any]) -> dict[str, Any]:
        status_filter = _optional_str(args, "status_filter")
        jobs = self.runner.list_jobs(status_filter=status_filter)
        return {
            "jobs": jobs,
            "count": len(jobs),
        }

    def _tool_get_job(self, args: dict[str, Any]) -> dict[str, Any]:
        job_id = _require_str(args, "job_id")
        wait_seconds = _optional_float(args, "wait_seconds", 0.0)
        return self.runner.get_job(job_id=job_id, wait_seconds=wait_seconds)

    def _tool_cancel_job(self, args: dict[str, Any]) -> dict[str, Any]:
        job_id = _require_str(args, "job_id")
        return self.runner.cancel_job(job_id=job_id)

    def serve_stdio(self, stdin: TextIO, stdout: TextIO) -> None:
        """Serve NDJSON JSON-RPC 2.0 requests from `stdin` to `stdout` until EOF."""
        self.transport.start()
        try:
            while True:
                raw_line = stdin.readline()
                if raw_line == "":
                    break
                line = raw_line.strip()
                if not line:
                    continue

                try:
                    msg = json.loads(line)
                except json.JSONDecodeError as exc:
                    resp: dict[str, Any] | None = _error_response(
                        None, JSONRPC_PARSE_ERROR, f"Parse error: {exc}"
                    )
                else:
                    resp = self.handle_request(msg)

                if resp is not None:
                    try:
                        stdout.write(json.dumps(resp, separators=(",", ":")) + "\n")
                        stdout.flush()
                    except BrokenPipeError:
                        break
        finally:
            self.shutdown()
