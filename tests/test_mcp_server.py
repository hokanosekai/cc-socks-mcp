from __future__ import annotations

import io
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from cc_socks_mcp.cli import main as cli_main
from cc_socks_mcp.config import Config
from cc_socks_mcp.mcp_server import CcSocksMcpServer
from cc_socks_mcp.sessions import LiveSession
from cc_socks_mcp.transport import CcSocksTransport

EXPECTED_MODEL_TOOLS = {
    "list_live_sessions",
    "list_saved_sessions",
    "read_session_transcript",
    "send_to_live_session",
    "read_inbox",
    "start_session",
    "list_jobs",
    "get_job",
    "cancel_job",
    "open_cc_socks_panel",
}

EXPECTED_APP_TOOLS = {
    "app_get_state",
    "app_send_message",
    "app_clear_inbox",
}

EXPECTED_TOOLS = EXPECTED_MODEL_TOOLS | EXPECTED_APP_TOOLS


def _make_config(
    claude_dir: Path,
    socket_dir: Path,
    *,
    claude_bin: str = "claude",
    profiles: dict[str, tuple[str, ...]] | None = None,
    peer_name: str = "cc-socks-mcp",
    register_peer: bool = True,
) -> Config:
    return Config(
        claude_dir=claude_dir,
        claude_bin=claude_bin,
        profiles=profiles if profiles is not None else {},
        default_profile=None,
        peer_name=peer_name,
        socket_dir=socket_dir,
        register_peer=register_peer,
        default_permission_mode="acceptEdits",
    )


def _call_tool(
    server: CcSocksMcpServer,
    name: str,
    arguments: dict[str, Any] | None = None,
    req_id: int = 1,
) -> tuple[dict[str, Any], bool]:
    resp = server.handle_request(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments or {}},
        }
    )
    assert resp is not None
    assert "result" in resp, f"Expected result, got {resp!r}"
    result = resp["result"]
    content = result["content"]
    assert isinstance(content, list) and len(content) == 1
    assert content[0]["type"] == "text"
    return json.loads(content[0]["text"]), bool(result.get("isError", False))


@contextmanager
def _live_dummy_process() -> Iterator[int]:
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        yield proc.pid
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3.0)


def _write_fake_claude(path: Path, body: str) -> Path:
    path.write_text(f"#!{sys.executable}\n{body}", encoding="utf-8")
    path.chmod(0o755)
    return path


def _append_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


def _update_session_status(session_file: Path, status: str) -> None:
    data = json.loads(session_file.read_text(encoding="utf-8"))
    data["status"] = status
    session_file.write_text(json.dumps(data) + "\n", encoding="utf-8")


def test_initialize_and_tools_list_exposes_all_tools(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    cfg = _make_config(claude_dir, tmp_path / "socks", register_peer=False)
    server = CcSocksMcpServer(cfg)
    try:
        for version in ("2025-06-18", "2025-03-26", "2024-11-05"):
            init_resp = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": version,
                        "clientInfo": {"name": "test-client", "version": "1.0"},
                        "capabilities": {},
                    },
                }
            )
            assert init_resp is not None
            assert init_resp["jsonrpc"] == "2.0"
            assert init_resp["id"] == 1
            assert init_resp["result"]["protocolVersion"] == version
            assert init_resp["result"]["serverInfo"]["name"] == "cc-socks-mcp"
            assert "tools" in init_resp["result"]["capabilities"]

        fallback_resp = server.handle_request(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "initialize",
                "params": {"protocolVersion": "1999-01-01"},
            }
        )
        assert fallback_resp is not None
        assert fallback_resp["result"]["protocolVersion"] == "2025-06-18"

        notif_resp = server.handle_request(
            {
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
                "params": {},
            }
        )
        assert notif_resp is None

        ping_resp = server.handle_request({"jsonrpc": "2.0", "id": 3, "method": "ping"})
        assert ping_resp == {"jsonrpc": "2.0", "id": 3, "result": {}}

        list_resp = server.handle_request({"jsonrpc": "2.0", "id": 4, "method": "tools/list"})
        assert list_resp is not None
        tools = list_resp["result"]["tools"]
        names = {tool["name"] for tool in tools}
        assert len(tools) == 13
        assert names == EXPECTED_TOOLS
        for tool in tools:
            assert isinstance(tool["description"], str) and tool["description"]
            assert tool["inputSchema"]["type"] == "object"
            assert isinstance(tool["inputSchema"]["properties"], dict)
            if tool["name"] in EXPECTED_APP_TOOLS:
                assert tool["_meta"]["ui"]["visibility"] == ["app"]
    finally:
        server.shutdown()


def test_send_to_live_session_wait_for_reply_via_peer_socket(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="orchestrator")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="worker-alpha")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        received: list[str] = []
        reply_error: list[BaseException] = []

        def _peer_replier() -> None:
            try:
                incoming = peer.wait_for_inbox_reply(
                    from_session_id=None,
                    from_socket_path=None,
                    since_seq=0,
                    timeout_seconds=5.0,
                )
                assert incoming is not None
                received.append(incoming.content)
                assert server.transport.socket_path is not None
                server_live = LiveSession(
                    pid=server.transport.pid,
                    session_id=server.transport.session_id,
                    name=server_cfg.peer_name,
                    cwd=str(tmp_path),
                    status="idle",
                    version="0.1.0",
                    peer_protocol=1,
                    messaging_socket_path=str(server.transport.socket_path),
                    started_at=0,
                    updated_at=0,
                    kind="external",
                    alive=True,
                    socket_exists=True,
                )
                peer.send_message(server_live, "peer-ack: exact reply", priority="now")
            except BaseException as exc:  # pragma: no cover - surfaced in assertion
                reply_error.append(exc)

        try:
            server.transport.start()
            peer.start()

            replier = threading.Thread(target=_peer_replier, daemon=True)
            replier.start()

            payload, is_error = _call_tool(
                server,
                "send_to_live_session",
                {
                    "target": "worker-alpha",
                    "message": "  verbatim payload\nwith newline  ",
                    "priority": "now",
                    "wait_for_reply": True,
                    "timeout_seconds": 5.0,
                },
            )
            replier.join(timeout=5.0)

            assert not reply_error, f"Peer replier failed: {reply_error}"
            assert not is_error
            assert received == ["  verbatim payload\nwith newline  "]
            assert payload["delivered"] is True
            assert payload["target_pid"] == peer_pid
            assert payload["target_session_id"] == peer.session_id
            assert payload["reply_source"] == "peer_socket"
            assert payload["reply"] == "peer-ack: exact reply"
            assert isinstance(payload["reply_msg_id"], str) and payload["reply_msg_id"]
            assert isinstance(payload["reply_seq"], int) and payload["reply_seq"] >= 1
        finally:
            peer.close()
            server.shutdown()


def test_send_to_live_session_wait_for_reply_falls_back_to_transcript(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, register_peer=False)
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="transcript-peer")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        transcript_path = claude_dir / "projects" / "demo-proj" / f"{peer.session_id}.jsonl"

        _append_jsonl(
            transcript_path,
            [
                {
                    "type": "assistant",
                    "timestamp": "2026-12-07T10:00:00Z",
                    "sessionId": peer.session_id,
                    "cwd": str(tmp_path),
                    "message": {
                        "role": "assistant",
                        "content": [{"type": "text", "text": "older turn before send"}],
                    },
                }
            ],
        )

        writer_error: list[BaseException] = []

        def _transcript_writer() -> None:
            try:
                incoming = peer.wait_for_inbox_reply(
                    from_session_id=None,
                    from_socket_path=None,
                    since_seq=0,
                    timeout_seconds=5.0,
                )
                assert incoming is not None
                time.sleep(0.05)
                _append_jsonl(
                    transcript_path,
                    [
                        {
                            "type": "assistant",
                            "timestamp": "2026-12-07T10:01:00Z",
                            "sessionId": peer.session_id,
                            "cwd": str(tmp_path),
                            "message": {
                                "role": "assistant",
                                "content": [
                                    {"type": "tool_use", "name": "Read"},
                                    {"type": "text", "text": "fresh reply from transcript"},
                                ],
                            },
                        }
                    ],
                )
            except BaseException as exc:  # pragma: no cover - surfaced in assertion
                writer_error.append(exc)

        try:
            server.transport.start()
            peer.start()

            writer = threading.Thread(target=_transcript_writer, daemon=True)
            writer.start()

            payload, is_error = _call_tool(
                server,
                "send_to_live_session",
                {
                    "target": peer_pid,
                    "message": "please inspect file",
                    "wait_for_reply": True,
                    "timeout_seconds": 5.0,
                },
            )
            writer.join(timeout=5.0)

            assert not writer_error, f"Transcript writer failed: {writer_error}"
            assert not is_error
            assert payload["delivered"] is True
            assert payload["reply_source"] == "transcript"
            assert payload["reply"] == "fresh reply from transcript"
            assert payload["reply_timestamp"] == "2026-12-07T10:01:00Z"
            assert payload["tool_uses"] == ["Read"]
        finally:
            peer.close()
            server.shutdown()


def test_send_to_live_session_wait_for_reply_detects_newly_created_transcript(
    tmp_path: Path,
) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, register_peer=False)
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="new-jsonl-peer")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        transcript_path = claude_dir / "projects" / "fresh-proj" / f"{peer.session_id}.jsonl"

        def _create_transcript_after_send() -> None:
            incoming = peer.wait_for_inbox_reply(
                from_session_id=None,
                from_socket_path=None,
                since_seq=0,
                timeout_seconds=5.0,
            )
            if incoming is None:
                return
            time.sleep(0.05)
            _append_jsonl(
                transcript_path,
                [
                    {
                        "type": "assistant",
                        "timestamp": "2026-12-07T10:02:00Z",
                        "sessionId": peer.session_id,
                        "message": {"role": "assistant", "content": "brand new transcript turn"},
                    }
                ],
            )

        try:
            server.transport.start()
            peer.start()

            writer = threading.Thread(target=_create_transcript_after_send, daemon=True)
            writer.start()

            payload, is_error = _call_tool(
                server,
                "send_to_live_session",
                {
                    "target": "new-jsonl-peer",
                    "message": "hello new session",
                    "wait_for_reply": True,
                    "timeout_seconds": 5.0,
                },
            )
            writer.join(timeout=5.0)

            assert not is_error
            assert payload["reply_source"] == "transcript"
            assert payload["reply"] == "brand new transcript turn"
        finally:
            peer.close()
            server.shutdown()


def test_send_to_live_session_timeout_reports_waiting_status(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="orchestrator")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="stalled-peer")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        try:
            server.transport.start()
            peer.start()
            assert peer.session_file_path is not None
            _update_session_status(peer.session_file_path, "waiting")

            payload, is_error = _call_tool(
                server,
                "send_to_live_session",
                {
                    "target": "stalled-peer",
                    "message": "are you there?",
                    "wait_for_reply": True,
                    "timeout_seconds": 0.3,
                },
            )

            assert not is_error
            assert payload["delivered"] is True
            assert payload["reply_source"] == "timeout"
            assert payload["reply"] is None
            assert payload["target_status"] == "waiting"
        finally:
            peer.close()
            server.shutdown()


def test_stdio_end_to_end_roundtrip_and_clean_shutdown(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="stdio-server")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="visible-peer")

        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        server = CcSocksMcpServer(server_cfg)
        try:
            peer.start()

            requests = [
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-06-18"},
                },
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "list_live_sessions", "arguments": {}},
                },
            ]
            stdin = io.StringIO("\n".join(json.dumps(req) for req in requests) + "\n")
            stdout = io.StringIO()

            # Capture paths after transport starts via a wrapper on start
            captured_paths: list[Path] = []
            orig_start = server.transport.start

            def _tracking_start() -> None:
                orig_start()
                for p in (
                    server.transport.socket_path,
                    server.transport.key_path,
                    server.transport.session_file_path,
                ):
                    assert p is not None and p.exists()
                    captured_paths.append(p)

            server.transport.start = _tracking_start  # type: ignore[method-assign]

            server.serve_stdio(stdin, stdout)

            lines = [line for line in stdout.getvalue().splitlines() if line.strip()]
            assert len(lines) == 2

            init_resp = json.loads(lines[0])
            assert init_resp["id"] == 1
            assert init_resp["result"]["protocolVersion"] == "2025-06-18"

            live_resp = json.loads(lines[1])
            assert live_resp["id"] == 2
            live_payload = json.loads(live_resp["result"]["content"][0]["text"])
            assert live_payload["count"] == 1
            assert live_payload["sessions"][0]["name"] == "visible-peer"
            assert live_payload["sessions"][0]["pid"] == peer_pid

            assert len(captured_paths) == 3
            for path in captured_paths:
                assert not path.exists(), f"Expected peer artifact removed on shutdown: {path}"
        finally:
            peer.close()
            server.shutdown()


def test_read_inbox_resolves_live_target_and_supports_clear(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="inbox-server")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="named-peer")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        try:
            server.transport.start()
            peer.start()
            assert server.transport.socket_path is not None

            server_live = LiveSession(
                pid=server.transport.pid,
                session_id=server.transport.session_id,
                name=server_cfg.peer_name,
                cwd=str(tmp_path),
                status="idle",
                version="0.1.0",
                peer_protocol=1,
                messaging_socket_path=str(server.transport.socket_path),
                started_at=0,
                updated_at=0,
                kind="external",
                alive=True,
                socket_exists=True,
            )
            peer.send_message(server_live, "first update")
            peer.send_message(server_live, "second update")

            # Wait briefly for listener thread to enqueue both messages
            deadline = time.monotonic() + 2.0
            while server.transport.latest_seq() < 2 and time.monotonic() < deadline:
                time.sleep(0.02)

            by_name, is_error = _call_tool(
                server, "read_inbox", {"from_target": "named-peer", "since_seq": 0}
            )
            assert not is_error
            assert by_name["count"] == 2
            assert [m["content"] for m in by_name["messages"]] == ["first update", "second update"]

            # Substring fallback for non-live target
            by_substr, is_error = _call_tool(
                server, "read_inbox", {"from_target": f"{peer_pid}.sock", "since_seq": 1}
            )
            assert not is_error
            assert by_substr["count"] == 1
            assert by_substr["messages"][0]["content"] == "second update"

            # Clear matching messages by live name
            cleared, is_error = _call_tool(
                server, "read_inbox", {"from_target": "named-peer", "clear": True}
            )
            assert not is_error
            assert cleared["count"] == 2

            after_clear, is_error = _call_tool(server, "read_inbox", {})
            assert not is_error
            assert after_clear["count"] == 0
        finally:
            peer.close()
            server.shutdown()


def test_saved_sessions_and_transcript_tools(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    cfg = _make_config(claude_dir, tmp_path / "socks", register_peer=False)
    server = CcSocksMcpServer(cfg)

    jsonl = claude_dir / "projects" / "my-proj" / "sess-123.jsonl"
    _append_jsonl(
        jsonl,
        [
            {"type": "custom-title", "customTitle": "Auth Refactor", "sessionId": "sess-123"},
            {
                "type": "user",
                "timestamp": "2026-12-07T09:00:00Z",
                "sessionId": "sess-123",
                "cwd": "/repo/app",
                "gitBranch": "feat/auth",
                "message": {"role": "user", "content": "Review the auth middleware"},
            },
            {
                "type": "assistant",
                "timestamp": "2026-12-07T09:00:10Z",
                "sessionId": "sess-123",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "tool_use", "name": "Grep"},
                        {"type": "text", "text": "Found two issues in middleware."},
                    ],
                },
            },
        ],
    )

    try:
        saved, is_error = _call_tool(
            server, "list_saved_sessions", {"query": "Auth", "limit": 5}
        )
        assert not is_error
        assert saved["count"] == 1
        assert saved["sessions"][0]["session_id"] == "sess-123"
        assert saved["sessions"][0]["custom_title"] == "Auth Refactor"

        transcript, is_error = _call_tool(
            server,
            "read_session_transcript",
            {"target": "sess-123", "include_tools": True, "tail": True, "limit": 10},
        )
        assert not is_error
        assert transcript["session_id"] == "sess-123"
        assert transcript["total_turns"] == 2
        assert transcript["turns"][1]["text"] == "Found two issues in middleware."
        assert transcript["turns"][1]["tool_uses"] == ["Grep"]
    finally:
        server.shutdown()


def test_start_session_and_background_job_tools(tmp_path: Path) -> None:
    workdir = tmp_path / "work"
    workdir.mkdir()
    fake_claude = _write_fake_claude(
        tmp_path / "fake_claude",
        """
import json, sys, time
args = sys.argv[1:]
prompt = args[args.index("-p") + 1]
if "sleep" in prompt:
    time.sleep(5)
print(json.dumps({
    "session_id": "headless-1",
    "result": f"echo:{prompt}",
    "is_error": False,
    "num_turns": 1,
    "duration_ms": 12,
}))
""",
    )
    cfg = _make_config(
        tmp_path / ".claude",
        tmp_path / "socks",
        claude_bin=str(fake_claude),
        profiles={"fast": ("--model", "haiku")},
        register_peer=False,
    )
    server = CcSocksMcpServer(cfg)
    try:
        sync_res, is_error = _call_tool(
            server,
            "start_session",
            {
                "prompt": "quick check",
                "cwd": str(workdir),
                "profile": "fast",
                "background": False,
            },
        )
        assert not is_error
        assert sync_res["result"] == "echo:quick check"
        assert sync_res["session_id"] == "headless-1"

        bg_quick, is_error = _call_tool(
            server,
            "start_session",
            {"prompt": "bg fast", "cwd": str(workdir), "background": True},
        )
        assert not is_error
        job_id = bg_quick["job_id"]

        done_job, is_error = _call_tool(
            server, "get_job", {"job_id": job_id, "wait_seconds": 5.0}
        )
        assert not is_error
        assert done_job["status"] == "completed"
        assert done_job["result"] == "echo:bg fast"

        bg_slow, is_error = _call_tool(
            server,
            "start_session",
            {"prompt": "sleep forever", "cwd": str(workdir), "background": True},
        )
        assert not is_error
        slow_id = bg_slow["job_id"]

        listed, is_error = _call_tool(server, "list_jobs", {"status_filter": "running"})
        assert not is_error
        assert any(j["job_id"] == slow_id for j in listed["jobs"])

        cancelled, is_error = _call_tool(server, "cancel_job", {"job_id": slow_id})
        assert not is_error
        assert cancelled["status"] == "cancelled"
    finally:
        server.shutdown()


def test_jsonrpc_and_tool_error_handling(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path / ".claude", tmp_path / "socks", register_peer=False)
    server = CcSocksMcpServer(cfg)
    try:
        # Unknown method -> -32601
        unknown_method = server.handle_request(
            {"jsonrpc": "2.0", "id": 10, "method": "does/not/exist"}
        )
        assert unknown_method is not None
        assert unknown_method["error"]["code"] == -32601

        # Unknown tool -> -32602
        unknown_tool = server.handle_request(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {"name": "no_such_tool", "arguments": {}},
            }
        )
        assert unknown_tool is not None
        assert unknown_tool["error"]["code"] == -32602

        # Tool runtime error -> isError=True
        err_payload, is_error = _call_tool(
            server,
            "send_to_live_session",
            {"target": "nonexistent-peer", "message": "hi"},
            req_id=12,
        )
        assert is_error is True
        assert err_payload["error_type"] == "TargetNotFoundError"

        # Empty priority is rejected (not silently coerced to "next")
        prio_err, is_error = _call_tool(
            server,
            "send_to_live_session",
            {"target": "nonexistent-peer", "message": "hi", "priority": ""},
            req_id=13,
        )
        assert is_error is True
        assert prio_err["error_type"] == "ValueError"

        # Falsy JSON-RPC id (0) is treated as a request, not a notification
        zero_resp = server.handle_request({"jsonrpc": "2.0", "id": 0, "method": "ping"})
        assert zero_resp == {"jsonrpc": "2.0", "id": 0, "result": {}}

        # Invalid JSON on stdio -> -32700 parse error
        stdin = io.StringIO("{not-json\n")
        stdout = io.StringIO()
        server.serve_stdio(stdin, stdout)
        err_line = json.loads(stdout.getvalue().strip())
        assert err_line["error"]["code"] == -32700
    finally:
        server.shutdown()


def test_cli_main_returns_2_on_config_error(monkeypatch: Any, capsys: Any) -> None:
    monkeypatch.setenv("CC_SOCKS_DEFAULT_PERMISSION_MODE", "not-a-valid-mode")
    rc = cli_main([])
    captured = capsys.readouterr()
    assert rc == 2
    assert captured.out == ""
    assert "configuration error" in captured.err


def test_cli_subprocess_stdio_and_sigterm_cleanup(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        env = os.environ.copy()
        env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
        env["CC_SOCKS_CLAUDE_DIR"] = str(claude_dir)
        env["CC_SOCKS_SOCKET_DIR"] = str(socket_dir)
        env["CC_SOCKS_PEER_NAME"] = "cli-test-peer"
        env["CC_SOCKS_REGISTER_PEER"] = "true"

        proc = subprocess.Popen(
            [sys.executable, "-m", "cc_socks_mcp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        try:
            assert proc.stdin is not None and proc.stdout is not None
            proc.stdin.write(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {"protocolVersion": "2025-06-18"},
                    }
                )
                + "\n"
            )
            proc.stdin.flush()

            first_line = proc.stdout.readline()
            resp = json.loads(first_line)
            assert resp["id"] == 1
            assert resp["result"]["protocolVersion"] == "2025-06-18"

            # Verify peer socket + registry exist while server is running
            sock_file = socket_dir / f"{proc.pid}.sock"
            session_file = claude_dir / "sessions" / f"{proc.pid}.json"
            assert sock_file.exists()
            assert session_file.exists()

            # Send SIGTERM and verify clean exit + cleanup
            proc.send_signal(signal.SIGTERM)
            exit_code = proc.wait(timeout=5.0)
            assert exit_code == 0

            assert not sock_file.exists()
            assert not session_file.exists()
            assert list((claude_dir / "sessions").glob(f"{proc.pid}.*.key")) == []
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3.0)
            if proc.stdin:
                proc.stdin.close()
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()


def test_read_inbox_accepts_integer_pid_and_rejects_bool(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="inbox-pid-server")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="pid-peer")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        try:
            list_resp = server.handle_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
            assert list_resp is not None
            read_inbox_tool = next(
                t for t in list_resp["result"]["tools"] if t["name"] == "read_inbox"
            )
            from_target_schema = read_inbox_tool["inputSchema"]["properties"]["from_target"]
            assert from_target_schema["oneOf"] == [{"type": "string"}, {"type": "integer"}]

            server.transport.start()
            peer.start()
            assert server.transport.socket_path is not None

            server_live = LiveSession(
                pid=server.transport.pid,
                session_id=server.transport.session_id,
                name=server_cfg.peer_name,
                cwd=str(tmp_path),
                status="idle",
                version="0.1.0",
                peer_protocol=1,
                messaging_socket_path=str(server.transport.socket_path),
                started_at=0,
                updated_at=0,
                kind="external",
                alive=True,
                socket_exists=True,
            )
            peer.send_message(server_live, "hello from int pid")

            deadline = time.monotonic() + 2.0
            while server.transport.latest_seq() < 1 and time.monotonic() < deadline:
                time.sleep(0.02)

            # Live lookup by integer PID
            by_pid, is_error = _call_tool(server, "read_inbox", {"from_target": peer_pid})
            assert not is_error
            assert by_pid["count"] == 1
            assert by_pid["messages"][0]["content"] == "hello from int pid"

            # Close peer so it is no longer live; integer PID fallback still matches socket path
            peer.close()
            after_close, is_error = _call_tool(
                server, "read_inbox", {"from_target": peer_pid, "clear": True}
            )
            assert not is_error
            assert after_close["count"] == 1
            assert after_close["messages"][0]["content"] == "hello from int pid"

            # Bool is rejected
            bool_err, is_error = _call_tool(server, "read_inbox", {"from_target": True})
            assert is_error is True
            assert bool_err["error_type"] == "ValueError"
        finally:
            peer.close()
            server.shutdown()


def test_read_inbox_substring_clear_is_atomic_single_call(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="atomic-server")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="atomic-peer")

        server = CcSocksMcpServer(server_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        try:
            server.transport.start()
            peer.start()
            assert server.transport.socket_path is not None
            server_live = LiveSession(
                pid=server.transport.pid,
                session_id=server.transport.session_id,
                name=server_cfg.peer_name,
                cwd=str(tmp_path),
                status="idle",
                version="0.1.0",
                peer_protocol=1,
                messaging_socket_path=str(server.transport.socket_path),
                started_at=0,
                updated_at=0,
                kind="external",
                alive=True,
                socket_exists=True,
            )
            peer.send_message(server_live, "msg-1")
            deadline = time.monotonic() + 2.0
            while server.transport.latest_seq() < 1 and time.monotonic() < deadline:
                time.sleep(0.02)

            # Close peer so read_inbox uses _read_inbox_by_substring.
            peer.close()

            orig_read_inbox = server.transport.read_inbox
            call_count = 0

            def _counting_read_inbox(*args: Any, **kwargs: Any):
                nonlocal call_count
                call_count += 1
                result = orig_read_inbox(*args, **kwargs)
                # Simulate a concurrent message arriving right after the atomic read.
                with server.transport._inbox_cond:
                    server.transport._seq += 1
                    from cc_socks_mcp.transport.cc_socks import PeerMessage

                    server.transport._inbox.append(
                        PeerMessage(
                            seq=server.transport._seq,
                            msg_id="concurrent-msg",
                            from_uri=f"uds:{socket_dir / f'{peer_pid}.sock'}",
                            session_id=peer.session_id,
                            content="arrived-concurrently",
                            received_at=time.time(),
                            raw_type="user",
                        )
                    )
                return result

            server.transport.read_inbox = _counting_read_inbox  # type: ignore[method-assign]

            cleared, is_error = _call_tool(
                server,
                "read_inbox",
                {"from_target": f"{peer_pid}.sock", "clear": True},
            )
            assert not is_error
            assert call_count == 1
            assert [m["content"] for m in cleared["messages"]] == ["msg-1"]

            # The concurrent message must still be present in the inbox!
            remaining = orig_read_inbox()
            assert [m.content for m in remaining] == ["arrived-concurrently"]
        finally:
            peer.close()
            server.shutdown()


def test_optional_float_rejects_non_finite_values(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path / ".claude", tmp_path / "socks", register_peer=False)
    server = CcSocksMcpServer(cfg)
    try:
        for bad_val in (float("nan"), float("inf"), float("-inf")):
            err, is_error = _call_tool(
                server,
                "send_to_live_session",
                {
                    "target": "any",
                    "message": "hi",
                    "wait_for_reply": True,
                    "timeout_seconds": bad_val,
                },
            )
            assert is_error is True
            assert err["error_type"] == "ValueError"
            assert "finite" in err["error"]

            job_err, job_is_error = _call_tool(
                server,
                "get_job",
                {"job_id": "any", "wait_seconds": bad_val},
            )
            assert job_is_error is True
            assert job_err["error_type"] == "ValueError"
            assert "finite" in job_err["error"]
    finally:
        server.shutdown()


def test_serve_stdio_handles_broken_pipe_cleanly_and_shuts_down(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        cfg = _make_config(claude_dir, socket_dir, peer_name="broken-pipe-server")
        server = CcSocksMcpServer(cfg)

        class _BrokenPipeStdout(io.StringIO):
            def write(self, s: str) -> int:
                raise BrokenPipeError("client disconnected")

        captured_paths: list[Path] = []
        orig_start = server.transport.start

        def _tracking_start() -> None:
            orig_start()
            for p in (
                server.transport.socket_path,
                server.transport.key_path,
                server.transport.session_file_path,
            ):
                assert p is not None and p.exists()
                captured_paths.append(p)

        server.transport.start = _tracking_start  # type: ignore[method-assign]

        stdin = io.StringIO(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}) + "\n")
        server.serve_stdio(stdin, _BrokenPipeStdout())

        assert len(captured_paths) == 3
        for path in captured_paths:
            assert not path.exists()


def test_cli_subprocess_ignores_reentrant_sigterm_during_shutdown(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    workdir = tmp_path / "work"
    workdir.mkdir()
    ready_file = tmp_path / "bg.ready"
    slow_term_claude = _write_fake_claude(
        tmp_path / "slow_term_claude",
        f"""
import signal, sys, time
from pathlib import Path
def _slow_exit(signum, frame):
    time.sleep(0.25)
    sys.exit(0)
signal.signal(signal.SIGTERM, _slow_exit)
Path({str(ready_file)!r}).write_text("ready", encoding="utf-8")
time.sleep(60)
""",
    )
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        env = os.environ.copy()
        env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
        env["CC_SOCKS_CLAUDE_DIR"] = str(claude_dir)
        env["CC_SOCKS_SOCKET_DIR"] = str(socket_dir)
        env["CC_SOCKS_CLAUDE_BIN"] = str(slow_term_claude)
        env["CC_SOCKS_PEER_NAME"] = "reentrant-sigterm-peer"
        env["CC_SOCKS_REGISTER_PEER"] = "true"

        proc = subprocess.Popen(
            [sys.executable, "-m", "cc_socks_mcp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        bg_pid: int | None = None
        try:
            assert proc.stdin is not None and proc.stdout is not None
            proc.stdin.write(
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "start_session",
                            "arguments": {
                                "prompt": "slow shutdown",
                                "cwd": str(workdir),
                                "background": True,
                            },
                        },
                    }
                )
                + "\n"
            )
            proc.stdin.flush()

            resp = json.loads(proc.stdout.readline())
            payload = json.loads(resp["result"]["content"][0]["text"])
            bg_pid = payload["pid"]

            deadline = time.monotonic() + 2.0
            while not ready_file.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert ready_file.exists()

            sock_file = socket_dir / f"{proc.pid}.sock"
            session_file = claude_dir / "sessions" / f"{proc.pid}.json"
            assert sock_file.exists()
            assert session_file.exists()

            # Deliver two rapid SIGTERMs; second must not abort shutdown mid-grace-period.
            proc.send_signal(signal.SIGTERM)
            time.sleep(0.05)
            proc.send_signal(signal.SIGTERM)

            exit_code = proc.wait(timeout=5.0)
            assert exit_code == 0
            assert not sock_file.exists()
            assert not session_file.exists()
            assert list((claude_dir / "sessions").glob(f"{proc.pid}.*.key")) == []

            # Background child must be dead too.
            dead = False
            check_deadline = time.monotonic() + 2.0
            while time.monotonic() < check_deadline:
                try:
                    os.kill(bg_pid, 0)
                except ProcessLookupError:
                    dead = True
                    break
                time.sleep(0.02)
            assert dead
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3.0)
            if bg_pid is not None:
                try:
                    os.killpg(bg_pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            if proc.stdin:
                proc.stdin.close()
            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()
