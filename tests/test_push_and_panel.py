from __future__ import annotations

import http.client
import io
import json
import os
import socket
import stat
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
from cc_socks_mcp.mcp_server import APP_MIME_TYPE, APP_RESOURCE_URI, CcSocksMcpServer
from cc_socks_mcp.push_server import CcSocksPushServer, runtime_file_path
from cc_socks_mcp.sessions import LiveSession
from cc_socks_mcp.transport import CcSocksTransport, PeerMessage


def _make_config(
    claude_dir: Path,
    socket_dir: Path,
    *,
    peer_name: str = "push-test-peer",
    register_peer: bool = True,
) -> Config:
    return Config(
        claude_dir=claude_dir,
        claude_bin="claude",
        profiles={},
        default_profile=None,
        peer_name=peer_name,
        socket_dir=socket_dir,
        register_peer=register_peer,
        default_permission_mode="acceptEdits",
    )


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


def _live_target_for(transport: CcSocksTransport, name: str, cwd: Path) -> LiveSession:
    assert transport.socket_path is not None
    return LiveSession(
        pid=transport.pid,
        session_id=transport.session_id,
        name=name,
        cwd=str(cwd),
        status="idle",
        version="0.1.0",
        peer_protocol=1,
        messaging_socket_path=str(transport.socket_path),
        started_at=0,
        updated_at=0,
        kind="interactive",
        alive=True,
        socket_exists=True,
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


def test_transport_inbox_listener_and_wait_for_any_inbox_message(tmp_path: Path) -> None:
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        srv_cfg = _make_config(claude_dir, socket_dir, peer_name="listener-srv")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="listener-peer")

        srv = CcSocksTransport(srv_cfg, pid=os.getpid())
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        try:
            srv.start()
            peer.start()
            srv_target = _live_target_for(srv, "listener-srv", tmp_path)

            good_events: list[PeerMessage] = []
            ready_ev = threading.Event()

            def _bad_listener(_msg: PeerMessage) -> None:
                raise RuntimeError("boom in listener")

            def _good_listener(msg: PeerMessage) -> None:
                good_events.append(msg)
                ready_ev.set()

            unsub_bad = srv.add_inbox_listener(_bad_listener)
            unsub_good = srv.add_inbox_listener(_good_listener)

            peer.send_message(srv_target, "first inbound")
            assert ready_ev.wait(timeout=2.0)
            assert len(good_events) == 1
            assert good_events[0].content == "first inbound"

            # Unsubscribe good listener and verify no further deliveries to it
            unsub_good()
            unsub_good()  # idempotent
            unsub_bad()

            # wait_for_any_inbox_message with since_seq=0 returns existing message
            existing = srv.wait_for_any_inbox_message(since_seq=0, timeout_seconds=1.0)
            assert existing is not None
            assert existing.seq == 1

            # wait_for_any_inbox_message with since_seq=-1 waits for NEXT new message
            wait_result: list[PeerMessage | None] = []

            def _waiter() -> None:
                wait_result.append(
                    srv.wait_for_any_inbox_message(
                        since_seq=-1,
                        from_target=str(peer_pid),
                        timeout_seconds=3.0,
                    )
                )

            wt = threading.Thread(target=_waiter, daemon=True)
            wt.start()
            time.sleep(0.05)
            peer.send_message(srv_target, "second inbound")
            wt.join(timeout=2.0)
            assert len(wait_result) == 1
            assert wait_result[0] is not None
            assert wait_result[0].seq == 2
            assert wait_result[0].content == "second inbound"
            assert len(good_events) == 1  # unsubscribed before second inbound

            # Non-matching from_target times out
            missed = srv.wait_for_any_inbox_message(
                since_seq=0,
                from_target="nonexistent-session",
                timeout_seconds=0.1,
            )
            assert missed is None

            # close() wakes up waiting thread
            closed_result: list[PeerMessage | None] = []

            def _close_waiter() -> None:
                closed_result.append(
                    srv.wait_for_any_inbox_message(since_seq=-1, timeout_seconds=10.0)
                )

            cwt = threading.Thread(target=_close_waiter, daemon=True)
            cwt.start()
            time.sleep(0.05)
            srv.close()
            cwt.join(timeout=2.0)
            assert closed_result == [None]
        finally:
            peer.close()
            srv.close()


def test_push_server_security_sse_wait_and_runtime_file(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    rt_root = tmp_path / "xdg_rt"
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(rt_root))

    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        srv_cfg = _make_config(claude_dir, socket_dir, peer_name="push-srv")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="push-peer")

        srv = CcSocksTransport(srv_cfg, pid=os.getpid())
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        push = CcSocksPushServer(srv, peer_name="push-srv")

        try:
            srv.start()
            peer.start()
            push.start()
            srv_target = _live_target_for(srv, "push-srv", tmp_path)

            assert push.port > 0
            assert len(push.token) == 64

            # Verify runtime pointer file permissions and contents
            rt_file = runtime_file_path("push-srv")
            assert rt_file.exists()
            assert stat.S_IMODE(rt_file.parent.stat().st_mode) == 0o700
            assert stat.S_IMODE(rt_file.stat().st_mode) == 0o600
            rt_data = json.loads(rt_file.read_text(encoding="utf-8"))
            assert rt_data == {
                "pid": os.getpid(),
                "port": push.port,
                "token": push.token,
                "peer_name": "push-srv",
            }

            # 1. Host check -> 403
            with socket.create_connection(("127.0.0.1", push.port), timeout=2.0) as s:
                s.sendall(
                    f"GET /wait?token={push.token} HTTP/1.1\r\n"
                    "Host: evil.example.com:9999\r\n"
                    "Connection: close\r\n\r\n".encode("ascii")
                )
                raw = s.recv(4096)
            assert b"403 Forbidden" in raw

            # 2. Missing / wrong token -> 401
            conn = http.client.HTTPConnection("127.0.0.1", push.port, timeout=2.0)
            conn.request("GET", "/wait?token=wrongtoken", headers={"Origin": "null"})
            resp = conn.getresponse()
            resp.read()
            assert resp.status == 401
            conn.close()

            # 3. SSE /events stream with Origin: null
            sse_conn = http.client.HTTPConnection("127.0.0.1", push.port, timeout=5.0)
            sse_conn.request(
                "GET",
                f"/events?token={push.token}",
                headers={"Origin": "null"},
            )
            sse_resp = sse_conn.getresponse()
            assert sse_resp.status == 200
            assert sse_resp.getheader("Content-Type") == "text/event-stream"
            assert sse_resp.getheader("Cache-Control") == "no-cache"
            assert sse_resp.getheader("Access-Control-Allow-Origin") == "*"

            # Read initial `event: ready`
            ready_lines: list[str] = []
            while True:
                line = sse_resp.fp.readline().decode("utf-8")
                ready_lines.append(line)
                if line == "\n":
                    break
            ready_block = "".join(ready_lines)
            assert "event: ready\n" in ready_block
            ready_data = json.loads(ready_block.split("data: ", 1)[1].strip())
            assert ready_data == {"seq": 0, "peer_name": "push-srv"}

            # 4. Concurrent /wait long-poll + inbound peer message triggers BOTH SSE and /wait
            wait_results: list[tuple[int, str | None, dict[str, Any]]] = []

            def _call_wait() -> None:
                wconn = http.client.HTTPConnection("127.0.0.1", push.port, timeout=5.0)
                wconn.request(
                    "GET",
                    f"/wait?token={push.token}&since_seq=-1&from={peer_pid}&timeout=3.0",
                    headers={"Origin": "null"},
                )
                wresp = wconn.getresponse()
                body = json.loads(wresp.read().decode("utf-8"))
                wait_results.append(
                    (wresp.status, wresp.getheader("Access-Control-Allow-Origin"), body)
                )
                wconn.close()

            wt = threading.Thread(target=_call_wait, daemon=True)
            wt.start()
            time.sleep(0.05)

            peer.send_message(srv_target, "real-time push payload")

            # Read pushed SSE event
            msg_lines: list[str] = []
            while True:
                line = sse_resp.fp.readline().decode("utf-8")
                msg_lines.append(line)
                if line == "\n":
                    break
            sse_conn.close()
            msg_block = "".join(msg_lines)
            assert "event: inbox_message\n" in msg_block
            pushed_msg = json.loads(msg_block.split("data: ", 1)[1].strip())
            assert pushed_msg["seq"] == 1
            assert pushed_msg["content"] == "real-time push payload"

            wt.join(timeout=3.0)
            assert len(wait_results) == 1
            w_status, w_cors, w_body = wait_results[0]
            assert w_status == 200
            assert w_cors == "*"
            assert w_body["ok"] is True
            assert w_body["timed_out"] is False
            assert w_body["message"]["content"] == "real-time push payload"
            assert w_body["latest_seq"] == 1

            # 5. /wait timeout
            tconn = http.client.HTTPConnection("127.0.0.1", push.port, timeout=3.0)
            tconn.request("GET", f"/wait?token={push.token}&since_seq=-1&timeout=0.15")
            tresp = tconn.getresponse()
            tbody = json.loads(tresp.read().decode("utf-8"))
            tconn.close()
            assert tresp.status == 200
            assert tbody["ok"] is True
            assert tbody["timed_out"] is True
            assert tbody["message"] is None

            # 6. close() removes own runtime file
            push.close()
            assert not rt_file.exists()

            # 7. close() does NOT remove a runtime file owned by a different PID
            push2 = CcSocksPushServer(srv, peer_name="push-srv")
            push2.start()
            other_runtime = {
                "pid": 9999999,
                "port": 12345,
                "token": "other",
                "peer_name": "push-srv",
            }
            rt_file.write_text(
                json.dumps(other_runtime),
                encoding="utf-8",
            )
            push2.close()
            assert rt_file.exists()
        finally:
            push.close()
            peer.close()
            srv.close()


def test_cli_wait_inbox_arrival_timeout_and_missing_server(
    tmp_path: Path,
    monkeypatch: Any,
    capsys: Any,
) -> None:
    rt_root = tmp_path / "xdg_rt"
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(rt_root))
    claude_dir = tmp_path / ".claude"
    monkeypatch.setenv("CC_SOCKS_CLAUDE_DIR", str(claude_dir))
    monkeypatch.setenv("CC_SOCKS_PEER_NAME", "cli-wait-srv")

    # Missing server -> exit 1
    rc_missing = cli_main(["wait-inbox", "--timeout", "0.2"])
    captured_missing = capsys.readouterr()
    assert rc_missing == 1
    assert "No running cc-socks-mcp server" in captured_missing.err

    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        monkeypatch.setenv("CC_SOCKS_SOCKET_DIR", str(socket_dir))
        srv_cfg = _make_config(claude_dir, socket_dir, peer_name="cli-wait-srv")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="cli-wait-peer")

        srv = CcSocksTransport(srv_cfg, pid=os.getpid())
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        push = CcSocksPushServer(srv, peer_name="cli-wait-srv")

        try:
            srv.start()
            peer.start()
            push.start()
            srv_target = _live_target_for(srv, "cli-wait-srv", tmp_path)

            # Timeout -> exit 124 and never leak token
            rc_timeout = cli_main(["wait-inbox", "--timeout", "0.15"])
            cap_to = capsys.readouterr()
            assert rc_timeout == 124
            assert "Timed out" in cap_to.err
            assert push.token not in cap_to.out
            assert push.token not in cap_to.err

            # Message arrival (human-readable) -> exit 0 and never leak token
            def _delayed_send() -> None:
                time.sleep(0.08)
                peer.send_message(srv_target, "hello from cli wait test")

            t = threading.Thread(target=_delayed_send, daemon=True)
            t.start()
            rc_ok = cli_main(["wait-inbox", "--from", str(peer_pid), "--timeout", "3.0"])
            t.join(timeout=2.0)
            cap_ok = capsys.readouterr()
            assert rc_ok == 0
            assert "seq #1" in cap_ok.out
            assert "hello from cli wait test" in cap_ok.out
            assert push.token not in cap_ok.out
            assert push.token not in cap_ok.err

            # --include-existing --json via subprocess returns buffered message immediately
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
            env["XDG_RUNTIME_DIR"] = str(rt_root)
            env["CC_SOCKS_CLAUDE_DIR"] = str(claude_dir)
            env["CC_SOCKS_SOCKET_DIR"] = str(socket_dir)
            env["CC_SOCKS_PEER_NAME"] = "cli-wait-srv"

            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "cc_socks_mcp",
                    "wait-inbox",
                    "--include-existing",
                    "--json",
                    "--timeout",
                    "1.0",
                ],
                capture_output=True,
                text=True,
                env=env,
                timeout=5.0,
            )
            assert proc.returncode == 0
            parsed = json.loads(proc.stdout)
            assert parsed["seq"] == 1
            assert parsed["content"] == "hello from cli wait test"
            assert push.token not in proc.stdout
            assert push.token not in proc.stderr

            # Auto-discover single live server when CC_SOCKS_PEER_NAME differs
            monkeypatch.delenv("CC_SOCKS_PEER_NAME", raising=False)
            rc_auto = cli_main(
                ["wait-inbox", "--include-existing", "--json", "--timeout", "1.0"]
            )
            cap_auto = capsys.readouterr()
            assert rc_auto == 0
            assert json.loads(cap_auto.out)["content"] == "hello from cli wait test"

            # Ambiguous when two live pointers exist and --peer-name is omitted
            second_ptr = rt_root / "cc-socks-mcp" / "peer-other-live.json"
            second_ptr.write_text(
                json.dumps(
                    {
                        "pid": os.getpid(),
                        "port": push.port,
                        "token": push.token,
                        "peer_name": "other-live",
                    }
                ),
                encoding="utf-8",
            )
            rc_ambig = cli_main(["wait-inbox", "--timeout", "0.2"])
            cap_ambig = capsys.readouterr()
            assert rc_ambig == 1
            assert "Multiple running cc-socks-mcp servers found" in cap_ambig.err
            second_ptr.unlink(missing_ok=True)
        finally:
            push.close()
            peer.close()
            srv.close()


def test_mcp_resources_app_html_and_panel_tools(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    rt_root = tmp_path / "xdg_rt"
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(rt_root))

    # Check static app.html security invariants directly
    app_html_path = (
        Path(__file__).resolve().parents[1] / "src" / "cc_socks_mcp" / "assets" / "app.html"
    )
    static_html = app_html_path.read_text(encoding="utf-8")
    assert "http://" not in static_html
    assert "https://" not in static_html
    assert "innerHTML" not in static_html
    assert "<!--__CC_SOCKS_BOOTSTRAP__-->" in static_html

    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root, _live_dummy_process() as peer_pid:
        socket_dir = Path(sock_root) / "s"
        tricky_peer_name = '</script><script>alert("xss")&"\'\u2028\u2029'
        srv_cfg = _make_config(claude_dir, socket_dir, peer_name=tricky_peer_name)
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="panel-peer")

        server = CcSocksMcpServer(srv_cfg)
        peer = CcSocksTransport(peer_cfg, pid=peer_pid)
        try:
            # 1. initialize advertises resources capability alongside tools
            init_resp = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-06-18"},
                }
            )
            assert init_resp is not None
            caps = init_resp["result"]["capabilities"]
            assert "tools" in caps
            assert caps["resources"] == {}

            # 2. resources/list binds push server and exposes CSP connectDomains
            res_list = server.handle_request(
                {"jsonrpc": "2.0", "id": 2, "method": "resources/list"}
            )
            assert res_list is not None
            resources = res_list["result"]["resources"]
            assert len(resources) == 1
            res_entry = resources[0]
            assert res_entry["uri"] == APP_RESOURCE_URI
            assert res_entry["mimeType"] == APP_MIME_TYPE
            expected_origin = f"http://127.0.0.1:{server.push_server.port}"
            assert res_entry["_meta"]["ui"]["csp"]["connectDomains"] == [expected_origin]

            # 3. resources/read returns identical CSP connectDomains and safely escaped bootstrap
            res_read = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "resources/read",
                    "params": {"uri": APP_RESOURCE_URI},
                }
            )
            assert res_read is not None
            contents = res_read["result"]["contents"]
            assert len(contents) == 1
            item = contents[0]
            assert item["uri"] == APP_RESOURCE_URI
            assert item["mimeType"] == APP_MIME_TYPE
            assert item["_meta"]["ui"]["csp"]["connectDomains"] == [expected_origin]
            html_text = item["text"]
            assert "window.__CC_SOCKS_PUSH__ = " in html_text
            assert "</script><script>alert" not in html_text
            assert "\\u003c/script\\u003e\\u003cscript\\u003e" in html_text
            assert "\\u0026" in html_text
            assert "\\u2028" in html_text
            assert "\\u2029" in html_text
            assert server.push_server.events_url in html_text

            # Unknown resource URI -> JSON-RPC error
            bad_read = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "resources/read",
                    "params": {"uri": "ui://cc-socks/missing.html"},
                }
            )
            assert bad_read is not None and "error" in bad_read

            # 4. Check tool metadata for open_cc_socks_panel and app_* tools
            tools_resp = server.handle_request({"jsonrpc": "2.0", "id": 5, "method": "tools/list"})
            assert tools_resp is not None
            by_name = {t["name"]: t for t in tools_resp["result"]["tools"]}

            panel_tool = by_name["open_cc_socks_panel"]
            assert panel_tool["_meta"]["ui"]["resourceUri"] == APP_RESOURCE_URI
            entrypoints = panel_tool["_meta"]["com.google.antigravity/ui"]["entrypoints"]
            assert {"type": "aux_pane", "title": "Claude Sessions"} in entrypoints
            assert {"type": "global", "title": "Claude Sessions"} in entrypoints

            for app_tool_name in ("app_get_state", "app_send_message", "app_clear_inbox"):
                assert by_name[app_tool_name]["_meta"] == {"ui": {"visibility": ["app"]}}

            # 5. Start transport + peer and exercise panel tools
            server.transport.start()
            peer.start()
            srv_target = _live_target_for(server.transport, tricky_peer_name, tmp_path)
            peer.send_message(srv_target, "panel inbox hello")

            deadline = time.monotonic() + 2.0
            while server.transport.latest_seq() < 1 and time.monotonic() < deadline:
                time.sleep(0.02)

            panel_res, is_err = _call_tool(server, "open_cc_socks_panel", {})
            assert not is_err
            assert panel_res == {
                "ok": True,
                "peer_name": tricky_peer_name,
                "live_sessions_count": 1,
                "inbox_count": 1,
                "auto_wake": True,
                "target_mode": "current",
            }
            assert server.push_server.token not in json.dumps(panel_res)
            assert "eventsUrl" not in json.dumps(panel_res)

            panel_opts, is_err = _call_tool(
                server,
                "open_cc_socks_panel",
                {"auto_wake": False, "target_mode": "new"},
            )
            assert not is_err
            assert panel_opts["auto_wake"] is False
            assert panel_opts["target_mode"] == "new"

            state_res, is_err = _call_tool(server, "app_get_state", {})
            assert not is_err
            assert state_res["ok"] is True
            assert state_res["latest_seq"] == 1
            assert len(state_res["live_sessions"]) == 1
            assert state_res["live_sessions"][0]["pid"] == peer_pid
            assert len(state_res["inbox"]) == 1
            assert state_res["inbox"][0]["content"] == "panel inbox hello"
            assert server.push_server.token not in json.dumps(state_res)

            send_res, is_err = _call_tool(
                server,
                "app_send_message",
                {"target": peer_pid, "message": "reply from panel"},
            )
            assert not is_err
            assert send_res["ok"] is True
            assert send_res["delivered"] is True
            peer_msgs = peer.read_inbox()
            assert len(peer_msgs) == 1
            assert peer_msgs[0].content == "reply from panel"

            clear_res, is_err = _call_tool(server, "app_clear_inbox", {})
            assert not is_err
            assert clear_res == {"ok": True, "cleared_count": 1, "latest_seq": 1}

            state_after, is_err = _call_tool(server, "app_get_state", {})
            assert not is_err
            assert state_after["inbox"] == []
        finally:
            peer.close()
            server.shutdown()


def test_serve_stdio_binds_push_server_before_resources_list(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    rt_root = tmp_path / "xdg_rt"
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(rt_root))
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        cfg = _make_config(claude_dir, socket_dir, peer_name="stdio-order-srv")
        server = CcSocksMcpServer(cfg)

        requests = [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-06-18"},
            },
            {"jsonrpc": "2.0", "id": 2, "method": "resources/list"},
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "resources/read",
                "params": {"uri": APP_RESOURCE_URI},
            },
        ]
        stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
        stdout = io.StringIO()
        server.serve_stdio(stdin, stdout)

        lines = [json.loads(line) for line in stdout.getvalue().splitlines() if line.strip()]
        assert len(lines) == 3
        list_domains = lines[1]["result"]["resources"][0]["_meta"]["ui"]["csp"]["connectDomains"]
        read_domains = lines[2]["result"]["contents"][0]["_meta"]["ui"]["csp"]["connectDomains"]
        assert list_domains == read_domains
        assert len(list_domains) == 1 and list_domains[0].startswith("http://127.0.0.1:")
        # Push server runtime pointer was cleaned up on serve_stdio exit
        assert not runtime_file_path("stdio-order-srv").exists()
