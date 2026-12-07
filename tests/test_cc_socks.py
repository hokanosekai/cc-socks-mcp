import errno
import json
import os
import socket
import stat
import tempfile
import threading
import time
from pathlib import Path

import pytest

from cc_socks_mcp.config import Config
from cc_socks_mcp.sessions import LiveSession
from cc_socks_mcp.transport import (
    SUPPORTED_PEER_PROTOCOL,
    CcSocksTransport,
    PeerMessage,
    PeerTransportError,
    UnsupportedProtocolError,
    key_file_path,
)


def _make_config(
    claude_dir: Path,
    socket_dir: Path,
    *,
    peer_name: str = "cc-socks-mcp",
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


def _make_live_session(
    *,
    pid: int,
    session_id: str,
    name: str | None = "peer",
    socket_path: str | None = None,
    peer_protocol: int | None = SUPPORTED_PEER_PROTOCOL,
) -> LiveSession:
    return LiveSession(
        pid=pid,
        session_id=session_id,
        name=name,
        cwd="/tmp",
        status="idle",
        version="2.1.331",
        peer_protocol=peer_protocol,
        messaging_socket_path=socket_path,
        started_at=1700000000000,
        updated_at=1700000001000,
        kind="interactive",
        alive=True,
        socket_exists=True,
    )


def test_key_file_path_matches_sha256_lowercase(tmp_path):
    p = key_file_path(tmp_path, 1612080, "/run/user/1000/cc-socks/1612080.sock")
    assert (
        p.name
        == "1612080.d475e6684a0e31950764f636a0688646a7cb5cb1cd3cc2cd0ce4d999ee78b3fd.key"
    )
    p_upper = key_file_path(tmp_path, 1612080, "/RUN/USER/1000/CC-SOCKS/1612080.SOCK")
    assert p_upper == p


def test_send_message_roundtrip_and_peer_reply(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "socks"
        server_cfg = _make_config(claude_dir, socket_dir, peer_name="mcp-server")
        peer_cfg = _make_config(claude_dir, socket_dir, peer_name="claude-peer")

        server = CcSocksTransport(server_cfg, pid=900001)
        peer = CcSocksTransport(peer_cfg, pid=900002)
        try:
            server.start()
            peer.start()

            assert stat.S_IMODE(socket_dir.stat().st_mode) == 0o700

            for transport in (server, peer):
                assert transport.socket_path is not None
                assert transport.key_path is not None
                assert transport.session_file_path is not None
                assert stat.S_IMODE(transport.socket_path.stat().st_mode) == 0o600
                assert stat.S_IMODE(transport.key_path.stat().st_mode) == 0o600
                assert stat.S_IMODE(transport.session_file_path.stat().st_mode) == 0o600

                key_data = json.loads(transport.key_path.read_text(encoding="utf-8"))
                assert len(key_data["peerToken"]) == 32
                assert isinstance(key_data["procStart"], str) and key_data["procStart"]
                assert isinstance(key_data["pidDomain"], str) and key_data["pidDomain"]

                reg_data = json.loads(
                    transport.session_file_path.read_text(encoding="utf-8")
                )
                assert reg_data["pid"] == transport.pid
                assert reg_data["sessionId"] == transport.session_id
                assert reg_data["peerProtocol"] == 1
                assert reg_data["peerFeatures"] == [
                    "notify_idle",
                    "reply_across_default_dirs",
                ]
                assert reg_data["kind"] == "interactive"
                assert reg_data["entrypoint"] == "mcp"
                assert reg_data["messagingSocketPath"] == str(transport.socket_path)
                assert reg_data["status"] == "idle"

            peer_target = _make_live_session(
                pid=peer.pid,
                session_id=peer.session_id,
                name="claude-peer",
                socket_path=str(peer.socket_path),
            )
            server_target = _make_live_session(
                pid=server.pid,
                session_id=server.session_id,
                name="mcp-server",
                socket_path=str(server.socket_path),
            )

            verbatim = "Hello peer!\nLine 2 with unicode: café 日本語 🚀"
            res = server.send_message(peer_target, verbatim, priority="now")
            assert res["delivered"] is True
            assert isinstance(res["msg_id"], str) and res["msg_id"]
            assert res["target_session_id"] == peer.session_id
            assert res["target_pid"] == peer.pid
            assert res["target_name"] == "claude-peer"

            received = peer.read_inbox()
            assert len(received) == 1
            msg = received[0]
            assert isinstance(msg, PeerMessage)
            assert msg.seq == 1
            assert msg.msg_id == res["msg_id"]
            assert msg.from_uri == f"uds:{server.socket_path}"
            assert msg.session_id == peer.session_id
            assert msg.content == verbatim
            assert msg.raw_type == "user"
            assert peer.latest_seq() == 1

            since = server.latest_seq()
            assert since == 0

            def _send_delayed_reply() -> None:
                time.sleep(0.05)
                peer.send_message(server_target, "Pong from peer!", priority="next")

            reply_thread = threading.Thread(target=_send_delayed_reply, daemon=True)
            reply_thread.start()

            reply = server.wait_for_inbox_reply(
                from_session_id=peer.session_id,
                from_socket_path=str(peer.socket_path),
                since_seq=since,
                timeout_seconds=2.0,
            )
            reply_thread.join(timeout=2.0)

            assert reply is not None
            assert reply.content == "Pong from peer!"
            assert reply.from_uri == f"uds:{peer.socket_path}"
            assert reply.seq == 1
            assert server.latest_seq() == 1
        finally:
            peer.close()
            server.close()


def test_unsupported_protocol_raises_explicitly(tmp_path):
    cfg = _make_config(tmp_path / ".claude", tmp_path / "socks", register_peer=False)
    transport = CcSocksTransport(cfg, pid=900010)
    v2_target = _make_live_session(
        pid=900011,
        session_id="sess-v2",
        socket_path="/tmp/nonexistent.sock",
        peer_protocol=2,
    )
    with pytest.raises(UnsupportedProtocolError):
        transport.send_message(v2_target, "hello")

    none_target = _make_live_session(
        pid=900012,
        session_id="sess-none",
        socket_path="/tmp/nonexistent.sock",
        peer_protocol=None,
    )
    with pytest.raises(UnsupportedProtocolError):
        transport.send_message(none_target, "hello")


def test_errors_never_leak_peer_token(tmp_path):
    secret = "deadbeef12345678deadbeef12345678"
    claude_dir = tmp_path / ".claude"
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True)

    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        dead_sock = str(Path(sock_root) / "900020.sock")
        kp = key_file_path(sessions_dir, 900020, dead_sock)
        kp.write_text(
            json.dumps({"peerToken": secret, "procStart": "1", "pidDomain": "test"}),
            encoding="utf-8",
        )

        cfg = _make_config(claude_dir, Path(sock_root), register_peer=False)
        transport = CcSocksTransport(cfg, pid=900021)
        target = _make_live_session(
            pid=900020,
            session_id="sess-dead",
            socket_path=dead_sock,
        )

        with pytest.raises(PeerTransportError) as exc_info:
            transport.send_message(target, "hello", connect_timeout=0.5)

        assert "deadbeef12345678" not in str(exc_info.value)
        assert secret not in str(exc_info.value)

        # Also ensure a corrupt .key file containing the secret does not leak it via JSONDecodeError
        corrupt_sock = str(Path(sock_root) / "900022.sock")
        kp_corrupt = key_file_path(sessions_dir, 900022, corrupt_sock)
        kp_corrupt.write_text(f'{{"peerToken": "{secret}"', encoding="utf-8")
        corrupt_target = _make_live_session(
            pid=900022,
            session_id="sess-corrupt",
            socket_path=corrupt_sock,
        )
        with pytest.raises(PeerTransportError) as exc_corrupt:
            transport.send_message(corrupt_target, "hello", connect_timeout=0.5)
        assert "deadbeef12345678" not in str(exc_corrupt.value)

        # Also ensure invalid UTF-8 bytes in a .key file raise PeerTransportError without leaking
        bad_utf8_sock = str(Path(sock_root) / "900023.sock")
        kp_bad_utf8 = key_file_path(sessions_dir, 900023, bad_utf8_sock)
        kp_bad_utf8.write_bytes(
            b'{"peerToken": "' + secret.encode("utf-8") + b'\xff\xfe"}'
        )
        bad_utf8_target = _make_live_session(
            pid=900023,
            session_id="sess-bad-utf8",
            socket_path=bad_utf8_sock,
        )
        with pytest.raises(PeerTransportError) as exc_utf8:
            transport.send_message(bad_utf8_target, "hello", connect_timeout=0.5)
        assert "deadbeef12345678" not in str(exc_utf8.value)
        assert secret not in str(exc_utf8.value)
        assert exc_utf8.value.__cause__ is None
        assert exc_utf8.value.__suppress_context__ is True


def test_stalled_socket_times_out_cleanly(tmp_path):
    claude_dir = tmp_path / ".claude"
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True)

    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        stalled_sock_path = str(Path(sock_root) / "900030.sock")
        kp = key_file_path(sessions_dir, 900030, stalled_sock_path)
        kp.write_text(
            json.dumps(
                {
                    "peerToken": "0123456789abcdef0123456789abcdef",
                    "procStart": "1",
                    "pidDomain": "test",
                }
            ),
            encoding="utf-8",
        )

        release_event = threading.Event()
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(stalled_sock_path)
        srv.listen(4)

        def _stall_server() -> None:
            try:
                conn, _ = srv.accept()
                try:
                    release_event.wait(timeout=3.0)
                finally:
                    conn.close()
            except OSError:
                pass

        t = threading.Thread(target=_stall_server, daemon=True)
        t.start()

        cfg = _make_config(claude_dir, Path(sock_root), register_peer=False)
        transport = CcSocksTransport(cfg, pid=900031)
        target = _make_live_session(
            pid=900030,
            session_id="sess-stalled",
            socket_path=stalled_sock_path,
        )

        start_time = time.monotonic()
        try:
            with pytest.raises(PeerTransportError):
                transport.send_message(target, "hello", connect_timeout=0.2)
            elapsed = time.monotonic() - start_time
            assert elapsed < 1.0
        finally:
            release_event.set()
            srv.close()
            t.join(timeout=2.0)


def test_close_removes_peer_files(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        cfg = _make_config(claude_dir, Path(sock_root), peer_name="cleanup-peer")
        transport = CcSocksTransport(cfg, pid=900040)
        transport.start()

        sock_path = transport.socket_path
        key_path = transport.key_path
        session_path = transport.session_file_path
        assert sock_path is not None and sock_path.exists()
        assert key_path is not None and key_path.exists()
        assert session_path is not None and session_path.exists()

        transport.close()
        assert not sock_path.exists()
        assert not key_path.exists()
        assert not session_path.exists()

        # Idempotent second close must not raise
        transport.close()


def test_invalid_auth_rejected_and_does_not_enter_inbox(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        cfg = _make_config(claude_dir, Path(sock_root), peer_name="auth-peer")
        transport = CcSocksTransport(cfg, pid=900050)
        try:
            transport.start()
            assert transport.socket_path is not None

            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as cli:
                cli.settimeout(2.0)
                cli.connect(str(transport.socket_path))
                cli.sendall(
                    (
                        json.dumps({"type": "auth", "token": "wrong-token"})
                        + "\n"
                        + json.dumps(
                            {
                                "msgV": 1,
                                "type": "user",
                                "msg_id": "m-bad",
                                "session_id": transport.session_id,
                                "message": {"role": "user", "content": "sneaky"},
                            }
                        )
                        + "\n"
                    ).encode("utf-8")
                )
                cli.shutdown(socket.SHUT_WR)
                raw = cli.recv(4096).decode("utf-8")

            resp = json.loads(raw.strip().splitlines()[0])
            assert resp.get("ok") is False or resp.get("type") == "error"
            assert transport.read_inbox() == []
            assert transport.latest_seq() == 0
        finally:
            transport.close()


def test_register_peer_false_creates_no_files_and_omits_from(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        peer_cfg = _make_config(claude_dir, Path(sock_root), peer_name="listener")
        sender_cfg = _make_config(
            claude_dir, Path(sock_root), peer_name="sender", register_peer=False
        )

        peer = CcSocksTransport(peer_cfg, pid=900060)
        sender = CcSocksTransport(sender_cfg, pid=900061)
        try:
            peer.start()
            sender.start()

            assert sender.socket_path is None
            assert sender.key_path is None
            assert sender.session_file_path is None
            assert not (claude_dir / "sessions" / "900061.json").exists()

            peer_target = _make_live_session(
                pid=peer.pid,
                session_id=peer.session_id,
                name="listener",
                socket_path=str(peer.socket_path),
            )
            sender.send_message(peer_target, "one-way message", priority="later")

            inbox = peer.read_inbox()
            assert len(inbox) == 1
            assert inbox[0].content == "one-way message"
            assert inbox[0].from_uri == ""
        finally:
            sender.close()
            peer.close()


def test_invalid_priority_raises_value_error(tmp_path):
    cfg = _make_config(tmp_path / ".claude", tmp_path / "socks", register_peer=False)
    transport = CcSocksTransport(cfg, pid=900070)
    target = _make_live_session(
        pid=900071,
        session_id="sess-prio",
        socket_path="/tmp/does-not-matter.sock",
    )
    with pytest.raises(ValueError):
        transport.send_message(target, "hello", priority="urgent")


def test_read_inbox_filtering_since_seq_and_clear(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        receiver = CcSocksTransport(
            _make_config(claude_dir, Path(sock_root), peer_name="recv"), pid=900080
        )
        sender_a = CcSocksTransport(
            _make_config(claude_dir, Path(sock_root), peer_name="a"), pid=900081
        )
        sender_b = CcSocksTransport(
            _make_config(claude_dir, Path(sock_root), peer_name="b"), pid=900082
        )
        try:
            receiver.start()
            sender_a.start()
            sender_b.start()

            recv_target = _make_live_session(
                pid=receiver.pid,
                session_id=receiver.session_id,
                socket_path=str(receiver.socket_path),
            )
            sender_a.send_message(recv_target, "from A 1")
            sender_b.send_message(recv_target, "from B 1")
            sender_a.send_message(recv_target, "from A 2")

            all_msgs = receiver.read_inbox()
            assert [m.content for m in all_msgs] == ["from A 1", "from B 1", "from A 2"]

            after_first = receiver.read_inbox(since_seq=1)
            assert [m.content for m in after_first] == ["from B 1", "from A 2"]

            only_a = receiver.read_inbox(from_target=str(sender_a.socket_path), clear=True)
            assert [m.content for m in only_a] == ["from A 1", "from A 2"]

            remaining = receiver.read_inbox()
            assert [m.content for m in remaining] == ["from B 1"]

            cleared = receiver.read_inbox(clear=True)
            assert len(cleared) == 1
            assert receiver.read_inbox() == []
        finally:
            sender_b.close()
            sender_a.close()
            receiver.close()


def test_af_unix_unavailable_raises_peer_transport_error(tmp_path, monkeypatch):
    monkeypatch.delattr(socket, "AF_UNIX", raising=False)
    cfg = _make_config(tmp_path / ".claude", tmp_path / "socks", register_peer=True)
    transport = CcSocksTransport(cfg, pid=900090)

    with pytest.raises(PeerTransportError):
        transport.start()

    target = _make_live_session(
        pid=900091,
        session_id="sess-win",
        socket_path="/tmp/fake.sock",
    )
    with pytest.raises(PeerTransportError):
        transport.send_message(target, "hello")


def test_peer_eof_without_ack_succeeds_and_error_response_raises_without_leaking_token(tmp_path):
    secret = "cafebabe87654321cafebabe87654321"
    claude_dir = tmp_path / ".claude"
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True)

    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        eof_sock = str(Path(sock_root) / "900100.sock")
        err_sock = str(Path(sock_root) / "900101.sock")
        for pid, sp in ((900100, eof_sock), (900101, err_sock)):
            key_file_path(sessions_dir, pid, sp).write_text(
                json.dumps({"peerToken": secret, "procStart": "1", "pidDomain": "test"}),
                encoding="utf-8",
            )

        srv_eof = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv_eof.bind(eof_sock)
        srv_eof.listen(2)

        srv_err = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv_err.bind(err_sock)
        srv_err.listen(2)

        def _accept_and_eof() -> None:
            conn, _ = srv_eof.accept()
            try:
                conn.recv(4096)
            finally:
                conn.close()

        def _accept_and_reject() -> None:
            conn, _ = srv_err.accept()
            try:
                conn.recv(4096)
                conn.sendall(
                    (json.dumps({"ok": False, "error": f"bad token {secret}"}) + "\n").encode(
                        "utf-8"
                    )
                )
            finally:
                conn.close()

        t1 = threading.Thread(target=_accept_and_eof, daemon=True)
        t2 = threading.Thread(target=_accept_and_reject, daemon=True)
        t1.start()
        t2.start()

        cfg = _make_config(claude_dir, Path(sock_root), register_peer=False)
        transport = CcSocksTransport(cfg, pid=900102)
        try:
            res = transport.send_message(
                _make_live_session(pid=900100, session_id="s-eof", socket_path=eof_sock),
                "hello eof peer",
            )
            assert res["delivered"] is True

            with pytest.raises(PeerTransportError) as exc_info:
                transport.send_message(
                    _make_live_session(pid=900101, session_id="s-err", socket_path=err_sock),
                    "hello rejecting peer",
                )
            assert secret not in str(exc_info.value)
            assert "[redacted]" in str(exc_info.value)
        finally:
            srv_eof.close()
            srv_err.close()
            t1.join(timeout=2.0)
            t2.join(timeout=2.0)


def test_wait_for_inbox_reply_returns_none_on_timeout(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        cfg = _make_config(claude_dir, Path(sock_root), peer_name="timeout-peer")
        with CcSocksTransport(cfg, pid=900110) as transport:
            reply = transport.wait_for_inbox_reply(
                from_session_id="never-arrives",
                from_socket_path=None,
                since_seq=0,
                timeout_seconds=0.05,
            )
            assert reply is None


@pytest.mark.parametrize("shutdown_errno", [errno.ENOTCONN, errno.EPIPE])
def test_send_message_tolerates_shutdown_enotconn_and_epipe_on_fast_close(
    tmp_path, monkeypatch, shutdown_errno
):
    secret = "0123456789abcdef0123456789abcdef"
    claude_dir = tmp_path / ".claude"
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True)

    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        peer_sock_path = str(Path(sock_root) / "900120.sock")
        key_file_path(sessions_dir, 900120, peer_sock_path).write_text(
            json.dumps({"peerToken": secret, "procStart": "1", "pidDomain": "test"}),
            encoding="utf-8",
        )

        received_chunks: list[bytes] = []
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(peer_sock_path)
        srv.listen(2)

        def _fast_close_peer() -> None:
            conn, _ = srv.accept()
            try:
                received_chunks.append(conn.recv(4096))
            finally:
                conn.close()

        t = threading.Thread(target=_fast_close_peer, daemon=True)
        t.start()

        real_socket = socket.socket

        class _ShutdownErrorSocket:
            def __init__(self, *args, **kwargs):
                self._inner = real_socket(*args, **kwargs)

            def shutdown(self, how: int) -> None:
                raise OSError(shutdown_errno, os.strerror(shutdown_errno))

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

        monkeypatch.setattr(socket, "socket", _ShutdownErrorSocket)

        cfg = _make_config(claude_dir, Path(sock_root), register_peer=False)
        transport = CcSocksTransport(cfg, pid=900121)
        try:
            res = transport.send_message(
                _make_live_session(
                    pid=900120, session_id="s-fast-close", socket_path=peer_sock_path
                ),
                "fast close payload",
            )
            assert res["delivered"] is True
        finally:
            srv.close()
            t.join(timeout=2.0)

        assert b"fast close payload" in b"".join(received_chunks)


def test_write_private_json_tightens_preexisting_loose_key_before_write(tmp_path, monkeypatch):
    from cc_socks_mcp.transport.cc_socks import _write_private_json

    key_path = tmp_path / "existing.key"
    key_path.write_text("old-data", encoding="utf-8")
    os.chmod(key_path, 0o644)
    assert stat.S_IMODE(key_path.stat().st_mode) == 0o644

    events: list[str] = []
    real_fchmod = os.fchmod
    real_fdopen = os.fdopen

    def _spy_fchmod(fd: int, mode: int) -> None:
        events.append(f"fchmod:{oct(mode)}")
        real_fchmod(fd, mode)

    def _spy_fdopen(fd: int, *args, **kwargs):
        fh = real_fdopen(fd, *args, **kwargs)
        mode_before_write = stat.S_IMODE(os.fstat(fd).st_mode)
        events.append(f"mode_before_write:{oct(mode_before_write)}")
        return fh

    monkeypatch.setattr(os, "fchmod", _spy_fchmod)
    monkeypatch.setattr(os, "fdopen", _spy_fdopen)

    _write_private_json(key_path, {"peerToken": "secret-val"})

    assert events == ["fchmod:0o600", "mode_before_write:0o600"]
    assert stat.S_IMODE(key_path.stat().st_mode) == 0o600


def test_wait_for_inbox_reply_skips_empty_content_control_frames(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        cfg = _make_config(claude_dir, socket_dir, peer_name="listener")
        transport = CcSocksTransport(cfg, pid=900150)

        try:
            transport.start()
            assert transport.socket_path is not None
            assert transport.key_path is not None
            token = json.loads(transport.key_path.read_text(encoding="utf-8"))["peerToken"]

            def _send_control_then_reply() -> None:
                time.sleep(0.03)
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                    conn.connect(str(transport.socket_path))
                    auth = json.dumps({"type": "auth", "token": token}) + "\n"
                    idle_frame = (
                        json.dumps(
                            {
                                "msgV": 1,
                                "type": "notify_idle",
                                "from": "uds:/tmp/peer.sock",
                                "session_id": "peer-ctrl-1",
                            }
                        )
                        + "\n"
                    )
                    conn.sendall((auth + idle_frame).encode("utf-8"))
                    time.sleep(0.05)
                    reply_frame = (
                        json.dumps(
                            {
                                "msgV": 1,
                                "type": "user",
                                "from": "uds:/tmp/peer.sock",
                                "session_id": "peer-ctrl-1",
                                "message": {"role": "user", "content": "real reply"},
                            }
                        )
                        + "\n"
                    )
                    conn.sendall(reply_frame.encode("utf-8"))
                    conn.shutdown(socket.SHUT_WR)
                    assert conn.recv(4096) == b""

            sender = threading.Thread(target=_send_control_then_reply, daemon=True)
            sender.start()

            reply = transport.wait_for_inbox_reply(
                from_session_id="peer-ctrl-1",
                from_socket_path="/tmp/peer.sock",
                since_seq=0,
                timeout_seconds=2.0,
            )
            sender.join(timeout=2.0)

            assert reply is not None
            assert reply.content == "real reply"
            assert reply.raw_type == "user"
        finally:
            transport.close()


def test_read_inbox_predicate_clears_only_matching_messages(tmp_path):
    claude_dir = tmp_path / ".claude"
    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        receiver = CcSocksTransport(_make_config(claude_dir, socket_dir), pid=900160)
        sender_a = CcSocksTransport(_make_config(claude_dir, socket_dir), pid=900161)
        sender_b = CcSocksTransport(_make_config(claude_dir, socket_dir), pid=900162)

        try:
            receiver.start()
            sender_a.start()
            sender_b.start()
            assert receiver.socket_path is not None
            target = _make_live_session(
                pid=900160, session_id=receiver.session_id, socket_path=str(receiver.socket_path)
            )
            sender_a.send_message(target, "keep-from-a")
            sender_b.send_message(target, "clear-from-b")

            deadline = time.monotonic() + 2.0
            while receiver.latest_seq() < 2 and time.monotonic() < deadline:
                time.sleep(0.02)

            cleared = receiver.read_inbox(
                clear=True,
                predicate=lambda m: "900162.sock" in m.from_uri,
            )
            assert [m.content for m in cleared] == ["clear-from-b"]

            remaining = receiver.read_inbox()
            assert [m.content for m in remaining] == ["keep-from-a"]
        finally:
            sender_b.close()
            sender_a.close()
            receiver.close()


def test_cross_session_message_wire_envelope_and_inbound_unwrap(tmp_path):
    claude_dir = tmp_path / ".claude"
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True)

    with tempfile.TemporaryDirectory(prefix="ccs-") as sock_root:
        socket_dir = Path(sock_root) / "s"
        socket_dir.mkdir(mode=0o700)
        raw_sock_path = socket_dir / "900170.sock"
        raw_token = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4"
        key_file_path(sessions_dir, 900170, str(raw_sock_path)).write_text(
            json.dumps({"peerToken": raw_token, "procStart": "1", "pidDomain": "linux:t:pid:[1]"}),
            encoding="utf-8",
        )

        captured_frames: list[dict[str, object]] = []
        raw_srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        raw_srv.bind(str(raw_sock_path))
        raw_srv.listen(4)
        raw_srv.settimeout(3.0)

        def _capture_one() -> None:
            conn, _ = raw_srv.accept()
            with conn:
                data = b""
                while True:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    data += chunk
                for line in data.decode("utf-8").splitlines():
                    if line.strip():
                        captured_frames.append(json.loads(line))
                conn.sendall(b'{"ok": true}\n')

        capture_thread = threading.Thread(target=_capture_one, daemon=True)
        capture_thread.start()

        sender = CcSocksTransport(
            _make_config(claude_dir, socket_dir, peer_name="antigravity"),
            pid=900171,
        )
        try:
            sender.start()
            assert sender.socket_path is not None
            raw_target = _make_live_session(
                pid=900170,
                session_id="sess-raw",
                name="raw-peer",
                socket_path=str(raw_sock_path),
            )
            sender.send_message(raw_target, "Ping body")
            capture_thread.join(timeout=3.0)

            assert len(captured_frames) == 2
            wire_msg = captured_frames[1]["message"]
            assert isinstance(wire_msg, dict)
            expected_tag = (
                f'<cross-session-message from="uds:{sender.socket_path}" '
                'from-name="antigravity" from-mode="prompting">\n'
                "Ping body\n"
                "</cross-session-message>"
            )
            assert wire_msg["content"] == expected_tag

            # Simulate an inbound Claude Code peer reply whose `from` is only in XML wrapper.
            assert sender.key_path is not None
            sender_token = json.loads(sender.key_path.read_text(encoding="utf-8"))["peerToken"]
            reply_xml = (
                f'<cross-session-message from="uds:{raw_sock_path}" '
                'from-name="planner" from-mode="prompting">\n'
                "PONG from planner\n"
                "</cross-session-message>"
            )
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as cli:
                cli.connect(str(sender.socket_path))
                cli.sendall(
                    (
                        json.dumps({"type": "auth", "token": sender_token})
                        + "\n"
                        + json.dumps(
                            {
                                "msgV": 1,
                                "type": "user",
                                "message": {"role": "user", "content": reply_xml},
                            }
                        )
                        + "\n"
                    ).encode("utf-8")
                )
                cli.shutdown(socket.SHUT_WR)
                # Server must emit zero bytes on success and close cleanly on EOF
                # so Node/Bun peer clients do not stall waiting for 'end'/'close'.
                assert cli.recv(1024) == b""

            replied = sender.wait_for_inbox_reply(
                from_session_id=None,
                from_socket_path=str(raw_sock_path),
                since_seq=0,
                timeout_seconds=2.0,
            )
            assert replied is not None
            assert replied.from_uri == f"uds:{raw_sock_path}"
            assert replied.content == "PONG from planner"
        finally:
            sender.close()
            raw_srv.close()
