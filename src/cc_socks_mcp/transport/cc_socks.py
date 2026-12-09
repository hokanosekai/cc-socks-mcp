"""Claude Code local peerProtocol v1 (cc-socks) Unix socket transport and listener inbox."""

from __future__ import annotations

import errno
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import socket
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from cc_socks_mcp import __version__
from cc_socks_mcp.config import Config
from cc_socks_mcp.sessions import LiveSession

SUPPORTED_PEER_PROTOCOL = 1
VALID_PRIORITIES: frozenset[str] = frozenset({"now", "next", "later"})

_INBOX_MAXLEN = 200
_MAX_LINE_BYTES = 1024 * 1024
_ACCEPT_TIMEOUT = 0.2
_CLIENT_IO_TIMEOUT = 5.0
_CROSS_SESSION_MSG_RE = re.compile(
    r"^\s*<cross-session-message\b([^>]*)>(.*)</cross-session-message>\s*$",
    re.DOTALL,
)
_XML_ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')


class UnsupportedProtocolError(RuntimeError):
    """Raised when a target peer advertises an unsupported peerProtocol version."""


class PeerTransportError(RuntimeError):
    """Raised when sending or listening over a cc-socks Unix domain socket fails."""


@dataclass(frozen=True)
class PeerMessage:
    """A peer protocol v1 message received on the local cc-socks listener."""

    seq: int
    msg_id: str
    from_uri: str
    session_id: str | None
    content: str
    received_at: float
    raw_type: str

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation of this peer message."""
        return {
            "seq": self.seq,
            "msg_id": self.msg_id,
            "from_uri": self.from_uri,
            "session_id": self.session_id,
            "content": self.content,
            "received_at": self.received_at,
            "raw_type": self.raw_type,
        }


def key_file_path(sessions_dir: Path, pid: int, socket_path: str) -> Path:
    """Compute the companion `.key` path: `<pid>.<sha256(socket_path.lower())>.key`."""
    digest = hashlib.sha256(socket_path.lower().encode("utf-8")).hexdigest()
    return Path(sessions_dir) / f"{pid}.{digest}.key"


def _require_af_unix() -> int:
    af_unix = getattr(socket, "AF_UNIX", None)
    if af_unix is None:
        raise PeerTransportError("AF_UNIX Unix domain sockets are not supported on this platform")
    return af_unix


def _read_proc_start(pid: int) -> str:
    """Read Linux process start time (field 22 of `/proc/<pid>/stat`) with portable fallback."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        close_paren = raw.rfind(")")
        if close_paren != -1:
            fields = raw[close_paren + 1 :].split()
            if len(fields) > 19 and fields[19]:
                return fields[19]
    except OSError:
        pass
    return str(int(time.time() * 1000))


def _read_pid_domain() -> str:
    """Read Linux machine-id + PID namespace domain with portable fallback."""
    machine_id = ""
    for candidate in (Path("/etc/machine-id"), Path("/var/lib/dbus/machine-id")):
        try:
            text = candidate.read_text(encoding="utf-8", errors="replace").strip()
            if text:
                machine_id = text
                break
        except OSError:
            continue

    pid_ns = ""
    try:
        pid_ns = os.readlink("/proc/self/ns/pid")
    except OSError:
        pass

    if machine_id and pid_ns:
        return f"linux:{machine_id}:{pid_ns}"
    if machine_id:
        return f"linux:{machine_id}:default"
    if pid_ns:
        return f"{socket.gethostname()}:{pid_ns}"
    return f"{socket.gethostname()}:default"


def _write_private_json(path: Path, payload: dict[str, Any]) -> None:
    """Write a JSON object to `path` with strict 0o600 permissions."""
    encoded = (json.dumps(payload) + "\n").encode("utf-8")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "wb") as fh:
        fh.write(encoded)


def _read_ndjson_line(
    conn: socket.socket,
    buf: bytearray,
    max_bytes: int = _MAX_LINE_BYTES,
) -> bytes | None:
    """Read one newline-delimited frame from `conn`, preserving trailing bytes in `buf`."""
    while True:
        nl_idx = buf.find(b"\n")
        if nl_idx != -1:
            line = bytes(buf[:nl_idx])
            del buf[: nl_idx + 1]
            return line
        if len(buf) >= max_bytes:
            raise ValueError("NDJSON frame exceeds maximum allowed size")
        chunk = conn.recv(min(65536, max_bytes - len(buf)))
        if not chunk:
            if buf:
                line = bytes(buf)
                buf.clear()
                return line
            return None
        buf.extend(chunk)


def _wrap_cross_session_message(
    body: str,
    *,
    from_uri: str,
    from_name: str,
    from_mode: str = "prompting",
) -> str:
    """Wrap a peer message body in Claude Code's `<cross-session-message>` envelope."""
    if body.lstrip().startswith("<cross-session-message "):
        return body
    safe_from = html.escape(from_uri, quote=True)
    safe_name = html.escape(from_name, quote=True)
    safe_mode = html.escape(from_mode, quote=True)
    return (
        f'<cross-session-message from="{safe_from}" '
        f'from-name="{safe_name}" from-mode="{safe_mode}">\n'
        f"{body}\n"
        "</cross-session-message>"
    )


def _unwrap_cross_session_message(content: str) -> tuple[str, dict[str, str]]:
    """Extract attributes and inner body from `<cross-session-message>` if present."""
    match = _CROSS_SESSION_MSG_RE.match(content)
    if not match:
        return content, {}
    attr_text, inner = match.group(1), match.group(2)
    attrs = {
        key: html.unescape(val)
        for key, val in _XML_ATTR_RE.findall(attr_text)
    }
    if inner.startswith("\n"):
        inner = inner[1:]
    if inner.endswith("\n"):
        inner = inner[:-1]
    return inner, attrs


def _extract_message_content(frame: dict[str, Any]) -> str:
    message = frame.get("message")
    if isinstance(message, dict):
        content = message.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts: list[str] = []
            for block in content:
                if isinstance(block, dict) and block.get("type") == "text":
                    text_val = block.get("text")
                    if isinstance(text_val, str):
                        parts.append(text_val)
            return "\n".join(parts)
    elif isinstance(message, str):
        return message

    for fallback_key in ("content", "text"):
        val = frame.get(fallback_key)
        if isinstance(val, str):
            return val
    return ""


def matches_from_target(msg: PeerMessage, from_target: str) -> bool:
    """Return True if `msg` matches a session_id, URI, socket path, or numeric PID string."""
    target = from_target.strip()
    if not target:
        return True
    if msg.session_id == target:
        return True
    if msg.from_uri == target:
        return True
    if msg.from_uri == f"uds:{target}":
        return True
    if target.isascii() and target.isdigit() and msg.from_uri.startswith("uds:"):
        sock_path = msg.from_uri[4:]
        if Path(sock_path).name == f"{target}.sock":
            return True
    return False


def _matches_reply_filter(
    msg: PeerMessage,
    from_session_id: str | None,
    from_socket_path: str | None,
) -> bool:
    if from_session_id is None and from_socket_path is None:
        return True
    if from_socket_path is not None:
        expected_uri = (
            from_socket_path if from_socket_path.startswith("uds:") else f"uds:{from_socket_path}"
        )
        if msg.from_uri == expected_uri or msg.from_uri == from_socket_path:
            return True
    if from_session_id is not None and msg.session_id == from_session_id:
        return True
    return False


def _send_json_line(conn: socket.socket, payload: dict[str, Any]) -> None:
    try:
        conn.sendall((json.dumps(payload) + "\n").encode("utf-8"))
    except OSError:
        pass


class CcSocksTransport:
    """Unix socket client & peer listener implementing Claude Code `peerProtocol: 1`."""

    def __init__(self, config: Config, pid: int | None = None) -> None:
        self.config = config
        self.pid: int = os.getpid() if pid is None else pid
        self.session_id: str = str(uuid.uuid4())

        self._lifecycle_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._started = False
        self._closed = False

        self._peer_token: str | None = None
        self._socket_path: Path | None = None
        self._key_path: Path | None = None
        self._session_file_path: Path | None = None
        self._server_sock: socket.socket | None = None
        self._listener_thread: threading.Thread | None = None

        self._inbox_cond = threading.Condition()
        self._inbox: deque[PeerMessage] = deque(maxlen=_INBOX_MAXLEN)
        self._seq: int = 0
        self._listeners_lock = threading.Lock()
        self._inbox_listeners: dict[int, Callable[[PeerMessage], None]] = {}
        self._next_listener_id: int = 0

    @property
    def socket_path(self) -> Path | None:
        """Path to our registered Unix domain socket, or None if not registered."""
        return self._socket_path

    @property
    def key_path(self) -> Path | None:
        """Path to our companion `.key` file, or None if not registered."""
        return self._key_path

    @property
    def session_file_path(self) -> Path | None:
        """Path to our `<pid>.json` peer registry entry, or None if not registered."""
        return self._session_file_path

    def __enter__(self) -> CcSocksTransport:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def start(self) -> None:
        """Start peer registration and listener thread when `config.register_peer` is True."""
        with self._lifecycle_lock:
            if self._started:
                return

            self._stop_event.clear()
            self._closed = False

            if not self.config.register_peer:
                self._started = True
                return

            af_unix = _require_af_unix()
            sessions_dir = self.config.claude_dir / "sessions"
            socket_dir = self.config.socket_dir

            sock: socket.socket | None = None
            sock_path: Path | None = None
            key_path: Path | None = None
            session_path: Path | None = None

            try:
                sessions_dir.mkdir(parents=True, exist_ok=True)
                socket_dir_existed = socket_dir.exists()
                socket_dir.mkdir(parents=True, exist_ok=True)
                if not socket_dir_existed:
                    os.chmod(socket_dir, 0o700)

                sock_path = socket_dir / f"{self.pid}.sock"
                sock_path.unlink(missing_ok=True)

                sock = socket.socket(af_unix, socket.SOCK_STREAM)
                sock.bind(str(sock_path))
                os.chmod(sock_path, 0o600)
                sock.listen(16)
                sock.settimeout(_ACCEPT_TIMEOUT)

                peer_token = secrets.token_hex(16)
                proc_start = _read_proc_start(self.pid)
                pid_domain = _read_pid_domain()

                key_path = key_file_path(sessions_dir, self.pid, str(sock_path))
                _write_private_json(
                    key_path,
                    {
                        "peerToken": peer_token,
                        "procStart": proc_start,
                        "pidDomain": pid_domain,
                    },
                )

                now_ms = int(time.time() * 1000)
                session_path = sessions_dir / f"{self.pid}.json"
                _write_private_json(
                    session_path,
                    {
                        "pid": self.pid,
                        "sessionId": self.session_id,
                        "cwd": os.getcwd(),
                        "startedAt": now_ms,
                        "procStart": proc_start,
                        "version": __version__,
                        "peerProtocol": SUPPORTED_PEER_PROTOCOL,
                        "peerFeatures": ["notify_idle", "reply_across_default_dirs"],
                        "kind": "interactive",
                        "entrypoint": "mcp",
                        "pidDomain": pid_domain,
                        "messagingSocketPath": str(sock_path),
                        "name": self.config.peer_name,
                        "status": "idle",
                        "updatedAt": now_ms,
                        "statusUpdatedAt": now_ms,
                    },
                )
            except OSError as exc:
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass
                for path in (sock_path, key_path, session_path):
                    if path is not None:
                        try:
                            path.unlink(missing_ok=True)
                        except OSError:
                            pass
                reason = exc.strerror or str(exc) or type(exc).__name__
                raise PeerTransportError(
                    f"Failed to start cc-socks peer listener: {reason}"
                ) from None

            self._peer_token = peer_token
            self._socket_path = sock_path
            self._key_path = key_path
            self._session_file_path = session_path
            self._server_sock = sock

            thread = threading.Thread(
                target=self._serve_loop,
                name=f"cc-socks-listener-{self.pid}",
                daemon=True,
            )
            self._listener_thread = thread
            self._started = True
            thread.start()

    def close(self) -> None:
        """Stop the listener thread and remove our `.sock`, `.key`, and `.json` files."""
        with self._lifecycle_lock:
            self._stop_event.set()
            server_sock = self._server_sock
            listener_thread = self._listener_thread
            paths_to_remove = (self._socket_path, self._key_path, self._session_file_path)

            self._server_sock = None
            self._listener_thread = None
            self._socket_path = None
            self._key_path = None
            self._session_file_path = None
            self._peer_token = None
            self._started = False
            self._closed = True

        if server_sock is not None:
            try:
                server_sock.close()
            except OSError:
                pass

        if (
            listener_thread is not None
            and listener_thread.is_alive()
            and listener_thread is not threading.current_thread()
        ):
            listener_thread.join(timeout=2.0)

        for path in paths_to_remove:
            if path is not None:
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass

        with self._inbox_cond:
            self._inbox_cond.notify_all()

    def _serve_loop(self) -> None:
        sock = self._server_sock
        if sock is None:
            return
        while not self._stop_event.is_set():
            try:
                conn, _ = sock.accept()
            except TimeoutError:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                continue
            client_thread = threading.Thread(
                target=self._handle_client,
                args=(conn,),
                name=f"cc-socks-client-{self.pid}",
                daemon=True,
            )
            client_thread.start()

    def _handle_client(self, conn: socket.socket) -> None:
        expected_token = self._peer_token
        try:
            conn.settimeout(_CLIENT_IO_TIMEOUT)
            buf = bytearray()

            auth_line = _read_ndjson_line(conn, buf)
            if auth_line is None or expected_token is None:
                return

            try:
                auth_frame = json.loads(auth_line.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                _send_json_line(
                    conn, {"ok": False, "type": "error", "error": "invalid auth frame"}
                )
                return

            if (
                not isinstance(auth_frame, dict)
                or auth_frame.get("type") != "auth"
                or not isinstance(auth_frame.get("token"), str)
                or not hmac.compare_digest(
                    auth_frame["token"].encode("utf-8"),
                    expected_token.encode("utf-8"),
                )
            ):
                _send_json_line(
                    conn, {"ok": False, "type": "error", "error": "authentication failed"}
                )
                return

            while not self._stop_event.is_set():
                raw_line = _read_ndjson_line(conn, buf)
                if raw_line is None:
                    break
                if not raw_line.strip():
                    continue

                try:
                    frame = json.loads(raw_line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    _send_json_line(
                        conn, {"ok": False, "type": "error", "error": "invalid JSON frame"}
                    )
                    return

                if not isinstance(frame, dict):
                    _send_json_line(
                        conn, {"ok": False, "type": "error", "error": "frame must be a JSON object"}
                    )
                    return

                msg_v = frame.get("msgV")
                if msg_v is not None and msg_v != SUPPORTED_PEER_PROTOCOL:
                    _send_json_line(
                        conn,
                        {
                            "ok": False,
                            "type": "error",
                            "error": f"unsupported msgV {msg_v!r}",
                        },
                    )
                    return

                raw_msg_id = frame.get("msg_id")
                msg_id = (
                    raw_msg_id if isinstance(raw_msg_id, str) and raw_msg_id else str(uuid.uuid4())
                )
                raw_from = frame.get("from")
                from_uri = raw_from if isinstance(raw_from, str) else ""
                raw_session_id = frame.get("session_id")
                session_id = raw_session_id if isinstance(raw_session_id, str) else None
                raw_type_val = frame.get("type")
                raw_type = (
                    raw_type_val if isinstance(raw_type_val, str) and raw_type_val else "user"
                )
                content, wrapper_attrs = _unwrap_cross_session_message(
                    _extract_message_content(frame)
                )
                if not from_uri and wrapper_attrs.get("from"):
                    from_uri = wrapper_attrs["from"]
                if session_id is None and wrapper_attrs.get("from-session"):
                    session_id = wrapper_attrs["from-session"]

                with self._inbox_cond:
                    self._seq += 1
                    msg = PeerMessage(
                        seq=self._seq,
                        msg_id=msg_id,
                        from_uri=from_uri,
                        session_id=session_id,
                        content=content,
                        received_at=time.time(),
                        raw_type=raw_type,
                    )
                    self._inbox.append(msg)
                    self._inbox_cond.notify_all()
                with self._listeners_lock:
                    listeners = list(self._inbox_listeners.values())
                for listener in listeners:
                    try:
                        listener(msg)
                    except Exception:
                        pass
                # Match Claude Code's peer server: emit no response bytes on
                # success and close cleanly once the client half-closes (EOF).
                # Writing bytes on success stalls Node/Bun clients that wait
                # for 'end'/'close' without attaching a 'data' listener.
        except (OSError, ValueError):
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def _load_target_token(self, target: LiveSession) -> str:
        assert target.messaging_socket_path is not None
        sessions_dir = self.config.claude_dir / "sessions"
        target_key_path = key_file_path(sessions_dir, target.pid, target.messaging_socket_path)
        try:
            raw_text = target_key_path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            raise PeerTransportError(
                f"Unable to read peer key file for pid {target.pid} at {target_key_path}"
            ) from None

        try:
            key_data = json.loads(raw_text)
        except json.JSONDecodeError:
            raise PeerTransportError(
                f"Invalid JSON in peer key file for pid {target.pid}"
            ) from None

        if not isinstance(key_data, dict):
            raise PeerTransportError(f"Malformed peer key file for pid {target.pid}")

        token = key_data.get("peerToken")
        if not isinstance(token, str) or not token:
            raise PeerTransportError(f"Missing peerToken in key file for pid {target.pid}")
        return token

    def send_message(
        self,
        target: LiveSession,
        message: str,
        priority: str = "next",
        connect_timeout: float = 5.0,
    ) -> dict[str, Any]:
        """Deliver a `peerProtocol: 1` user message to a live Claude Code peer socket."""
        af_unix = _require_af_unix()

        if priority not in VALID_PRIORITIES:
            valid = ", ".join(sorted(VALID_PRIORITIES))
            raise ValueError(f"Invalid priority {priority!r}; expected one of: {valid}")
        if connect_timeout <= 0:
            raise ValueError(f"connect_timeout must be positive, got {connect_timeout!r}")

        if target.peer_protocol != SUPPORTED_PEER_PROTOCOL:
            raise UnsupportedProtocolError(
                f"Target pid {target.pid} advertises peerProtocol={target.peer_protocol!r}; "
                f"only peerProtocol={SUPPORTED_PEER_PROTOCOL} is supported"
            )

        if not target.messaging_socket_path:
            raise PeerTransportError(
                f"Target session {target.session_id} (pid {target.pid}) has no messaging socket"
            )

        peer_token = self._load_target_token(target)
        msg_id = str(uuid.uuid4())

        auth_frame = {"type": "auth", "token": peer_token}
        wire_content = message
        msg_frame: dict[str, Any] = {
            "msgV": SUPPORTED_PEER_PROTOCOL,
            "type": "user",
            "msg_id": msg_id,
            "session_id": target.session_id,
            "priority": priority,
            "message": {"role": "user", "content": wire_content},
        }
        if self.config.register_peer and self._socket_path is not None:
            from_uri = f"uds:{self._socket_path}"
            msg_frame["from"] = from_uri
            msg_frame["message"]["content"] = _wrap_cross_session_message(
                message,
                from_uri=from_uri,
                from_name=self.config.peer_name,
            )

        wire_bytes = (
            json.dumps(auth_frame) + "\n" + json.dumps(msg_frame) + "\n"
        ).encode("utf-8")

        deadline = time.monotonic() + connect_timeout
        response_buf = bytearray()
        sock = socket.socket(af_unix, socket.SOCK_STREAM)
        try:
            sock.settimeout(connect_timeout)
            sock.connect(target.messaging_socket_path)
            sock.sendall(wire_bytes)
            try:
                sock.shutdown(socket.SHUT_WR)
            except OSError as exc:
                if exc.errno not in (errno.ENOTCONN, errno.EPIPE):
                    raise

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("timed out waiting for peer response")
                sock.settimeout(remaining)
                chunk = sock.recv(4096)
                if not chunk:
                    break
                response_buf.extend(chunk)
                if b"\n" in response_buf or len(response_buf) >= _MAX_LINE_BYTES:
                    break
        except TimeoutError:
            raise PeerTransportError(
                f"Timed out communicating with peer pid {target.pid} after {connect_timeout}s"
            ) from None
        except OSError as exc:
            reason = exc.strerror or str(exc) or type(exc).__name__
            if peer_token in reason:
                reason = reason.replace(peer_token, "[redacted]")
            raise PeerTransportError(
                f"Unix socket error communicating with peer pid {target.pid} "
                f"({target.messaging_socket_path}): {reason}"
            ) from None
        finally:
            try:
                sock.close()
            except OSError:
                pass

        if response_buf:
            first_line = response_buf.decode("utf-8", errors="replace").splitlines()[0].strip()
            if first_line:
                try:
                    resp = json.loads(first_line)
                except json.JSONDecodeError:
                    resp = None
                if isinstance(resp, dict) and (
                    resp.get("ok") is False or resp.get("type") == "error"
                ):
                    raw_err = resp.get("error") or resp.get("message") or "peer rejected message"
                    err_text = str(raw_err)
                    if peer_token in err_text:
                        err_text = err_text.replace(peer_token, "[redacted]")
                    raise PeerTransportError(
                        f"Peer pid {target.pid} rejected message: {err_text}"
                    )

        return {
            "delivered": True,
            "msg_id": msg_id,
            "target_session_id": target.session_id,
            "target_pid": target.pid,
            "target_name": target.name,
        }

    def latest_seq(self) -> int:
        """Return the latest sequence number assigned to any received inbox message."""
        with self._inbox_cond:
            return self._seq

    def read_inbox(
        self,
        from_target: str | None = None,
        since_seq: int = 0,
        clear: bool = False,
        predicate: Callable[[PeerMessage], bool] | None = None,
    ) -> list[PeerMessage]:
        """Return received inbox messages matching optional filters, optionally clearing them."""
        with self._inbox_cond:
            matched: list[PeerMessage] = [
                msg
                for msg in self._inbox
                if msg.seq > since_seq
                and (from_target is None or matches_from_target(msg, from_target))
                and (predicate is None or predicate(msg))
            ]
            if clear and matched:
                if from_target is None and predicate is None and since_seq <= 0:
                    self._inbox.clear()
                else:
                    matched_seqs = {m.seq for m in matched}
                    remaining = [m for m in self._inbox if m.seq not in matched_seqs]
                    self._inbox.clear()
                    self._inbox.extend(remaining)
            return matched

    def add_inbox_listener(
        self,
        listener: Callable[[PeerMessage], None],
    ) -> Callable[[], None]:
        """Register a callback invoked on each inbound peer message; returns unsubscribe."""
        with self._listeners_lock:
            self._next_listener_id += 1
            listener_id = self._next_listener_id
            self._inbox_listeners[listener_id] = listener

        def _unsubscribe() -> None:
            with self._listeners_lock:
                self._inbox_listeners.pop(listener_id, None)

        return _unsubscribe

    def wait_for_any_inbox_message(
        self,
        *,
        since_seq: int = 0,
        from_target: str | None = None,
        timeout_seconds: float = 300.0,
    ) -> PeerMessage | None:
        """Block until any message with `seq > since_seq` arrives (or timeout / closed)."""
        deadline = time.monotonic() + max(0.0, timeout_seconds)
        with self._inbox_cond:
            effective_since = self._seq if since_seq < 0 else since_seq
            while True:
                for msg in self._inbox:
                    if msg.seq > effective_since and (
                        from_target is None or matches_from_target(msg, from_target)
                    ):
                        return msg
                if self._closed:
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._inbox_cond.wait(timeout=remaining)

    def wait_for_inbox_reply(
        self,
        from_session_id: str | None,
        from_socket_path: str | None,
        since_seq: int,
        timeout_seconds: float,
    ) -> PeerMessage | None:
        """Block until a matching inbox message arrives after `since_seq`, or timeout elapses."""
        deadline = time.monotonic() + max(0.0, timeout_seconds)
        with self._inbox_cond:
            while True:
                for msg in self._inbox:
                    if (
                        msg.seq > since_seq
                        and msg.content
                        and _matches_reply_filter(msg, from_session_id, from_socket_path)
                    ):
                        return msg
                if self._closed:
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._inbox_cond.wait(timeout=remaining)
