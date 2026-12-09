"""Ephemeral loopback HTTP push server (SSE + long-poll) for cc-socks-mcp."""

from __future__ import annotations

import hmac
import json
import math
import os
import queue
import re
import secrets
import tempfile
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from cc_socks_mcp.transport.cc_socks import CcSocksTransport, PeerMessage

_SSE_KEEPALIVE_SECONDS = 20.0
_SSE_QUEUE_MAXSIZE = 256
_DEFAULT_WAIT_TIMEOUT_SECONDS = 300.0
_MIN_WAIT_TIMEOUT_SECONDS = 0.1
_MAX_WAIT_TIMEOUT_SECONDS = 3600.0


def _sanitize_peer_name(peer_name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", peer_name.strip()).strip(".-")
    return cleaned or "default"


def runtime_dir() -> Path:
    """Return the per-user private runtime directory for cc-socks-mcp pointer files."""
    xdg_runtime = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    base = Path(xdg_runtime).expanduser() if xdg_runtime else Path(tempfile.gettempdir())
    return base / "cc-socks-mcp"


def runtime_file_path(peer_name: str) -> Path:
    """Return the private runtime pointer file path for `peer_name`."""
    return runtime_dir() / f"peer-{_sanitize_peer_name(peer_name)}.json"


def _write_runtime_pointer(path: Path, payload: dict[str, Any]) -> None:
    """Atomically write `payload` to `path` with 0o700 dir and 0o600 file permissions."""
    rt_dir = path.parent
    rt_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(rt_dir, 0o700)

    tmp_path = rt_dir / f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
    encoded = (json.dumps(payload) + "\n").encode("utf-8")
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(encoded)
            fh.flush()
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


class _LoopbackThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[BaseHTTPRequestHandler],
        push_server: CcSocksPushServer,
    ) -> None:
        self.push_server = push_server
        super().__init__(server_address, handler_class)


class _PushRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: _LoopbackThreadingHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        # Suppress default stderr request logging so query tokens are never emitted.
        return

    def _send_json(
        self,
        status: int,
        payload: dict[str, Any],
        *,
        cors: bool = False,
    ) -> None:
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if cors:
                self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            self.close_connection = True

    def _validate_host(self) -> bool:
        push = self.server.push_server
        raw_host = self.headers.get("Host")
        if not raw_host:
            self._send_json(403, {"ok": False, "error": "forbidden host"})
            return False
        host = raw_host.strip().lower()
        allowed = {f"127.0.0.1:{push.port}", f"localhost:{push.port}"}
        if host not in allowed:
            self._send_json(403, {"ok": False, "error": "forbidden host"})
            return False
        return True

    def _validate_request(self) -> tuple[str, dict[str, list[str]]] | None:
        if not self._validate_host():
            return None

        push = self.server.push_server
        split = urlsplit(self.path)
        qs = parse_qs(split.query, keep_blank_values=True)
        provided_list = qs.get("token")
        provided = provided_list[0] if provided_list else ""
        if not isinstance(provided, str) or not provided:
            self._send_json(401, {"ok": False, "error": "unauthorized"})
            return None

        if not hmac.compare_digest(
            provided.encode("utf-8"),
            push.token.encode("utf-8"),
        ):
            self._send_json(401, {"ok": False, "error": "unauthorized"})
            return None

        return split.path, qs

    def do_OPTIONS(self) -> None:  # noqa: N802
        if not self._validate_host():
            return
        try:
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.send_header("Content-Length", "0")
            self.end_headers()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            self.close_connection = True

    def do_GET(self) -> None:  # noqa: N802
        validated = self._validate_request()
        if validated is None:
            return
        path, qs = validated

        if path == "/events":
            self._handle_events()
            return
        if path == "/wait":
            self._handle_wait(qs)
            return

        self._send_json(404, {"ok": False, "error": "not found"}, cors=True)

    def _handle_events(self) -> None:
        push = self.server.push_server
        sub_q = push._add_subscriber()
        try:
            latest_seq = push._transport.latest_seq()
            ready_json = json.dumps(
                {"seq": latest_seq, "peer_name": push.peer_name},
                separators=(",", ":"),
            )
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(f"event: ready\ndata: {ready_json}\n\n".encode("utf-8"))
            self.wfile.flush()

            while not push._closed.is_set():
                try:
                    frame = sub_q.get(timeout=_SSE_KEEPALIVE_SECONDS)
                except queue.Empty:
                    if push._closed.is_set():
                        break
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
                    continue
                if frame is None:
                    break
                self.wfile.write(frame)
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            self.close_connection = True
            push._remove_subscriber(sub_q)

    def _handle_wait(self, qs: dict[str, list[str]]) -> None:
        push = self.server.push_server

        since_seq = -1
        raw_since = qs.get("since_seq", [None])[0]
        if raw_since is not None and raw_since != "":
            try:
                since_seq = int(raw_since)
            except ValueError:
                self._send_json(
                    400,
                    {"ok": False, "error": "since_seq must be an integer"},
                    cors=True,
                )
                return

        raw_from = qs.get("from", [None])[0]
        from_target = raw_from if raw_from is not None and raw_from != "" else None

        timeout_val = _DEFAULT_WAIT_TIMEOUT_SECONDS
        raw_timeout = qs.get("timeout", [None])[0]
        if raw_timeout is not None and raw_timeout != "":
            try:
                timeout_val = float(raw_timeout)
            except ValueError:
                self._send_json(
                    400,
                    {"ok": False, "error": "timeout must be a number"},
                    cors=True,
                )
                return
            if not math.isfinite(timeout_val):
                self._send_json(
                    400,
                    {"ok": False, "error": "timeout must be a finite number"},
                    cors=True,
                )
                return

        capped_timeout = max(
            _MIN_WAIT_TIMEOUT_SECONDS,
            min(_MAX_WAIT_TIMEOUT_SECONDS, timeout_val),
        )
        msg = push._transport.wait_for_any_inbox_message(
            since_seq=since_seq,
            from_target=from_target,
            timeout_seconds=capped_timeout,
        )
        latest_seq = push._transport.latest_seq()
        if msg is None:
            self._send_json(
                200,
                {
                    "ok": True,
                    "timed_out": True,
                    "message": None,
                    "latest_seq": latest_seq,
                },
                cors=True,
            )
            return

        self._send_json(
            200,
            {
                "ok": True,
                "timed_out": False,
                "message": msg.to_dict(),
                "latest_seq": latest_seq,
            },
            cors=True,
        )


class CcSocksPushServer:
    """Ephemeral 127.0.0.1 HTTP server pushing inbound cc-socks events over SSE & long-poll."""

    def __init__(
        self,
        transport: CcSocksTransport,
        peer_name: str = "cc-socks-mcp",
    ) -> None:
        self._transport = transport
        self.peer_name = peer_name
        self._token = secrets.token_hex(32)

        self._lock = threading.Lock()
        self._subs_lock = threading.Lock()
        self._subscribers: set[queue.Queue[bytes | None]] = set()
        self._closed = threading.Event()

        self._httpd: _LoopbackThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._unsubscribe: Callable[[], None] | None = None
        self._port: int = 0
        self._runtime_path: Path | None = None

    @property
    def port(self) -> int:
        """Bound TCP loopback port, or 0 if not currently started."""
        return self._port

    @property
    def token(self) -> str:
        """Per-process 256-bit random hex bearer token."""
        return self._token

    @property
    def connect_origin(self) -> str:
        """Origin string (`http://127.0.0.1:<port>`) for MCP App CSP `connectDomains`."""
        if self._port <= 0:
            raise RuntimeError("Push server has not been started")
        return f"http://127.0.0.1:{self._port}"

    @property
    def events_url(self) -> str:
        """Full authenticated SSE URL for the MCP App panel."""
        return f"{self.connect_origin}/events?token={self._token}"

    @property
    def runtime_path(self) -> Path | None:
        """Path to the private runtime pointer file while running, or None."""
        return self._runtime_path

    def start(self) -> None:
        """Bind `127.0.0.1:0`, subscribe to transport inbox events, and write runtime pointer."""
        with self._lock:
            if self._httpd is not None:
                return

            self._closed.clear()
            httpd = _LoopbackThreadingHTTPServer(
                ("127.0.0.1", 0),
                _PushRequestHandler,
                push_server=self,
            )
            port = int(httpd.server_address[1])
            self._port = port

            rt_path = runtime_file_path(self.peer_name)
            unsubscribe: Callable[[], None] | None = None
            try:
                unsubscribe = self._transport.add_inbox_listener(self.notify_inbox_message)
                _write_runtime_pointer(
                    rt_path,
                    {
                        "pid": os.getpid(),
                        "port": port,
                        "token": self._token,
                        "peer_name": self.peer_name,
                    },
                )
            except BaseException:
                if unsubscribe is not None:
                    try:
                        unsubscribe()
                    except Exception:
                        pass
                try:
                    httpd.server_close()
                except OSError:
                    pass
                self._port = 0
                raise

            thread = threading.Thread(
                target=httpd.serve_forever,
                kwargs={"poll_interval": 0.25},
                name=f"cc-socks-push-{os.getpid()}",
                daemon=True,
            )
            self._httpd = httpd
            self._thread = thread
            self._unsubscribe = unsubscribe
            self._runtime_path = rt_path
            thread.start()

    def _add_subscriber(self) -> queue.Queue[bytes | None]:
        sub_q: queue.Queue[bytes | None] = queue.Queue(maxsize=_SSE_QUEUE_MAXSIZE)
        with self._subs_lock:
            self._subscribers.add(sub_q)
        return sub_q

    def _remove_subscriber(self, sub_q: queue.Queue[bytes | None]) -> None:
        with self._subs_lock:
            self._subscribers.discard(sub_q)

    def notify_inbox_message(self, msg: PeerMessage) -> None:
        """Broadcast an inbound `PeerMessage` to all connected SSE clients."""
        if self._closed.is_set():
            return
        payload = json.dumps(msg.to_dict(), separators=(",", ":"))
        frame = f"event: inbox_message\ndata: {payload}\n\n".encode("utf-8")
        with self._subs_lock:
            subscribers = list(self._subscribers)
        for sub_q in subscribers:
            try:
                sub_q.put_nowait(frame)
            except queue.Full:
                try:
                    sub_q.get_nowait()
                except queue.Empty:
                    pass
                try:
                    sub_q.put_nowait(frame)
                except queue.Full:
                    pass

    def close(self) -> None:
        """Stop the HTTP push server, wake SSE clients, and remove our own runtime pointer."""
        with self._lock:
            self._closed.set()
            unsubscribe = self._unsubscribe
            httpd = self._httpd
            thread = self._thread
            rt_path = self._runtime_path
            own_port = self._port

            self._unsubscribe = None
            self._httpd = None
            self._thread = None
            self._runtime_path = None
            self._port = 0

        if unsubscribe is not None:
            try:
                unsubscribe()
            except Exception:
                pass

        with self._subs_lock:
            subscribers = list(self._subscribers)
        for sub_q in subscribers:
            try:
                sub_q.put_nowait(None)
            except queue.Full:
                try:
                    sub_q.get_nowait()
                except queue.Empty:
                    pass
                try:
                    sub_q.put_nowait(None)
                except queue.Full:
                    pass

        if httpd is not None:
            if thread is not None and thread.is_alive():
                try:
                    httpd.shutdown()
                except Exception:
                    pass
            try:
                httpd.server_close()
            except OSError:
                pass

        if (
            thread is not None
            and thread.is_alive()
            and thread is not threading.current_thread()
        ):
            thread.join(timeout=2.0)

        if rt_path is not None:
            self._remove_own_runtime_file(rt_path, own_port)

    @staticmethod
    def _remove_own_runtime_file(rt_path: Path, own_port: int) -> None:
        try:
            raw = rt_path.read_text(encoding="utf-8")
            data = json.loads(raw)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return
        if not isinstance(data, dict):
            return
        if data.get("pid") != os.getpid():
            return
        if own_port > 0 and data.get("port") not in (None, own_port):
            return
        try:
            rt_path.unlink(missing_ok=True)
        except OSError:
            pass
