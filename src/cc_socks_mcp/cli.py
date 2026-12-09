"""Console script entrypoint for cc-socks-mcp."""

from __future__ import annotations

import argparse
import atexit
import http.client
import json
import math
import os
import signal
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from cc_socks_mcp import __version__
from cc_socks_mcp.config import Config, ConfigError, load_config
from cc_socks_mcp.mcp_server import CcSocksMcpServer
from cc_socks_mcp.push_server import runtime_dir, runtime_file_path
from cc_socks_mcp.transport.cc_socks import PeerTransportError


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cc-socks-mcp",
        description=(
            "Stdio MCP server bridging Claude Code peer sockets (cc-socks) and "
            "headless `claude -p` subagents."
        ),
    )
    parser.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    subparsers = parser.add_subparsers(dest="command")
    wait_parser = subparsers.add_parser(
        "wait-inbox",
        help="Wait for an incoming peer message on a running cc-socks-mcp instance.",
    )
    wait_parser.add_argument(
        "--from",
        dest="from_target",
        default=None,
        help="Optional sender filter (session_id, uds URI, socket path, or PID).",
    )
    seq_group = wait_parser.add_mutually_exclusive_group()
    seq_group.add_argument(
        "--since-seq",
        type=int,
        default=None,
        help="Only match messages with sequence number greater than N.",
    )
    seq_group.add_argument(
        "--include-existing",
        action="store_true",
        help="Return immediately if unread messages are already present (since_seq=0).",
    )
    wait_parser.add_argument(
        "--timeout",
        type=float,
        default=300.0,
        help="Maximum seconds to wait for an incoming message (default: 300).",
    )
    wait_parser.add_argument(
        "--peer-name",
        default=None,
        help="Peer name of the running cc-socks-mcp instance (defaults to CC_SOCKS_PEER_NAME).",
    )
    wait_parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Output the received message as raw JSON.",
    )
    return parser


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


def _sanitize_error_text(text: str, token: str) -> str:
    if token and token in text:
        return text.replace(token, "[redacted]")
    return text


def _read_valid_pointer(path: Path) -> dict[str, Any] | None:
    try:
        rt_data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(rt_data, dict):
        return None
    pid = rt_data.get("pid")
    port = rt_data.get("port")
    token = rt_data.get("token")
    if (
        isinstance(pid, bool)
        or not isinstance(pid, int)
        or not _is_pid_alive(pid)
        or isinstance(port, bool)
        or not isinstance(port, int)
        or not (1 <= port <= 65535)
        or not isinstance(token, str)
        or not token
    ):
        return None
    return rt_data


def _discover_live_pointers() -> list[tuple[str, Path, dict[str, Any]]]:
    rt_dir = runtime_dir()
    if not rt_dir.is_dir():
        return []
    found: list[tuple[str, Path, dict[str, Any]]] = []
    for candidate in sorted(rt_dir.glob("peer-*.json")):
        data = _read_valid_pointer(candidate)
        if data is None:
            continue
        name = data.get("peer_name")
        if not isinstance(name, str) or not name.strip():
            name = candidate.stem.removeprefix("peer-")
        found.append((name, candidate, data))
    return found


def _run_wait_inbox(args: argparse.Namespace, config: Config) -> int:
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        print(
            "cc-socks-mcp wait-inbox error: --timeout must be a positive finite number",
            file=sys.stderr,
        )
        return 2

    if args.since_seq is not None and args.since_seq < 0:
        print("cc-socks-mcp wait-inbox error: --since-seq must be >= 0", file=sys.stderr)
        return 2

    raw_peer = args.peer_name
    explicit_peer = isinstance(raw_peer, str) and bool(raw_peer.strip())
    peer_name = raw_peer.strip() if explicit_peer else config.peer_name
    rt_path = runtime_file_path(peer_name)

    rt_data: dict[str, Any] | None = None
    if rt_path.exists():
        rt_data = _read_valid_pointer(rt_path)
        if rt_data is None and explicit_peer:
            print(
                f"cc-socks-mcp server for peer {peer_name!r} is not running "
                "(stale or invalid pointer).",
                file=sys.stderr,
            )
            return 1
    elif explicit_peer:
        print(
            f"No running cc-socks-mcp server found for peer {peer_name!r} "
            f"(missing runtime pointer at {rt_path}).",
            file=sys.stderr,
        )
        return 1

    if rt_data is None:
        live = _discover_live_pointers()
        if len(live) == 1:
            peer_name, rt_path, rt_data = live[0]
        elif len(live) > 1:
            names = ", ".join(repr(name) for name, _, _ in live)
            print(
                f"Multiple running cc-socks-mcp servers found ({names}); "
                "specify --peer-name.",
                file=sys.stderr,
            )
            return 1
        elif rt_path.exists():
            print(
                f"cc-socks-mcp server for peer {peer_name!r} is not running "
                "(stale or invalid pointer).",
                file=sys.stderr,
            )
            return 1
        else:
            print(
                f"No running cc-socks-mcp server found for peer {peer_name!r} "
                f"(missing runtime pointer at {rt_path}).",
                file=sys.stderr,
            )
            return 1

    port = rt_data["port"]
    token = rt_data["token"]

    if args.since_seq is not None:
        since_seq = args.since_seq
    elif args.include_existing:
        since_seq = 0
    else:
        since_seq = -1

    capped_timeout = max(0.1, min(3600.0, float(args.timeout)))
    params: dict[str, str] = {
        "token": token,
        "since_seq": str(since_seq),
        "timeout": str(capped_timeout),
    }
    if isinstance(args.from_target, str) and args.from_target.strip():
        params["from"] = args.from_target.strip()

    url = f"http://127.0.0.1:{port}/wait?{urllib.parse.urlencode(params)}"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request_timeout = max(5.0, capped_timeout + 5.0)

    try:
        with opener.open(url, timeout=request_timeout) as resp:
            body_bytes = resp.read()
    except urllib.error.HTTPError as exc:
        print(
            f"cc-socks-mcp wait-inbox HTTP error ({exc.code}) contacting peer {peer_name!r}.",
            file=sys.stderr,
        )
        return 1
    except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError) as exc:
        reason = _sanitize_error_text(str(exc), token)
        print(
            f"cc-socks-mcp wait-inbox connection error for peer {peer_name!r}: {reason}",
            file=sys.stderr,
        )
        return 1

    try:
        payload = json.loads(body_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        print("cc-socks-mcp wait-inbox error: invalid JSON response from server.", file=sys.stderr)
        return 1

    if not isinstance(payload, dict) or not payload.get("ok"):
        raw_err = (
            payload.get("error", "request failed")
            if isinstance(payload, dict)
            else "request failed"
        )
        err = _sanitize_error_text(str(raw_err), token)
        print(f"cc-socks-mcp wait-inbox error: {err}", file=sys.stderr)
        return 1

    if payload.get("timed_out") or not isinstance(payload.get("message"), dict):
        print(
            f"Timed out after {capped_timeout:g}s waiting for inbox message (peer={peer_name}).",
            file=sys.stderr,
        )
        return 124

    message = payload["message"]
    if args.as_json:
        print(json.dumps(message, indent=2))
        return 0

    seq = message.get("seq", "?")
    from_uri = message.get("from_uri") or "unknown"
    session_id = message.get("session_id") or "unknown"
    content = message.get("content") or ""
    print(f"Incoming cc-socks message (seq #{seq})")
    print(f"From: {from_uri}")
    print(f"Session: {session_id}")
    print()
    print(content)
    return 0


def _run_stdio_server(config: Config) -> int:
    server = CcSocksMcpServer(config)
    atexit.register(server.shutdown)

    previous_handlers: dict[signal.Signals, Any] = {}
    terminating = False

    def _ignore_termination_signals() -> None:
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                signal.signal(sig, signal.SIG_IGN)
            except (OSError, ValueError):
                pass

    def _handle_termination(signum: int, _frame: Any) -> None:
        nonlocal terminating
        if terminating:
            return
        terminating = True
        _ignore_termination_signals()
        raise SystemExit(0)

    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                previous_handlers[sig] = signal.getsignal(sig)
                signal.signal(sig, _handle_termination)
            except (OSError, ValueError):
                pass

    try:
        server.serve_stdio(sys.stdin, sys.stdout)
        return 0
    except PeerTransportError as exc:
        print(f"cc-socks-mcp transport error: {exc}", file=sys.stderr)
        return 1
    except (KeyboardInterrupt, SystemExit):
        return 0
    finally:
        terminating = True
        if previous_handlers:
            _ignore_termination_signals()
        try:
            server.shutdown()
        finally:
            atexit.unregister(server.shutdown)
            for sig, prev in previous_handlers.items():
                try:
                    signal.signal(sig, prev)
                except (OSError, ValueError):
                    pass


def main(argv: list[str] | None = None) -> int:
    """Load configuration and run either `wait-inbox` or the stdio MCP server."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config()
    except ConfigError as exc:
        print(f"cc-socks-mcp configuration error: {exc}", file=sys.stderr)
        return 2

    if args.command == "wait-inbox":
        return _run_wait_inbox(args, config)

    return _run_stdio_server(config)
