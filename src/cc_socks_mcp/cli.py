"""Console script entrypoint for cc-socks-mcp."""

from __future__ import annotations

import argparse
import atexit
import signal
import sys
import threading
from typing import Any

from cc_socks_mcp import __version__
from cc_socks_mcp.config import ConfigError, load_config
from cc_socks_mcp.mcp_server import CcSocksMcpServer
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
    return parser


def main(argv: list[str] | None = None) -> int:
    """Load configuration, wire clean shutdown signals, and serve MCP over stdio."""
    parser = _build_parser()
    parser.parse_args(argv)

    try:
        config = load_config()
    except ConfigError as exc:
        print(f"cc-socks-mcp configuration error: {exc}", file=sys.stderr)
        return 2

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
