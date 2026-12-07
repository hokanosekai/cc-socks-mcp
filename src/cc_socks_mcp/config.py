"""Environment-driven configuration loader for cc-socks-mcp."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

VALID_PERMISSION_MODES: frozenset[str] = frozenset(
    {"default", "acceptEdits", "plan", "dontAsk", "bypassPermissions"}
)

_TRUE_VALUES = frozenset({"true", "1", "yes", "on"})
_FALSE_VALUES = frozenset({"false", "0", "no", "off"})


class ConfigError(ValueError):
    """Raised when cc-socks-mcp environment configuration is invalid."""


@dataclass(frozen=True)
class Config:
    """Resolved runtime configuration for the cc-socks-mcp server."""

    claude_dir: Path
    claude_bin: str
    profiles: dict[str, tuple[str, ...]]
    default_profile: str | None
    peer_name: str
    socket_dir: Path
    register_peer: bool
    default_permission_mode: str


def _non_empty_env(env: Mapping[str, str], key: str) -> str | None:
    value = env.get(key)
    if value is None:
        return None
    stripped = value.strip()
    return stripped if stripped else None


def _resolve_claude_dir(env: Mapping[str, str]) -> Path:
    explicit = _non_empty_env(env, "CC_SOCKS_CLAUDE_DIR") or _non_empty_env(
        env, "CLAUDE_CONFIG_DIR"
    )
    if explicit is not None:
        return Path(explicit).expanduser()
    home = _non_empty_env(env, "HOME")
    base = Path(home).expanduser() if home is not None else Path.home()
    return base / ".claude"


def _parse_profiles(raw: str | None) -> dict[str, tuple[str, ...]]:
    if raw is None:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"CC_SOCKS_PROFILES must be valid JSON: {exc}") from exc

    if not isinstance(parsed, dict):
        raise ConfigError("CC_SOCKS_PROFILES must be a JSON object mapping profile names to flags")

    profiles: dict[str, tuple[str, ...]] = {}
    for name, flags in parsed.items():
        if not isinstance(name, str) or not name.strip():
            raise ConfigError("CC_SOCKS_PROFILES keys must be non-empty strings")
        if not isinstance(flags, list) or not all(isinstance(flag, str) for flag in flags):
            raise ConfigError(
                f"CC_SOCKS_PROFILES[{name!r}] must be a JSON array of string CLI flags"
            )
        profiles[name] = tuple(flags)
    return profiles


def _parse_bool(raw: str | None, default: bool, env_name: str) -> bool:
    if raw is None:
        return default
    lowered = raw.lower()
    if lowered in _TRUE_VALUES:
        return True
    if lowered in _FALSE_VALUES:
        return False
    raise ConfigError(f"{env_name} must be a boolean ('true' or 'false'), got {raw!r}")


def _detect_socket_dir_from_sessions(claude_dir: Path) -> Path | None:
    sessions_dir = claude_dir / "sessions"
    if not sessions_dir.is_dir():
        return None

    try:
        candidates = sorted(
            sessions_dir.glob("*.json"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
    except OSError:
        return None

    for path in candidates:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict):
            continue
        sock_path = data.get("messagingSocketPath")
        if isinstance(sock_path, str) and sock_path.strip():
            return Path(sock_path.strip()).parent
    return None


def _resolve_socket_dir(env: Mapping[str, str], claude_dir: Path) -> Path:
    explicit = _non_empty_env(env, "CC_SOCKS_SOCKET_DIR")
    if explicit is not None:
        return Path(explicit).expanduser()

    xdg_runtime = _non_empty_env(env, "XDG_RUNTIME_DIR")
    if xdg_runtime is not None:
        return Path(xdg_runtime).expanduser() / "cc-socks"

    detected = _detect_socket_dir_from_sessions(claude_dir)
    if detected is not None:
        return detected

    if hasattr(os, "getuid"):
        return Path(f"/tmp/cc-socks-{os.getuid()}")
    return Path(tempfile.gettempdir()) / "cc-socks"


def load_config(env: Mapping[str, str] | None = None) -> Config:
    """Load and validate cc-socks-mcp configuration from environment variables."""
    environ = os.environ if env is None else env

    claude_dir = _resolve_claude_dir(environ)
    claude_bin = _non_empty_env(environ, "CC_SOCKS_CLAUDE_BIN") or "claude"
    profiles = _parse_profiles(_non_empty_env(environ, "CC_SOCKS_PROFILES"))

    default_profile = _non_empty_env(environ, "CC_SOCKS_DEFAULT_PROFILE")
    if default_profile is not None and default_profile not in profiles:
        raise ConfigError(
            f"CC_SOCKS_DEFAULT_PROFILE {default_profile!r} is not defined in CC_SOCKS_PROFILES"
        )

    peer_name = _non_empty_env(environ, "CC_SOCKS_PEER_NAME") or "cc-socks-mcp"
    register_peer = _parse_bool(
        _non_empty_env(environ, "CC_SOCKS_REGISTER_PEER"),
        default=True,
        env_name="CC_SOCKS_REGISTER_PEER",
    )

    permission_mode = _non_empty_env(environ, "CC_SOCKS_DEFAULT_PERMISSION_MODE") or "acceptEdits"
    if permission_mode not in VALID_PERMISSION_MODES:
        valid = ", ".join(sorted(VALID_PERMISSION_MODES))
        raise ConfigError(
            f"CC_SOCKS_DEFAULT_PERMISSION_MODE {permission_mode!r} is invalid; "
            f"expected one of: {valid}"
        )

    socket_dir = _resolve_socket_dir(environ, claude_dir)

    return Config(
        claude_dir=claude_dir,
        claude_bin=claude_bin,
        profiles=profiles,
        default_profile=default_profile,
        peer_name=peer_name,
        socket_dir=socket_dir,
        register_peer=register_peer,
        default_permission_mode=permission_mode,
    )
