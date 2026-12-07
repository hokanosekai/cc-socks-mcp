import json
import os
from pathlib import Path

import pytest

from cc_socks_mcp.config import VALID_PERMISSION_MODES, ConfigError, load_config


def test_load_config_defaults(tmp_path):
    cfg = load_config({"HOME": str(tmp_path), "XDG_RUNTIME_DIR": str(tmp_path / "run")})
    assert cfg.claude_dir == tmp_path / ".claude"
    assert cfg.claude_bin == "claude"
    assert cfg.profiles == {}
    assert cfg.default_profile is None
    assert cfg.peer_name == "cc-socks-mcp"
    assert cfg.socket_dir == tmp_path / "run" / "cc-socks"
    assert cfg.register_peer is True
    assert cfg.default_permission_mode == "acceptEdits"


def test_load_config_profiles_and_overrides(tmp_path):
    cfg = load_config({
        "HOME": str(tmp_path),
        "CC_SOCKS_CLAUDE_DIR": str(tmp_path / "custom"),
        "CC_SOCKS_CLAUDE_BIN": "/opt/bin/claude",
        "CC_SOCKS_PROFILES": '{"org": [], "profile-a": ["--profile-a"]}',
        "CC_SOCKS_DEFAULT_PROFILE": "profile-a",
        "CC_SOCKS_PEER_NAME": "antigravity",
        "CC_SOCKS_REGISTER_PEER": "false",
        "CC_SOCKS_DEFAULT_PERMISSION_MODE": "plan",
    })
    assert cfg.claude_dir == tmp_path / "custom"
    assert cfg.claude_bin == "/opt/bin/claude"
    assert cfg.profiles == {"org": (), "profile-a": ("--profile-a",)}
    assert cfg.default_profile == "profile-a"
    assert cfg.peer_name == "antigravity"
    assert cfg.register_peer is False
    assert cfg.default_permission_mode == "plan"


def test_load_config_rejects_invalid_profiles_and_permission_mode(tmp_path):
    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_PROFILES": "not-json"})
    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_DEFAULT_PERMISSION_MODE": "yolo"})
    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_DEFAULT_PROFILE": "missing"})


def test_load_config_claude_config_dir_and_socket_dir_autodetect(tmp_path):
    claude_dir = tmp_path / "alt-claude"
    sessions_dir = claude_dir / "sessions"
    sessions_dir.mkdir(parents=True)
    (sessions_dir / "bad.json").write_text("{corrupt", encoding="utf-8")
    detected_sock_dir = tmp_path / "detected-socks"
    (sessions_dir / "12345.json").write_text(
        json.dumps({"pid": 12345, "messagingSocketPath": str(detected_sock_dir / "12345.sock")}),
        encoding="utf-8",
    )

    cfg = load_config({
        "HOME": str(tmp_path),
        "CLAUDE_CONFIG_DIR": str(claude_dir),
    })
    assert cfg.claude_dir == claude_dir
    assert cfg.socket_dir == detected_sock_dir

    # Explicit CC_SOCKS_SOCKET_DIR overrides auto-detection and XDG_RUNTIME_DIR.
    explicit_sock_dir = tmp_path / "explicit-socks"
    cfg_explicit = load_config({
        "HOME": str(tmp_path),
        "CLAUDE_CONFIG_DIR": str(claude_dir),
        "XDG_RUNTIME_DIR": str(tmp_path / "run"),
        "CC_SOCKS_SOCKET_DIR": str(explicit_sock_dir),
    })
    assert cfg_explicit.socket_dir == explicit_sock_dir


def test_load_config_socket_dir_tmp_fallback(tmp_path):
    cfg = load_config({"HOME": str(tmp_path)})
    expected = Path(f"/tmp/cc-socks-{os.getuid()}")
    assert cfg.socket_dir == expected


def test_load_config_validates_profile_schema_and_bool(tmp_path):
    for bad_profiles in ('["not-a-dict"]', '{"ok": "not-a-list"}', '{"ok": [123]}', '{"": []}'):
        with pytest.raises(ConfigError):
            load_config({"HOME": str(tmp_path), "CC_SOCKS_PROFILES": bad_profiles})

    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_REGISTER_PEER": "maybe"})

    assert VALID_PERMISSION_MODES == frozenset(
        {"default", "acceptEdits", "plan", "dontAsk", "bypassPermissions"}
    )
