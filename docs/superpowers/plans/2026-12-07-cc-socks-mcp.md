# `cc-socks-mcp` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `cc-socks-mcp` as a public, zero-runtime-dependency Python 3.11+ MCP server bridging Claude Code's native `cc-socks` (`peerProtocol: 1`) Unix domain sockets and headless `claude -p` subagent runs, plus package and install it as an Antigravity plugin under `~/.gemini/config/plugins/cc-socks/`.

**Architecture:** Clean modular Python package under `~/ghq/github.com/hokanosekai/cc-socks-mcp` split into four cohesive cores: env-driven `config.py`, filesystem `sessions.py` (live registry, saved index, transcript reader/offset watcher), isolated `transport/cc_socks.py` (`peerProtocol: 1` Unix socket client + peer listener/inbox + `.key` auth), and `runner.py` (`claude -p` sync/async `JobManager`), exposed over stdio JSON-RPC 2.0 in `mcp_server.py`. A portable Antigravity plugin template lives in `plugins/antigravity/` and installs locally into `~/.gemini/config/plugins/cc-socks/` with machine-local env vars.

**Tech Stack:** Python 3.11+ (stdlib-only runtime: `socket`, `threading`, `subprocess`, `json`, `hashlib`, `pathlib`, `signal`, `atexit`), `setuptools` build backend, `uv`, `pytest` + `ruff` (dev extras & GitHub Actions CI).

**Spec:** [cc-socks-mcp-design.md](../specs/2026-12-07-cc-socks-mcp-design.md) (also copied to `docs/superpowers/specs/2026-12-07-cc-socks-mcp-design.md` in Task 1).

## Global Constraints

- Target repo path: `~/ghq/github.com/hokanosekai/cc-socks-mcp` (local git repo ready to push; do NOT run `gh repo create` or `git push`).
- Local Antigravity plugin path: `~/.gemini/config/plugins/cc-socks/` with `mcpServers` key `cc-socks` and machine-local profiles supplied via `CC_SOCKS_PROFILES` (e.g. `{"default":[],"work":["--work"],"gateway":["--gateway"]}`).
- Runtime dependencies: Python 3.11+ standard library only (`dependencies = []` in `pyproject.toml`); `pytest` and `ruff` only in `[project.optional-dependencies].dev`.
- Public repo hygiene: zero hardcoded `/home/<user>` paths, zero hardcoded personal launcher flags in `src/` or docs, zero secrets or `.key` `peerToken` values in logs, exceptions, or tool outputs.
- Platform scope: Linux/macOS Unix domain sockets (`AF_UNIX`); clear error on Windows.
- Default `--permission-mode` for `start_session`: `acceptEdits` (overridable via `CC_SOCKS_DEFAULT_PERMISSION_MODE` and per-call `permission_mode`).
- Live-session resume guard: `start_session` auto-forks when `resume_session_id` is currently live and `fork_session` is omitted; refuses explicit `fork_session=False` on a live session.
- Clean teardown: `atexit`, `SIGTERM`, and `SIGINT` clean up own `.sock`/`.json`/`.key` peer files and terminate in-flight background `claude -p` process groups (`SIGTERM` -> 3s grace -> `SIGKILL`).

## Review Focus

1. **Malformed/half-written JSON or JSONL files** in `sessions/` or `projects/` (written concurrently by live Claude sessions) — must skip corrupt entries cleanly without crashing discovery or transcript reads. *(Pinned in Task 2)*
2. **Ambiguous live session target names** (two live terminals sharing the same `name`) — resolving `target` must fail loudly with matching PIDs/session IDs rather than silently messaging the wrong terminal. *(Pinned in Task 2)*
3. **Peer token leakage on errors or logs** — socket/auth exceptions and stderr logging must never include `peerToken` strings or raw `.key` contents. *(Pinned in Task 3)*
4. **Oversized or non-text transcript turns** (multi-MB `.jsonl`, image/base64 blocks, huge tool outputs) — listing must avoid loading full files, and transcript reading must summarize non-text blocks and enforce `max_chars_per_turn`. *(Pinned in Task 2)*
5. **Stale/dead socket files & stalled peer sockets** — dead PIDs with leftover `.sock` files or sockets that accept and hang must fail cleanly within bounded timeouts instead of blocking the MCP server. *(Pinned in Task 3)*

---

## File Structure

- `pyproject.toml`, `.gitignore`, `LICENSE`, `Makefile`, `.github/workflows/ci.yml` — packaging, MIT license, dev tasks, CI.
- `src/cc_socks_mcp/config.py` — `Config` dataclass + `load_config(env)` parsing and validation.
- `src/cc_socks_mcp/sessions.py` — `LiveSession`, `SavedSession`, `TranscriptTurn`, `SessionStore` (live/saved discovery, target resolution, transcript reader, offset snapshot/watcher).
- `src/cc_socks_mcp/transport/cc_socks.py` — `PeerMessage`, `UnsupportedProtocolError`, `PeerTransportError`, `CcSocksTransport` (`.key` resolution, NDJSON `peerProtocol: 1` send, own peer registration, listener thread, bounded inbox, cleanup).
- `src/cc_socks_mcp/runner.py` — `RunResult`, `JobInfo`, `LiveSessionResumeError`, `ClaudeRunner` (`claude -p` sync execution, live-session fork guard, background `JobManager`, process-group shutdown).
- `src/cc_socks_mcp/mcp_server.py` — `CcSocksMcpServer` (stdio JSON-RPC 2.0, 9 MCP tools, dual-source `wait_for_reply`, clean shutdown wiring).
- `src/cc_socks_mcp/cli.py`, `src/cc_socks_mcp/__main__.py` — CLI entrypoint (`cc-socks-mcp`).
- `plugins/antigravity/` — portable Antigravity plugin (`plugin.json`, `mcp_config.example.json`, `README.md`, `assets/logo.svg`, `rules/AGENTS.md`, `skills/claude-sessions/SKILL.md`).
- `README.md` — public user documentation.

---

### Task 1: Project Scaffold, Config Module & CI

**Files:**
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/pyproject.toml`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/.gitignore`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/LICENSE`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/Makefile`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/.github/workflows/ci.yml`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/docs/superpowers/specs/2026-12-07-cc-socks-mcp-design.md`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/docs/superpowers/plans/2026-12-07-cc-socks-mcp.md`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/__init__.py`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/config.py`
- Test: `~/ghq/github.com/hokanosekai/cc-socks-mcp/tests/test_config.py`

**Interfaces:**
- Consumes: none.
- Produces:
  - `Config` frozen dataclass in `cc_socks_mcp.config` with fields: `claude_dir: Path`, `claude_bin: str`, `profiles: dict[str, tuple[str, ...]]`, `default_profile: str | None`, `peer_name: str`, `socket_dir: Path`, `register_peer: bool`, `default_permission_mode: str`.
  - `VALID_PERMISSION_MODES: frozenset[str] = frozenset({"default", "acceptEdits", "plan", "dontAsk", "bypassPermissions"})`.
  - `ConfigError(ValueError)` exception.
  - `load_config(env: Mapping[str, str] | None = None) -> Config`.

- [ ] **Step 1: Initialize repository scaffold and copy spec/plan docs**
  Create `~/ghq/github.com/hokanosekai/cc-socks-mcp` with `git init -b main`, `pyproject.toml` (`name = "cc-socks-mcp"`, `version = "0.1.0"`, `requires-python = ">=3.11"`, `dependencies = []`, `[project.optional-dependencies] dev = ["pytest>=8.0", "ruff>=0.6"]`, `[project.scripts] cc-socks-mcp = "cc_socks_mcp.cli:main"`, `setuptools`), MIT `LICENSE`, `.gitignore`, `Makefile` (`test`, `lint`, `format`, `install-antigravity-plugin`), `.github/workflows/ci.yml` (runs `ruff check` and `pytest` on Python 3.11 & 3.12), and copy the design spec + plan under `docs/superpowers/`.

- [ ] **Step 2: Write the failing config tests in `tests/test_config.py`**
```python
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
        "CC_SOCKS_PROFILES": '{"default": [], "work": ["--work"]}',
        "CC_SOCKS_DEFAULT_PROFILE": "work",
        "CC_SOCKS_PEER_NAME": "antigravity",
        "CC_SOCKS_REGISTER_PEER": "false",
        "CC_SOCKS_DEFAULT_PERMISSION_MODE": "plan",
    })
    assert cfg.claude_dir == tmp_path / "custom"
    assert cfg.profiles == {"default": (), "work": ("--work",)}
    assert cfg.default_profile == "work"
    assert cfg.register_peer is False
    assert cfg.default_permission_mode == "plan"

def test_load_config_rejects_invalid_profiles_and_permission_mode(tmp_path):
    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_PROFILES": "not-json"})
    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_DEFAULT_PERMISSION_MODE": "yolo"})
    with pytest.raises(ConfigError):
        load_config({"HOME": str(tmp_path), "CC_SOCKS_DEFAULT_PROFILE": "missing"})
```

- [ ] **Step 3: Run test to verify it fails**
  Run: `uv run --extra dev pytest tests/test_config.py -v`
  Expected: FAIL with `ModuleNotFoundError: No module named 'cc_socks_mcp.config'`.

- [ ] **Step 4: Implement `Config`, `ConfigError`, `VALID_PERMISSION_MODES`, and `load_config` in `src/cc_socks_mcp/config.py`**
  Resolve `claude_dir` from `CC_SOCKS_CLAUDE_DIR` -> `CLAUDE_CONFIG_DIR` -> `Path(HOME) / ".claude"`. Auto-detect `socket_dir` from `CC_SOCKS_SOCKET_DIR` -> `Path(XDG_RUNTIME_DIR) / "cc-socks"` -> parent dir of any existing `messagingSocketPath` in `claude_dir / "sessions"` -> `/tmp/cc-socks-<uid>`. Validate `CC_SOCKS_PROFILES` is a JSON object of `str -> list[str]`.

- [ ] **Step 5: Run tests and lint**
  Run: `uv run --extra dev pytest tests/test_config.py -v && uv run --extra dev ruff check src tests`
  Expected: PASS (3 tests passing, 0 lint errors).

- [ ] **Step 6: Commit**
  `git add . && git commit -m "feat: scaffold cc-socks-mcp project, config loader, and CI"`

---

### Task 2: Session Registry, Saved Indexer & Transcript Reader/Watcher

**Files:**
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/sessions.py`
- Test: `~/ghq/github.com/hokanosekai/cc-socks-mcp/tests/test_sessions.py`

**Interfaces:**
- Consumes: `Config` from `cc_socks_mcp.config`.
- Produces:
  - `LiveSession` dataclass: `pid: int`, `session_id: str`, `name: str | None`, `cwd: str | None`, `status: str | None`, `version: str | None`, `peer_protocol: int | None`, `messaging_socket_path: str | None`, `started_at: int | None`, `updated_at: int | None`, `kind: str | None`, `alive: bool`, `socket_exists: bool`. (`to_dict()` excludes any `.key`/token fields.)
  - `SavedSession` dataclass: `session_id: str`, `project_dir: str`, `jsonl_path: Path`, `cwd: str | None`, `custom_title: str | None`, `git_branch: str | None`, `last_prompt: str | None`, `modified_at: float`, `size_bytes: int`, `is_live: bool`.
  - `TranscriptTurn` dataclass: `role: str`, `timestamp: str | None`, `text: str`, `tool_uses: list[str]`.
  - `AmbiguousTargetError(ValueError)`, `TargetNotFoundError(LookupError)`.
  - `SessionStore(claude_dir: Path, own_pid: int | None = None)` with methods:
    - `list_live_sessions(cwd_filter: str | None = None, include_stale: bool = False, include_self: bool = False) -> list[LiveSession]`
    - `resolve_live_session(target: str | int) -> LiveSession` (matches `pid`, `session_id`, or `name`; raises `AmbiguousTargetError` or `TargetNotFoundError`)
    - `is_session_live(session_id: str) -> bool`
    - `list_saved_sessions(cwd_filter: str | None = None, query: str | None = None, limit: int = 20) -> list[SavedSession]`
    - `find_transcript_path(target: str | int) -> tuple[str, Path]` (resolves `session_id`, live `name`, or live `pid`)
    - `read_transcript(target: str | int, limit: int = 25, include_tools: bool = False, tail: bool = True, max_chars_per_turn: int = 2000) -> dict[str, Any]`
    - `transcript_offset(session_id: str) -> tuple[Path | None, int]`
    - `read_new_assistant_turn(jsonl_path: Path, start_offset: int, max_chars: int = 4000) -> TranscriptTurn | None`

- [ ] **Step 1: Write failing tests in `tests/test_sessions.py`**
```python
def test_list_live_sessions_filters_self_and_stale_and_skips_corrupt(tmp_path):
    # Creates own_pid json, live current-pid json with real socket file, dead pid 99999999 json, and corrupt "{bad" json
    # Asserts include_stale=False returns only live non-self session, include_stale=True includes dead pid with alive=False

def test_resolve_live_session_ambiguous_name_raises(tmp_path):
    # Two live sessions with name="worker" -> pytest.raises(AmbiguousTargetError) mentioning both PIDs

def test_list_saved_sessions_extracts_metadata_and_skips_corrupt_jsonl(tmp_path):
    # Creates project jsonl with custom-title, last-prompt, cwd, gitBranch + a malformed line + live session cross-ref
    # Asserts sorted by mtime desc, is_live set accurately, query filters by title/prompt/cwd

def test_read_transcript_handles_content_blocks_truncation_and_tools(tmp_path):
    # Writes user text, assistant with text + tool_use + image block + 5000-char text
    # Asserts image summarized as "[image]", tool_uses omitted unless include_tools=True, text truncated to max_chars_per_turn

def test_transcript_offset_and_new_assistant_turn(tmp_path):
    # Snapshots offset, appends user turn (returns None), appends assistant turn (returns TranscriptTurn with new text)
```

- [ ] **Step 2: Run test to verify it fails**
  Run: `uv run --extra dev pytest tests/test_sessions.py -v`
  Expected: FAIL with `ModuleNotFoundError: No module named 'cc_socks_mcp.sessions'`.

- [ ] **Step 3: Implement `SessionStore` and dataclasses in `src/cc_socks_mcp/sessions.py`**
  Check PID liveness via `os.kill(pid, 0)` (treating `ProcessLookupError` as dead, `PermissionError` as alive) and `stat.S_ISSOCK` for `socket_exists`. For `list_saved_sessions`, sort `.jsonl` paths by `st_mtime` descending first, and read only head/tail chunks (e.g. first 32KB + last 64KB) to extract `custom-title`, `last-prompt`, `cwd`, and `gitBranch` without loading multi-MB files fully.

- [ ] **Step 4: Run tests and lint**
  Run: `uv run --extra dev pytest tests/test_sessions.py -v && uv run --extra dev ruff check src tests`
  Expected: PASS (5 tests passing, 0 lint errors).

- [ ] **Step 5: Commit**
  `git add src/cc_socks_mcp/sessions.py tests/test_sessions.py && git commit -m "feat: add session discovery, transcript reader, and offset watcher"`

---

### Task 3: `cc-socks` Peer Protocol Transport & Listener Inbox

**Files:**
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/transport/__init__.py`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/transport/cc_socks.py`
- Test: `~/ghq/github.com/hokanosekai/cc-socks-mcp/tests/test_cc_socks.py`

**Interfaces:**
- Consumes: `Config` from `cc_socks_mcp.config`, `LiveSession` from `cc_socks_mcp.sessions`.
- Produces:
  - `SUPPORTED_PEER_PROTOCOL = 1`
  - `UnsupportedProtocolError(RuntimeError)`, `PeerTransportError(RuntimeError)`
  - `PeerMessage` dataclass: `seq: int`, `msg_id: str`, `from_uri: str`, `session_id: str | None`, `content: str`, `received_at: float`, `raw_type: str`.
  - `key_file_path(sessions_dir: Path, pid: int, socket_path: str) -> Path` (`<pid>.<sha256(socket_path.lower())>.key`).
  - `CcSocksTransport(config: Config, pid: int | None = None)` with methods:
    - `start() -> None` (if `config.register_peer`, creates `0600` Unix socket, `0600` `.key` with `peerToken`/`procStart`/`pidDomain`, `0600` `<pid>.json`, and starts daemon listener thread)
    - `close() -> None` (idempotent; closes socket, stops listener thread, unlinks own `.sock`, `.key`, `.json`)
    - `send_message(target: LiveSession, message: str, priority: str = "next", connect_timeout: float = 5.0) -> dict[str, Any]` (returns `{"delivered": True, "msg_id": ..., "target_session_id": ..., "target_pid": ..., "target_name": ...}`)
    - `read_inbox(from_target: str | None = None, since_seq: int = 0, clear: bool = False) -> list[PeerMessage]`
    - `wait_for_inbox_reply(from_session_id: str | None, from_socket_path: str | None, since_seq: int, timeout_seconds: float) -> PeerMessage | None`
    - `latest_seq() -> int`

- [ ] **Step 1: Write failing tests in `tests/test_cc_socks.py`**
```python
def test_key_file_path_matches_sha256_lowercase(tmp_path):
    p = key_file_path(tmp_path, 1612080, "/run/user/1000/cc-socks/1612080.sock")
    assert p.name == "1612080.d475e6684a0e31950764f636a0688646a7cb5cb1cd3cc2cd0ce4d999ee78b3fd.key"

def test_send_message_roundtrip_and_peer_reply(tmp_path):
    # Starts two CcSocksTransport instances (mock peer + server) in tmp_path
    # Verifies 0600 permissions on .sock/.key/.json, exact verbatim message delivery, and bidirectional inbox reply + wait_for_inbox_reply

def test_unsupported_protocol_raises_explicitly(tmp_path):
    # LiveSession with peer_protocol=2 -> pytest.raises(UnsupportedProtocolError)

def test_errors_never_leak_peer_token(tmp_path):
    # Writes known secret peerToken="deadbeef12345678deadbeef12345678", points socket at dead path
    # Asserts PeerTransportError str(exc) does NOT contain "deadbeef12345678"

def test_stalled_socket_times_out_cleanly(tmp_path):
    # Mock AF_UNIX socket that accepts and sleeps; send_message with connect_timeout=0.2 raises PeerTransportError within <1s

def test_close_removes_peer_files(tmp_path):
    # start() creates .sock/.key/.json; close() removes all three cleanly and is idempotent
```

- [ ] **Step 2: Run test to verify it fails**
  Run: `uv run --extra dev pytest tests/test_cc_socks.py -v`
  Expected: FAIL with `ModuleNotFoundError: No module named 'cc_socks_mcp.transport'`.

- [ ] **Step 3: Implement `CcSocksTransport` in `src/cc_socks_mcp/transport/cc_socks.py`**
  Guard `AF_UNIX` availability (clear error on Windows). Read `procStart` from `/proc/<pid>/stat` (field 22) and `pidDomain` from `/etc/machine-id` + `/proc/self/ns/pid` on Linux (sensible fallback on macOS). Enforce `0o600` via `os.chmod` on `.sock`, `.key`, `.json`. Validate incoming `{"type": "auth", "token": ...}` via `hmac.compare_digest` before accepting `msgV: 1` frames; store accepted messages in `collections.deque(maxlen=200)` protected by a `threading.Condition`. Never include token text in exceptions or stderr logs.

- [ ] **Step 4: Run tests and lint**
  Run: `uv run --extra dev pytest tests/test_cc_socks.py -v && uv run --extra dev ruff check src tests`
  Expected: PASS (6 tests passing, 0 lint errors).

- [ ] **Step 5: Commit**
  `git add src/cc_socks_mcp/transport tests/test_cc_socks.py && git commit -m "feat: implement cc-socks peerProtocol v1 Unix socket transport"`

---

### Task 4: Headless `claude -p` Subagent Runner & Background JobManager

**Files:**
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/runner.py`
- Test: `~/ghq/github.com/hokanosekai/cc-socks-mcp/tests/test_runner.py`

**Interfaces:**
- Consumes: `Config`, `VALID_PERMISSION_MODES` from `cc_socks_mcp.config`; `SessionStore` from `cc_socks_mcp.sessions`.
- Produces:
  - `LiveSessionResumeError(ValueError)`, `RunnerError(RuntimeError)`.
  - `ClaudeRunner(config: Config, sessions: SessionStore)` with methods:
    - `start_session(*, prompt: str, cwd: str, profile: str | None = None, model: str | None = None, permission_mode: str | None = None, allowed_tools: list[str] | None = None, max_turns: int | None = None, append_system_prompt: str | None = None, resume_session_id: str | None = None, fork_session: bool | None = None, background: bool = False, timeout_seconds: int = 300) -> dict[str, Any]`
    - `list_jobs(status_filter: str | None = None) -> list[dict[str, Any]]`
    - `get_job(job_id: str, wait_seconds: float = 0.0) -> dict[str, Any]`
    - `cancel_job(job_id: str) -> dict[str, Any]`
    - `shutdown(grace_seconds: float = 3.0) -> None` (terminates all running background process groups via `os.killpg` `SIGTERM` -> grace -> `SIGKILL`)

- [ ] **Step 1: Write failing tests in `tests/test_runner.py`**
```python
def test_start_session_sync_builds_args_with_profile_and_default_permission(tmp_path):
    # Uses fake executable script printing JSON {"session_id":"s1","result":"ok","is_error":false,"num_turns":1,"duration_ms":42}
    # Asserts argv includes profile flags, "-p", prompt, "--output-format", "json", "--permission-mode", "acceptEdits"

def test_start_session_live_resume_auto_forks_and_refuses_explicit_false(tmp_path):
    # Marks "live-1" as live in SessionStore
    # fork_session=None -> passes "--resume", "live-1", "--fork-session" and returns auto_forked=True
    # fork_session=False -> raises LiveSessionResumeError mentioning send_to_live_session

def test_background_job_lifecycle_and_cancel(tmp_path):
    # Launches fake sleeping script with background=True -> returns job_id, status="running"
    # list_jobs() shows running; cancel_job(job_id) terminates process group and marks status="cancelled"

def test_shutdown_terminates_running_background_jobs(tmp_path):
    # Starts background job sleeping 60s -> runner.shutdown(grace_seconds=0.3) kills it cleanly and marks terminated
```

- [ ] **Step 2: Run test to verify it fails**
  Run: `uv run --extra dev pytest tests/test_runner.py -v`
  Expected: FAIL with `ModuleNotFoundError: No module named 'cc_socks_mcp.runner'`.

- [ ] **Step 3: Implement `ClaudeRunner` in `src/cc_socks_mcp/runner.py`**
  Validate `cwd` exists and is a directory, `profile` (if set) exists in `config.profiles`, and `permission_mode` is in `VALID_PERMISSION_MODES`. Spawn all subprocesses with `start_new_session=True` so `os.killpg` cleanly stops child trees on timeout, `cancel_job`, or `shutdown`. Parse `--output-format json` stdout safely (falling back to raw stdout + `exit_code` if non-JSON).

- [ ] **Step 4: Run tests and lint**
  Run: `uv run --extra dev pytest tests/test_runner.py -v && uv run --extra dev ruff check src tests`
  Expected: PASS (4 tests passing, 0 lint errors).

- [ ] **Step 5: Commit**
  `git add src/cc_socks_mcp/runner.py tests/test_runner.py && git commit -m "feat: add headless claude -p runner with live-fork guard and job manager"`

---

### Task 5: Stdio JSON-RPC 2.0 MCP Server, Dual-Source Reply Wait & CLI

**Files:**
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/mcp_server.py`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/cli.py`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/src/cc_socks_mcp/__main__.py`
- Test: `~/ghq/github.com/hokanosekai/cc-socks-mcp/tests/test_mcp_server.py`

**Interfaces:**
- Consumes: `Config`, `load_config` (`config.py`); `SessionStore` (`sessions.py`); `CcSocksTransport` (`transport/cc_socks.py`); `ClaudeRunner` (`runner.py`).
- Produces:
  - `CcSocksMcpServer(config: Config, sessions: SessionStore | None = None, transport: CcSocksTransport | None = None, runner: ClaudeRunner | None = None)` with `handle_request(msg: dict[str, Any]) -> dict[str, Any] | None`, `serve_stdio(stdin, stdout) -> None`, `shutdown() -> None`.
  - Exposes all 9 tools from spec §6.4: `list_live_sessions`, `list_saved_sessions`, `read_session_transcript`, `send_to_live_session`, `read_inbox`, `start_session`, `list_jobs`, `get_job`, `cancel_job`.
  - `main(argv: list[str] | None = None) -> int` in `cc_socks_mcp.cli`.

- [ ] **Step 1: Write failing tests in `tests/test_mcp_server.py`**
```python
def test_initialize_and_tools_list_exposes_all_nine_tools(tmp_path):
    # Sends JSON-RPC initialize + tools/list -> asserts protocolVersion negotiated and exact 9 tool names present

def test_send_to_live_session_wait_for_reply_via_peer_socket(tmp_path):
    # Target replies on peer socket -> returns reply_source="peer_socket" and reply content

def test_send_to_live_session_wait_for_reply_falls_back_to_transcript(tmp_path):
    # Target writes new assistant turn to .jsonl instead of calling peer socket -> returns reply_source="transcript" and turn text

def test_send_to_live_session_timeout_reports_waiting_status(tmp_path):
    # Target session JSON has status="waiting" and never replies -> returns reply_source="timeout", target_status="waiting"

def test_stdio_end_to_end_roundtrip_and_clean_shutdown(tmp_path):
    # Runs serve_stdio over io.StringIO with initialize -> list_live_sessions -> EOF; verifies valid NDJSON responses and peer files removed after shutdown()
```

- [ ] **Step 2: Run test to verify it fails**
  Run: `uv run --extra dev pytest tests/test_mcp_server.py -v`
  Expected: FAIL with `ModuleNotFoundError: No module named 'cc_socks_mcp.mcp_server'`.

- [ ] **Step 3: Implement `CcSocksMcpServer`, `cli.py`, and `__main__.py`**
  Implement JSON-RPC 2.0 stdio transport supporting protocol versions `("2025-06-18", "2025-03-26", "2024-11-05")`, `initialize`, `notifications/initialized`, `ping`, `tools/list`, `tools/call`. For `send_to_live_session(..., wait_for_reply=True)`: snapshot `latest_seq` and `transcript_offset` before sending, then poll/wait in short intervals (e.g. 0.2s) on both `transport.wait_for_inbox_reply` and `sessions.read_new_assistant_turn` until either produces a reply or `timeout_seconds` elapses (re-reading target `status` on timeout). Wire `atexit`, `SIGTERM`, and `SIGINT` in `cli.main` to call `server.shutdown()` (which calls `runner.shutdown()` and `transport.close()`).

- [ ] **Step 4: Run full test suite and lint**
  Run: `uv run --extra dev pytest -v && uv run --extra dev ruff check src tests`
  Expected: PASS (all unit + MCP tests passing, 0 lint errors).

- [ ] **Step 5: Commit**
  `git add src/cc_socks_mcp/mcp_server.py src/cc_socks_mcp/cli.py src/cc_socks_mcp/__main__.py tests/test_mcp_server.py && git commit -m "feat: add stdio MCP server, dual reply wait, and CLI entrypoint"`

---

### Task 6: Antigravity Plugin Bundle, Public Docs, Local Install & Verification

**Files:**
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/plugins/antigravity/plugin.json`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/plugins/antigravity/mcp_config.example.json`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/plugins/antigravity/README.md`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/plugins/antigravity/assets/logo.svg`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/plugins/antigravity/rules/AGENTS.md`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/plugins/antigravity/skills/claude-sessions/SKILL.md`
- Create: `~/ghq/github.com/hokanosekai/cc-socks-mcp/README.md`
- Install locally: `~/.gemini/config/plugins/cc-socks/` (with machine-local `mcp_config.json`)

**Interfaces:**
- Consumes: `cc-socks-mcp` console script and all 9 MCP tool names from Task 5.
- Produces: public-ready repo at `~/ghq/github.com/hokanosekai/cc-socks-mcp` and active Antigravity plugin `[cc-socks](customization://cc-socks)`.

- [ ] **Step 1: Author portable Antigravity plugin template under `plugins/antigravity/`**
  - `plugin.json`: strictly valid top-level fields only (`name: "cc-socks"`, `displayName: "Claude Code Sessions (cc-socks)"`, `version: "0.1.0"`, `description`, `logo: "assets/logo.svg"`, `repository: "https://github.com/hokanosekai/cc-socks-mcp"`, `suggestedPrompts` — 3 prompts).
  - `assets/logo.svg`: clean square 128x128 transparent-background high-contrast SVG with ~10% margin.
  - `skills/claude-sessions/SKILL.md`: YAML frontmatter (`name: claude-sessions`, `description`), concrete workflows for inspecting live/saved sessions, messaging live terminals, reading inbox/transcripts, and delegating parallel `start_session` runs.
  - `rules/AGENTS.md`: plain markdown (no frontmatter) encoding the 4 guardrails from spec §6.5.
  - `mcp_config.example.json` + `plugins/antigravity/README.md`: generic, zero personal paths/flags.

- [ ] **Step 2: Author public `README.md` and audit public-repo hygiene**
  Document features, `peerProtocol: 1` caveat, installation (`uvx --from git+https://github.com/hokanosekai/cc-socks-mcp cc-socks-mcp`, `uv tool install`, editable install), generic MCP config, Antigravity plugin installation, environment variables, and security notes.
  Run hygiene grep across `src/`, `plugins/`, `docs/`, `README.md`, and `pyproject.toml` to verify zero hardcoded `/home/<user>` paths, personal launcher flags, or hardcoded tokens (only `github.com/hokanosekai/cc-socks-mcp` in repo URLs).

- [ ] **Step 3: Commit repo changes**
  `git add plugins/ README.md && git commit -m "docs: add Antigravity plugin bundle and public README"`

- [ ] **Step 4: Install editable binary + local Antigravity plugin under `~/.gemini/config/plugins/cc-socks/`**
  - Install editable tool: `uv tool install --editable ~/ghq/github.com/hokanosekai/cc-socks-mcp` (verify `~/.local/bin/cc-socks-mcp` responds cleanly to an `initialize` JSON-RPC line with zero stray stdout).
  - Copy `plugins/antigravity/{plugin.json,README.md,assets,rules,skills}` into `~/.gemini/config/plugins/cc-socks/` and write machine-local `~/.gemini/config/plugins/cc-socks/mcp_config.json` with:
    - `command`: `~/.local/bin/cc-socks-mcp`
    - `env`: `CC_SOCKS_CLAUDE_BIN="~/.local/bin/claude"`, `CC_SOCKS_PROFILES='{"default":[],"work":["--work"],"gateway":["--gateway"]}'`, `CC_SOCKS_PEER_NAME="antigravity"`, `CC_SOCKS_DEFAULT_PERMISSION_MODE="acceptEdits"`.

- [ ] **Step 5: Verify end-to-end (tests, lint, live session discovery, and Antigravity plugin inventory)**
  - Run full test suite & lint: `cd ~/ghq/github.com/hokanosekai/cc-socks-mcp && uv run --extra dev pytest -v && uv run --extra dev ruff check src tests`
  - Smoke-test `cc-socks-mcp` against real `~/.claude/sessions/` (`initialize` + `tools/call list_live_sessions` + `tools/call list_saved_sessions`) — confirm live sessions are discovered cleanly without exposing any `.key` tokens and peer socket files clean up on EOF.
  - Re-run Antigravity Step 0 `GetAllPlugins` inventory (per `plugin` skill Step 4) and confirm `cc-socks` appears with `dir: "cc-socks"`, skill `claude-sessions`, rule `rules/AGENTS.md`, and MCP server `cc-socks`.
  - Hand back `[cc-socks](customization://cc-socks)` link + `git status`/`git log` summary ready for user audit & GitHub push.
