# Design: `cc-socks-mcp` & Antigravity Claude Sessions Plugin

**Date:** 2026-12-07  
**Status:** Approved  
**Target Repository:** `~/ghq/github.com/hokanosekai/cc-socks-mcp` (ready-to-push public GitHub repo; user audits before pushing)  
**Target Antigravity Plugin:** `~/.gemini/config/plugins/cc-socks/`

---

## 1. Intent & Why

Enable Antigravity to act as an orchestrator over local **Claude Code** sessions:

1. **Discover and inspect** both currently running interactive Claude Code terminal sessions and saved past sessions.
2. **Chat directly with live Claude Code terminals** by injecting messages over Claude Code's native local peer messaging Unix socket (`cc-socks`, `peerProtocol: 1`) and receiving replies back.
3. **Start new Claude Code sessions and continue/fork saved ones** as subagents (both synchronous and parallel background runs).
4. **Ship the MCP server as a clean public open-source project** (`github.com/hokanosekai/cc-socks-mcp`, following the user's `ghq` structure) reusable by any MCP client, while installing a local Antigravity plugin (`~/.gemini/config/plugins/cc-socks/`) that supplies the user's personal launcher profiles via environment variables.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
- **Unified MCP toolset** covering live terminal messaging (`cc-socks`), transcript reading, and spawning/resuming headless Claude Code sessions (`claude -p`).
- **Zero changes to how the user opens Claude Code terminals** — works immediately with already-open Claude Code v2.1.224+ sessions registered in `~/.claude/sessions/`.
- **Bidirectional peer participation** — the MCP server registers itself as a local peer in `~/.claude/sessions/` with its own `0600` Unix socket and `.key` file so live Claude sessions see it in `/list-agents` and can reply directly.
- **Clean, ready-to-push public repository** — Linux/macOS Unix socket support, zero mandatory runtime dependencies (Python 3.11+ stdlib), MIT license, GitHub Actions CI (`pytest` + `ruff`), portable Antigravity plugin template, and install docs (`uvx --from git+...`, `uv tool install`, editable install).
- **Working local Antigravity plugin** — installed at `~/.gemini/config/plugins/cc-socks/` and verified via Antigravity's plugin inventory so Antigravity can use it outside the terminal sandbox.

### Non-Goals (v1)
- Windows named pipe transport (`\\.\pipe\LOCAL\cc-msg-*`) — Linux/macOS Unix domain sockets only in v1 (transport module kept cleanly isolated for future extension).
- Publishing to PyPI or running `gh repo create` / `git push` automatically — this build stops at a verified local git repo ready for the user's audit and push.
- Remote/cross-machine Claude Code orchestration — local single-user IPC only.
- Driving terminal UIs via `tmux send-keys` or PTY keystroke simulation.
- Bypassing target session permission gates.

### Anti-Goals (Failure even if it technically works)
- **Personal data or secrets in the public repo:** No hardcoded `/home/<user>` paths, no personal launcher flags hardcoded in code, no `.key` `peerToken` values ever logged, printed, or returned in tool outputs/errors.
- **Clobbering live interactive terminals:** Never run `claude -p --resume <id>` in-place against a session ID currently active in a live terminal.
- **Orphaned sockets, registry files, or runaway child processes:** Clean teardown on exit (`atexit`, `SIGTERM`, `SIGINT`) must remove the server's own `.sock`/`.json`/`.key` files and terminate any in-flight background `claude -p` process groups.
- **Silent protocol drift:** Never silently swallow or mis-frame messages if Claude Code bumps `peerProtocol` beyond `1` — detect and fail loudly with diagnostics.

---

## 3. Approaches Considered

| Approach | Summary | Trade-offs | Decision |
|---|---|---|---|
| **1. Hybrid MCP Server: Native `cc-socks` Peer + Headless `claude -p`** | Local MCP server registers as a `peerProtocol: 1` peer for live terminal messaging, reads `.jsonl` transcripts, and invokes `claude -p` for spawning/resuming subagents. | Works immediately with already-open terminals; bidirectional replies; unified toolset. Relies on internal `peerProtocol: 1` wire format (mitigated by isolating transport + version guards). | **Selected** *(user choice)* |
| **2. Official Claude Code Channels (`claude/channel`) + `claude -p`** | Two-way Claude Code Channel MCP server + local broker. | Uses official Anthropic interface, **but** only reaches terminals explicitly launched with `--channels` — cannot message normally opened sessions. | Rejected |
| **3. `tmux` Pane Injection + `claude -p`** | `tmux send-keys` + transcript tailing. | Avoids internal socket protocol, **but** requires tmux, brittle with active TUI input/prompts, no structured reply path. | Rejected |

---

## 4. Constraints & Environment Findings

- **Runtime *(builder/author call)*:** Python 3.11+ standard-library-only runtime (machine has Python 3.12.13, `uv`, `gh`). Zero mandatory PyPI runtime dependencies keeps installation instant and avoids third-party MCP SDK churn, matching the user's `plane` MCP server pattern while packaged properly with `pyproject.toml` (`setuptools`), `src/`, `tests/`, and `Makefile` (matching `cc-bridge`). Dev extras: `pytest`, `ruff`.
- **Antigravity terminal sandbox:** `run_command` blocks outbound network and `/opt/claude-code/bin/claude`. Running `cc-socks-mcp` via Antigravity's Language Server (`mcp_config.json`) avoids the sandbox completely.
- **Local Claude Code environment (configured via env vars, never hardcoded in repo):**
  - Custom launcher wrappers (e.g. `~/.local/bin/claude`) can add profile flags such as `--work` (`CLAUDE_CONFIG_DIR=~/.claude-work`) or `--gateway` (custom LLM gateway) via `CC_SOCKS_PROFILES`.
  - When an alternate config dir symlinks `{projects,sessions,history.jsonl}` to `~/.claude/`, scanning `~/.claude` covers all profiles.
  - Observed Claude Code version: `2.1.331`, `peerProtocol: 1`, sockets under `/run/user/1000/cc-socks/<pid>.sock`, session files under `~/.claude/sessions/<pid>.json`, companion keys `<pid>.<sha256(lowercase(messagingSocketPath))>.key`.

---

## 5. System Architecture

### 5.1 Repository Layout (`~/ghq/github.com/hokanosekai/cc-socks-mcp`)

```text
cc-socks-mcp/
├── .github/
│   └── workflows/
│       └── ci.yml                 # pytest + ruff on Python 3.11 & 3.12 (ubuntu-latest)
├── .gitignore
├── LICENSE                        # MIT
├── Makefile                       # test, lint, format, install-antigravity-plugin
├── README.md                      # Public docs: overview, install, MCP config, Antigravity plugin, security notes
├── pyproject.toml                 # setuptools build, console script `cc-socks-mcp`
├── docs/
│   └── superpowers/
│       └── specs/
│           └── 2026-12-07-cc-socks-mcp-design.md
├── src/
│   └── cc_socks_mcp/
│       ├── __init__.py
│       ├── __main__.py            # `python -m cc_socks_mcp`
│       ├── cli.py                 # Console entrypoint (`cc-socks-mcp`)
│       ├── config.py              # Env-driven config & profile validation
│       ├── mcp_server.py          # Stdio JSON-RPC 2.0 MCP server (2025-06-18 / 2025-03-26 / 2024-11-05)
│       ├── sessions.py            # Live registry scanner, saved session indexer, transcript reader & offset watcher
│       ├── transport/
│       │   ├── __init__.py
│       │   └── cc_socks.py        # Isolated `peerProtocol: 1` Unix socket client + peer listener + inbox + `.key` auth
│       └── runner.py              # Subprocess runner for `claude -p` (sync + async JobManager + shutdown cleanup)
├── plugins/
│   └── antigravity/               # Portable Antigravity plugin template
│       ├── plugin.json
│       ├── mcp_config.example.json
│       ├── README.md
│       ├── assets/logo.svg
│       ├── rules/AGENTS.md
│       └── skills/
│           └── claude-sessions/
│               └── SKILL.md
└── tests/
    ├── test_config.py
    ├── test_sessions.py
    ├── test_cc_socks.py           # Mock Unix domain socket peer tests (auth, frames, replies, stale cleanup)
    ├── test_runner.py             # Mock `claude` binary tests (sync, async, live-session fork guard, shutdown)
    └── test_mcp_server.py         # End-to-end JSON-RPC stdio tests
```

### 5.2 Local Antigravity Plugin Installation (`~/.gemini/config/plugins/cc-socks/`)

Installs the plugin bundle from `plugins/antigravity/` with a machine-local `mcp_config.json`. To guarantee clean MCP stdio (no `uv` build/resolution messages leaking onto stdout) and fast startup, install the package in editable mode (`uv tool install -e` or dedicated venv binary) *(author call)* and point `mcp_config.json` directly at the installed `cc-socks-mcp` binary:

```json
{
  "mcpServers": {
    "cc-socks": {
      "command": "~/.local/bin/cc-socks-mcp",
      "env": {
        "CC_SOCKS_CLAUDE_BIN": "~/.local/bin/claude",
        "CC_SOCKS_PROFILES": "{\"default\":[],\"work\":[\"--work\"],\"gateway\":[\"--gateway\"]}",
        "CC_SOCKS_PEER_NAME": "antigravity",
        "CC_SOCKS_DEFAULT_PERMISSION_MODE": "acceptEdits"
      }
    }
  }
}
```

### 5.3 Configuration (Environment Variables)

| Variable | Default | Purpose |
|---|---|---|
| `CC_SOCKS_CLAUDE_DIR` | `$CLAUDE_CONFIG_DIR` or `~/.claude` | Root Claude Code data directory containing `sessions/`, `projects/`, `history.jsonl`. |
| `CC_SOCKS_CLAUDE_BIN` | `claude` | Path or command name of the Claude Code CLI binary. |
| `CC_SOCKS_PROFILES` | `{}` | Optional JSON object mapping profile names to extra CLI flag arrays prepended to `claude` invocations. |
| `CC_SOCKS_DEFAULT_PROFILE` | *(unset)* | Optional default profile name from `CC_SOCKS_PROFILES`. |
| `CC_SOCKS_PEER_NAME` | `cc-socks-mcp` | Peer name advertised in `~/.claude/sessions/<pid>.json`. |
| `CC_SOCKS_SOCKET_DIR` | auto-detected | Socket directory; auto-detects from `$XDG_RUNTIME_DIR/cc-socks`, existing live session socket parent dir, or `/tmp/cc-socks-<uid>`. |
| `CC_SOCKS_REGISTER_PEER` | `true` | Whether to register a local peer socket on startup so live sessions can reply back. |
| `CC_SOCKS_DEFAULT_PERMISSION_MODE` | `acceptEdits` *(user choice)* | Default `--permission-mode` for spawned headless `claude -p` runs (`acceptEdits`, `plan`, `dontAsk`, `default`, `bypassPermissions`). |

---

## 6. Component Details & Settled Decisions

### 6.1 `transport/cc_socks.py` — Native Peer Socket Transport

- **Discovery & Key Resolution:**
  1. Validate target's `peerProtocol == 1`; raise explicit `UnsupportedProtocolError` otherwise.
  2. Validate PID is alive (`os.kill(pid, 0)`) and `messagingSocketPath` is a live Unix socket.
  3. Locate companion key `<pid>.<sha256(messagingSocketPath.lower())>.key` in `sessions/` and load `peerToken` strictly in memory (never logged or returned).
- **Wire Protocol (`peerProtocol: 1`, NDJSON over `AF_UNIX`):**
  - Exact `.key` file schema, auth handshake, and incoming/outgoing frame fields will be verified against a real local Claude Code v2.1.331 session during implementation (isolated in `transport/cc_socks.py`).
  - Messages are always sent **strictly verbatim** *(author call)* — never silently modified or wrapped unless the caller explicitly chooses the text.
- **Peer Registration & Listener Thread:**
  - When `CC_SOCKS_REGISTER_PEER=true`, binds a `0600` Unix socket at `<socket_dir>/<own_pid>.sock`, generates a random 32-hex `peerToken`, writes `<own_pid>.<sha256(sock.lower())>.key` (`0600`) and `<own_pid>.json` (`0600`).
  - Background daemon thread accepts peer frames, validates `peerToken`, appends incoming messages to a bounded thread-safe inbox (`collections.deque(maxlen=200)`), and notifies waiters.
- **Reply Waiting (`wait_for_reply=true`) *(author call)*:**
  - Before sending, snapshots the target session's `.jsonl` transcript file byte offset (if a transcript exists).
  - After sending, waits up to `timeout_seconds` for **either**:
    1. A direct peer reply frame arriving on our socket inbox from the target session (`reply_source: "peer_socket"`), **or**
    2. A newly completed assistant turn appended past the pre-send offset in the target session's `.jsonl` transcript (`reply_source: "transcript"`).
  - Returns whichever arrives first, along with `reply_source` (`"peer_socket" | "transcript" | "timeout"`). If `timeout` occurs while the target session's `status` is `"waiting"` (e.g. paused on a terminal approval prompt), surfaces `target_status: "waiting"` clearly so the caller knows why it stalled.
  - Because of transcript fallback, `wait_for_reply=true` still works even when `CC_SOCKS_REGISTER_PEER=false`.

### 6.2 `sessions.py` — Session Discovery & Transcript Reader

- **Live Sessions:** Scans `sessions/*.json`, filters out own peer PID by default, verifies PID liveness + socket existence, and safely flags stale files.
- **Saved Sessions:** Scans `projects/*/*.jsonl` sorted by file `mtime` descending; extracts lightweight metadata (`session_id`, `cwd`, `custom_title`, `git_branch`, `last_prompt`, `modified_at`, `size_bytes`, `is_live`) without loading multi-MB files fully into memory.
- **Transcript Reader & Offset Watcher:** Resolves a target by `session_id`, live `name`, or `pid`. Streams `.jsonl` turns (`role`, `timestamp`, `text`, optional summarized `tool_uses`) with configurable turn count and per-turn character truncation. Exposes offset snapshot + incremental tail polling for `wait_for_reply`.

### 6.3 `runner.py` — Headless Subagent Runner (`claude -p`)

- Invokes `[claude_bin, *profile_args, "-p", prompt, "--output-format", "json", "--permission-mode", mode, ...]` in `cwd`, defaulting `permission_mode` to `CC_SOCKS_DEFAULT_PERMISSION_MODE` (`acceptEdits`).
- **Live-session resume guard *(author call)*:**
  - If `resume_session_id` matches a currently live session and `fork_session` is omitted, automatically sets `fork_session=True` and notes `auto_forked: true` in the result.
  - If the caller explicitly passes `fork_session=false` for a currently live session, **refuse** with a clear error directing them to use `send_to_live_session` (for chatting with the live terminal) or `fork_session=true` (for branching it headlessly).
- **Background jobs & clean shutdown *(author call)*:**
  - Spawned subprocesses run in their own process group (`start_new_session=True`) and are tracked in an in-memory `JobManager` (`job_id`, `pid`, `cwd`, `status`, `started_at`, `finished_at`, `result`, `stderr_tail`, `exit_code`).
  - On MCP server shutdown (`atexit`, `SIGTERM`, `SIGINT`), terminate all running background job process groups (`SIGTERM` -> 3s grace period -> `SIGKILL`) alongside cleaning up the server's `.sock`/`.json`/`.key` files so restarts never leave untracked Claude processes running.

### 6.4 MCP Tool Surface (`cc-socks`)

| Tool | Purpose | Key Args |
|---|---|---|
| `list_live_sessions` | List active Claude Code terminals in `sessions/` | `cwd_filter?`, `include_stale?=false` |
| `list_saved_sessions` | Browse/search historical Claude Code sessions on disk | `cwd_filter?`, `query?`, `limit?=20` |
| `read_session_transcript` | Read recent turns from any live or saved session | `target` (id/name/pid), `limit?=25`, `include_tools?=false`, `max_chars_per_turn?=2000` |
| `send_to_live_session` | Inject a verbatim message into a running Claude Code terminal via `cc-socks` | `target` (name/id/pid), `message`, `priority?="next"`, `wait_for_reply?=false`, `timeout_seconds?=60` |
| `read_inbox` | Read peer messages received on our socket from live Claude Code sessions | `from_target?`, `since_seq?`, `clear?=false` |
| `start_session` | Start a new headless Claude Code subagent or resume/fork a saved one | `prompt`, `cwd`, `profile?`, `model?`, `permission_mode?`, `allowed_tools?`, `max_turns?`, `append_system_prompt?`, `resume_session_id?`, `fork_session?`, `background?=false`, `timeout_seconds?=300` |
| `list_jobs` | List background `start_session` jobs | `status_filter?` |
| `get_job` | Fetch status and output of a background job | `job_id`, `wait_seconds?=0` |
| `cancel_job` | Terminate a running background job | `job_id` |

### 6.5 Antigravity Skill & Rules

- **`skills/claude-sessions/SKILL.md`:** Guides Antigravity on listing live vs saved sessions, reading transcript context before messaging a live terminal, using `send_to_live_session` (preferring `wait_for_reply=false` or bounded timeouts for long tasks and checking `read_inbox` / transcript), and delegating parallel work with `start_session(background=true)`.
- **`rules/AGENTS.md`:** Always-on guardrails:
  - Prefer `cc-socks` MCP tools over shell `claude` commands (which hit the terminal sandbox).
  - Never print, log, or expose `.key` / `peerToken` values.
  - Clarify with the user when a live-session target name is ambiguous across multiple terminals.
  - Ask before elevating a spawned session to `bypassPermissions` unless explicitly requested.

---

## 7. What's Left to the Builder

- Exact JSON-RPC MCP stdio framing implementation details (`initialize`, `tools/list`, `tools/call`, `ping`).
- Live verification of the `peerProtocol: 1` wire envelope and `.key` schema against Claude Code v2.1.331 on the host during implementation, keeping all wire specifics encapsulated in `transport/cc_socks.py`.
- Exact transcript turn summarization and truncation heuristics in `sessions.py`.
- SVG logo design for `plugins/antigravity/assets/logo.svg`.
- Makefile targets, GitHub Actions CI yaml details, and unit test fixtures.
