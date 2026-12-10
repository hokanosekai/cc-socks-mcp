# cc-socks-mcp

[![Mentioned in Awesome Antigravity Plugins](https://img.shields.io/badge/Awesome-Antigravity%20Plugins-6366f1?logo=google&logoColor=white)](https://github.com/biTQ-m/awesome-antigravity-plugins)

Zero-dependency Python 3.11+ stdio MCP server bridging **live interactive Claude Code terminals** (`cc-socks`, `peerProtocol: 1` Unix domain sockets) and **headless `claude -p` subagents**.

## Features

- **Discover live & saved sessions:** Inspect currently running interactive Claude Code sessions registered under `<claude_dir>/sessions/` and search historical `.jsonl` sessions under `<claude_dir>/projects/`.
- **Read session transcripts:** Stream normalized conversation turns (`user` / `assistant`) and summarized tool usage from any live or saved session without loading multi-MB `.jsonl` files into memory.
- **Chat directly with live terminals (`cc-socks`):** Inject verbatim messages into running interactive Claude Code sessions over `peerProtocol: 1` Unix domain sockets, with dual-source `wait_for_reply` (direct peer socket inbox **or** `.jsonl` transcript fallback).
- **Bidirectional peer participation:** Registers the MCP server as a peer in `<claude_dir>/sessions/` with its own `0600` Unix socket and `.key` file so live Claude Code sessions can see it and reply back via `read_inbox`.
- **Interactive Auto-wake MCP App side panel (`open_cc_socks_panel`):** Ships a self-contained single-file UI resource (`ui://cc-socks/app.html`) backed by an ephemeral loopback SSE push server so incoming peer messages appear immediately and can automatically wake the owning (or a new) conversation.
- **Headless background inbox watcher (`cc-socks-mcp wait-inbox`):** Long-poll CLI subcommand that blocks on the running server's loopback `/wait` endpoint and exits `0` on message arrival (or `124` on timeout) for background task wake-up workflows.
- **Headless `claude -p` subagents:** Run synchronous or tracked background `claude -p` tasks (`start_session`, `list_jobs`, `get_job`, `cancel_job`) with profile support, automatic live-session fork protection, and clean process-group teardown on exit.
- **Zero mandatory runtime dependencies:** Implemented purely with the Python 3.11+ standard library for instant startup and clean stdio JSON-RPC framing.

## Protocol & Platform Caveat (`peerProtocol: 1`)

- Live terminal messaging uses Claude Code's internal local peer socket mechanism (`cc-socks`, `peerProtocol: 1`, NDJSON over `AF_UNIX` Unix domain sockets with companion `.key` authentication), observed in Claude Code v2.1.224+ / v2.1.331.
- All wire-format details are isolated in `src/cc_socks_mcp/transport/cc_socks.py`. If a future Claude Code release changes `peerProtocol` beyond `1`, `cc-socks-mcp` fails loudly with `UnsupportedProtocolError` rather than silently mis-framing messages.
- **Platform support (v1):** Linux and macOS (`AF_UNIX` Unix domain sockets). Windows named pipes are not supported in v1.

## MCP Tools

| Tool | Purpose | Key Arguments |
|---|---|---|
| `list_live_sessions` | List running interactive Claude Code terminals | `cwd_filter?`, `include_stale?=false` |
| `list_saved_sessions` | Search historical `.jsonl` sessions sorted by mtime | `cwd_filter?`, `query?`, `limit?=20` |
| `read_session_transcript` | Read recent or initial turns from a live or saved session | `target`, `limit?=25`, `include_tools?=false`, `tail?=true`, `max_chars_per_turn?=2000` |
| `send_to_live_session` | Send a verbatim message to a live terminal over `cc-socks` | `target`, `message`, `priority?="next"`, `wait_for_reply?=false`, `timeout_seconds?=60` |
| `read_inbox` | Read incoming peer messages on the local socket listener | `from_target?`, `since_seq?=0`, `clear?=false` |
| `open_cc_socks_panel` | Open the interactive Claude Sessions side panel with live SSE inbox & Auto-wake | `auto_wake?`, `target_mode?="current"` |
| `start_session` | Run or resume/fork a headless `claude -p` session (sync or background) | `prompt`, `cwd`, `profile?`, `model?`, `permission_mode?`, `allowed_tools?`, `max_turns?`, `append_system_prompt?`, `resume_session_id?`, `fork_session?`, `background?=false`, `timeout_seconds?=300` |
| `list_jobs` | List tracked background `start_session` jobs | `status_filter?` |
| `get_job` | Fetch status and output of a background job | `job_id`, `wait_seconds?=0` |
| `cancel_job` | Cancel a running background job (terminates its process group) | `job_id` |

*(Three additional app-only tools—`app_get_state`, `app_send_message`, and `app_clear_inbox`—are scoped with `visibility: ["app"]` for the `ui://cc-socks/app.html` panel.)*

## Headless Background Watcher (`cc-socks-mcp wait-inbox`)

While an MCP server instance is running, it binds an ephemeral `127.0.0.1` push server and writes a `0600` runtime pointer file under `${XDG_RUNTIME_DIR:-$TMPDIR}/cc-socks-mcp/peer-<peer_name>.json`.

```bash
cc-socks-mcp wait-inbox [--from <target>] [--since-seq <N> | --include-existing] [--timeout <sec>] [--peer-name <name>] [--json]
```

- **Default behavior:** Waits for the next *new* message arriving after the request starts (`since_seq = -1` resolved atomically on the server). Pass `--include-existing` (or `--since-seq 0`) to return immediately if unread messages are already buffered.
- **Exit codes:** `0` when a matching message arrives, `124` on timeout, `1` if the MCP server is not running or unreachable, `2` on invalid CLI arguments or config.

## Installation

### Run directly with `uvx`

```bash
uvx --from git+https://github.com/hokanosekai/cc-socks-mcp cc-socks-mcp
```

### Install globally with `uv tool install`

```bash
uv tool install git+https://github.com/hokanosekai/cc-socks-mcp
```

### Editable local install (for development)

```bash
git clone https://github.com/hokanosekai/cc-socks-mcp.git
cd cc-socks-mcp
uv tool install --editable .
```

## Generic MCP Client Configuration

Add `cc-socks-mcp` to any stdio MCP client configuration (`mcp_config.json`, Claude Desktop, etc.). Pointing `command` at an installed `cc-socks-mcp` binary avoids package-manager output ever touching stdout:

```json
{
  "mcpServers": {
    "cc-socks": {
      "command": "cc-socks-mcp",
      "env": {
        "CC_SOCKS_CLAUDE_BIN": "claude",
        "CC_SOCKS_PEER_NAME": "my-orchestrator",
        "CC_SOCKS_DEFAULT_PERMISSION_MODE": "acceptEdits"
      }
    }
  }
}
```

## Antigravity Plugin Installation

This repository is itself a ready-to-install Antigravity plugin (`plugin.json`, `mcp_config.json`, `skills/`, `rules/`, and `assets/` live at the repository root).

### Direct install from GitHub (recommended)

Install directly with the Antigravity CLI:

```bash
agy plugin install https://github.com/hokanosekai/cc-socks-mcp
```

Or clone directly into your global Antigravity plugins directory:

```bash
git clone https://github.com/hokanosekai/cc-socks-mcp.git ~/.gemini/config/plugins/cc-socks
```

The default root [`mcp_config.json`](mcp_config.json) runs `cc-socks-mcp` via `uvx --from git+https://github.com/hokanosekai/cc-socks-mcp cc-socks-mcp` with zero separate Python installation.

### Local development / custom launcher install

If you want faster startup (via an installed binary) or machine-local `CC_SOCKS_CLAUDE_BIN` / `CC_SOCKS_PROFILES` overrides without dirtying the git checkout:

```bash
uv tool install --editable .
make install-antigravity-plugin
```

Then edit `~/.gemini/config/plugins/cc-socks/mcp_config.json` (subsequent `make install-antigravity-plugin` runs preserve an existing `mcp_config.json`).

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `CC_SOCKS_CLAUDE_DIR` | `$CLAUDE_CONFIG_DIR` or `~/.claude` | Root Claude Code data directory containing `sessions/`, `projects/`, and `history.jsonl`. |
| `CC_SOCKS_CLAUDE_BIN` | `claude` | Path or command name of the Claude Code CLI binary. |
| `CC_SOCKS_PROFILES` | `{}` | Optional JSON object mapping profile names to CLI flag arrays prepended to `claude` invocations (e.g. `{"work":["--settings","..."]}`). |
| `CC_SOCKS_DEFAULT_PROFILE` | *(unset)* | Optional default profile name (must exist in `CC_SOCKS_PROFILES`). |
| `CC_SOCKS_PEER_NAME` | `cc-socks-mcp` | Peer name advertised in `<claude_dir>/sessions/<pid>.json`. |
| `CC_SOCKS_SOCKET_DIR` | auto-detected | Socket directory; auto-detects from `$XDG_RUNTIME_DIR/cc-socks`, existing live session socket parent directory, or `/tmp/cc-socks-<uid>`. |
| `CC_SOCKS_REGISTER_PEER` | `true` | Register a local peer socket on startup (`true`/`false`) so live sessions can reply back directly. |
| `CC_SOCKS_DEFAULT_PERMISSION_MODE` | `acceptEdits` | Default `--permission-mode` for `start_session` (`default`, `acceptEdits`, `plan`, `dontAsk`, `bypassPermissions`). |

## Security & Safety Notes

- **Strict file permissions:** Peer Unix domain sockets, `.key` files, peer session registry `.json` files, and push-server runtime pointer files are created with `0600` permissions (and `0700` directories when created by the server).
- **Secret isolation:** Companion `.key` `peerToken` values and per-process loopback push-server tokens are held strictly in memory (or `0600` runtime pointer files for local CLI handoff) and are never logged, printed, or returned in tool payloads or error messages.
- **Loopback push server hardening:** The ephemeral HTTP server binds only `127.0.0.1:0`, validates loopback `Host` headers (`403` otherwise), and authenticates `?token=` with constant-time `hmac.compare_digest` (`401` otherwise).
- **Verbatim live injection:** `send_to_live_session` forwards your message verbatim and never bypasses interactive terminal approval prompts (`target_status: "waiting"` is surfaced on timeout).
- **Live-session fork guard:** Calling `start_session` with `resume_session_id` pointing to a currently live terminal automatically sets `fork_session=True` (`auto_forked: true`), and explicitly passing `fork_session=False` is rejected to prevent clobbering the active terminal.
- **Clean shutdown:** On EOF, `atexit`, `SIGTERM`, or `SIGINT`, the server terminates all running background `claude -p` process groups (`SIGTERM` followed by `SIGKILL` after a grace period) and removes its own `.sock`, `.json`, and `.key` files.

## Development

```bash
make test    # pytest -v
make lint    # ruff check src tests
make format  # ruff format src tests
```

## License

[MIT](LICENSE)
