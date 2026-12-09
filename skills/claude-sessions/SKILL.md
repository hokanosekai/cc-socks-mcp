---
name: claude-sessions
description: Use when the user wants to inspect running or saved Claude Code sessions, read Claude Code transcripts, message a live Claude Code terminal over cc-socks, or spawn, resume, or fork headless Claude Code subagents in parallel.
---

# Claude Code Sessions (`cc-socks`)

Use the `cc-socks` MCP tools to coordinate across live interactive Claude Code terminals and headless `claude -p` subagents.

## 1. Discover Live vs. Saved Sessions

- **Live interactive terminals:** Call `list_live_sessions` (optionally with `cwd_filter`) to inspect currently active Claude Code terminals registered under `<claude_dir>/sessions/`.
  - Note `pid`, `session_id`, `name`, `cwd`, `status`, and `peer_protocol`.
  - If two live sessions share a `name` or ambiguous prefix, ask the user which `pid` or `session_id` they mean before sending a message.
- **Historical saved sessions:** Call `list_saved_sessions` with `query` (matches title, last prompt, `cwd`, git branch, or `session_id`), `cwd_filter`, and `limit` to locate past sessions on disk.

## 2. Read Context Before Messaging a Live Terminal

- Before injecting a message into a live terminal, call `read_session_transcript` with `target` (live `name`, `session_id`, or integer `pid`) and `tail: true` (adjust `limit`, `include_tools`, `max_chars_per_turn` as needed).
- This lets you verify what the live terminal is currently working on so your prompt aligns with its active context.

## 3. Message a Live Terminal (`send_to_live_session`)

- `send_to_live_session` delivers `message` **verbatim** over `peerProtocol: 1` Unix domain sockets with `priority` (`"next"` default, `"now"`, or `"later"`).
- **Prefer non-blocking or bounded waits for non-trivial work:**
  - Use `wait_for_reply: false` for fire-and-forget nudges or long-running tasks, then check progress with `read_inbox` and `read_session_transcript`.
  - Use `wait_for_reply: true` with a bounded `timeout_seconds` (e.g. `30`–`60`) for quick questions or short turns.
- **Interpret `reply_source`:**
  - `"peer_socket"`: The live Claude session replied directly to our peer socket inbox.
  - `"transcript"`: A new assistant turn was appended to the target session's `.jsonl` transcript.
  - `"timeout"`: No reply arrived within `timeout_seconds`. Check `target_status` — if it is `"waiting"`, the interactive terminal is likely paused on a permission or approval prompt in the user's terminal.
- Use `read_inbox` (with optional `from_target`, `since_seq`, `clear`) to collect peer socket replies sent asynchronously by live sessions.

## 4. Push Notifications & Auto-Wake

- **Interactive Side Panel (`open_cc_socks_panel`):**
  - Call `open_cc_socks_panel` (all arguments optional: `auto_wake`, `target_mode`: `"current"` or `"new"`) to open the live **Claude Sessions** MCP App side panel.
  - Streams incoming `cc-socks` messages in real time over an authenticated loopback SSE channel (with 2s polling fallback) and, when **Auto-wake conversation** is enabled in a conversation pane, automatically forwards new incoming peer messages into the current (or a new) conversation.
  - Note: In the global sidebar view where no conversation is attached, Auto-wake and **Send to chat** are disabled automatically while live inbox viewing and inline session replies remain active.
- **Headless Background Watcher (`cc-socks-mcp wait-inbox`):**
  - When delegating long-running work to a live terminal and wanting an automatic background wake-up without keeping a UI panel open, launch `cc-socks-mcp wait-inbox [--from <target>] [--since-seq <N>] [--include-existing] [--timeout <sec>] [--peer-name <name>] [--json]` as a background command (`WaitMsBeforeAsync=500`, `NotificationTimeoutSeconds=...`).
  - By default it waits for the next *new* message (`since_seq = -1` resolved atomically at wait start), prints the message and exits `0` when one arrives (immediately waking the conversation), or exits `124` on timeout.

## 5. Spawn, Resume, or Fork Headless Subagents (`start_session`)

- **New task or parallel fan-out:** Call `start_session` with `prompt` and `cwd`.
  - Set `background: true` to launch parallel subagents without blocking, then track them with `list_jobs`, `get_job(job_id, wait_seconds=...)`, and `cancel_job(job_id)`.
  - Specify `profile` only if profiles are configured in `CC_SOCKS_PROFILES` and the task requires a specific profile.
  - Leave `permission_mode` at its configured default (`acceptEdits`) or `"plan"`/`"dontAsk"`; never set `"bypassPermissions"` without explicit user confirmation.
- **Resuming or forking a session:** Pass `resume_session_id`.
  - If the session is currently live, `start_session` automatically sets `fork_session: true` (`auto_forked: true`) so the interactive terminal is never clobbered.
  - Passing `fork_session: false` for a live session is rejected; use `send_to_live_session` to talk to the active terminal instead.
