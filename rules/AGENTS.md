# Claude Code Sessions (`cc-socks`) Guardrails

- Prefer `cc-socks` MCP tools (`list_live_sessions`, `list_saved_sessions`, `read_session_transcript`, `send_to_live_session`, `read_inbox`, `open_cc_socks_panel`, `start_session`, `list_jobs`, `get_job`, `cancel_job`) over shell `claude` commands, which may hit terminal sandbox limits or conflict with interactive sessions.
- Never print, log, echo, or expose `.key` file contents, `peerToken` values, or loopback push-server `token` values in tool output, files, or chat messages.
- When a live session target name is ambiguous across multiple active terminals, ask the user to clarify (or inspect `list_live_sessions` PIDs, `session_id`s, and `cwd` values to confirm) instead of guessing.
- Always ask for explicit user confirmation before elevating `start_session` `permission_mode` to `bypassPermissions`, unless the user explicitly requested it.
