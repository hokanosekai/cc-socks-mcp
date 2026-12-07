# Antigravity Plugin: `cc-socks`

Antigravity plugin bundle for [`cc-socks-mcp`](https://github.com/hokanosekai/cc-socks-mcp) — bridges Antigravity with live interactive Claude Code terminals (`cc-socks`, `peerProtocol: 1`) and headless `claude -p` subagents.

## Contents

- `plugin.json`: Antigravity plugin manifest (`cc-socks`).
- `assets/logo.svg`: Plugin icon.
- `rules/AGENTS.md`: Always-on safety and disambiguation guardrails.
- `skills/claude-sessions/SKILL.md`: Workflows for session discovery, transcript inspection, live peer messaging, and parallel background `start_session` jobs.
- `mcp_config.example.json`: Portable MCP server configuration template.

## Installation

1. Install the `cc-socks-mcp` binary locally (editable or from git):

   ```bash
   uv tool install --editable /path/to/cc-socks-mcp
   # or:
   uv tool install git+https://github.com/hokanosekai/cc-socks-mcp
   ```

2. Copy the plugin bundle into `~/.gemini/config/plugins/cc-socks/` (or run `make install-antigravity-plugin` from the repo root):

   ```bash
   mkdir -p ~/.gemini/config/plugins/cc-socks
   cp -r plugin.json README.md assets rules skills ~/.gemini/config/plugins/cc-socks/
   cp mcp_config.example.json ~/.gemini/config/plugins/cc-socks/mcp_config.json
   ```

3. Edit `~/.gemini/config/plugins/cc-socks/mcp_config.json` to set the absolute path to `cc-socks-mcp` (for example `~/.local/bin/cc-socks-mcp`), `CC_SOCKS_CLAUDE_BIN`, and any optional `CC_SOCKS_PROFILES` JSON mapping needed in your environment.
