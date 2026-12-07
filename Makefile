.PHONY: test lint format install-antigravity-plugin

PLUGIN_DIR ?= $(HOME)/.gemini/config/plugins/cc-socks

test:
	uv run --extra dev pytest -v

lint:
	uv run --extra dev ruff check src tests

format:
	uv run --extra dev ruff format src tests

install-antigravity-plugin:
	mkdir -p "$(PLUGIN_DIR)"
	rm -rf "$(PLUGIN_DIR)/assets" "$(PLUGIN_DIR)/rules" "$(PLUGIN_DIR)/skills"
	cp -r plugin.json README.md assets rules skills "$(PLUGIN_DIR)/"
	@if [ ! -f "$(PLUGIN_DIR)/mcp_config.json" ]; then \
		cp mcp_config.json "$(PLUGIN_DIR)/mcp_config.json"; \
		echo "Copied mcp_config.json to $(PLUGIN_DIR)/mcp_config.json -- customize command and env as needed."; \
	fi
