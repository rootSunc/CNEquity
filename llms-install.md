# Install the CNEquity MCP server

Install CNEquity, create the offline sample, register the stdio server, and confirm the lake. Requires Python 3.11 or newer.

## 1. Install and initialize

Run this in an empty working directory:

```bash
python -m pip install cnequity
cne init --profile sample
```

The sample is synthetic and only suitable for an installation check. For market data, choose a real profile in the [quickstart](https://rootsunc.github.io/CNEquity/en/getting-started/quickstart/#init-scope).

## 2. Register the server

In the MCP client, register a stdio server:

- command: `cne`
- arguments: `["mcp", "--config", "/path/to/config.toml"]`

`cne mcp --print-config <client>` prints this registration with absolute paths filled in (`claude-code`, `codex`, `claude-desktop`, `cursor`, `gemini`, `windsurf`, `vscode`). Otherwise use the absolute config path printed by initialization. For the default sample, the config is `configs/cnequity.sample.toml` under the initialization directory.

## 3. Confirm

Call `describe_lake` to confirm the selected lake and its coverage.

The [MCP guide](https://rootsunc.github.io/CNEquity/en/query/mcp/) covers the client configuration and authenticated HTTP transport.
