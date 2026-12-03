# Investdatar MCP adapter

Optional, local stdio adapter. It does not require Vox, open a network
listener, or make provider requests. Install Node.js 20 or later and
Investdatar 0.1.8 or later in an R library visible to `Rscript`, then run
`npm ci` in this directory. The adapter is not installed by the R package.

Register the server with your MCP client's local server settings:

```json
{
  "mcpServers": {
    "investdatar": {
      "command": "/absolute/path/to/node",
      "args": ["/absolute/path/to/investdatar/agents/mcp/server.mjs"],
      "env": {
        "INVESTDATAR_MCP_CONFIG": "/absolute/path/to/investdatar_config.yaml"
      }
    }
  }
}
```

Without that override, the adapter uses `INVESTDATAR_CONFIG` from the
environment or R startup environment. If needed, set `INVESTDATAR_RSCRIPT`
to the absolute path of your R executable for scripts, and `R_LIBS_USER`
to your custom R library. R profile scripts are not run.

- `lookup_instrument`: exact stable ID or canonical symbol, no runtime
  configuration required.
- `sync_status`: latest logged run for one supported provider. Reports
  missing configuration, missing directory, and no readable log separately.
  No run parameters, paths, or raw error strings are returned.
- `read_completed_daily_bars`: catalog-backed daily Yahoo series only, with
  optional inclusive `from` and `to`, and an exclusive UTC `as_of` cutoff.
  Returns the latest 50 qualifying rows by default, up to 250. The response
  preserves cached row provenance when present and reports truncation.
  A completed row may still have missing values. The tool caps its output
  but the R cache reader may load the whole local dataset for that symbol.

Results contain `schema_version: 1`. Missing data does not trigger a fetch.
Registry edits, synchronization, repair, trading, and credential access are
not exposed. Use only trusted local configuration and caches, and remember
that an MCP client may forward returned data to a remote model.

Run `npm test` to verify the stdio interface with a temporary cache fixture.
