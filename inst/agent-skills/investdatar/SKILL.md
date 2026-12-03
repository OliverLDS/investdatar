---
name: investdatar
description: Discover investment and macroeconomic datasets, inspect cached data and synchronization status, and read completed market bars using Investdatar's public R APIs.
---

# Investdatar

Use the installed Investdatar package. No Vox, MCP server, or network access
is needed for local reads. Use the user's existing configuration (normally
`INVESTDATAR_CONFIG`); don't display its contents or request credentials for
local reads. If a source is unconfigured, report that rather than inventing
a cache location.

## Find and read a dataset

- For instrument identity, use
  `investdatar::get_instrument_catalog(schema_version = "1.1.0")`.
  Match a stable `instrument_id` or `canonical_symbol`. Resolve the provider
  identifier from the corresponding list-column before calling a cache reader.
- For other providers, consult `help(package = "investdatar")` and the
  provider's registry and local reader help. Use local readers first;
  names beginning with `get_source_data_` generally fetch from the provider.
- For completed daily Yahoo bars, call
  `investdatar::get_completed_local_quantmod_OHLC(label = yahoo_id, as_of = cutoff)`,
  where `yahoo_id` is `provider_identifiers.yahoo` from the matching record.
  For example, the canonical symbol `EUR/USD` maps to Yahoo's `EURUSD=X`.
  The UTC cutoff excludes rows dated on or after that date; it does not
  guarantee finite OHLC. Preserve row-level `source` when present. Use an
  explicit cutoff and date range for reproducible analysis.

## Check freshness

Resolve the configured directory with
`investdatar::get_source_data_path(source, create = FALSE)` and read the
latest applicable batch log with
`investdatar::get_latest_sync_run(source_id, local_path)`. Use
`investdatar::is_sync_run_successful(run)` and inspect the summary for
degraded-cache outcomes. A missing log is not a failed run, and the latest
run time is not the latest observation date. Report them separately.

`investdatar::get_endpoint_access()` reports advisory access settings, not
live reachability. Don't mark caches fresh based on those settings.

Keep routine inspection read-only. Ask before syncing, repairing, or editing
registries. Report which source, date window, and row limits you used.
