## Submission

This updates investdatar from 0.1.5 to 0.1.8. It adds official data
providers and optional endpoint access metadata, and improves cache
synchronization, diagnostics, and provider failure reporting. A small
Markdown guide for agent-assisted use of the public R APIs is included as
documentation. The optional MCP adapter is not included in the tarball.

As requested after the previous submission, the DESCRIPTION text now
spells out "large language model (LLM)".

## R CMD check results

Local preflight on macOS (Intel), R 4.2.3:

* `R CMD check --as-cran --no-manual` on the 0.1.8 source tarball,
  with remote incoming and clock checks disabled: Status OK
  (920 passing assertions).

Record current R and R-devel checks, including Windows, on the final
source tarball before submission.

## Test isolation

Provider HTTP requests in tests use mocked bindings or local fixtures.
Examples requiring external APIs are guarded. The package respects user
configuration for local cache paths; tests use temporary paths.

## Downstream dependencies

The CRAN package index did not list reverse dependencies for 0.1.5.
