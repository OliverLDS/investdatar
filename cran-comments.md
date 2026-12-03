## Submission

This updates investdatar from 0.1.5 to 0.1.8. It adds official data
providers and optional endpoint access metadata, and improves cache
synchronization, diagnostics, and provider failure reporting. A small
Markdown guide for agent-assisted use of the public R APIs is included as
documentation. The optional MCP adapter is not included in the tarball.

As requested after the previous submission, the DESCRIPTION text now
spells out "large language model (LLM)".

## R CMD check results

The same source tarball was used for all release checks:

* GitHub Actions (2026-12-03): `R CMD check --as-cran --no-manual`
  passed on Linux, macOS, and Windows with R 4.6.2, and on Linux with
  R-devel. All four checks had zero errors, warnings, and notes.
  https://github.com/OliverLDS/investdatar/actions/runs/47009359111
* Win-Builder (2026-12-03): Status OK on both Windows R 4.6.2 and
  Windows R-devel (r90926), including the manual builds.
  https://win-builder.r-project.org/Oa6550ojLiMB/00check.log
  https://win-builder.r-project.org/z60fOedexd9F/00check.log

## Test isolation

Provider HTTP requests in tests use mocked bindings or local fixtures.
Examples requiring external APIs are guarded. The package respects user
configuration for local cache paths; tests use temporary paths.

## Downstream dependencies

The CRAN package index did not list reverse dependencies for 0.1.5.
