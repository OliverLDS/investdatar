## Submission

This updates investdatar from 0.1.5 to 0.1.7. It adds official data
providers and optional endpoint access metadata, and improves cache
synchronization, diagnostics, and provider failure reporting.

As requested after the previous submission, the DESCRIPTION text now
spells out "large language model (LLM)".

## R CMD check results

Local preflight on macOS (Intel), R 4.2.3, using the 0.1.7 source tarball:

* `R CMD check --as-cran --no-manual` with incoming remote and clock
  checks disabled: Status OK (914 passing assertions).
* Network-enabled run: incoming URL checks reported no invalid URLs;
  the clock check could not verify the current time. The run did not
  complete locally.

Before submission, record results from current R and R-devel, including
cross-platform checks of the final source tarball.

## Test isolation

Provider HTTP requests in tests use mocked bindings or local fixtures.
Examples requiring external APIs are guarded. The package respects user
configuration for local cache paths; tests use temporary paths.

## Downstream dependencies

The CRAN package index did not list reverse dependencies for 0.1.5.
