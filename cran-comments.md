# Initial CRAN submission — preparation (not submitted)

## Test environments
- Local Linux, R 4.5.0: preliminary R CMD check --as-cran Status: OK.
- GitHub Actions Linux (release and devel), macOS (release), Windows (release): all four Status: OK in run 52157020905; Arrow installed and conditional Parquet round-trip passed on Windows. Arrow unavailable on other runners and conditional tests skipped. Manual, vignettes and incoming remote checks excluded.
- Author's Windows RStudio session: actual English GKG daily extract for 26 December 2026 exactly reproduced Linux counts, and 27 December 2026 English/translated GKG snapshot matched all counts, source hashes and UTF-8 diagnostics.
- Offline regression tests include synthetic encoding errors, an empty member, intentionally absent 1,665 slots, interrupted listed transfer, resumed/serial comparison (79 expected unique IDs).
- Final live 27 December pilot: 6 official ZIPs, three core tables and both streams, 6,795 records, zero malformed TSV rows, two reported UTF-8 rows retained; independent local filter and checksum-verified resume agreement.
- Pending before submission: final public URL check and full CRAN preflight, including manual where available and incoming remote checks.

## Notes for maintainers
This is an initial submission of an independent research-oriented GDELT extraction package. It does not claim to be the first R interface to GDELT. Its contribution is a bounded-memory, source-checksum-verified, resumable workflow with explicit observed-file coverage, missing versus zero distinction, and encoding diagnostics. Core downloads occur only when users invoke retrieval functions; examples and automated tests are offline. workers refers to bounded simultaneous HTTP transfers, with sequential parsing; no parallel R workers. Source data are not bundled; fixtures are synthetic. Optional Parquet conversion preserves text identifiers.
