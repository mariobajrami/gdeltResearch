# Initial CRAN submission — preparation (not submitted)

gdeltResearch 0.3.0 is an independent, MIT-licensed R interface to official GDELT 2.0 archive metadata. It adds an optional DuckDB/Parquet local SQL archive with immutable, checksum-verified source checkpoints, incremental refresh, reusable query sessions, explicit coverage, and direct export. No GDELT data are bundled; regression fixtures are entirely synthetic. The core interface runs in base R.

## Check discipline

- Automated tests are offline and cover parsing and encoding, historical multiline repair, unavailable and empty source members, missing-versus-zero coverage, resumable downloads, multi-query parity, local DuckDB creation and refresh, immutable source checkpoints, SQL/export equivalence, and HTTP-refusal policy via synthetic responses.
- Default HTTP concurrency is two; automated examples and tests use no more than two. DuckDB uses one or two engine threads and disables automatic extension installation and autoloading.
- Retrieval and live API calls are user-initiated only, and ordinary examples and checks do not download data. Access refusals and rate-limiting responses stop acquisition when detectable.
- Optional dependencies are Arrow, DBI, and DuckDB (version 2.0.1 or later). Windows/macOS/R-devel and PDF-manual checks of this exact release candidate must be verified before an initial CRAN submission.

The prior public 0.2.4 release remains available on GitHub. No claim is made that this is the first R interface to GDELT or equivalent to a hosted SQL service. Source archives and retrieved metadata are subject to applicable provider and third-party rights.
