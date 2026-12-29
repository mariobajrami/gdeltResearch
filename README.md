# gdeltResearch 0.3.0

**Auditable, memory-conscious access to GDELT 2.0 from R**

`gdeltResearch` retrieves and filters the official GDELT 2.0 Events, Mentions
and Global Knowledge Graph (GKG) file archive. It is intended for researchers
who need reproducible extracts or a local archive of selected metadata columns.

- No BigQuery account or API key. The core interface is written in base R.
- Plan network input before fetching, select metadata fields and language streams,
  verify file size and MD5, and process data in bounded batches.
- Compressed CSV extracts, source-level coverage records, exact-query resumption,
  UTF-8 output and optional Parquet conversion.
- Distinguish observed zero matches from incomplete or unprocessed days.

This independent MIT-licensed research package is not affiliated with or
endorsed by the GDELT Project. Version 0.3.0 adds an optional local DuckDB archive and preserves
the acquisition interface. The source repository is
[github.com/mariobajrami/gdeltResearch](https://github.com/mariobajrami/gdeltResearch).

## Install from a local source release

R >= 4.1.0; the core package does not compile C or C++ code. Download the source
archive, then choose the file when prompted:

```r
install.packages(file.choose(), repos = NULL, type = "source")
library(gdeltResearch)
packageVersion("gdeltResearch")
```

The exact tagged release can also be installed using
`remotes::install_github("mariobajrami/gdeltResearch@v0.3.0")` (requires
the optional remotes package). Install from CRAN after the package is accepted
and published there.

## Plan first; fetch only what you need

The endpoints provide compressed 15-minute archive files. The cost of the
original ZIP transfers still depends on the selected time range, even if a
metadata query matches very few rows. An official manifest may be large.
Choose a persistent catalog directory explicitly to reuse the manifests; refresh
it when you need newer source entries.

```r
library(gdeltResearch)

# Network input in bytes and decimal GB (downloads the official index if needed)
gdelt_plan("2026-12-26", "2026-12-26", tables = "gkg",
           streams = "eng", cache_dir = "GDELT_catalog")

# One day of English-stream metadata. Literal OR matching is exploratory.
result <- gdelt_search(
  from = "2026-12-26", to = "2026-12-26",
  table = "gkg", streams = "eng",
  terms = c("Rome", "Roma"),
  fields = "V2Locations",
  mode = "any",
  columns = c("GKGRECORDID", "DATE", "DocumentIdentifier",
              "V2Locations", "V2Tone"),
  cache_dir = "GDELT_catalog",
  output_dir = "Rome_example",
  workers = 2L
)
gdelt_daily(result$output_dir)
gdelt_coverage(result$output_dir, detail = TRUE)
gdelt_files(result$output_dir)
```

Both English and machine-translated streams are enabled by default. Choose
`streams = "eng"` for a smaller English-only extract. To require all terms,
use `mode = "all"`. Fields are matched across the selected columns; neither
mode is validated entity resolution. Literal substring matches may be
ambiguous. For geographic analysis, retain the original location field and independently
validate the place names and geographic codes; a substring match is not a
verified location assignment.

```r
gdelt_schema("gkg")
gdelt_schema("events")
gdelt_schema("mentions")

# Exact CAMEO actor country filter; not a full-text news query
italy <- gdelt_search("2026-12-26", "2026-12-26", table = "events",
  filters = list(Actor1CountryCode = "ITA"),
  output_dir = "Italy_events", cache_dir = "GDELT_catalog")
```

## Coverage and reproducibility

Each successful UTC day × stream creates a compressed CSV and a receipt with
the source catalog/row counts, output size and checksum. The package checks
each original source ZIP against the advertised size and MD5. Re-run precisely
the same query in the same output directory to reuse completed groups;
`verify_existing = TRUE` verifies existing output hashes. Never run multiple
R sessions writing to the same output directory. New query terms, selected
fields or dates require a separate output directory. Refreshing a catalog
that conflicts with an already completed group is an error, not an overwrite.

`workers` controls **concurrent HTTP transfers**, not parser CPU cores
(1–8, default 2). Use fewer workers if the connection or upstream service
becomes unstable. Use values above two only deliberately and within provider
capacity and usage terms. Detectable HTTP rate limits or access refusals stop
acquisition rather than retrying or continuing to another group. Each batch is processed sequentially and temporary ZIP files
are removed. The amount of network data is unchanged by the batch size.

`gdelt_daily()` distinguishes `matches` on observed files from
`full_day_matches`, which is only available for all 96 nominal 15-minute
slots in a stream with no malformed TSV rows. A genuinely processed zero-hit
day is zero; an unavailable or incomplete day cannot be silently interpreted
as zero attention. `continue_on_error = TRUE` records failed groups in
`errors.csv`; inspect this log and rerun after resolving the source or network
problem. A historically failed group can later be successfully resumed.

Source TSV rows are parsed without locale-dependent transcoding. Invalid
UTF-8 source bytes are represented by hexadecimal escape tokens such as
`<f1>` (not a guessed character); `invalid_utf8` reports affected rows
and is NA for older receipts that did not track this count. Strict schema
checking is enabled by default. Source file names and checksums identify the
original inputs, but extracts are not raw ZIP backups.

A GKG row is a metadata record, not necessarily a unique article. This is not a
full-text search interface. The metadata date and batch timestamp should not
be silently equated with the date of the underlying event or real-time
availability. Treat translation and English counts as separate streams until
a justified deduplication method is applied. Document research filters,
coverage, denominator and publication-date decisions.

## Multi-query acquisition

When studying several places, the same source archive can be scanned once for
all named queries. Query-specific matches are written with a `.query_id` column.
A source record can match more than one query: never add counts across queries
as if they measured unique news documents.

```r
x <- gdelt_latest(tables = "gkg")
d <- as.Date(x$day, "%Y%m%d")
queries <- list(
  Rome = list(terms = c("Rome", "Roma"), fields = "V2Locations"),
  Madrid = list(terms = "Madrid", fields = "V2Locations"),
  Paris = list(terms = "Paris", fields = "V2Locations")
)
res <- gdelt_search_multi(min(d), max(d), queries, table = "gkg",
  catalog = x, output_dir = "Cities_multi",
  columns = c("GKGRECORDID", "DATE", "DocumentIdentifier",
              "V2Locations", "V2Tone"),
  workers = 2L)
gdelt_daily(res$output_dir)
gdelt_multi_coverage(res$output_dir, detail = TRUE)
res$transfer
```

All queries share the same source selection; each supports its own fields,
literal or regex terms, any/all mode and exact filters. Use separate output
directories for different queries. The metadata example uses exploratory OR
matching. Validate geographic identifiers and distinguish ambiguous place names before drawing conclusions.

### Resume and cache

Multi-query acquisition retains verified compressed checkpoints for completed
source files if a daily group is interrupted. The day is finalized and its
checkpoints removed only after the combined output and receipt are committed.
`gdelt_multi_files(output_dir, include_partial = TRUE)` includes checkpoint
extracts for unfinished groups; the normal file list includes finalized
daily extracts only. Daily coverage statuses distinguish catalog not loaded,
not listed, unprocessed, interrupted, checkpointed, partial source coverage
and complete days. Missing source coverage remains NA for full-day counts.

For a new query on the same input files, an **optional** local cache can avoid
repeated ZIP transfers. Set `raw_cache_dir = "My_GDELT_cache"` and
`cache_max_gb = 2` in the multi-query call. Only the dedicated managed
subdirectory's GDELT ZIP files are automatically evicted, oldest access first.
The default keeps no raw ZIPs. The limit covers cached ZIP bytes (not
temporary transfer batches or output). Do not use the same managed cache
from concurrent R sessions. `res$transfer` reports validated source bytes
from network/cache/checkpoints, not actual traffic including retries or
index downloads.

## Optional Parquet output

If installed, the optional R package Arrow enables local Parquet conversion.
The conversion reads one daily extract at a time; it is intended for filtered,
manageable daily files rather than arbitrarily large unfiltered outputs.

```r
install.packages("arrow")
gdelt_parquet("Rome_example", "Rome_parquet", compression_level = 6)
```

Selected columns are initially stored as character values so identifiers and
leading zeros are retained. The converted files do not reconstruct upstream
ZIP containers. Existing Parquet outputs are not overwritten.

## Validation

- Real English-stream day, 26 December 2026: 96 files, 50,164 scanned rows,
  no malformed rows, two reported UTF-8 anomalies. The same filtered counts were
  reproduced in the author's Windows R session and a Linux R 4.5.0 session.
  Download speed depends on upstream service and local bandwidth.
- Offline synthetic outage: 1,665 intentionally missing slots, partial and
  complete zero-hit days, valid empty member, simulated listed-file failure,
  resume vs serial processing. All 79 expected matching record IDs reproduced
  exactly, with no silent missing-to-zero conversion. This is a fixture, not a
  reanalysis of historic GDELT observations.
- GitHub Actions: R CMD check --as-cran on Linux (release and devel),
  Windows and macOS returned Status: OK. Arrow was installed on the Windows
  runner and the conditional Parquet round-trip test passed. The checks
  excluded the reference manual build, vignettes and CRAN incoming remote
  checks; Arrow was not tested on Linux/macOS. A separate Linux R-devel
  CRAN preflight verified the PDF and HTML manual, with only the expected
  new-submission note.
- Earlier live pilot, 27 December 2026: 6 source files, 6,795 records
  (Events 1,332; Mentions 3,405; GKG 2,058) across both streams; zero
  malformed rows. Metadata filter results exactly matched separate local
  filtering of the corresponding extracts and the author's Windows session.
  The two invalid UTF-8 rows were reported and retained. These
  were snapshot files, not complete daily counts.
- Historical GKG regression, 13 June 2018: all 93 listed English-stream
  ZIPs checked against the manifest (1,087,854,500 compressed bytes),
  275,437 logical metadata records, six multiline records reconstructed
  (seven extra physical lines), zero malformed records. Multi-query
  matches agreed exactly with independent filtering and the author's Windows
  run. Three nominal slots were not listed; no full-day count was inferred.
  Reused receipts from older readers retain unknown raw-stream audit status.
  The current reader preserves literal 0xff bytes for the encoding audit.

## Data and citation

Original data: [GDELT Project](https://www.gdeltproject.org/data.html).
Consult the [Event 2.0 codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)
and [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf).
This package does not bundle archive data and its MIT software licence
does not confer rights to material retrieved from third-party news sources.

To cite the software: `citation("gdeltResearch")`. Cite the GDELT Project
separately as the original data source.

Project conception, research requirements and empirical testing: Mario
Bajrami. Software development assisted by OpenAI ChatGPT. The author is the designated maintainer.

### Long historical jobs

Use the actual listed source sizes, not an extrapolation from calendar days. Estimate from a representative measured benchmark.

```r
gdelt_estimate("2018-01-01", "2026-12-27",
  benchmark_bytes = 210245798, benchmark_seconds = 160.22,
  streams = "eng", cache_dir = "GDELT_catalog")
```

The estimate is approximate, excludes catalog preparation and assumes constant throughput. In `gdelt_search_multi()`, use `progress = TRUE`, `progress_every = 10L` for progress, select only required output columns, and turn off the optional raw ZIP cache for a single-pass acquisition. The extracted files and checkpoints remain resumable.

Historical GKG Extras fields occasionally contain line breaks. The reader now rejoins tab-free continuation lines only when the previous row has the expected schema, a GKG record ID, and an open PAGE_* element closed by the continuation, optionally followed by complete PAGE_* elements. Other unexpected widths remain strict errors by default. Coverage reports reconstructed logical rows and extra physical lines, with older receipt values marked unknown.

With continue_on_error enabled, a source parsing error leaves that source unfinished but allows the rest of the group to be processed. The group remains incomplete and its verified checkpoints can be resumed later.

## Optional local SQL archive with DuckDB and Parquet

This version adds a DuckDB/Parquet backend, preserving the existing
acquisition interface. First download **all rows of useful
metadata columns** for a short period. Later ask unrelated SQL questions
about those retained columns with no data downloads.

```r
install.packages(c("DBI", "duckdb"))
library(gdeltResearch)
gdelt_lake_build("2025-06-01", "2025-06-02", "city_lake",
  columns = c("GKGRECORDID", "DATE", "DocumentIdentifier",
              "V2Locations", "V2Themes", "V2Tone"),
  streams = "eng", workers = 2, memory_limit = "512MB")
gdelt_lake_query("city_lake",
  'SELECT ".source_day" AS day, count(*) AS records FROM gdelt
   WHERE contains(lower("V2Locations"), lower(?))
   GROUP BY 1 ORDER BY 1', params = list("Rome"))
gdelt_lake_coverage("city_lake")
```

Choose the fields before ingestion; excluded fields are not locally
searchable. These are exploratory text matches, not a geocoded count or
unique articles. Each stored source batch is immutable and checksummed.
Do not start a multiyear build until you have measured disk needs and source
throughput on a representative period. SQL does not scan GDELT files that
were never acquired. Automatic DuckDB extension installation and autoloading
are disabled. Use trusted local SQL; the view is not a security sandbox.


### Incremental refresh and direct result export

Append only newly listed ZIPs, including new
slots in a partially acquired date, and write query results to disk without
bringing all rows into R.

```r
gdelt_lake_refresh("2025-06-02", "2025-06-03", "city_lake")
gdelt_lake_export("city_lake",
  'SELECT * FROM gdelt WHERE contains(lower("V2Locations"), lower(?))',
  "madrid_records.parquet", params = list("Madrid"))
```

Refresh obtains a fresh official manifest (or use a complete supplied catalog
snapshot for the selected dates). Old ZIPs are never downloaded again when
their source receipts remain valid. Missing or changed source listings are
rejected rather than silently revised. Existing v1 local archives are safely
upgraded on refresh; the original marker is saved as lake-v1.rds and prior
Parquet files are unchanged. Use version 0.3.0 or a compatible later version for upgraded
archives (older versions reject the v2 format). Pending deltas are not queried;
the coverage table distinguishes partial acquisition from complete days.
Parquet preserves SQL types; compressed CSV may lose type/null semantics.
The export does not return all data into R; the engine can still need RAM
and temporary disk space. Never overwrite an existing export.


### Faster native Parquet acquisition and repeated query sessions

Verified source ZIP metadata are processed
in bounded blocks into native Parquet checkpoints, bypassing daily gzip
recompression. Legacy verified CSV checkpoints remain usable. For repeated
queries, keep a session open, or compute several aggregates in one scan.

```r
s <- gdelt_lake_open("city_lake")
gdelt_lake_sql(s,
  'SELECT count(*) FILTER (WHERE contains(lower("V2Locations"), lower(?))) AS Rome,
          count(*) FILTER (WHERE contains(lower("V2Locations"), lower(?))) AS Paris
   FROM gdelt', params = list("Rome", "Paris"))
gdelt_lake_close(s)
```

Open sessions are fixed snapshots; close and reopen after refreshing the
archive. This is a local engine, not a BigQuery service. Acquisition and
query speed depend on disk, network, processor, fields and source volume.
