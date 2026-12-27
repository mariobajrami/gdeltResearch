# gdeltResearch

**Auditable, memory-conscious access to GDELT 2.0 from R**

`gdeltResearch` retrieves and filters the official GDELT 2.0 Events, Mentions
and Global Knowledge Graph (GKG) file archive. It is intended for researchers
who need reproducible extracts, rather than a local copy of the entire corpus.

- No BigQuery account or API key. The core interface is written in base R.
- Plan network input before fetching, select metadata fields and language streams,
  verify file size and MD5, and process data in bounded batches.
- Compressed CSV extracts, source-level coverage records, exact-query resumption,
  UTF-8 output and optional Parquet conversion.
- Distinguish observed zero matches from incomplete or unprocessed days.

This independent MIT-licensed research package is not affiliated with or
endorsed by the GDELT Project. Version 0.1.3 is a tested release candidate;
it is not yet available from CRAN. The source repository is
[github.com/mariobajrami/gdeltResearch](https://github.com/mariobajrami/gdeltResearch).

## Install from a local source release

R >= 4.1.0; the core package does not compile C or C++ code. Download the source
archive, then choose the file when prompted:

```r
install.packages(file.choose(), repos = NULL, type = "source")
library(gdeltResearch)
packageVersion("gdeltResearch")
```

After the source repository becomes public, it can also be installed using
`remotes::install_github("mariobajrami/gdeltResearch")` (requires the optional
remotes package). A CRAN installation command should only be used after CRAN
accepts and publishes the package.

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
  terms = c("Tesla", "Elon Musk"),
  fields = c("V2Persons", "V2Organizations"),
  mode = "any",
  columns = c("GKGRECORDID", "DATE", "DocumentIdentifier",
              "V2Persons", "V2Organizations", "V2Tone"),
  cache_dir = "GDELT_catalog",
  output_dir = "Tesla_example",
  workers = 4L
)
gdelt_daily(result$output_dir)
gdelt_coverage(result$output_dir, detail = TRUE)
gdelt_files(result$output_dir)
```

Both English and machine-translated streams are enabled by default. Choose
`streams = "eng"` for a smaller English-only extract. To require all terms,
use `mode = "all"`. Fields are matched across the selected columns; neither
mode is validated entity resolution. Literal substring matches may be
ambiguous. For research on co-mentions, retain the person/organization fields
and independently validate the entity-pair classification.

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
(1–8, default 4). Use fewer workers if the connection or upstream service
becomes unstable. Each batch is processed sequentially and temporary ZIP files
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

## Optional Parquet output

If installed, the optional R package Arrow enables local Parquet conversion.
The conversion reads one daily extract at a time; it is intended for filtered,
manageable daily files rather than arbitrarily large unfiltered outputs.

```r
install.packages("arrow")
gdelt_parquet("Tesla_example", "Tesla_parquet", compression_level = 6)
```

Selected columns are initially stored as character values so identifiers and
leading zeros are retained. The converted files do not reconstruct upstream
ZIP containers. Existing Parquet outputs are not overwritten.

## Validation

- Real English-stream day, 26 December 2026: 96 files, 50,164 scanned rows,
  110 Tesla/Musk matches using literal OR across V2Persons and V2Organizations,
  no malformed rows, two reported UTF-8 anomalies. The same counts were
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
  checks; Arrow was not tested on Linux/macOS.
- Final live pilot, 27 December 2026: 6 source files, 6,795 records
  (Events 1,332; Mentions 3,405; GKG 2,058) across both streams; zero
  malformed rows. Metadata filter results exactly matched separate local
  filtering of the corresponding extracts. GKG Tesla/Musk matches were
  3 English and 1 translated, exactly reproduced in the author's Windows
  session. The two invalid UTF-8 rows were reported and retained. These
  were snapshot files, not complete daily counts.

## Data and citation

Original data: [GDELT Project](https://www.gdeltproject.org/data.html).
Consult the [Event 2.0 codebook](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)
and [GKG 2.1 codebook](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf).
This package does not bundle archive data and its MIT software licence
does not confer rights to material retrieved from third-party news sources.

To cite the software: `citation("gdeltResearch")`. Cite the GDELT Project
separately as the original data source.

Project conception, research requirements and empirical testing: Mario
Bajrami. Software development assisted by OpenAI ChatGPT. Validated release candidate; the author is the designated maintainer.
