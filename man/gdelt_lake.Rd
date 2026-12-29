\name{gdelt_lake_build}
\alias{gdelt_lake_build}
\alias{gdelt_lake_refresh}
\alias{gdelt_lake_query}
\alias{gdelt_lake_coverage}
\alias{gdelt_lake_export}
\alias{gdelt_lake_open}
\alias{gdelt_lake_sql}
\alias{gdelt_lake_close}
\title{Build, refresh, query and export a local GDELT metadata archive}
\description{Optional DuckDB backend. Download all metadata rows
for selected columns once, retain immutable Zstandard-compressed Parquet
partitions with source receipts, add newly listed source ZIPs and run repeat
SQL queries locally. Export results directly to disk. This is not a hosted
BigQuery service.}
\usage{
gdelt_lake_build(from, to, lake_dir, table = c("gkg", "events", "mentions"),
  columns = NULL, streams = "eng", catalog = NULL,
  cache_dir = file.path(lake_dir, "catalog"), refresh = FALSE,
  workers = 2L, chunk_rows = 2000L, continue_on_error = FALSE,
  verify_existing = TRUE, memory_limit = "512MB", threads = 2L)
gdelt_lake_refresh(from, to, lake_dir, catalog = NULL,
  cache_dir = file.path(lake_dir, "catalog"), workers = 2L,
  chunk_rows = 2000L, continue_on_error = FALSE, verify_existing = TRUE,
  memory_limit = "512MB", threads = 2L)
gdelt_lake_coverage(lake_dir, from = NULL, to = NULL, streams = NULL,
  verify = FALSE)
gdelt_lake_query(lake_dir, sql, from = NULL, to = NULL, streams = NULL,
  params = NULL, memory_limit = "512MB", threads = 2L,
  max_rows = 100000L, verify = FALSE)
gdelt_lake_open(lake_dir, from = NULL, to = NULL, streams = NULL,
  memory_limit = "512MB", threads = 2L, verify = FALSE)
gdelt_lake_sql(session, sql, params = NULL, max_rows = 100000L)
gdelt_lake_close(session)
gdelt_lake_export(lake_dir, sql, output_file,
  format = c("parquet", "csv.gz"), from = NULL, to = NULL,
  streams = NULL, params = NULL, memory_limit = "512MB",
  threads = 2L, verify = FALSE, checksum = TRUE)
}
\arguments{
\item{from,to}{Inclusive UTC acquisition dates. Supply both, or neither when querying or exporting.}
\item{lake_dir}{A new empty directory or compatible existing local archive. Refresh requires an existing archive.}
\item{table}{One GDELT table.}
\item{columns}{Metadata columns to retain (default all). Other columns cannot be recovered locally.}
\item{streams}{English source files (default), translation files, or both when building. Query and export default to the archive's streams.}
\item{catalog}{Optional validated GDELT catalog snapshot. For refresh it must contain the full chosen day/stream listing, including all previously planned ZIPs. Do not pass only the newest ZIP.}
\item{cache_dir}{Directory for the source manifest cache.}
\item{refresh}{When building, refresh the source manifest. A different listing for an existing base partition is rejected; use gdelt_lake_refresh to append safely.}
\item{workers}{Number of simultaneous HTTP transfers, from 1 to 8, default two.}
\item{chunk_rows}{Positive source-parser batch size.}
\item{continue_on_error}{Retain valid checkpoints and continue after failed day/stream partitions. Detectable access refusals and rate limits always stop acquisition. Detectable access refusals and rate limits always stop acquisition.}
\item{verify_existing,verify}{Recompute partition MD5 on reuse, query or export, in addition to checking sizes and receipts.}
\item{memory_limit}{DuckDB engine memory budget, not a hard limit on the R process or disk usage.}
\item{threads}{One or two engine threads.}
\item{session}{An open local archive session returned by gdelt_lake_open.}
\item{sql}{Trusted local SELECT or WITH query using the temporary view named gdelt. This is not a sandbox for untrusted SQL.}
\item{params}{Optional list of DBI query parameters.}
\item{max_rows}{Explicit maximum number of rows fetched into R. Aggregate, filter or export larger results.}
\item{output_file}{New output path ending in .parquet or .csv.gz. Existing files are not overwritten. Use a directory outside the archive.}
\item{format}{Zstandard-compressed Parquet or gzip-compressed CSV. Parquet preserves SQL types; CSV is for interchange.}
\item{checksum}{Compute an MD5 checksum of the completed export.}
}
\details{
Detectable HTTP access refusals or rate limits stop acquisition without retry, even when continuation after source errors is enabled. Respect upstream access conditions and resume only later if allowed.

Detectable HTTP access refusals or rate limits stop acquisition without retry, even when continuation after source errors is enabled. Respect upstream access conditions and resume only later if allowed.

The archive retains every parsed row for the chosen columns, preserving source
codes and empty strings as text. It adds .source_file, .source_stream and
.source_day (UTC acquisition date, YYYYMMDD, not necessarily event date).
The canonical source parser verifies the manifest checksums and preserves
audited encoding escapes and supported multiline records. Malformed sources
are not silently omitted. Rows are metadata records, not unique news articles.

Use one writer at a time; a lock protects an archive under construction.
The builder retains package-managed staging checkpoints on interruption
and removes only generated completed staging extracts after verifying Parquet.
New sources are appended as bounded blocks to a temporary DuckDB table
and stored in native per-source Parquet checkpoints before finalizing a
base or delta partition. Verified legacy CSV checkpoints are still reused.

Refresh downloads the current official source manifest unless a full catalog
snapshot is supplied. It adds only previously unseen source ZIPs, in
immutable delta partitions, and resumes unfinished checkpoints. A previously
planned name, size, checksum or other metadata that is missing or changed
causes refresh to refuse that day/stream; it does not overwrite prior data.
An existing version-one archive is upgraded by preserving the old metadata
marker in lake-v1.rds and writing a version-two marker. No base data are
rewritten. Earlier versions cannot read the upgraded format; thereafter use
version 0.3.0 or a compatible later version for that archive. Use a new archive if
the source listing is revised rather than expanded.

A zero in a query against incomplete coverage is not a full-day zero.
Coverage distinguishes complete, partial_source_coverage, partial_acquisition
(some listed batches unfinished), pending, not_listed, and not_requested.
Query results have a gdelt_coverage attribute; exports include the coverage
table in their returned information. Query and export use the same immutable
partition snapshot. Query dates prune files before the engine runs SQL.
For more than one query, gdelt_lake_open creates one snapshot and reusable
DuckDB connection, gdelt_lake_sql executes queries on that connection, and
gdelt_lake_close releases it. A session does not see later refresh batches
until reopened. For many counts use one SQL statement with several FILTER
aggregates to avoid repeated scans. Automatic extension installation and autoloading are disabled. Use trusted
local SQL only; the engine is not a security sandbox.
Export uses DuckDB COPY rather than returning all result rows to R; export
size and the engine's temporary spill space still require sufficient disk.
CSV may not preserve SQL type/null semantics; use Parquet for typed results.

First ingestion still requires downloading source archives; retained data,
temporary batches, and engine spill files require disk space.
The amount depends on selected columns and observed data, not a fixed ratio.
Optional DBI and duckdb (version 2.0.1 or later) are required.
}
\value{
Builder and refresh invisibly return archive path, partition and transfer
metrics, and a coverage table; refresh reports newly planned sources.
Coverage returns a data frame. Query returns a data frame with a
gdelt_coverage attribute. Rows exceeding max_rows raise an error rather
than being silently truncated. Export invisibly returns filename, format,
row count, byte count, checksum if requested, and coverage, not result rows. Open returns a session; SQL returns a data frame with coverage, and close invisibly returns TRUE.
}
\examples{
\dontrun{
gdelt_lake_build("2025-06-01", "2025-06-02", "city_lake",
  columns = c("GKGRECORDID", "DATE", "DocumentIdentifier", "V2Locations",
              "V2Themes", "V2Tone"), workers = 2)
gdelt_lake_refresh("2025-06-02", "2025-06-03", "city_lake")
gdelt_lake_coverage("city_lake")
rome <- gdelt_lake_query("city_lake",
  'SELECT ".source_day" AS day, count(*) AS records
   FROM gdelt WHERE contains(lower("V2Locations"), lower(?))
   GROUP BY 1 ORDER BY 1', params = list("Rome"))
attr(rome, "gdelt_coverage")
session <- gdelt_lake_open("city_lake")
gdelt_lake_sql(session,
  'SELECT count(*) FILTER (WHERE contains(lower("V2Locations"), lower(?))) AS Rome,
          count(*) FILTER (WHERE contains(lower("V2Locations"), lower(?))) AS Paris
   FROM gdelt', params = list("Rome", "Paris"))
gdelt_lake_close(session)
gdelt_lake_export("city_lake",
  'SELECT * FROM gdelt WHERE contains(lower("V2Locations"), lower(?))',
  "rome_records.parquet", params = list("Rome"))
}
}
