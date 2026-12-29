\name{gdeltResearch}
\alias{gdeltResearch}
\alias{gdelt_schema}
\alias{gdelt_catalog}
\alias{gdelt_latest}
\alias{gdelt_plan}
\alias{gdelt_estimate}
\alias{gdelt_search}
\alias{gdelt_files}
\alias{gdelt_coverage}
\alias{gdelt_daily}
\alias{gdelt_parquet}
\title{Reproducible access to the GDELT 2.0 core tables}
\description{Read the official GDELT 2.0 file manifests, estimate network transfer, filter metadata in bounded chunks and save compressed extracts with source-level coverage. No BigQuery account is required.}
\usage{
gdelt_schema(table = c("gkg", "events", "mentions"))
gdelt_catalog(from, to, tables = c("events", "mentions", "gkg"),
  streams = c("eng", "translation"),
  cache_dir = file.path(tempdir(), "gdeltResearch"),
  refresh = FALSE, retries = 3L, timeout = 300)
gdelt_latest(tables = c("events", "mentions", "gkg"),
  streams = c("eng", "translation"), retries = 3L, timeout = 60)
gdelt_plan(from, to, tables = c("events", "mentions", "gkg"),
  streams = c("eng", "translation"),
  cache_dir = file.path(tempdir(), "gdeltResearch"), refresh = FALSE)
gdelt_estimate(from, to, benchmark_bytes, benchmark_seconds,
  tables = "gkg", streams = "eng",
  cache_dir = file.path(tempdir(), "gdeltResearch"), refresh = FALSE)
gdelt_search(from, to, table = c("gkg", "events", "mentions"),
  terms = character(), fields = NULL, mode = c("any", "all"),
  regex = FALSE, filters = list(), columns = NULL,
  streams = c("eng", "translation"), output_dir,
  cache_dir = file.path(output_dir, "catalog"), refresh = FALSE,
  chunk_rows = 2000L, strict = TRUE, retries = 3L, timeout = 300,
  delay = 0.15, continue_on_error = FALSE, verify_existing = FALSE,
  catalog = NULL, workers = 2L)
gdelt_files(output_dir)
gdelt_coverage(output_dir, detail = FALSE)
gdelt_daily(output_dir)
gdelt_parquet(output_dir, parquet_dir, compression_level = 6L)
}
\arguments{
\item{table, tables}{A table or vector of core table names.}
\item{from, to}{Inclusive UTC file dates, as ISO date strings or Date objects. These are batch dates, not necessarily event or publication dates.}
\item{streams}{English (eng) and machine-translated (translation) file streams.}
\item{cache_dir}{Directory for cached public manifests. Existing manifests are reused unless refreshed.}
\item{refresh}{Download current manifests instead of reusing cache.}
\item{benchmark_bytes, benchmark_seconds}{Verified source ZIP bytes and elapsed seconds from a representative full-processing benchmark. Estimate assumes constant byte throughput; excludes catalog acquisition and cannot guarantee wall-clock duration.}
\item{retries, timeout}{Maximum download attempts (one to ten) and minimum timeout in seconds.}
\item{terms}{Character strings to locate in extracted metadata; empty selects all rows subject to other filters.}
\item{fields}{Schema columns searched for terms; NULL uses table-specific defaults.}
\item{mode}{Match any or all terms across the selected fields.}
\item{regex}{If TRUE, interpret terms as Perl regular expressions; otherwise case-insensitive literal substrings.}
\item{filters}{Named list of case-sensitive exact values; OR within a field, AND between fields and term matching.}
\item{columns}{Output field names. NULL retains all original fields; provenance columns are always added.}
\item{output_dir}{User-selected query output location. Use one directory per query and date range.}
\item{chunk_rows}{Number of input records parsed at a time.}
\item{strict}{If TRUE, stop the group on an unexpected column count; if FALSE, count and exclude malformed rows. Invalid UTF-8 source bytes are escaped as <xx> without discarding the row and tracked separately.}
\item{delay}{Seconds to wait between bounded download batches.}
\item{continue_on_error}{Record failed groups and continue with other groups. Failures are reported and not treated as zeros.}
\item{verify_existing}{Recompute the digest of already completed output before reusing it.}
\item{catalog}{Optional explicit catalog subset, useful for bounded pilots and reproducibility. Only listed files are processed.}
\item{workers}{Number of simultaneous libcurl transfers, 1 to 8. Default 2; use 1 for sequential downloads. Every source is still verified individually.}
\item{detail}{Return source-level ledger rather than daily totals.}
\item{parquet_dir}{Separate destination for optional Parquet conversion.}
\item{compression_level}{Zstandard compression level passed to Arrow (version 7.0.0 or later). Conversion caps Arrow CPU and I/O pools at two and restores the caller settings.}
}
\value{\code{gdelt_schema} returns column names. \code{gdelt_catalog} and \code{gdelt_latest} return source metadata. \code{gdelt_plan} summarises download sizes. \code{gdelt_estimate} adds estimated processing seconds, hours and days based on the supplied benchmark. \code{gdelt_search} invisibly returns output directory, file paths, coverage and a failed group count; writes one gzip CSV and receipt per successful day per stream. \code{gdelt_files} lists completed extracts. \code{gdelt_coverage} and \code{gdelt_daily} return coverage and record-count summaries, respectively. \code{gdelt_parquet} invisibly returns the converted files' parent directory.}
\details{
Detectable HTTP access refusals or rate limits stop acquisition without retry, even when continuation after source errors is enabled. Respect upstream access conditions and resume only later if allowed.

Detectable HTTP access refusals or rate limits stop acquisition without retry, even when continuation after source errors is enabled. Respect upstream access conditions and resume only later if allowed.
Source ZIP members are read in bounded raw blocks, preserving literal 0xff bytes for the UTF-8 audit rather than treating them as EOF. Source ledgers include raw_stream_audited; summarized raw_audited_files counts inputs processed with this reader. Older receipts remain readable, but their raw-byte audit is unknown; rebuild a publication-grade historical extract if full raw-byte audit is required. Historical GKG records may contain line breaks in the final Extras field. A tab-free continuation is joined only when an otherwise valid record ends with an open PAGE_* element and the continuation closes that same tag, optionally followed by other complete PAGE_* elements. Embedded line breaks are kept as LF within quoted CSV fields. Other malformed lines still follow the strict/malformed policy. Source ledgers include multiline_records and multiline_extra_lines; older receipts are retained with unknown (NA) counts, and summaries report known counts plus multiline_audited_files. Summarized counts do not imply older records were audited. The package uses the GDELT metadata rather than a complete full-text search of news articles. It does not infer a zero for missing or unprocessed files. The daily indicator treats a full day as 96 unique scheduled 15-minute slots per stream, without malformed rows; even this is file coverage, not comprehensive media coverage or unique articles. Counts should be interpreted by table and stream. For long periods use the plan first. GKG can require terabytes of network transfer even when very few rows are ultimately retained. All output fields are initially UTF-8 text, retaining identifiers and leading zeros. Invalid UTF-8 bytes are escaped as hexadecimal <xx> tokens, and invalid_utf8 counts affected source rows, not bytes; old receipts have NA because they did not measure this. The original source remains identifiable via the filename and checksum. Escape tokens are not a claim that the original character was known. Each grouping is transactional; resume by running the same query. Never run multiple instances against the same directory. Parquet conversion requires optional Arrow and reads one daily result at a time.}
\references{GDELT Project: \url{https://gdeltproject.org/data.html}. GDELT Event 2.0 Codebook: \url{https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf}. GKG 2.1 Codebook: \url{https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf}.}
\examples{
length(gdelt_schema("gkg"))
\dontrun{
gdelt_plan("2026-01-01", "2026-01-02", tables = "gkg")
r <- gdelt_search("2026-01-01", "2026-01-02", table = "gkg",
    terms = c("Rome", "Roma"),
    fields = "V2Locations",
    columns = c("GKGRECORDID", "DATE", "DocumentIdentifier", "V2Locations", "V2Tone"),
    output_dir = "gdelt_rome")
gdelt_daily(r$output_dir)
}
}
