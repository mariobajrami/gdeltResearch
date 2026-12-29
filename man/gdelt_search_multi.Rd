\name{gdelt_search_multi}
\alias{gdelt_search_multi}
\alias{gdelt_multi_coverage}
\alias{gdelt_multi_daily}
\alias{gdelt_multi_files}
\title{Acquire many GDELT metadata queries in one archive scan}
\description{Download each selected source ZIP once, process its rows in
bounded chunks, and evaluate several named metadata queries independently.
Keep verified per-source checkpoints until a compressed daily extract is
committed. Optionally keep compressed upstream ZIPs in a size-limited,
user-selected cache to reuse them across different queries.}
\usage{
gdelt_search_multi(from, to, queries,
  table = c("gkg", "events", "mentions"), columns = NULL,
  streams = c("eng", "translation"), output_dir,
  cache_dir = file.path(output_dir, "catalog"), refresh = FALSE,
  chunk_rows = 2000L, strict = TRUE, retries = 3L, timeout = 300,
  delay = 0.15, continue_on_error = FALSE, verify_existing = TRUE,
  catalog = NULL, workers = 2L, raw_cache_dir = NULL, cache_max_gb = 2,
  progress = TRUE, progress_every = 10L)
gdelt_multi_coverage(output_dir, detail = FALSE)
gdelt_multi_daily(output_dir)
gdelt_multi_files(output_dir, include_partial = FALSE)
}
\arguments{
\item{from, to}{Inclusive UTC source file dates, as ISO date strings or Date objects.}
\item{queries}{Named list of query specifications. Names must be unique,
nonempty identifiers without tab or newline characters. Each specification is
a list with optional \code{terms}, \code{fields}, \code{mode} (\code{"any"}
or \code{"all"}), \code{regex} and \code{filters}, as in
\code{gdelt_search()}. An empty query selects every valid row. All queries
use one table, date range and stream selection.}
\item{table}{Core GDELT table.}
\item{columns}{Common output columns; NULL retains all schema fields. Every
matched row gains \code{.query_id}, \code{.source_file} and
\code{.source_stream}.}
\item{streams}{English (eng) and machine-translated (translation) source streams.}
\item{output_dir}{Dedicated directory for the multi-query acquisition.}
\item{cache_dir}{Local cache of official catalog manifests.}
\item{refresh}{Refresh source manifests. The first selection for each year is
frozen in a local plan; a changed plan requires a different output directory.}
\item{chunk_rows}{Number of input records parsed at a time.}
\item{strict}{If TRUE, stop a source on malformed TSV column counts.
Invalid UTF-8 bytes are separately counted and escaped rather than discarded.}
\item{retries, timeout}{Maximum download attempts (one to ten) and minimum timeout in seconds.}
\item{delay}{Seconds to wait between bounded download batches.}
\item{continue_on_error}{If TRUE, record failed groups and continue other
groups; on source parsing errors, also process remaining sources within that group. The failed group is not finalized. Completed source checkpoints are retained. Rerun the same query to
resume.}
\item{verify_existing}{Recheck MD5 for completed daily outputs when reusing them.
Per-source checkpoints are always verified before resuming/merging.}
\item{catalog}{Optional explicit bounded source catalog.}
\item{workers}{Number of concurrent HTTP transfers, from 1 to 8, default two. Parsing is
sequential.}
\item{raw_cache_dir}{Optional explicitly chosen directory; the package creates
and manages a subdirectory named gdeltResearch-zip-cache. NULL (default)
does not retain raw ZIPs. Do not share a managed cache between simultaneous
R sessions. Only official-named ZIPs in that managed cache are subject to
automatic least-recently-used eviction.}
\item{cache_max_gb}{Maximum size of the managed cached ZIP files in decimal GB.
Temporary downloads and filtered extracts are additional to the cache cap.
Files larger than the cap are not retained.}
\item{progress}{Display total catalog source bytes and approximate remaining processing time.}
\item{progress_every}{Report progress after this many successful daily/stream groups (also first and final group).}
\item{detail}{Return source-level per-query ledger instead of summarized
coverage.}
\item{include_partial}{If TRUE, also return verified checkpoint extracts from
unfinished source groups. Default FALSE returns finalized daily extracts only.}
}
\value{
\code{gdelt_search_multi()} invisibly returns a list containing
\code{output_dir}, completed \code{files}, per-query \code{coverage},
\code{failed_groups}, \code{transfer} and \code{progress} (planned and completed source files/bytes, elapsed processing seconds). The latter counts successfully
verified source inputs from network, cache or completed output/checkpoints
during this call (bytes are original advertised ZIP sizes, not exact network
traffic including errors/retries or manifest transfers).
\code{gdelt_multi_coverage()} returns per-source or daily per-query observed
counts, including checkpoints.
\code{gdelt_multi_daily()} returns query-by-day-by-stream coverage, including
dates with no listed or processed files, and explicit status labels.
\code{gdelt_multi_files()} lists final files, optionally unfinished checkpoints.
}
\details{
Detectable HTTP access refusals or rate limits stop acquisition without retry, even when continuation after source errors is enabled. Respect upstream access conditions and resume only later if allowed.

Detectable HTTP access refusals or rate limits stop acquisition without retry, even when continuation after source errors is enabled. Respect upstream access conditions and resume only later if allowed.
Source ZIP members are read in bounded raw blocks, preserving literal 0xff bytes for the UTF-8 audit rather than treating them as EOF. Source ledgers include raw_stream_audited; summarized raw_audited_files counts inputs processed with this reader. Older receipts remain readable, but their raw-byte audit is unknown; rebuild a publication-grade historical extract if full raw-byte audit is required. Historical GKG records may contain line breaks in the final Extras field. A tab-free continuation is joined only when an otherwise valid record ends with an open PAGE_* element and the continuation closes that same tag, optionally followed by other complete PAGE_* elements. Embedded line breaks are kept as LF within quoted CSV fields. Other malformed lines still follow the strict/malformed policy. Source ledgers include multiline_records and multiline_extra_lines; older receipts are retained with unknown (NA) counts, and summaries report known counts plus multiline_audited_files. Summarized counts do not imply older records were audited. 
Official manifests are scanned once across years to create frozen annual plans; temporary catalog partitions are removed on exit. Approximate ETA is based on bytes processed in successful groups during this call; it is not a promise, excludes plan preparation, and may be affected by cached data and reused outputs.
Each source is downloaded once per acquisition even when many queries match.
A row matching multiple named queries is emitted once per matching query with
its query identifier. Do not sum record counts or source bytes across queries
as if they were unique source records or separate transfers.
Re-running exactly the same configuration skips completed groups and resumes
from verified individual source checkpoints inside interrupted groups.
A new query/date range uses a different output directory. If one transfer
fails inside a simultaneous batch, successfully processed earlier source
checkpoints are retained, but merely downloaded unprocessed files in that
batch may be transferred again. A complete day has all 96 nominal slots
and zero malformed records; the original stream-specific coverage limitations
still apply. \code{gdelt_coverage()} and \code{gdelt_daily()} also dispatch
to multi-query coverage for multi-query output directories. Keep permission
and storage limits of the optional raw ZIP cache in mind. The default does
not keep raw ZIPs. Cache eviction is by last use, not data significance.
}
\seealso{\code{\link{gdelt_search}}, \code{\link{gdelt_schema}}, \code{\link{gdelt_plan}}}
\examples{
\dontrun{
x <- gdelt_latest(tables = "gkg")
d <- as.Date(x$day, "%Y%m%d")
queries <- list(
  Rome = list(terms = c("Rome", "Roma"), fields = "V2Locations"),
  Madrid = list(terms = "Madrid", fields = "V2Locations")
)
res <- gdelt_search_multi(min(d), max(d), queries, catalog = x,
  columns = c("GKGRECORDID", "DATE", "DocumentIdentifier", "V2Locations"),
  output_dir = "city_metadata")
gdelt_daily(res$output_dir)
res$transfer
}
}
