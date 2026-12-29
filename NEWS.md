# gdeltResearch 0.3.0

- Add an optional DuckDB SQL archive with compressed daily Parquet partitions,
  immutable source catalogs, coverage metadata, restart and zero-network reuse.
- Incrementally append new sources without rewriting base partitions; keep
  restartable delta receipts, safely migrate version-one archive metadata, and
  reject changed source listings without overwriting prior data.
- Parse verified ZIPs into native per-source Parquet checkpoints, avoiding
  intermediate daily gzip recompression; reuse valid legacy CSV checkpoints.
- Reuse an open DuckDB snapshot for repeated queries; directly export SQL results
  to Zstandard Parquet or compressed CSV without materializing rows in R,
  including parameterized filters.
- Default to two concurrent HTTP transfers and stop acquisition on detectable
  access restrictions or rate-limit responses without automatic retries.
- Disable automatic DuckDB extension installation and autoloading; cap and
  restore Arrow CPU and I/O pools during optional Parquet conversion.
- Preserve the existing acquisition, encoding, coverage and resume interfaces.

# gdeltResearch 0.2.4

- Use geographic query examples and fictional names in synthetic regression fixtures. No changes to the retrieval, parsing, coverage or progress algorithms.

# gdeltResearch 0.2.3

- Support historical multiline Extras continuations that close the original PAGE_* element and include additional complete PAGE_* elements.
- When continue_on_error is enabled, continue processing other sources after a parsing error and retain their verified checkpoints; never finalize the failed group.
- Size raw read blocks to small ZIP members when appropriate.

# gdeltResearch 0.2.2 (development candidate)

- Read ZIP members in bounded raw blocks to preserve literal 0xff bytes (which unz/readLines can treat as EOF); track raw-byte audited sources.
- Recover verifiable multiline PAGE_* Extras elements in historical GKG input, retaining embedded newlines within quoted CSV fields. Keep other malformed rows subject to the existing strict policy.
- Record repaired logical rows and extra physical lines in the source ledger; old checkpoints remain compatible. Older repair counts are unknown (NA), with audited-source counts shown in summaries.

# gdeltResearch 0.2.1 (development candidate)

- Scan each official manifest once for the requested annual plans; use temporary disk partitions rather than retaining the entire history in memory.
- Add source-byte and elapsed-time based `gdelt_estimate()` and in-run multi-query progress/ETA.
- Evaluate literal OR patterns in one regular-expression pass per field; keep arbitrary regex semantics unchanged.
- Aggregate summarized coverage incrementally rather than retaining all source-level query ledgers.

# gdeltResearch 0.2.0 (development candidate)

- Add named multi-query retrieval, one ZIP acquisition and parse per source, with per-query outputs and coverage.
- Save checksum-verified per-source checkpoints and merge finalized daily extracts. Resume an interrupted day at completed source boundaries.
- Add an optional size-limited ZIP cache with oldest-access eviction and per-call source-transfer counters.
- Distinguish listed, processed, absent, interrupted, checkpointed and partial/complete source coverage.

# gdeltResearch 0.1.3

- Prepare author and maintainer metadata, package citation and English documentation for a prospective public release.
- Add a deterministic offline regression test for missing slots, a failed listed transfer, empty data members and exact record-ID parity after resume.
- Add conditional Parquet round-trip test when Arrow is installed. No GDELT archive data is bundled.

# gdeltResearch 0.1.2

- Locale-independent UTF-8 reading and writing; invalid source bytes escaped as hexadecimal tokens rather than turning a TSV row into a malformed record. Source-level invalid_utf8 counts affected rows.
- Existing receipts remain readable; previous encoding counts are unknown (NA).

# gdeltResearch 0.1.1

- Bounded concurrent libcurl download batches (workers = 4; 1–8), with individual size and MD5 validation and sequential retry of failed sources.
- Faster row parsing and matching; compatible with existing 0.1.0 query receipts.

# gdeltResearch 0.1.0 (private alpha)

- Direct access to the GDELT 2.0 Events, EventMentions and GKG file indexes.
- Date-range plan, latest manifest, source schemas, literal or regex metadata matching, exact filters and column selection.
- Sequential verified downloads, chunked TSV parsing, daily gzip CSV extracts, source receipts and coverage-aware daily counts.
- Optional Arrow conversion to Parquet/Zstandard (not yet integration-tested).
- No network calls in automated package examples or unit tests. Live tests on recent and historical files are supplemental.

