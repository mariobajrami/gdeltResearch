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
