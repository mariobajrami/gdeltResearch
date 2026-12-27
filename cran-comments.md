# Initial CRAN submission — preparation (not submitted)

## Package and validation
gdeltResearch 0.2.3 is an independent, MIT-licensed R interface to official GDELT 2.0 core archive manifests and ZIPs. It adds memory-bounded scanning, named multi-query retrieval, checksum-verified per-source resumption, explicit file coverage and missing-versus-zero semantics, UTF-8 byte handling and conservative recovery of verified GKG multiline Extras records. No claim is made that this is the first R interface to GDELT.

- Automated offline tests cover the three core tables, encoding, literal and regex filters, absent slots, empty source members, source failure, partial-file resumption, bounded raw caching, multi-query parity, historical multiline fragments, literal 0xff and approximate planning/ETA.
- Linux (release and devel), Windows (release, including Arrow/Parquet), and macOS (release) R CMD check --as-cran tests are run. The separate Linux devel preflight includes PDF and HTML manuals and CRAN incoming checks. Arrow is optional.
- Historical real-data audit, 13 June 2018: 93 listed English GKG files, 1,087,854,500 advertised compressed bytes, 275,437 logical metadata records, six multiline records reconstructed (seven extra physical lines), zero malformed records. Three example queries returned 747/182/526 matches, matching independent filtering and a Windows run after resuming 64 source checkpoints. Three of the nominal 96 intervals were absent from the source catalog. Results are metadata record matches, not unique article counts.
- Earlier real-data pilots included 26 December 2026 English GKG and 27 December 2026 snapshots of all three core tables and both streams. No GDELT archive data are bundled; regression fixtures are synthetic.

## Notes for maintainers
This is an initial submission. The core interface is base R; downloads occur only when users invoke the retrieval functions, not during automated tests or ordinary examples. The workers option controls bounded concurrent HTTP transfers (not parallel R CPU workers); source parsing is sequential. Third-party retrieved content remains subject to its own rights and provenance.
