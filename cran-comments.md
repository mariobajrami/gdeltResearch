# Prospective initial submission (draft; not submitted)

## Test environments
- Local Linux, R 4.5.0: preliminary `R CMD check --as-cran --no-manual --no-vignettes` (incoming remote checks and unavailable suggested packages excluded).
- User's Windows session: actual English GKG daily extract on 26 December 2026 yielded identical aggregate counts to Linux (110 matches / 50,164 rows; two invalid-UTF8 rows preserved, no malformed rows).
- Offline tests include deterministic synthetic UTF-8 data and a gap/interruption fixture.
- Pending: complete checks on current R release/devel, Windows and macOS, Arrow integration, manual/documentation checks and public repository link.

## Notes for maintainers
Initial package proposed for research-oriented extraction and reproducible coverage diagnostics. Core downloads only occur upon explicit invocation, not inside examples or tests. `workers` is bounded HTTP transfer concurrency; parsing is sequential. No GDELT data is bundled; test fixtures contain synthetic records only.
