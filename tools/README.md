# Synthetic regression fixtures

`make_outage_fixture.py` generates synthetic GKG-like ZIP files, a manifest,
the expected record IDs and the intentionally absent timestamps. The input
contains no real GDELT records or downloaded news data. Run in an empty scratch
directory with a pre-created `fixtures` folder, then package the generated
files as the test fixture ZIP (manifest.txt, expected_ids.txt, absent_slots.txt,
and fixtures/). The 1,665-slot pattern is a simulated gap, not new archive
evidence. The shipped `tests/fixtures/outage.zip` is used directly by the offline
R regression test; Python is not a package dependency.
