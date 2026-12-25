# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed
- `umf-ashlar` requires Python 3.11 or later.
- Removed committed run output, receipts and qualification packets, process-only tests and
  the one-off release workflows. CI is `ci.yml` (lint, tests on Python 3.11 and 3.13, wheel
  build with quickstart) and a nightly slow/Spark job.
- Removed the Databricks live-trial runners and checkers. The managed notebooks moved to
  `examples/databricks` and are labelled experimental.
- Removed the Truss 0.0.49-0.0.52 feed and port adapters that no live code imported.
- The microsite builds the UMF schema browser from npm and shows the released version in
  its footer. Innsigle page signing was dropped.
- README quickstart is run by CI (`scripts/quickstart.sh`).
- Added a tag-driven `release.yml` (build, fresh-venv smoke test, PyPI trusted publishing,
  GitHub Release).

### Removed
- The adapters for UMF SDK 0.5.8, 0.10.0 and 0.10.1: the Python options `sdk058_admission`,
  `sdk010_admission` and `sdk0101_admission`, and the same versions of `umf_sdk_version` in
  `publish_graph_pages`. Installations created with them (local installation profiles 0.2, 0.3
  and 0.4) no longer open; Ashlar 0.1.0 was the last version that opens them.
- The adapter for Weft 0.4.53.

### Fixed
- `configured_local_runtime._require` accepted no message although its callers pass one.
- Repaired test fixtures that had drifted from the code (delta4 metadata operation,
  existing-driver, configured-local runtime, read-only transport, A1 trial plan).

## [0.1.0] - 2026-11-03

First release, published as a GitHub release (not on PyPI).

- Delta property-graph tables, publication boundary, consumer read boundary and resolver contracts.
- Local Truss to Delta ingest with source and acknowledgement custody, and publication-bound Weft reads.
- Graph export for GraphFrames and PuppyGraph, with parallel edges and isolated nodes preserved.
- A Databricks serverless (Spark 4.2.0, Unity Catalog) publication profile, exercised once by hand
  and not by CI.
- Local cohort: Truss 0.0.55, UMF SDK 0.10.2, Weft 0.4.56.
