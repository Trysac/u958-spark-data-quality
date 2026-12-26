# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `SparkVerification`, which runs the checks over a Spark `DataFrame`.
- Added Deequ-style partitioned data quality analyzers, fluent Check DSL, RFC 4180 CsvSource, InMemoryMetricsRepository with RelativeRateOfChange and ZScore anomaly detection, and deterministic JSON/Markdown reports.
- Initial project structure from the factory utility template.

### Fixed

- Two patterns, or two sets of allowed values, on the same column shared one metric, and a check could be compared with the
  value of the other. The second is now reported as `patternMatch(column) #2`.

### Changed

- A partition is read in batches of 8,192 rows instead of being loaded whole.
