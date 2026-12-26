# Testing

## Running

Tests are executed via `sbt test`.

## Policy

- **Coverage**: Statement coverage must remain at or above 80% (monitored via scoverage).
- **Determinism**: Tests must rely solely on in-memory operations. No network, no wall clock, and no reliance on execution order.
- **Properties**: Invariants (e.g., commutativity of state merges, idempotency of reports) are validated using property-based testing via `munit.ScalaCheckSuite`.
- **Errors**: Negative testing is mandatory for all `DataQualityException` scenarios, asserting both the code and the message content.

## Layout

- `src/test/scala/`: Contains test suites. Each domain component (`Analyzer`, `VerificationSuite`, `CsvSource`, etc.) has its own `*Suite.scala` class.
- `src/test/resources/fixtures/`: Contains small CSV fixtures for parser validation and regression testing.

## Spark

`SparkVerificationSuite` starts a local Spark with two threads and checks, among other things, that 500 random rows give
the same report as the engine in memory with 1, 7 and 600 partitions.

Run by hand on 2026-12-26: two million rows in a standalone cluster of Spark 4.3.0 with two executors, submitted with the
`--jars` of the README. Every metric had its known value.
