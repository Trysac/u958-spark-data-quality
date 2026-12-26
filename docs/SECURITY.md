# Security & Threat Model

`spark-data-quality` processes potentially untrusted CSV strings and schema definitions in memory. The library itself opens no connections or files. With `SparkVerification` it runs jobs in the Spark session it receives, with the permissions of that session.

## Controls

- **Input Size Limitation**: `CsvSource.fromString` enforces a limit of 8,388,608 bytes. Inputs exceeding this throw `DataQualityException('input_too_large')`.
- **Memory Exhaustion**: 
  - `UniquenessAnalyzer` caps distinct value counts at 1,000,000; exceeding this throws `DataQualityException('state_too_large')`.
  - `InMemoryMetricsRepository` limits storage to 10,000 entries; exceeding this throws `DataQualityException('repository_full')`.
- **Regular Expressions**: patterns run with `java.util.regex` over every value. Do not take them from people you do not trust: some take exponential time.
- **Spark Versions**: the build replaces the libraries of Spark 4.3.0 that have known vulnerabilities. A cluster uses the ones it has installed.
- **Error Sanitization**: `DataQualityException.sanitizeSnippet` truncates all untrusted inputs (column names, regex patterns, values) included in error messages to 200 characters, preventing large-payload log injection.

## Defended Threats

- Denial of Service via malicious CSV input size.
- Denial of Service via unbounded state growth (uniqueness maps, metric repository).
- Log injection via overlong error messages.
