# spark-data-quality

Data quality checks for Apache Spark in Scala 3: declarative constraints, one pass over the data, anomaly detection against
earlier runs and JSON or Markdown reports. The same checks also run without Spark, over CSV or rows in memory.

## Problem

Data teams find nulls, duplicate keys, and out-of-range values only after a bad load has reached production, because validation logic often lives in ad hoc scripts or requires heavy distributed infrastructure (like a Spark cluster) even for simple validation. This makes running continuous quality checks expensive and difficult to integrate into CI/CD pipelines.

## Usage with Spark

```scala
import io.github.trysac.spark_data_quality.*

val orders = spark.read.parquet("orders")
val checks = Seq(
  Check(Level.Error, "orders").isUnique("order_id").isComplete("customer_id").hasMin("amount", Assertion.gte(0.0)),
  Check(Level.Warning, "codes").hasPattern("code", "ORD-[0-9]+", Assertion.gte(0.99)),
)
val result = SparkVerification.run(orders, checks)
println(Report.toMarkdown(result))
if (result.verificationStatus == VerificationStatus.Error) sys.exit(1)
```

Only the columns that the checks name are read, and the rows stay in the executors. Spark is a `provided` dependency.
Spark brings the Scala 2.13 library, so a cluster also needs the Scala 3 one:

```bash
spark-submit --jars scala3-library_3-3.9.0.jar,scala-library-3.9.0.jar --class ... app.jar
```

## Usage without Spark

```scala
import io.github.trysac.spark_data_quality.*

val schema = Schema(Vector("order_id" -> ColumnType.Text, "amount" -> ColumnType.Float64))
val csv = "order_id,amount\nORD-1,25.50\nORD-2,40.00\n"
val source = CsvSource.fromString(csv, schema)
val check = Check(Level.Error, "orders")
  .isUnique("order_id")
  .hasMin("amount", Assertion.gte(0.0))
val result = VerificationSuite.run(source, Seq(check))
println(Report.toJson(result))
```

## Public API Summary

- **Analyzers**: `SizeAnalyzer`, `CompletenessAnalyzer`, `UniquenessAnalyzer`, `MinAnalyzer`, `MaxAnalyzer`, `MeanAnalyzer`, `PatternMatchAnalyzer`, `IsContainedInAnalyzer`.
- **Spark**: `SparkVerification.run` does the same over a `DataFrame`.
- **Verification**: `VerificationSuite.run` evaluates constraints and anomaly checks in a single pass.
- **Reporting**: `Report.toJson` and `Report.toMarkdown` generate deterministic outputs.
- **Anomalies**: `RelativeRateOfChange` and `ZScore` strategies via `AnomalyCheck`.
- **Repository**: `InMemoryMetricsRepository` maintains historical metrics.
- **Errors**: `DataQualityException` reports specific error codes: `'unknown_column'`, `'type_mismatch'`, `'invalid_regex'`, `'csv_syntax'`, `'input_too_large'`, `'state_too_large'`, `'insufficient_history'`, `'repository_full'`, `'empty_dataset'`.

## Why not Deequ?

Deequ is written for Scala 2 and always needs Spark. This library is for Scala 3, runs the same checks with or without
Spark, and writes the same report for the same data. Deequ has many more analyzers and stores its metrics; this one keeps
them in memory unless you implement `MetricsRepository`.

## Limits

- Tested with Spark 4.3.0 and Java 21, in local mode and in a standalone cluster.
- Decimals are compared as doubles. Arrays, maps, structs and binary columns cannot be checked.
- Without Spark, uniqueness holds up to a million distinct values. With Spark it has no limit, but costs a shuffle.
- There are no approximate analyzers, and `isContainedIn` compares numbers by their text (`1.0`, not `1`).

See [docs/SECURITY.md](docs/SECURITY.md) for security considerations.
