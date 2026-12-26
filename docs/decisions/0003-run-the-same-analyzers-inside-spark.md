# Run the same analyzers inside Spark

Status: accepted
Date: 2026-12-26

## Context

The library had the name of Spark and states that merge like Spark partitions, but nothing that read a DataFrame. Spark
is published for Scala 2.13 only.

## Decision

Depend on the Scala 2.13 build of Spark, as `provided`, and run the existing analyzers with `mapPartitions`. Do not
translate them to SQL expressions: two implementations of each analyzer would have to agree forever. Uniqueness is the
exception, because its state does not fit in the driver.

## Consequences

- Both engines give the same report, and a test proves it.
- Rows become JVM objects, which is slower than Spark's own aggregations.
- A cluster needs the Scala 3 library next to the application.
