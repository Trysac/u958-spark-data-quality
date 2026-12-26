package io.github.trysac.spark_data_quality

import org.apache.spark.sql.functions.{col, count, lit, sum, when}
import org.apache.spark.sql.types.*
import org.apache.spark.sql.{Column, DataFrame, Row}

/** Runs [[Check]]s and [[AnomalyCheck]]s over an Apache Spark `DataFrame`.
  *
  * The executors compute the state of each partition and the driver merges them, so the rows never
  * travel to the driver. Uniqueness is the exception: Spark groups the column itself, with a
  * shuffle, which has no limit of distinct values.
  */
object SparkVerification {

  /** Runs all `checks` and `anomalyChecks` against `data`, reading only the columns they name.
    *
    * Integer columns are read as `Int64`; floating-point and decimal ones as `Float64`; strings,
    * dates and timestamps as `Text`, in the time zone of the session; booleans as `Bool`. It starts
    * one Spark job for all the checks, plus one for each column whose uniqueness is asked.
    *
    * @param data
    *   the DataFrame to check; it is evaluated again in each job, so cache it when it is expensive
    * @param checks
    *   checks to evaluate
    * @param repository
    *   history of metrics, kept in the driver
    * @param key
    *   identifies this run in `repository`
    * @param anomalyChecks
    *   checks against the history
    */
  def run(
      data: DataFrame,
      checks: Seq[Check],
      repository: Option[MetricsRepository] = None,
      key: Option[ResultKey] = None,
      anomalyChecks: Seq[AnomalyCheck] = Nil,
  ): VerificationResult = {
    val columns = data.schema.fields.toVector.flatMap(field => read(field).map(field.name -> _))
    val schema = Schema(columns.map { case (name, (_, columnType)) => name -> columnType })
    val asked = checks.flatMap(_.constraints.map(_.analyzer)).flatMap(VerificationSuite.columnOf)
    asked.foreach(requireSupported(data, schema, _))

    val analyzers = VerificationSuite.plan(schema, checks, anomalyChecks)
    val (grouped, scanned) = analyzers.partition(isUniqueness)
    val named = scanned.flatMap(VerificationSuite.columnOf).toSet
    val used = columns.filter { case (name, _) => named.contains(name) }
    val metrics = scan(
      data.select(used.map { case (_, (column, _)) => column }*),
      Schema(used.map { case (name, (_, columnType)) => name -> columnType }),
      scanned,
    ) ++ grouped.map(analyzer => analyzer -> uniqueness(data, analyzer))

    VerificationSuite.evaluate(analyzers, metrics, checks, repository, key, anomalyChecks)
  }

  private def isUniqueness(analyzer: Analyzer): Boolean = analyzer match {
    case _: UniquenessAnalyzer => true
    case _                     => false
  }

  private def scan(
      data: DataFrame,
      schema: Schema,
      analyzers: Vector[Analyzer],
  ): Map[Analyzer, Double] =
    if (analyzers.isEmpty) Map.empty
    else {
      val zero = analyzers.map(_.zeroState)
      val types = schema.columns.map(_._2)
      val states = data.rdd
        .mapPartitions { rows =>
          Iterator(VerificationSuite.scan(rows.map(cells(_, types)), schema, analyzers))
        }
        .fold(zero)(VerificationSuite.merge(analyzers, _, _))
      analyzers
        .zip(states)
        .map { case (analyzer, state) =>
          analyzer -> analyzer.metricUntyped(state)
        }
        .toMap
    }

  private def cells(row: Row, types: Vector[ColumnType]): Vector[Cell] =
    types.zipWithIndex.map { case (columnType, i) =>
      if (row.isNullAt(i)) Cell.Null
      else
        columnType match {
          case ColumnType.Text    => Cell.Text(row.getString(i))
          case ColumnType.Int64   => Cell.Int64(row.getLong(i))
          case ColumnType.Float64 => Cell.Float64(row.getDouble(i))
          case ColumnType.Bool    => Cell.Bool(row.getBoolean(i))
        }
    }

  private def uniqueness(data: DataFrame, analyzer: Analyzer): Double = {
    val value = VerificationSuite.columnOf(analyzer).map(quoted).getOrElse(lit(None.orNull))
    val once = when(col("n") === 1L, 1L).otherwise(0L)
    val row = data
      .select(value.as("value"))
      .where(col("value").isNotNull)
      .groupBy("value")
      .agg(count(lit(1)).as("n"))
      .agg(sum(once), sum("n"))
      .head()
    if (row.isNullAt(1)) {
      throw DataQualityException(
        "empty_dataset",
        s"Cannot compute ${analyzer.metricName} when column has 0 non-null rows",
      )
    }
    row.getLong(0).toDouble / row.getLong(1).toDouble
  }

  /** How to read a column, or `None` when its type has no equivalent. */
  private def read(field: StructField): Option[(Column, ColumnType)] = {
    val column = quoted(field.name)
    field.dataType match {
      case ByteType | ShortType | IntegerType | LongType =>
        Some((column.cast(LongType), ColumnType.Int64))
      case FloatType | DoubleType | _: DecimalType =>
        Some((column.cast(DoubleType), ColumnType.Float64))
      case DateType | TimestampType | TimestampNTZType | StringType =>
        Some((column.cast(StringType), ColumnType.Text))
      case BooleanType => Some((column, ColumnType.Bool))
      case _           => None
    }
  }

  private def requireSupported(data: DataFrame, schema: Schema, column: String): Unit =
    data.schema.fields.find(_.name == column).foreach { field =>
      if (!schema.columns.exists(_._1 == column)) {
        throw DataQualityException(
          "type_mismatch",
          s"Column '${DataQualityException.sanitizeSnippet(column)}' has the type " +
            s"${field.dataType.simpleString.take(100)}, which cannot be checked",
        )
      }
    }

  /** A column by its exact name, dots included. */
  private def quoted(name: String): Column = col(s"`${name.replace("`", "``")}`")
}
