package io.github.trysac.spark_data_quality

import scala.collection.mutable.LinkedHashSet

/** Outcome status of an individual constraint. */
enum ConstraintStatus {

  /** The metric satisfied the assertion. */
  case Success

  /** The metric violated the assertion. */
  case Failure
}

/** Overall verification status of a [[Check]] or [[VerificationResult]]. */
enum VerificationStatus {

  /** Every constraint and anomaly check succeeded. */
  case Success

  /** At least one `Level.Warning` check failed, and no `Level.Error` check failed. */
  case Warning

  /** At least one `Level.Error` check failed. */
  case Error
}

/** Evaluation result of a single [[Constraint]] within a [[Check]].
  *
  * @param checkName
  *   name of the enclosing [[Check]]
  * @param constraint
  *   canonical constraint description (e.g. `"completeness(email) >= 0.999"`)
  * @param status
  *   `Success` or `Failure`
  * @param value
  *   raw computed metric value
  */
final case class ConstraintResult(
    checkName: String,
    constraint: String,
    status: ConstraintStatus,
    value: Double,
)

/** Evaluation result of a [[Check]].
  *
  * @param check
  *   the evaluated check definition
  * @param status
  *   status of this check (`Success`, `Warning`, or `Error`)
  * @param constraintResults
  *   per-constraint outcomes in declaration order
  */
final case class CheckResult(
    check: Check,
    status: VerificationStatus,
    constraintResults: Vector[ConstraintResult],
)

/** Complete result of [[VerificationSuite.run]].
  *
  * @param status
  *   overall verification status (`"Success"`, `"Warning"`, or `"Error"`)
  * @param checkResults
  *   per-check outcomes
  * @param constraintResults
  *   flattened per-constraint outcomes across all checks and anomaly checks
  * @param metrics
  *   map from canonical metric name to raw computed `Double` value
  */
final case class VerificationResult(
    status: String,
    checkResults: Vector[CheckResult],
    constraintResults: Vector[ConstraintResult],
    metrics: Map[String, Double],
) {

  /** Typed enum representation of [[status]]. */
  def verificationStatus: VerificationStatus = VerificationStatus.valueOf(status)
}

/** Executes data quality [[Check]]s and [[AnomalyCheck]]s against a [[DataSource]] in a single pass
  * per partition.
  */
object VerificationSuite {

  /** Rows held in memory at a time while a partition is scanned. */
  private val BatchRows = 8192

  private val MetricNamePattern = "^([a-zA-Z]+)(?:\\((.+)\\))?$".r

  /** Runs all `checks` and `anomalyChecks` against `data`.
    *
    * Each partition of `data` is read once for all the analyzers, and partition states are merged
    * in partition order. When `repository` is provided, historical anomaly checks are evaluated
    * against entries before `key` (or `Long.MaxValue` if `key` is omitted), and the newly computed
    * metrics are saved under `key` when `key` is provided.
    */
  def run(
      data: DataSource,
      checks: Seq[Check],
      repository: Option[MetricsRepository] = None,
      key: Option[ResultKey] = None,
      anomalyChecks: Seq[AnomalyCheck] = Nil,
  ): VerificationResult = {
    val analyzers = plan(data.schema, checks, anomalyChecks)
    val states = data.partitions.foldLeft(analyzers.map(_.zeroState)) { (current, rows) =>
      merge(analyzers, current, scan(rows, data.schema, analyzers))
    }
    val metrics = analyzers.zip(states).map { case (analyzer, state) =>
      analyzer -> analyzer.metricUntyped(state)
    }
    evaluate(analyzers, metrics.toMap, checks, repository, key, anomalyChecks)
  }

  /** The distinct analyzers that the checks need, in the order they are found, all of them valid
    * for `schema`.
    */
  private[spark_data_quality] def plan(
      schema: Schema,
      checks: Seq[Check],
      anomalyChecks: Seq[AnomalyCheck],
  ): Vector[Analyzer] = {
    val analyzers = LinkedHashSet.from(checks.flatMap(_.constraints.map(_.analyzer)))
    analyzers.foreach(_.validate(schema))
    for (ac <- anomalyChecks if !analyzers.exists(_.metricName == ac.metric)) {
      val inferred = inferAnalyzerForMetric(ac.metric, schema)
      inferred.validate(schema)
      val _ = analyzers += inferred
    }
    analyzers.toVector
  }

  /** Computes the states of a partition in one pass, holding [[BatchRows]] rows at a time. */
  private[spark_data_quality] def scan(
      rows: Iterator[IndexedSeq[Cell]],
      schema: Schema,
      analyzers: Vector[Analyzer],
  ): Vector[AnalyzerState] =
    rows.grouped(BatchRows).foldLeft(analyzers.map(_.zeroState)) { (states, batch) =>
      merge(analyzers, states, analyzers.map(_.computePartition(batch, schema)))
    }

  /** Merges the states of two partitions, analyzer by analyzer. */
  private[spark_data_quality] def merge(
      analyzers: Vector[Analyzer],
      a: Vector[AnalyzerState],
      b: Vector[AnalyzerState],
  ): Vector[AnalyzerState] =
    analyzers.indices.toVector.map(i => analyzers(i).mergeUntyped(a(i), b(i)))

  /** The column an analyzer reads, if any. */
  private[spark_data_quality] def columnOf(analyzer: Analyzer): Option[String] = analyzer match {
    case SizeAnalyzer                     => None
    case CompletenessAnalyzer(column)     => Some(column)
    case UniquenessAnalyzer(column, _)    => Some(column)
    case MinAnalyzer(column)              => Some(column)
    case MaxAnalyzer(column)              => Some(column)
    case MeanAnalyzer(column)             => Some(column)
    case PatternMatchAnalyzer(column, _)  => Some(column)
    case IsContainedInAnalyzer(column, _) => Some(column)
  }

  /** Names each metric. Two patterns, or two sets, on one column get the same name from their
    * analyzers, so the second becomes `patternMatch(column) #2`.
    */
  private def names(analyzers: Vector[Analyzer]): Map[Analyzer, String] =
    analyzers
      .groupBy(_.metricName)
      .flatMap { case (name, same) =>
        same.zipWithIndex.map { case (analyzer, i) =>
          analyzer -> (if (i == 0) name else s"$name #${i + 1}")
        }
      }

  /** Compares the metrics with the checks and with the history, and saves them. */
  private[spark_data_quality] def evaluate(
      analyzers: Vector[Analyzer],
      values: Map[Analyzer, Double],
      checks: Seq[Check],
      repository: Option[MetricsRepository],
      key: Option[ResultKey],
      anomalyChecks: Seq[AnomalyCheck],
  ): VerificationResult = {
    val metricNames = names(analyzers)
    val computedMetrics = values.map { case (analyzer, value) => metricNames(analyzer) -> value }

    // Evaluate standard checks
    val checkResultsBuilder = Vector.newBuilder[CheckResult]
    val allConstraintResults = Vector.newBuilder[ConstraintResult]

    for (check <- checks) {
      val cResults = check.constraints.map { constraint =>
        val value = values(constraint.analyzer)
        val passed = constraint.assertion(value)
        val cStatus = if (passed) ConstraintStatus.Success else ConstraintStatus.Failure
        val description = s"${metricNames(constraint.analyzer)} ${constraint.assertion.description}"
        ConstraintResult(check.name, description, cStatus, value)
      }
      val anyFailed = cResults.exists(_.status == ConstraintStatus.Failure)
      val chkStatus =
        if (!anyFailed) VerificationStatus.Success
        else if (check.level == Level.Error) VerificationStatus.Error
        else VerificationStatus.Warning
      val _ = checkResultsBuilder += CheckResult(check, chkStatus, cResults)
      val _ = allConstraintResults ++= cResults
    }

    // Evaluate anomaly checks against repository history
    if (anomalyChecks.nonEmpty) {
      val repo = repository.getOrElse(
        throw DataQualityException(
          "insufficient_history",
          "Anomaly checks require a MetricsRepository",
        ),
      )
      val beforeTs = key.map(_.epochMillis).getOrElse(Long.MaxValue)
      for (ac <- anomalyChecks) {
        val currentVal = computedMetrics.getOrElse(
          ac.metric,
          throw DataQualityException(
            "unknown_metric",
            s"Metric '${DataQualityException.sanitizeSnippet(ac.metric)}' was not computed",
          ),
        )
        val historyPoints = repo.history(ac.metric, beforeTs).map(_._2)
        val normal = ac.strategy.isNormal(ac.metric, historyPoints, currentVal)
        val cStatus = if (normal) ConstraintStatus.Success else ConstraintStatus.Failure
        val desc = s"${ac.metric} ${ac.strategy.description}"
        val cr = ConstraintResult("anomaly", desc, cStatus, currentVal)
        val chkStatus =
          if (normal) VerificationStatus.Success
          else if (ac.level == Level.Error) VerificationStatus.Error
          else VerificationStatus.Warning
        val syntheticCheck = Check(ac.level, "anomaly", Vector.empty)
        val _ = checkResultsBuilder += CheckResult(syntheticCheck, chkStatus, Vector(cr))
        val _ = allConstraintResults += cr
      }
    }

    // Save metrics to repository if both repository and key are provided
    for {
      repo <- repository
      resultKey <- key
    } repo.save(resultKey, computedMetrics)

    val finalChecks = checkResultsBuilder.result()
    val overallStatus =
      if (finalChecks.exists(_.status == VerificationStatus.Error)) VerificationStatus.Error
      else if (finalChecks.exists(_.status == VerificationStatus.Warning))
        VerificationStatus.Warning
      else VerificationStatus.Success

    VerificationResult(
      status = overallStatus.toString,
      checkResults = finalChecks,
      constraintResults = allConstraintResults.result(),
      metrics = computedMetrics,
    )
  }

  private def inferAnalyzerForMetric(metric: String, schema: Schema): Analyzer =
    metric match {
      case "size"                               => SizeAnalyzer
      case MetricNamePattern("completeness", c) => CompletenessAnalyzer(c)
      case MetricNamePattern("uniqueness", c)   => UniquenessAnalyzer(c)
      case MetricNamePattern("minimum", c)      => MinAnalyzer(c)
      case MetricNamePattern("maximum", c)      => MaxAnalyzer(c)
      case MetricNamePattern("mean", c)         => MeanAnalyzer(c)
      case _                                    =>
        throw DataQualityException(
          "unknown_column",
          s"Cannot infer analyzer for metric '${DataQualityException.sanitizeSnippet(metric)}' on schema $schema",
        )
    }
}
