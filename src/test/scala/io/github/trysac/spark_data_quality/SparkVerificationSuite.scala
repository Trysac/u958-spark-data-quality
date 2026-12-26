package io.github.trysac.spark_data_quality

import org.apache.spark.sql.functions.{col, lit, struct}
import org.apache.spark.sql.types.*
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

import scala.jdk.CollectionConverters.*
import scala.util.Random

/** [[SparkVerification]] over a local Spark with two threads. */
class SparkVerificationSuite extends munit.FunSuite {

  override val munitTimeout: scala.concurrent.duration.Duration =
    scala.concurrent.duration.Duration(180, "s")

  private lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private val schema = Schema(
    Vector(
      "id" -> ColumnType.Text,
      "units" -> ColumnType.Int64,
      "price" -> ColumnType.Float64,
      "paid" -> ColumnType.Bool,
    ),
  )
  private val sparkSchema = new StructType()
    .add("id", StringType)
    .add("units", IntegerType)
    .add("price", DoubleType)
    .add("paid", BooleanType)

  private val checks = Seq(
    Check(Level.Error, "orders")
      .hasSize(Assertion.gte(1.0))
      .isUnique("id")
      .isComplete("paid")
      .hasPattern("id", "ORD-[0-9]+", Assertion.gte(0.5))
      .hasPattern("id", "ORD-1[0-9]*", Assertion.gte(0.9)),
    Check(Level.Warning, "amounts")
      .hasMin("units", Assertion.gte(0.0))
      .hasMax("units", Assertion.lte(5.0))
      .hasMean("price", Assertion.gte(0.0))
      .isContainedIn("paid", Set("true"), Assertion.gte(0.1)),
  )

  private def frame(rows: Seq[Row], schema: StructType, partitions: Int): DataFrame =
    spark.createDataFrame(rows.asJava, schema).repartition(partitions)

  test("gives the same report as the engine in memory, whatever the partitions") {
    val random = new Random(7)
    val rows = Vector.fill(500) {
      def orNull(cell: Cell): Cell = if (random.nextInt(10) == 0) Cell.Null else cell
      Vector(
        orNull(Cell.Text(s"ORD-${random.nextInt(900)}")),
        orNull(Cell.Int64(random.nextInt(10).toLong)),
        orNull(Cell.Float64(random.nextInt(4000) / 4.0)),
        orNull(Cell.Bool(random.nextBoolean())),
      )
    }
    val sparkRows = rows.map { row =>
      Row.fromSeq(row.map {
        case Cell.Null       => None.orNull
        case Cell.Text(v)    => v
        case Cell.Int64(v)   => v.toInt
        case Cell.Float64(v) => v
        case Cell.Bool(v)    => v
      })
    }
    val expected = Report.toJson(VerificationSuite.run(InMemorySource(schema, rows, 3), checks))
    for (partitions <- Seq(1, 7, 600)) {
      val result = SparkVerification.run(frame(sparkRows, sparkSchema, partitions), checks)
      assertEquals(Report.toJson(result), expected)
    }
  }

  test("uniqueness has no limit of distinct values") {
    val ids = spark.range(1_200_000L).toDF("id")
    val twice = ids.union(spark.range(300_000L).toDF("id"))
    val check = Seq(Check(Level.Error, "ids").isUnique("id"))
    assertEquals(SparkVerification.run(ids, check).status, "Success")
    assertEquals(SparkVerification.run(twice, check).metrics, Map("uniqueness(id)" -> 0.6))
  }

  test("reads decimals, dates, timestamps and names with dots") {
    val data = spark.sql(
      "select cast(12.50 as decimal(10,2)) as `order.total`, date'2026-12-26' as day, " +
        "timestamp'2026-12-26 10:00:00' as at, cast(3 as tinyint) as items",
    )
    val check = Check(Level.Error, "types")
      .hasMin("order.total", Assertion.gte(12.5))
      .hasMax("items", Assertion.lte(3.0))
      .isUnique("order.total")
      .hasPattern("day", "2026-12-26")
      .hasPattern("at", "2026-12-26 10:00:00")
    assertEquals(SparkVerification.run(data, Seq(check)).status, "Success")
  }

  test("an empty DataFrame has size 0 and no other metric") {
    val empty = frame(Nil, sparkSchema, 1)
    val size = Check(Level.Error, "size").hasSize(Assertion.gte(1.0))
    assertEquals(SparkVerification.run(empty, Seq(size)).metrics, Map("size" -> 0.0))
    for (check <- Seq(size.isUnique("id"), size.isComplete("id"))) {
      val error = intercept[DataQualityException](SparkVerification.run(empty, Seq(check)))
      assertEquals(error.code, "empty_dataset")
    }
  }

  test("a column that is missing or has a complex type is refused before any job") {
    val data = spark.range(3).select(struct(col("id")).as("nested"), lit(1).as("one"))
    val codes = Seq("nested", "none").map { name =>
      val check = Check(Level.Error, "c").isComplete(name)
      intercept[DataQualityException](SparkVerification.run(data, Seq(check))).code
    }
    assertEquals(codes, Seq("type_mismatch", "unknown_column"))
  }

  test("compares with the history of earlier runs") {
    val repository = new InMemoryMetricsRepository()
    val anomaly = Seq(AnomalyCheck("size", RelativeRateOfChange(0.5, 1.5), Level.Error))
    def day(rows: Long, at: Long): String = SparkVerification
      .run(
        spark.range(rows).toDF("id"),
        Nil,
        Some(repository),
        Some(ResultKey(at)),
        if (at == 1L) Nil else anomaly,
      )
      .status
    val size = Seq(Check(Level.Error, "size").hasSize(Assertion.gte(1.0)))
    val _ = SparkVerification
      .run(spark.range(100).toDF("id"), size, Some(repository), Some(ResultKey(1L)))
    assertEquals(Seq(day(120, 2L), day(1000, 3L)), Seq("Success", "Error"))
  }
}
