// Factory-owned file: agents must not edit it. Dependencies are added by the factory
// (java scripts/AddDependency.java), every plugin and library is pinned to an exact version, and
// build.sbt.lock records every resolved artifact (the lint gate fails when it is stale).

ThisBuild / organization := "io.github.trysac"
ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "3.10.1"
// scalafix reads the SemanticDB the compiler writes.
ThisBuild / semanticdbEnabled := true

// CI-only conformance tier: tests tagged conformance run only when FABRICA_CI=1 (the CI
// conformance job); the lint gate always compiles them.
val ciTier = sys.env.get("FABRICA_CI").contains("1")
// Build output; the gates image moves it out of the mounted repository (FABRICA_BUILD_DIR).
val buildDir = sys.env.get("FABRICA_BUILD_DIR").filter(_.nonEmpty)

lazy val root = (project in file("."))
  .settings(
    name := "spark-data-quality",
    description := "Data quality checks for Apache Spark in Scala 3: declarative constraints, one pass over the data, anomaly detection against earlier runs and JSON or Markdown reports",
    licenses := Seq("MIT" -> url("https://opensource.org/license/mit")),
    target := buildDir.fold(baseDirectory.value / "target")(dir => file(dir) / "target"),
    // Lint: every compiler warning is an error, unused code included. -no-indent keeps braces
    // (the Scaladoc check of scripts/Check.java reads class and object bodies by their braces).
    scalacOptions ++= Seq(
      "-no-indent",
      "-deprecation",
      "-feature",
      "-unchecked",
      "-Wunused:all",
      "-Wvalue-discard",
      "-Werror",
    ),
    javacOptions ++= Seq("--release", "21"),
    libraryDependencies ++= Seq(
      // Spark is built for Scala 2.13, whose libraries Scala 3 can use.
      "org.apache.spark" % "spark-sql_2.13" % "4.3.0" % Provided
        excludeAll ExclusionRule("io.jsonwebtoken"),
      "org.scalameta" %% "munit" % "1.3.7" % Test,
      "org.scalameta" %% "munit-scalacheck" % "1.3.1" % Test,
    ),
    // Spark runs in its own JVM, with the packages it opens on Java 17 and later.
    Test / fork := true,
    Test / javaOptions ++= Seq("-Xmx2g", "-Dspark.log.level=ERROR") ++
      Seq("java.lang", "java.lang.invoke", "java.net", "java.nio", "java.util", "sun.nio.ch")
        .map(name => s"--add-opens=java.base/$name=ALL-UNNAMED"),
    Test / testOptions ++= {
      if (ciTier) Nil
      else Seq(Tests.Argument(TestFrameworks.MUnit, "--exclude-tags=conformance"))
    },
    // Spark 4.3.0 brings versions with known vulnerabilities. This changes them here, in the build and
    // the tests; a cluster runs with the ones it has installed.
    dependencyOverrides ++= Seq(
      "all",
      "buffer",
      "codec",
      "codec-base",
      "codec-compression",
      "codec-dns",
      "codec-http",
      "codec-http2",
      "codec-socks",
      "common",
      "handler",
      "handler-proxy",
      "resolver",
      "resolver-dns",
      "transport",
      "transport-classes-epoll",
      "transport-classes-kqueue",
      "transport-native-epoll",
      "transport-native-kqueue",
      "transport-native-unix-common",
    ).map(name => "io.netty" % s"netty-$name" % "4.2.17.Final") ++ Seq(
      "at.yawk.lz4" % "lz4-java" % "1.16.0",
      "com.fasterxml.jackson.core" % "jackson-core" % "2.23.1",
      "com.fasterxml.jackson.core" % "jackson-databind" % "2.23.1",
      "com.google.guava" % "guava" % "33.8.0-jre",
      "org.apache.logging.log4j" % "log4j-api" % "2.26.1",
      "org.apache.logging.log4j" % "log4j-core" % "2.26.1",
      "org.xerial.snappy" % "snappy-java" % "1.1.10.9",
    ),
    // Spark 4.3.0 brings versions with known vulnerabilities. This changes them here, in the build and
    // the tests; a cluster runs with the ones it has installed.
    dependencyOverrides ++= Seq(
      "all",
      "buffer",
      "codec",
      "codec-base",
      "codec-compression",
      "codec-dns",
      "codec-http",
      "codec-http2",
      "codec-socks",
      "common",
      "handler",
      "handler-proxy",
      "resolver",
      "resolver-dns",
      "transport",
      "transport-classes-epoll",
      "transport-classes-kqueue",
      "transport-native-epoll",
      "transport-native-kqueue",
      "transport-native-unix-common",
    ).map(name => "io.netty" % s"netty-$name" % "4.2.17.Final") ++ Seq(
      "at.yawk.lz4" % "lz4-java" % "1.16.0",
      "com.fasterxml.jackson.core" % "jackson-core" % "2.23.1",
      "com.fasterxml.jackson.core" % "jackson-databind" % "2.23.1",
      "com.google.guava" % "guava" % "33.8.0-jre",
      "org.apache.logging.log4j" % "log4j-api" % "2.26.1",
      "org.apache.logging.log4j" % "log4j-core" % "2.26.1",
      "org.xerial.snappy" % "snappy-java" % "1.1.10.9",
    ),
    // Coverage: scoverage writes scoverage-report/scoverage.xml; scripts/Check.java enforces the
    // threshold.
    coverageFailOnMinimum := false,
    coverageOutputHTML := false,
    coverageOutputCobertura := false,
  )
