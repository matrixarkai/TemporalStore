// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// A standalone sbt build. Run `sbt test` from this directory; nothing else in the repository is
// needed to compile it. Chronon is a library dependency (its `api` artifact, for PartitionSpec),
// never copied source. The loader reads Parquet directly and takes no Spark dependency.

ThisBuild / organization := "ai.matrixark"
ThisBuild / version := "0.1.0-SNAPSHOT"
// Chronon's published artifacts are Scala 2.12 builds.
ThisBuild / scalaVersion := "2.12.18"
ThisBuild / licenses := Seq("Apache-2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0"))

val chrononVersion = "0.0.115" // latest release of ai.chronon:api_2.12 on Maven Central
val grpcVersion = "1.62.2"
val parquetVersion = "1.13.1"
val hadoopVersion = "3.3.6"

lazy val root = (project in file("."))
  .settings(
    name := "chronon-batch-loader",
    libraryDependencies ++= Seq(
      // PartitionSpec: the loader computes the batch end timestamp with Chronon's own class.
      "ai.chronon" %% "api" % chrononVersion,
      // Parquet read/write without Spark. The shaded Hadoop client keeps its dependencies out of
      // the way of gRPC and protobuf.
      "org.apache.parquet" % "parquet-hadoop" % parquetVersion,
      "org.apache.hadoop" % "hadoop-client-api" % hadoopVersion,
      "org.apache.hadoop" % "hadoop-client-runtime" % hadoopVersion,
      "io.grpc" % "grpc-netty-shaded" % grpcVersion,
      "io.grpc" % "grpc-stub" % grpcVersion,
      "io.grpc" % "grpc-protobuf" % grpcVersion,
      "com.thesamet.scalapb" %% "scalapb-runtime" % scalapb.compiler.Version.scalapbVersion % "protobuf",
      "com.thesamet.scalapb" %% "scalapb-runtime" % scalapb.compiler.Version.scalapbVersion,
      "com.thesamet.scalapb" %% "scalapb-runtime-grpc" % scalapb.compiler.Version.scalapbVersion,
      "org.scalatest" %% "scalatest" % "3.2.18" % Test
    ),
    // The single source of truth for the wire contract is the repository's own proto file, read in
    // place. Only temporalstore.proto is compiled: its two siblings are not imported by it.
    Compile / PB.protoSources := Seq(baseDirectory.value / ".." / ".." / ".." / "proto"),
    Compile / PB.generate / includeFilter := "temporalstore.proto",
    Compile / PB.targets := Seq(
      scalapb.gen(flatPackage = true, grpc = true) -> (Compile / sourceManaged).value / "scalapb"
    ),
    Compile / mainClass := Some("ai.matrixark.chronon.loader.BatchLoaderMain"),
    Test / parallelExecution := false,
    Test / fork := true,
    Compile / scalacOptions ++= Seq("-deprecation", "-feature")
  )
