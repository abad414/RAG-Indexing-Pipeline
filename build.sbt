ThisBuild / scalaVersion := "3.5.1"
ThisBuild / version := "0.1.0"
ThisBuild / organization := "com.example"

lazy val root = (project in file("."))
  .settings(
    name := "RAG-MapReduce-HW1",
    libraryDependencies ++= Seq(
      "org.apache.pdfbox" % "pdfbox" % "2.0.31",
      "com.softwaremill.sttp.client3" %% "core" % "3.9.5",
      "com.softwaremill.sttp.client3" %% "circe" % "3.9.5",
      "io.circe" %% "circe-generic" % "0.14.9",
      "io.circe" %% "circe-parser" % "0.14.9",
      "ch.qos.logback" % "logback-classic" % "1.5.6",
      "org.apache.lucene" % "lucene-core" % "9.10.0",
      "org.apache.lucene" % "lucene-analysis-common" % "9.10.0",
      "org.apache.hadoop" % "hadoop-client" % "3.3.6",
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    assembly / mainClass := Some("RagJob"),
    assembly / assemblyJarName := "rag-job-assembly.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case x => MergeStrategy.first
    }
  )

