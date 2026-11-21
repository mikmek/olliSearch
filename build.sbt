ThisBuild / organization := "de.bizgrid"
ThisBuild / version := sys.props.getOrElse("olli.build.version", "0.1.0-SNAPSHOT")
ThisBuild / scalaVersion := "3.6.2"
lazy val root = project.in(file(".")).enablePlugins(JavaAppPackaging, DockerPlugin).settings(
  name := "olli-search",
  scalacOptions ++= Seq("-encoding", "UTF-8", "-deprecation", "-feature", "-unchecked", "-Xfatal-warnings"),
  Compile / mainClass := Some("de.bizgrid.olli.search.Main"),
  Test / fork := true,
  libraryDependencies ++= Seq(
    "de.bizgrid" %% "olli-event-core" % "0.1.0-SNAPSHOT",
    "org.apache.pekko" %% "pekko-actor-typed" % "1.6.0",
    "org.apache.pekko" %% "pekko-stream" % "1.6.0",
    "org.apache.pekko" %% "pekko-http" % "1.4.0",
    "org.apache.pekko" %% "pekko-slf4j" % "1.6.0",
    "org.apache.kafka" % "kafka-clients" % "3.9.0",
    "com.lihaoyi" %% "ujson" % "4.4.3",
    "com.typesafe" % "config" % "1.4.7",
    "org.apache.pdfbox" % "pdfbox" % "3.0.3",
    "ch.qos.logback" % "logback-classic" % "1.5.32",
    "org.scalatest" %% "scalatest" % "3.2.20" % Test,
    "org.apache.pekko" %% "pekko-http-testkit" % "1.4.0" % Test,
    "org.apache.pekko" %% "pekko-testkit" % "1.6.0" % Test
  ),
  dockerBaseImage := "eclipse-temurin:21-jre-jammy",
  dockerExposedPorts := Seq(8111),
  dockerUpdateLatest := false,
  Universal / javaOptions ++= Seq("-J-Xms128m", "-J-Xmx768m", "-Dfile.encoding=UTF-8")
)
