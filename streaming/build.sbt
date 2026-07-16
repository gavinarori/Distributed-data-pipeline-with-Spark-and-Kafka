name := "event-streaming"
version := "0.1.0"
scalaVersion := "2.12.18"

val sparkVersion = "3.5.1"

// sbt-scrooge (added in project/plugins.sbt) generates Scala case classes
// from thrift/event.thrift into src_managed at compile time — no manual
// codegen step needed, `sbt compile` is enough.
enablePlugins(ScroogeSBT)
Compile / scroogeThriftSourceFolder := baseDirectory.value / ".." / "thrift"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  "com.twitter" %% "scrooge-core" % "22.4.0",
  "org.apache.thrift" % "libthrift" % "0.18.1"
)

assembly / mainClass := Some("analytics.StreamingJob")
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case _ => MergeStrategy.first
}
