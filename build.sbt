import ReleaseTransformations._

resolvers += Resolver.mavenLocal

ThisBuild / scalaVersion := "2.13.18"

javaOptions ++= Seq("-target", "17", "-source", "17")

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin)
  .settings(
    name := "spark-connector",
    idePackagePrefix := Some("io.weaviate.spark"),
    buildInfoKeys := Seq[BuildInfoKey](version),
    buildInfoPackage := "io.weaviate.spark"
  )

ThisBuild / scalafixDependencies += "org.scalalint" %% "rules" % "0.2.1" % "runtime"

lazy val sparkVersion = "4.3.0"
lazy val grpcNettyShadedVersion = "1.86.0"
lazy val weaviateClient6Version = "6.3.3"
lazy val scalaCollectionCompatVersion = "2.14.0"
lazy val scalatestVersion = "3.2.20"
lazy val gsonVersion = "2.15.0"
libraryDependencies ++= Seq(
  "org.scalatest" %% "scalatest" % scalatestVersion % "test",
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided,test",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided,test",
  "org.apache.spark" %% "spark-catalyst" % sparkVersion % "provided,test",
  "org.scala-lang.modules" %% "scala-collection-compat" % scalaCollectionCompatVersion,
  "io.weaviate" % "client6" % weaviateClient6Version,
  "io.grpc" % "grpc-netty-shaded" % grpcNettyShadedVersion,
  "com.google.code.gson" % "gson" % gsonVersion
)

assemblyShadeRules in assembly := Seq(
  ShadeRule.rename("com.google.protobuf.**" -> "shade_proto.@1").inAll,
  ShadeRule.rename("com.google.common.**" -> "shade_googlecommon.@1").inAll
)

ThisBuild / organization := "io.weaviate"
ThisBuild / organizationName := "Weaviate B.V."
ThisBuild / organizationHomepage := Some(url("https://weaviate.io"))

ThisBuild / scmInfo := Some(
  ScmInfo(
    url("https://github.com/weaviate/spark-connector/tree/main"),
    "scm:git@github.com:weaviate/spark-connector.git"
  )
)
ThisBuild / developers := List(
  Developer(
    id = "aliszka",
    name = "Andrzej Liszka",
    email = "andrzej@weaviate.io",
    url = url("https://github.com/aliszka")
  ),
  Developer(
    id = "samos123",
    name = "Sam Stoelinga",
    email = "",
    url = url("https://github.com/samos123")
  ),
  Developer(
    id = "sam-h-bean",
    name = "Sam Bean",
    email = "",
    url = url("https://github.com/sam-h-bean")
  ),
)

ThisBuild / description := "Weaviate Spark Connector to use in Spark ETLs to populate a Weaviate vector database."
ThisBuild / licenses := List(
  "Weaviate B.V. License" -> new URL("https://github.com/weaviate/spark-connector/blob/main/LICENSE")
)
ThisBuild / homepage := Some(url("https://github.com/weaviate/spark-connector"))

// Fix for "deduplicate: different file contents found in the following" error
ThisBuild / assemblyMergeStrategy  := {
  case PathList("module-info.class") => MergeStrategy.discard
  case x if x.endsWith("/module-info.class") => MergeStrategy.discard
  case x =>
    val oldStrategy = (ThisBuild / assemblyMergeStrategy).value
    oldStrategy(x)
}

Test / parallelExecution := false

// Remove all additional repository other than Maven Central from POM
pomIncludeRepository := { _ => false }
publishMavenStyle := true
ThisBuild / versionScheme := Some("early-semver")

ThisBuild / publishTo := {
  val centralSnapshots = "https://central.sonatype.com/repository/maven-snapshots/"
  if (isSnapshot.value) Some("central-snapshots" at centralSnapshots)
  else localStaging.value
}
Global / pgpSigningKey := sys.env.get("PGP_KEY_HEX")

// Signs the files that `+publish` staged in target/sona-staging, without rebuilding them,
// so Maven Central gets the same jars that the release workflow attested.
lazy val signStaged = taskKey[Seq[File]]("Signs the artifacts staged in target/sona-staging")
signStaged := {
  val signer = PgpKeys.pgpSigner.value
  val s = streams.value
  val skipped = Set("asc", "md5", "sha1", "sha256", "sha512")
  val files = ((target.value / "sona-staging") ** "*").get.filter(f => f.isFile && !skipped(f.ext)).sorted
  if (files.isEmpty) sys.error("No staged artifacts in target/sona-staging, run tools/stage_release.sh first")
  files.map(f => signer.sign(f, new File(f.getPath + ".asc"), s))
}

// Release process run by tools/prepare_release.sh: sets the release version and tags it,
// then moves to the next snapshot version. Tests run on the prepare release PR,
// publishing runs in CI when the tag is pushed.
releaseProcess := Seq[ReleaseStep](
  checkSnapshotDependencies,
  inquireVersions,
  setReleaseVersion,
  commitReleaseVersion,
  tagRelease,
  setNextVersion,
  commitNextVersion
)