ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val root = (project in file("."))
  .settings(
    name := "FinalProjectSpark",

    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core"   % "3.5.0",
      "org.apache.spark" %% "spark-sql"    % "3.5.0",
      "org.apache.spark" %% "spark-graphx" % "3.5.0"
    ),

    fork := true,
    javaOptions ++= Seq("-Xms512m", "-Xmx2g")
  )
