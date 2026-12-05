ThisBuild / scalaVersion := "2.13.12"
ThisBuild / version := "1.0.0"
ThisBuild / organization := "com.company.paimon"
ThisBuild / resolvers += "Aliyun Maven" at "https://maven.aliyun.com/repository/public/"

val hadoopVersion = "3.3.6"
val verifyAssemblyContents = taskKey[Unit]("Verify required and forbidden classes in the assembly JAR")

lazy val root = (project in file("."))
  .settings(
    name := "pekko-query-server",
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % "1.1.3",
      "org.apache.pekko" %% "pekko-stream" % "1.1.3",
      "org.apache.pekko" %% "pekko-http" % "1.0.1",
      "org.apache.pekko" %% "pekko-http-spray-json" % "1.0.1",
      "org.slf4j" % "slf4j-simple" % "2.0.16",
      "org.apache.calcite" % "calcite-core" % "1.39.0",
      "org.apache.paimon" % "paimon-bundle" % "1.2.0",
      "org.apache.paimon" % "paimon-s3" % "1.2.0",
      ("com.mysql" % "mysql-connector-j" % "8.2.0")
        .exclude("com.google.protobuf", "protobuf-java"),
      ("org.apache.hadoop" % "hadoop-common" % hadoopVersion)
        .exclude("org.slf4j", "slf4j-reload4j")
        .exclude("org.slf4j", "slf4j-log4j12")
        .exclude("ch.qos.reload4j", "reload4j")
        .exclude("log4j", "log4j"),
      ("org.apache.hadoop" % "hadoop-mapreduce-client-core" % hadoopVersion)
        .exclude("org.apache.hadoop", "hadoop-hdfs-client")
        .exclude("org.apache.hadoop", "hadoop-yarn-client")
        .exclude("org.apache.hadoop", "hadoop-yarn-common")
        .exclude("org.slf4j", "slf4j-reload4j")
        .exclude("org.slf4j", "slf4j-log4j12")
        .exclude("ch.qos.reload4j", "reload4j")
        .exclude("log4j", "log4j"),
      "org.scalatest" %% "scalatest" % "3.2.18" % Test,
      "org.apache.pekko" %% "pekko-http-testkit" % "1.0.1" % Test,
      "org.apache.pekko" %% "pekko-stream-testkit" % "1.1.3" % Test),
    assembly / mainClass := Some("com.company.paimon.queryserver.Main"),
    assembly / assemblyMergeStrategy := {
      case "reference.conf"                           => MergeStrategy.concat
      case PathList("META-INF", "services", _ @ _*) => MergeStrategy.concat
      case PathList("META-INF", _ @ _*)             => MergeStrategy.discard
      case _                                         => MergeStrategy.first
    },
    verifyAssemblyContents := {
      val jar = (assembly).value
      val archive = new java.util.jar.JarFile(jar)
      try {
        import scala.jdk.CollectionConverters._

        val entries = archive.entries().asScala.toVector.map(_.getName)
        val required = Vector(
          "com/company/paimon/queryserver/Main$.class",
          "org/apache/paimon/s3/S3Loader.class",
          "com/mysql/cj/jdbc/Driver.class",
          "reference.conf",
          "org/apache/hadoop/conf/Configuration.class",
          "org/apache/hadoop/hdfs/HdfsConfiguration.class",
          "org/apache/hadoop/mapreduce/lib/input/FileInputFormat.class")
        required.foreach { entry =>
          require(entries.count(_ == entry) == 1, s"Assembly must contain exactly one $entry")
        }

        val referenceEntry = archive.getJarEntry("reference.conf")
        val referenceSource = scala.io.Source.fromInputStream(
          archive.getInputStream(referenceEntry),
          "UTF-8")
        val referenceText = try referenceSource.mkString finally referenceSource.close()
        val servicePhaseDefaults = Vector(
          "pekko.coordinated-shutdown.phases.service-unbind.timeout = 15 s",
          "pekko.coordinated-shutdown.phases.service-stop.timeout = 15 s")
        servicePhaseDefaults.foreach { setting =>
          require(referenceText.linesIterator.count(_.trim == setting) == 1,
            s"Assembly reference.conf must contain exactly one service phase default: $setting")
        }

        val forbiddenClasses = entries.filter { entry =>
          if (!entry.endsWith(".class")) false
          else {
            val simpleName = entry.substring(entry.lastIndexOf('/') + 1).stripSuffix(".class")
            simpleName.startsWith("DistributedFileSystem") || simpleName.startsWith("DFSClient")
          }
        }
        require(forbiddenClasses.isEmpty,
          s"Assembly must not contain HDFS implementation classes: ${forbiddenClasses.sorted.mkString(", ")}")

        val serviceName = "META-INF/services/org.apache.hadoop.fs.FileSystem"
        require(entries.count(_ == serviceName) == 1,
          s"Assembly must contain exactly one $serviceName")
        val serviceEntry = archive.getJarEntry(serviceName)
        val source = scala.io.Source.fromInputStream(archive.getInputStream(serviceEntry), "UTF-8")
        val providers = try source.getLines().map { line =>
          line.takeWhile(_ != '#').trim
        }.filter(_.nonEmpty).toVector finally source.close()
        val approvedProviders = Set(
          "org.apache.hadoop.fs.LocalFileSystem",
          "org.apache.hadoop.fs.viewfs.ViewFileSystem",
          "org.apache.hadoop.fs.HarFileSystem",
          "org.apache.hadoop.fs.http.HttpFileSystem",
          "org.apache.hadoop.fs.http.HttpsFileSystem")
        require(providers.distinct.size == providers.size,
          s"Assembly FileSystem service contains duplicate providers: ${providers.mkString(", ")}")
        require(providers.toSet == approvedProviders,
          s"Assembly FileSystem providers must equal the approved non-HDFS allowlist: ${providers.sorted.mkString(", ")}")

        val slf4jServiceName = "META-INF/services/org.slf4j.spi.SLF4JServiceProvider"
        require(entries.count(_ == slf4jServiceName) == 1,
          s"Assembly must contain exactly one $slf4jServiceName")
        val slf4jServiceEntry = archive.getJarEntry(slf4jServiceName)
        val slf4jSource = scala.io.Source.fromInputStream(
          archive.getInputStream(slf4jServiceEntry),
          "UTF-8")
        val slf4jProviders = try slf4jSource.getLines().map { line =>
          line.takeWhile(_ != '#').trim
        }.filter(_.nonEmpty).toVector finally slf4jSource.close()
        require(slf4jProviders == Vector("org.slf4j.simple.SimpleServiceProvider"),
          s"Assembly SLF4J providers must equal the approved provider: ${slf4jProviders.mkString(", ")}")
        require(!entries.contains("org/slf4j/impl/StaticLoggerBinder.class"),
          "Assembly must not contain a legacy SLF4J StaticLoggerBinder")
        streams.value.log.info(s"Verified assembly contents: ${jar.getName} (${jar.length()} bytes)")
      } finally archive.close()
    })
