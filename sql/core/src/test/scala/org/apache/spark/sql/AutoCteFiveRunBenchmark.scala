/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql

import java.io.File
import java.util.{Collections, IdentityHashMap}

import org.apache.hadoop.fs.Path

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin
import org.apache.spark.sql.catalyst.util.resourceToString
import org.apache.spark.sql.execution.columnar.{CachedRDDBuilder, InMemoryRelation}
import org.apache.spark.sql.execution.datasources.{DataSource, FileIndex, HadoopFsRelation, InMemoryFileIndex, LogicalRelation, LogicalRelationWithTable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.{SharedSparkSession, TestSparkSession}
import org.apache.spark.sql.types.StructType

/**
 * Runs 18 TPC-DS queries on real sf100 data to measure auto-CTE cache reuse. Reports whether
 * the second execution reused an entry from the first and the time across five executions.
 * The partitioned suites infer partition column types to match the original measurement setup.
 *
 * Point `SPARK_TPCDS_SF100` and `SPARK_TPCDS_PARTITIONED` at the two sf100 Parquet datasets, or set
 * `spark.test.tpcds.sf100Path` and `spark.test.tpcds.partitionedPath` respectively.
 * Adjust the heap size and the per-test timeout in minutes to suit the machine.
 * {{{
 * AUTOCTE_BENCH=1 SERIAL_SBT_TESTS=1 HEAP_SIZE=16g \
 *   build/sbt -Dspark.test.timeout=180 'sql/testOnly *AutoCteFiveRunBenchmark*'
 * }}}
 *
 * A hit means that the optimized plan in run 2 contains a `CachedRDDBuilder` instance
 * from run 1.
 */
abstract class AutoCteFiveRunBenchmarkBase(measureOffArm: Boolean)
  extends QueryTest with SharedSparkSession
  with TPCDSSchema {

  protected def partitioned: Boolean

  protected def skipWhenPruningApplicable: Boolean

  /**
   * Reads every table through the V2 parquet path, from a temp view over its directory. A session
   * catalog table reads through V1 whatever `useV1SourceList` says, so a view is the only way.
   */
  protected def readThroughV2: Boolean = false

  protected val queries: Seq[String] = Seq(
    "q2", "q4", "q11", "q14a", "q14b", "q23a", "q23b", "q24a", "q24b",
    "q31", "q39a", "q39b", "q47", "q57", "q59", "q64", "q74", "q75")

  private val tables: Seq[String] = tableColumns.keys.toSeq.sorted
  private val benchmarkEnabled = sys.env.get("AUTOCTE_BENCH").contains("1")
  // Hits are decided by the first two executions; the rest only add to the timings.
  private val executions = sys.env.get("AUTOCTE_BENCH_RUNS").map(_.toInt).getOrElse(5)
  require(executions >= 2, "AUTOCTE_BENCH_RUNS must be at least 2")

  protected def dataPath: String = {
    val (config, env, directory) = if (partitioned) {
      ("spark.test.tpcds.partitionedPath", "SPARK_TPCDS_PARTITIONED",
        "tpcds-sf-100-parquet-partitioned")
    } else {
      ("spark.test.tpcds.sf100Path", "SPARK_TPCDS_SF100", "tpcds-sf-100-parquet")
    }
    spark.conf.getOption(config).orElse(sys.env.get(env))
      .getOrElse(new File(sys.props("user.home"), s"Tools/$directory").getPath)
  }

  private var registered = false

  override protected def createSparkSession: TestSparkSession = {
    classic.SparkSession.cleanupAnyExistingSession()
    new TestSparkSession(new SparkContext("local[8]", "auto-cte-five-run", sparkConf))
  }

  override protected def sparkConf: SparkConf =
    super.sparkConf.remove("spark.hadoop.fs.file.impl")

  override def beforeAll(): Unit = {
    super.beforeAll()
    if (benchmarkEnabled) {
      val root = new File(dataPath)
      val missingTables = tables.filterNot(t => new File(root, t).isDirectory)
      require(missingTables.isEmpty,
        s"Incomplete sf100 TPC-DS dataset at $root. Missing tables: " +
          missingTables.mkString(", "))
      if (readThroughV2) registerV2Views(root) else registerTables(root)
      registered = true
    }
  }

  override def afterAll(): Unit = {
    try {
      if (registered) {
        if (readThroughV2) {
          tables.foreach(t => spark.catalog.dropTempView(t))
        } else {
          tables.foreach(t => spark.sql(s"DROP TABLE IF EXISTS `$t`"))
        }
        spark.sharedState.autoCTECacheManager.clearAll(spark)
      }
    } finally {
      super.afterAll()
    }
  }

  private def registerTables(root: File): Unit = {
    withSQLConf(
        SQLConf.HISTOGRAM_ENABLED.key -> "false",
        SQLConf.LEGACY_PARAMETER_SUBSTITUTION_CONSTANTS_ONLY.key -> "false") {
      tables.foreach { t =>
        val loc = new File(root, t).getAbsolutePath
        val parquet = DataSource(spark, className = "parquet", paths = Seq(loc),
          options = Map(DataSource.GLOB_PATHS_KEY -> "false")).resolveRelation() match {
          case relation: HadoopFsRelation => relation
          case _ => throw new IllegalArgumentException(s"Expected a Parquet file relation at $loc")
        }
        val expectedPartCols =
          if (partitioned) {
            tablePartitionColumns.getOrElse(t, Nil).map(_.stripPrefix("`").stripSuffix("`"))
          } else {
            Nil
          }
        val partCols = parquet.partitionSchema.fieldNames.toSeq
        val resolver = spark.sessionState.conf.resolver
        val partitionColumnsMatch = partCols.size == expectedPartCols.size &&
          partCols.zip(expectedPartCols).forall { case (actual, expected) =>
            resolver(actual, expected)
          }
        require(partitionColumnsMatch,
          s"$t at $loc has partition columns ${partCols.mkString("[", ", ", "]")}, " +
            s"expected ${expectedPartCols.mkString("[", ", ", "]")}")
        val schema = parquet.schema
        val dataCols = schema.fields.filterNot(f => partCols.contains(f.name))
        val allCols = dataCols ++ partCols.flatMap(pc => schema.fields.find(_.name == pc))
        val colDdl = allCols.map(f => s"`${f.name}` ${f.dataType.catalogString}").mkString(", ")
        val partClause =
          if (partCols.isEmpty) "" else s"PARTITIONED BY (${partCols.mkString(", ")})"
        spark.sql(s"DROP TABLE IF EXISTS `$t`")
        spark.sql(
          s"""
             |CREATE TABLE `$t` ($colDdl)
             |USING parquet
             |OPTIONS ('${DataSource.GLOB_PATHS_KEY}' 'false')
             |$partClause
             |LOCATION :path
           """.stripMargin,
          args = Map("path" -> loc))
        if (partCols.nonEmpty) spark.sql(s"ALTER TABLE `$t` RECOVER PARTITIONS")
        checkFileCoverage(t, loc, parquet.location)
        val cols = schema.fieldNames.mkString(", ")
        spark.sql(s"ANALYZE TABLE `$t` COMPUTE STATISTICS FOR COLUMNS $cols")
      }
    }
  }

  /**
   * Partition columns take their TPC-DS type (BIGINT) instead of the INT the directory names
   * infer. A V2 view cannot be ANALYZEd.
   */
  private def registerV2Views(root: File): Unit = withSQLConf(v2ReadConf: _*) {
    tables.foreach { t =>
      val loc = new File(root, t).getAbsolutePath
      val tpcdsTypes = StructType.fromDDL(tableColumns(t))
      val partCols = tablePartitionColumns.getOrElse(t, Nil)
        .map(_.stripPrefix("`").stripSuffix("`")).toSet
      val fileSchema = spark.read.parquet(loc).schema
      val readSchema = StructType(fileSchema.fields.map { f =>
        if (partitioned && partCols.contains(f.name)) {
          f.copy(dataType = tpcdsTypes(f.name).dataType)
        } else {
          f
        }
      })
      spark.read.schema(readSchema).parquet(loc).createOrReplaceTempView(t)
    }
  }

  private def v2ReadConf: Seq[(String, String)] =
    if (readThroughV2) Seq(SQLConf.USE_V1_SOURCE_LIST.key -> "") else Nil

  private def scanFiles(index: FileIndex): Set[Path] =
    index.listFiles(Nil, Nil).iterator.flatMap(_.files.iterator.map(_.getPath)).toSet

  private def checkFileCoverage(table: String, loc: String, source: FileIndex): Unit = {
    val input = source match {
      case index: InMemoryFileIndex =>
        // inputFiles can hide nested files in a flat table. Inspect every listed leaf.
        index.listLeafFiles(index.rootPaths).iterator.filter { file =>
          val name = file.getPath.getName
          val isSummaryFile = !name.contains("=") &&
            (name.startsWith("_metadata") || name.startsWith("_common_metadata"))
          file.getLen > 0 && !isSummaryFile
        }.map(_.getPath).toSet
      case index => scanFiles(index)
    }
    require(input.nonEmpty, s"$table at $loc has no readable Parquet data files")
    val registered = spark.table(s"`$table`").queryExecution.analyzed.collectFirst {
      case LogicalRelationWithTable(relation: HadoopFsRelation, _) => relation.location
    }.getOrElse {
      throw new IllegalArgumentException(s"Expected a Parquet file table for $table")
    }
    val scanned = scanFiles(registered)
    require(scanned == input,
      s"$table at $loc would omit ${(input -- scanned).size} input files and read " +
        s"${(scanned -- input).size} unexpected files")
  }

  private def benchConf: Seq[(String, String)] = Seq(
    SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
    SQLConf.AUTO_CTE_CACHE_MIN_SIZE_BYTES.key -> "-1",
    SQLConf.AUTO_CTE_CACHE_KEEP_MERGED_PREDICATE.key -> "true",
    SQLConf.AUTO_CTE_CACHE_INJECT_IMPLIED_PREDICATE.key -> "true",
    SQLConf.AUTO_CTE_SKIP_WHEN_PRUNING_APPLICABLE.key -> skipWhenPruningApplicable.toString,
    SQLConf.CBO_ENABLED.key -> "true",
    SQLConf.PLAN_STATS_ENABLED.key -> "true",
    SQLConf.SHUFFLE_PARTITIONS.key -> "64",
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "26214400",
    SQLConf.READ_SIDE_CHAR_PADDING.key -> "false",
    SQLConf.LEGACY_NO_CHAR_PADDING_IN_PREDICATE.key -> "true") ++
    // On a V2 relation this rule reads stats before V2ScanRelationPushDown, which throws under
    // spark.testing (q14a, q14b).
    (if (readThroughV2) {
      Seq(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> PushDownLeftSemiAntiJoin.ruleName) ++ v2ReadConf
    } else {
      Nil
    })

  private def sqlOf(name: String): String =
    resourceToString(s"tpcds/$name.sql",
      classLoader = Thread.currentThread().getContextClassLoader)

  private def cacheBuilders(df: DataFrame): Seq[CachedRDDBuilder] = {
    val seen = Collections.newSetFromMap(new IdentityHashMap[CachedRDDBuilder, java.lang.Boolean])
    df.queryExecution.optimizedPlan.collectWithSubqueries {
      case r: InMemoryRelation => r.cacheBuilder
    }.filter(seen.add)
  }

  // The OFF baseline is shared by both veto settings on the same dataset.
  if (measureOffArm) {
    test("18 queries, auto-CTE off, two executions each") {
      assume(benchmarkEnabled, "set AUTOCTE_BENCH=1 to run")
      val label = if (partitioned) "partitioned" else "non-partitioned"
      var grandTotal = 0L
      withSQLConf((benchConf.filterNot(_._1 == SQLConf.AUTO_REUSED_CTE_ENABLED.key) :+
          (SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "false")): _*) {
        queries.foreach { q =>
          val sqlText = sqlOf(q)
          spark.sharedState.autoCTECacheManager.clearAll(spark)
          spark.sharedState.cacheManager.clearCache()
          val times = (1 to 2).map { _ =>
            val t0 = System.nanoTime()
            spark.sql(sqlText).collect()
            (System.nanoTime() - t0) / 1000000L
          }
          grandTotal += times.sum
          // scalastyle:off println
          println(s"OFFRUN[$label] $q runs=${times.mkString(",")}")
          // scalastyle:on println
        }
      }
      // scalastyle:off println
      println(s"OFFRUN[$label] SUMMARY twoRunTotal=${grandTotal}ms " +
        f"(${grandTotal / 1000.0}%.1fs)")
      // scalastyle:on println
    }
  }

  test("18 queries, five executions each, hit/miss and totals") {
    assume(benchmarkEnabled, "set AUTOCTE_BENCH=1 to run")
    val label = s"${if (partitioned) "partitioned" else "non-partitioned"}" +
      s" skipWhenPruningApplicable=$skipWhenPruningApplicable" +
      (if (readThroughV2) " v2" else "")
    var grandTotal = 0L
    val misses = scala.collection.mutable.ArrayBuffer.empty[String]
    withSQLConf(benchConf: _*) {
      queries.foreach { q =>
        val sqlText = sqlOf(q)
        if (readThroughV2) {
          val v1Reads = spark.sql(sqlText).queryExecution.analyzed.collectWithSubqueries {
            case r: LogicalRelation => r
          }
          assert(v1Reads.isEmpty, s"$q reads through V1; the V2 arm measures the wrong path")
        }
        spark.sharedState.autoCTECacheManager.clearAll(spark)
        spark.sharedState.cacheManager.clearCache()
        var run1 = Seq.empty[CachedRDDBuilder]
        var run2 = Seq.empty[CachedRDDBuilder]
        val times = (1 to executions).map { i =>
          val t0 = System.nanoTime()
          val df = spark.sql(sqlText)
          df.collect()
          val ms = (System.nanoTime() - t0) / 1000000L
          if (i == 1) run1 = cacheBuilders(df)
          if (i == 2) run2 = cacheBuilders(df)
          ms
        }
        val hit = run1.exists(first => run2.exists(_ eq first))
        if (!hit) misses += q
        val total = times.sum
        grandTotal += total
        // scalastyle:off println
        println(s"FIVERUN[$label] $q hit=$hit entries=${run1.size} " +
          s"runs=${times.mkString(",")} total=${total}ms")
        // scalastyle:on println
      }
    }
    // scalastyle:off println
    println(s"FIVERUN[$label] SUMMARY hits=${queries.size - misses.size}/${queries.size} " +
      s"misses=${misses.mkString(",")} grandTotal=${grandTotal}ms " +
      f"(${grandTotal / 1000.0}%.1fs)")
    // scalastyle:on println
  }
}

class AutoCteFiveRunBenchmarkNonPartitioned
  extends AutoCteFiveRunBenchmarkBase(measureOffArm = true) {
  override protected def partitioned: Boolean = false
  override protected def skipWhenPruningApplicable: Boolean = true
}

class AutoCteFiveRunBenchmarkPartitionedVetoOn
  extends AutoCteFiveRunBenchmarkBase(measureOffArm = true) {
  override protected def partitioned: Boolean = true
  override protected def skipWhenPruningApplicable: Boolean = true
}

class AutoCteFiveRunBenchmarkPartitionedVetoOff
  extends AutoCteFiveRunBenchmarkBase(measureOffArm = false) {
  override protected def partitioned: Boolean = true
  override protected def skipWhenPruningApplicable: Boolean = false
}

class AutoCteFiveRunBenchmarkV2NonPartitioned
  extends AutoCteFiveRunBenchmarkBase(measureOffArm = false) {
  override protected def partitioned: Boolean = false
  override protected def skipWhenPruningApplicable: Boolean = true
  override protected def readThroughV2: Boolean = true
}

class AutoCteFiveRunBenchmarkV2PartitionedVetoOn
  extends AutoCteFiveRunBenchmarkBase(measureOffArm = false) {
  override protected def partitioned: Boolean = true
  override protected def skipWhenPruningApplicable: Boolean = true
  override protected def readThroughV2: Boolean = true
}
