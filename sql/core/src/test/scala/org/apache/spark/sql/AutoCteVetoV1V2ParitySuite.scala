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

import org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin
import org.apache.spark.sql.catalyst.plans.logical.CTERelationDef
import org.apache.spark.sql.catalyst.util.resourceToString
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.dynamicpruning.TagPruningVetoCTE
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType

/**
 * Compares the auto-CTE pruning veto's verdict under the V1 and V2 parquet read paths on a
 * partitioned TPC-DS dataset, plan only. SPARK-30628 makes a V2 file scan a DPP target through
 * `runtimeFilterAttrs`, which feeds both `hasInBodyDPPOpportunity` and
 * `looksLikeMaterializationNotWorthIt`. The veto is `!A && B`, so whether the read path moves it
 * has to be measured per query. Only the composite verdict is read: both predicates flipping and
 * cancelling out would not show. Lance and Iceberg are not covered. Canceled without the dataset.
 */
class AutoCteVetoV1V2ParitySuite extends QueryTest with SharedSparkSession
  with TPCDSSchema {

  private def dataPath: String =
    spark.conf.getOption("spark.test.tpcds.partitionedPath")
      .orElse(sys.env.get("SPARK_TPCDS_PARTITIONED"))
      .getOrElse("/Users/yangjie01/Tools/tpcds-sf-100-parquet-partitioned")

  private val tables: Iterable[String] = tableColumns.keys

  private def hasData: Boolean = {
    val root = new File(dataPath)
    root.isDirectory && tables.forall(t => new File(root, t).isDirectory)
  }

  override def afterAll(): Unit = {
    try {
      tables.foreach(t => spark.catalog.dropTempView(t))
      spark.sharedState.autoCTECacheManager.clearAll(spark)
    } finally {
      super.afterAll()
    }
  }

  /**
   * Registers every table as a temp view over its parquet directory. A session catalog table
   * cannot be used here: `DataSourceV2Utils.getTableProvider` excludes `FileDataSourceV2`, so it
   * reads through V1 whatever `useV1SourceList` says. A view resolves its relation when it is
   * created, so the read path is fixed by the conf in force here.
   *
   * Partition columns take their TPC-DS type (BIGINT) instead of the INT the directory names
   * infer. Neither arm is ANALYZEd, since a V2 view cannot be.
   */
  private def registerViews(useV1: Boolean): Unit = withSQLConf(readPathConf(useV1): _*) {
    tables.foreach { t =>
      val loc = new File(dataPath, t).getAbsolutePath
      val tpcdsTypes = StructType.fromDDL(tableColumns(t))
      val fileSchema = spark.read.parquet(loc).schema
      val partCols = tablePartitionColumns.getOrElse(t, Nil)
        .map(_.stripPrefix("`").stripSuffix("`")).toSet
      val readSchema = StructType(fileSchema.fields.map { f =>
        if (partCols.contains(f.name)) f.copy(dataType = tpcdsTypes(f.name).dataType) else f
      })
      spark.read.schema(readSchema).parquet(loc).createOrReplaceTempView(t)
    }
  }

  private def readPathConf(useV1: Boolean): Seq[(String, String)] = Seq(
    // "" routes parquet through the V2 FileScan path; the default list keeps it on V1.
    SQLConf.USE_V1_SOURCE_LIST.key -> (if (useV1) "avro,csv,json,kafka,orc,parquet,text" else ""))

  /** The cluster's auto-CTE configuration, with only the read path differing. */
  private def clusterConf(useV1: Boolean): Seq[(String, String)] = Seq(
    SQLConf.AUTO_CTE_CACHE_MIN_SIZE_BYTES.key -> "-1",
    SQLConf.CBO_ENABLED.key -> "true",
    SQLConf.PLAN_STATS_ENABLED.key -> "true",
    SQLConf.AUTO_CTE_SKIP_WHEN_PRUNING_APPLICABLE.key -> "true",
    SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
    SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
    // On a V2 relation this rule reads stats before V2ScanRelationPushDown, which throws under
    // spark.testing (q14a, q14b). It changes no verdict on V1, so both arms run without it.
    SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> PushDownLeftSemiAntiJoin.ruleName) ++
    readPathConf(useV1)

  /** The kinds of file relation the analyzed plan reads, so an arm cannot use the other's. */
  private def readPathsOf(sqlText: String): Set[String] =
    spark.sql(sqlText).queryExecution.analyzed.collectWithSubqueries {
      case _: LogicalRelation => "V1"
      case _: DataSourceV2Relation => "V2"
    }.toSet

  /**
   * Counts the CTE defs the veto tags. It reads the analyzed plan because a vetoed CTE is inlined
   * and leaves no `CTERelationDef` in the optimized one. `TagPruningVetoCTE.vetoCount` is not used:
   * it is process-wide, so other suites in the same JVM add to it.
   */
  private def vetoedDefs(sqlText: String): Int = {
    val analyzed = spark.sql(sqlText).queryExecution.analyzed
    TagPruningVetoCTE.apply(analyzed)
      .collectWithSubqueries { case d: CTERelationDef if d.pruningVeto => d }.size
  }

  private def cachesBody(sqlText: String): Boolean =
    spark.sql(sqlText).queryExecution.optimizedPlan.toString.contains("InMemoryRelation")

  private def sqlOf(name: String): String =
    resourceToString(s"tpcds/$name.sql",
      classLoader = Thread.currentThread().getContextClassLoader)

  /** The 14 queries auto-CTE hits, i.e. the ones whose verdict can differ at all. */
  private val queries = Seq(
    "q2", "q14a", "q14b", "q23a", "q23b", "q24a", "q24b",
    "q39a", "q39b", "q47", "q57", "q74", "q75", "q95")

  /** (vetoed defs, body cached) per query, with every query checked to read through `path`. */
  private def verdicts(useV1: Boolean): Map[String, (Int, Boolean)] = {
    val path = if (useV1) "V1" else "V2"
    registerViews(useV1)
    queries.map { q =>
      val sqlText = sqlOf(q)
      withSQLConf(clusterConf(useV1): _*) {
        spark.sharedState.autoCTECacheManager.clearAll(spark)
        val paths = readPathsOf(sqlText)
        assert(paths == Set(path), s"$q under the $path arm reads through $paths")
        q -> (vetoedDefs(sqlText), cachesBody(sqlText))
      }
    }.toMap
  }

  test("veto verdicts are identical under the V1 and V2 read paths") {
    assume(hasData, s"no partitioned TPC-DS dataset at $dataPath")
    val v1 = verdicts(useV1 = true)
    val v2 = verdicts(useV1 = false)
    val rows = queries.map { q =>
      val (v1Veto, v1Cache) = v1(q)
      val (v2Veto, v2Cache) = v2(q)
      (q, v1Veto, v1Cache, v2Veto, v2Cache)
    }
    val flipped = rows.collect {
      case (q, v1Veto, v1Cache, v2Veto, v2Cache) if v1Veto != v2Veto || v1Cache != v2Cache => q
    }
    // The table is the deliverable: a flip needs the per-query numbers to be read, not
    // just the fact that one happened.
    // scalastyle:off println
    println("PARITY query  v1Veto v1Cache  v2Veto v2Cache  flipped")
    rows.foreach { case (q, v1v, v1c, v2v, v2c) =>
      val mark = if (v1v != v2v || v1c != v2c) "YES" else ""
      println(f"PARITY $q%-6s $v1v%6d $v1c%7s  $v2v%6d $v2c%7s  $mark")
    }
    // scalastyle:on println
    assert(flipped.isEmpty,
      s"the veto verdict differs between the V1 and V2 read paths for ${flipped.mkString(", ")}" +
        " -- followups item 2's conclusion no longer holds. Read the two predicates" +
        " separately before touching the heuristic; the composite !A && B cannot say which" +
        " one moved.")
  }
}
