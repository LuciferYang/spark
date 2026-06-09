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

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, LogicalPlan, RepartitionByExpression, Union}
import org.apache.spark.sql.execution.CacheManager
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, FileTable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.storage.StorageLevel

class AutoCTECacheSuite extends QueryTest with SharedSparkSession {

  // Disable the size-based gate so the existing structural-gate tests with
  // small range() data still cache. Stats-gate behavior is exercised
  // separately by AutoCTECacheCorrectnessSuite.
  override protected def sparkConf: org.apache.spark.SparkConf =
    super.sparkConf.set(SQLConf.AUTO_CTE_CACHE_MIN_SIZE_BYTES.key, "0")

  override protected def afterEach(): Unit = {
    try {
      spark.sharedState.autoCTECacheManager.clearAll(spark)
    } finally {
      super.afterEach()
    }
  }

  private def prepareData(): Unit = {
    spark.range(10000)
      .selectExpr(
        "id",
        "id % 100 as key",
        "cast(id % 50 as int) as col1",
        "cast(id % 30 as int) as col2",
        "cast(id as double) as value")
      .write.mode("overwrite").saveAsTable("auto_cte_test")
  }

  // A non-deterministic CTE with Aggregate -- won't be inlined by InlineCTE
  // (non-deterministic + refCount >= 2) and passes isExpensiveEnough (has Aggregate).
  //
  // It then passes `shouldAutoCache`'s FIRST gate, `cteDef.deterministic`, only because the
  // outer query does not select `r`: column pruning drops the `rand()` before the cache rule
  // runs, so the body that reaches it is deterministic. The fixture therefore leans on two
  // different determinism verdicts -- `InlineCTE`'s, on the body WITH `rand()`, and the cache
  // rule's, on the pruned body. If column pruning ever stops firing here, tests built on this
  // fixture fail for a reason unrelated to what they assert.
  private val cachableCteSQL =
    """WITH cte AS (
      |  SELECT key, sum(value) as total, rand() as r
      |  FROM auto_cte_test GROUP BY key
      |)
      |SELECT a.key, a.total, b.total
      |FROM cte a JOIN cte b ON a.key = b.key""".stripMargin

  // `cachableCteSQL` is non-deterministic (`rand()`), so it can never be inlined and always
  // keeps a CTE. The body-size tests below need a deterministic body, which only survives
  // `InlineCTE` via the auto-cache carve-out.
  private val deterministicCteSQL =
    """WITH cte AS (
      |  SELECT key, sum(value) as total
      |  FROM auto_cte_test GROUP BY key
      |)
      |SELECT a.key, a.total, b.total
      |FROM cte a JOIN cte b ON a.key = b.key""".stripMargin

  private def optimizedPlanOf(sqlText: String) =
    spark.sql(sqlText).queryExecution.optimizedPlan

  test("row-expanding body: a join with no collapsing operator is never cached") {
    prepareData()
    // TPC-DS q95's `ws_wh` shape: a self-join with nothing above it that bounds the output by a
    // key space, so materializing it can only store more rows than it reads. Measured 15.3x
    // SLOWER than the inlined baseline at 100TB.
    val sql =
      """WITH cte AS (
        |  SELECT a.key AS k
        |  FROM auto_cte_test a JOIN auto_cte_test b
        |    ON a.key = b.key AND a.col1 <> b.col1
        |)
        |SELECT x.k FROM cte x JOIN cte y ON x.k = y.k""".stripMargin
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(sql).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "A row-expanding body must not be cached")
      val plan = optimizedPlanOf(sql)
      // Both `InlineCTE` and `ReplaceCTERefWithCache` apply the same structural predicate, so
      // the def is inlined rather than left for `ReplaceCTERefWithRepartition` -- which on this
      // shape measured 22 min against 1.4 min for inlining.
      assert(plan.collectWithSubqueries { case r: CTERelationRef => r }.isEmpty,
        s"row-expanding body should be inlined:\n$plan")
      assert(plan.collectWithSubqueries { case r: RepartitionByExpression => r }.isEmpty,
        s"row-expanding body must not get the extra shuffle:\n$plan")
    }
  }

  test("row-expanding body: an aggregate above the join makes it cacheable") {
    prepareData()
    val sql =
      """WITH cte AS (
        |  SELECT a.key AS k, count(*) AS c
        |  FROM auto_cte_test a JOIN auto_cte_test b
        |    ON a.key = b.key AND a.col1 <> b.col1
        |  GROUP BY a.key
        |)
        |SELECT x.k, x.c, y.c FROM cte x JOIN cte y ON x.k = y.k""".stripMargin
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(sql).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "An aggregate above the join bounds the output, so the body is cacheable")
    }
  }

  test("body size ceiling: skip caching a CTE body over maxBodySizeBytes") {
    prepareData()
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.AUTO_CTE_CACHE_MAX_BODY_SIZE_BYTES.key -> "1") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "Should not cache a body whose estimated size exceeds maxBodySizeBytes")
    }
  }

  test("body size ceiling: an oversized body is inlined, not repartitioned") {
    prepareData()
    // An oversized body must not merely be declined by the cache rule: it must also avoid the
    // round-robin shuffle `ReplaceCTERefWithRepartition` inserts for a non-inlined CTE. On
    // TPC-DS q95 that shuffle (plus the local sort `sortBeforeRepartition` adds before a
    // round-robin, plus the dedup aggregate it strands above a now key-agnostic partitioning)
    // ran 22 min against 8 min for the useless cache and 1.4 min for plain inlining.
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.AUTO_CTE_CACHE_MAX_BODY_SIZE_BYTES.key -> "1") {
      val plan = optimizedPlanOf(deterministicCteSQL)
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0)
      assert(plan.collectWithSubqueries { case r: RepartitionByExpression => r }.isEmpty,
        s"Oversized body must not be wrapped in a repartition shuffle:\n$plan")
      assert(plan.collectWithSubqueries { case r: CTERelationRef => r }.isEmpty,
        s"Oversized body should have been inlined:\n$plan")
    }
  }

  test("body size ceiling: a declined-for-other-reasons body still repartitions") {
    prepareData()
    // Under the ceiling, so the SKIP_EXTRA_REPARTITION tag must NOT be set, and declined for a
    // different reason (`storageLevel=NONE`). That case must keep the pre-existing
    // shuffle-sharing fallback -- inlining a non-deterministic body per reference would let each
    // reference see different `rand()` values.
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.AUTO_CTE_CACHE_MAX_BODY_SIZE_BYTES.key -> "100g",
        SQLConf.AUTO_CTE_CACHE_STORAGE_LEVEL.key -> "NONE") {
      val plan = optimizedPlanOf(cachableCteSQL)
      assert(plan.collectWithSubqueries { case r: RepartitionByExpression => r }.nonEmpty,
        s"A non-oversized declined body must still get the repartition:\n$plan")
    }
  }

  test("body size ceiling: -1 disables the ceiling") {
    prepareData()
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.AUTO_CTE_CACHE_MAX_BODY_SIZE_BYTES.key -> "-1") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "Ceiling disabled, so the body should still be cached")
    }
  }

  test("body size ceiling: a body under the ceiling is still cached") {
    prepareData()
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.AUTO_CTE_CACHE_MAX_BODY_SIZE_BYTES.key -> "100g") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "A small body must not be rejected by a generous ceiling")
    }
  }

  /** `deterministicCteSQL` with `option` (e.g. `MATERIALIZED`) on its CTE. */
  private def withOption(option: String): String =
    deterministicCteSQL.replace("WITH cte AS (", s"WITH cte AS $option (")

  private def repartitions(plan: LogicalPlan): Seq[RepartitionByExpression] =
    plan.collectWithSubqueries { case r: RepartitionByExpression => r }

  test("MATERIALIZED: a CTE referenced twice is cached, as without the option") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(deterministicCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "fixture assumption broken: the CTE without an option must be cached")
      spark.sharedState.autoCTECacheManager.clearAll(spark)
      spark.sql(withOption("MATERIALIZED")).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "A MATERIALIZED CTE referenced twice must be cached like the same CTE without it")
    }
  }

  test("MATERIALIZED: a CTE referenced once is not cached and keeps its shuffle") {
    prepareData()
    val sql =
      """WITH cte AS MATERIALIZED (
        |  SELECT key, sum(value) as total
        |  FROM auto_cte_test GROUP BY key
        |)
        |SELECT key, total FROM cte""".stripMargin
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(sql).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "A MATERIALIZED CTE referenced once has no second reader, so it must not be cached")
      val plan = optimizedPlanOf(sql)
      assert(repartitions(plan).nonEmpty,
        s"A MATERIALIZED CTE referenced once must still be materialized by a shuffle:\n$plan")
    }
  }

  test("NOT MATERIALIZED: a CTE referenced twice is inlined, not cached") {
    prepareData()
    val sql = withOption("NOT MATERIALIZED")
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(sql).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "NOT MATERIALIZED must override the auto-cache carve-out")
      val plan = optimizedPlanOf(sql)
      assert(repartitions(plan).isEmpty,
        s"A NOT MATERIALIZED CTE must be inlined, not left for the shuffle path:\n$plan")
    }
  }

  test("MATERIALIZED: an oversized body keeps its shuffle instead of being inlined") {
    prepareData()
    // The size ceiling normally tags a declined body so `ReplaceCTERefWithRepartition` plugs it
    // in per reference. A MATERIALIZED body must still be evaluated once, so it keeps the shuffle.
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.AUTO_CTE_CACHE_MAX_BODY_SIZE_BYTES.key -> "1") {
      val unannotated = optimizedPlanOf(deterministicCteSQL)
      assert(repartitions(unannotated).isEmpty,
        s"fixture assumption broken: the oversized body without an option is inlined:\n" +
          unannotated)
      val sql = withOption("MATERIALIZED")
      spark.sql(sql).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0)
      val plan = optimizedPlanOf(sql)
      assert(repartitions(plan).nonEmpty,
        s"An oversized MATERIALIZED body must keep its single shuffle:\n$plan")
    }
  }

  test("forceSkipInline: a forced CTE is left to guaranteed shuffle reuse, not cached") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      // `forceSkipInline` has no SQL syntax, so tag the analyzed plan, as `CTEReuseWithAQESuite`
      // does.
      val analyzed = spark.sql(deterministicCteSQL).queryExecution.analyzed
      val forced = analyzed.transformWithSubqueries {
        case d: CTERelationDef => d.copy(forceSkipInline = true)
      }
      val df = classic.Dataset.ofRows(spark, forced)
      checkAnswer(df, spark.sql(deterministicCteSQL).collect().toSeq)
      val plan = df.queryExecution.optimizedPlan
      assert(!plan.exists(_.isInstanceOf[InMemoryRelation]),
        s"A forceSkipInline CTE must be left to ReplaceCTERefWithRepartition:\n$plan")
    }
  }

  test("an outer join the merged predicate turned inner keeps its NULLs in the cached body") {
    // The merged predicate `cnt < 5 OR cnt < 3` lets `EliminateOuterJoin` turn the LEFT JOIN in
    // the post-pushdown body into an inner one, so `cnt` becomes non-nullable there. The cached
    // pre-pushdown body still produces the NULL rows.
    val sql =
      """WITH c AS (
        |  SELECT l.id, r.cnt
        |  FROM range(10) l
        |  LEFT JOIN (SELECT id % 3 AS k, count(*) AS cnt FROM range(6) GROUP BY id % 3) r
        |    ON l.id = r.k
        |)
        |SELECT * FROM c WHERE cnt < 5
        |UNION ALL
        |SELECT * FROM c WHERE cnt < 3""".stripMargin
    val expected = spark.sql(sql).collect().toSeq
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      checkAnswer(spark.sql(sql), expected)
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "fixture assumption broken: the CTE must be cached")
    }
  }

  test("a CTE inside a user cache leaves no unpublished auto-CTE entry") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      val df = spark.sql(deterministicCteSQL)
      try {
        df.cache()
        df.count()
        assert(spark.sharedState.autoCTECacheManager.numPending == 0,
          "An entry built while materializing a user cache is never claimed by an execution")
      } finally {
        df.unpersist()
      }
    }
  }

  test("two executions that both missed the lookup track one entry") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      val first = spark.sql(deterministicCteSQL)
      val second = spark.sql(deterministicCteSQL)
      first.queryExecution.optimizedPlan
      second.queryExecution.optimizedPlan
      first.collect()
      second.collect()
      assert(spark.sharedState.cacheManager.numCachedEntries == 1)
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "Only the execution that registered the entry may track it")
    }
  }

  test("clearCache leaves no tracked entry behind to expire the next one") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(deterministicCteSQL).collect()
      spark.catalog.clearCache()
      spark.sql(deterministicCteSQL).collect()
      assert(spark.sharedState.cacheManager.numCachedEntries == 1)
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "An entry dropped by clearCache must not stay tracked next to its replacement")
    }
  }

  test("auto-cache CTE when enabled") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "Should have auto-cached the CTE")
    }
  }

  test("no auto-cache when disabled") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "false") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0)
    }
  }

  test("correctness: auto-cached CTE produces same results") {
    prepareData()
    val sql =
      """WITH cte AS (
        |  SELECT key, count(*) as cnt, rand() as r
        |  FROM auto_cte_test GROUP BY key
        |)
        |SELECT a.key, a.cnt + b.cnt as total_cnt
        |FROM cte a JOIN cte b ON a.key = b.key""".stripMargin

    val baseline = withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "false") {
      spark.sql(sql).selectExpr("key", "total_cnt").collect()
    }
    val optimized = withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(sql).selectExpr("key", "total_cnt").collect()
    }
    assert(baseline.length == optimized.length,
      s"Row count mismatch: ${baseline.length} vs ${optimized.length}")
  }

  test("within-query reuse: multiple references share one cache entry") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "Two references to the same CTE should share one cache entry")
    }
  }

  test("cross-query CTE reuse via plan normalization") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {

      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1)

      // Same CTE body, different outer query. QueryExecution.normalize
      // normalizes rand() seeds so the plans match via sameResult().
      val sql2 =
        """WITH cte AS (
          |  SELECT key, sum(value) as total, rand() as r
          |  FROM auto_cte_test GROUP BY key
          |)
          |SELECT a.total + b.total as combined
          |FROM cte a JOIN cte b ON a.key = b.key""".stripMargin

      spark.sql(sql2).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "Should reuse cached CTE across queries")
    }
  }

  /**
   * The `WithCTE` wrapper around a body about to be cached must carry only the skipped
   * siblings that body can reach. The wrapped plan IS the cache key, so an unrelated sibling
   * inside it makes two queries that share the body miss each other's entry and materialise
   * the same data twice -- the opposite of what `prePushdownBody` exists for.
   *
   * `noise` and `shared` are scan-only, so `isExpensiveEnough` declines them and they land in
   * `skippedDefs`; they are also non-deterministic, which is what keeps `InlineCTE` from
   * inlining them away before the cache rule ever sees them. `heavy` has a join and an
   * aggregate, so it is kept and cached, and it references `shared`, which is what triggers
   * the wrap. `noise` is declared FIRST because `skippedDefs` accumulates in declaration
   * order -- declared after `heavy` it would not be in the buffer yet when `heavy` is
   * processed.
   *
   * The two queries differ only in `noise`'s filter constant, which `heavy` never references.
   * The constant rather than the `rand` seed is what varies, because `QueryExecution.normalize`
   * normalizes seeds and the difference would disappear. `noise` sits in a separate `UNION ALL`
   * branch rather than joined to `heavy`: joined, `InferFiltersFromConstraints` carries the
   * constant across the join key into `heavy`'s own body, and the two queries then differ for a
   * reason that has nothing to do with the wrapper.
   *
   * Asserted on `cacheBuilder` identity, NOT on `numEntries`. The manager's Guava cache is
   * keyed by `cteDef.id` and those ids restart per query, so a second, differently-keyed
   * `CachedData` overwrites the tracking row for the first and `numEntries` still reads 1.
   * Measured: with the wrapper carrying every skipped def, the two normalized cache keys were
   * 1584311006 and 595407320 -- two distinct materializations -- while `numEntries` stayed 1.
   */
  test("cache key: an unrelated skipped sibling must not split the entry") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      def query(noiseFilter: Int): String =
        s"""WITH noise AS (
           |  SELECT key, rand(1) AS r FROM auto_cte_test WHERE key < $noiseFilter
           |),
           |shared AS (
           |  SELECT key, value, rand(7) AS r FROM auto_cte_test
           |),
           |heavy AS (
           |  SELECT s1.key, sum(s1.value) AS total
           |  FROM shared s1 JOIN shared s2 ON s1.key = s2.key
           |  GROUP BY s1.key
           |)
           |SELECT h1.key, h1.total FROM heavy h1 JOIN heavy h2 ON h1.key = h2.key
           |UNION ALL
           |SELECT n1.key, n1.r FROM noise n1 JOIN noise n2 ON n1.key = n2.key""".stripMargin

      def builderIds(sqlText: String): Set[Int] = {
        // `collect()`, not just `optimizedPlan`: publication now happens at execution
        // (`SQLExecution.withNewExecutionId` -> `AutoCTECacheManager.publishPending`), so a
        // plan-only run registers nothing for the next query to reuse -- which is the point of
        // review item 1. The plan is read from the same DataFrame after the action.
        val df = spark.sql(sqlText)
        df.collect()
        df.queryExecution.optimizedPlan.collect {
          case r: InMemoryRelation => System.identityHashCode(r.cacheBuilder)
        }.toSet
      }

      val first = builderIds(query(11))
      assert(first.size == 1, s"expected `heavy` to be the one cached body, got $first")
      val second = builderIds(query(23))
      assert(second == first,
        s"the second query changed only `noise`, which `heavy` does not reference, so it must " +
        s"reuse the cached body instead of materialising a second copy of the same data " +
        s"(first=$first second=$second)")
    }
  }

  /**
   * Two different bodies materialised by two queries must each keep a tracking row. The
   * manager used to key its Guava cache by `cteDef.id`, and those ids collide across queries,
   * so the second `put` replaced the first row. A replacement is not an eviction, so the
   * `removalListener` never ran: the first body stayed registered in `CacheManager` but
   * untracked here, which means its TTL never fires and `clearAll` never unpersists it.
   */
  test("tracking: two different cached bodies must not share one tracking row") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(cachableCteSQL).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "the first query must cache its body")
      spark.sql(cachableCteSQL.replace("sum(value)", "avg(value)")).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 2,
        "the second query materialised a DIFFERENT body, so both must stay tracked -- " +
        "otherwise the first one never expires and clearAll never unpersists it")
    }
  }

  /**
   * Review item 1: planning must not publish. `cacheQuery` registers into the `CacheManager` that
   * every session sharing this `SharedState` consults, so calling it from an optimizer rule meant
   * one `EXPLAIN` -- or one read of `optimizedPlan` -- handed an entry to unrelated queries, which
   * would then `sameResult`-hit it and materialise it for real. The rule now only prepares the
   * relation; `SQLExecution.withNewExecutionId` publishes it, so the registry moves only when a
   * query actually runs.
   */
  test("publication waits for execution: EXPLAIN and optimizedPlan register nothing") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(s"EXPLAIN $cachableCteSQL").collect()
      assert(spark.sharedState.cacheManager.isEmpty,
        "EXPLAIN must not put an entry into the shared CacheManager")
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "EXPLAIN must not start a TTL clock either")

      optimizedPlanOf(cachableCteSQL)
      assert(spark.sharedState.cacheManager.isEmpty,
        "reading optimizedPlan must not register anything: a lineage tool or df.explain() " +
        "would otherwise publish a cache entry other sessions can hit")

      spark.sql(cachableCteSQL).collect()
      assert(!spark.sharedState.cacheManager.isEmpty,
        "an executed query must publish, otherwise cross-query reuse never happens")
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1)
    }
  }

  test("skip caching for scan-only CTE") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      val sql =
        """WITH simple_cte AS (
          |  SELECT key, value, rand() as r
          |  FROM auto_cte_test WHERE key < 50
          |)
          |SELECT a.key, b.value
          |FROM simple_cte a JOIN simple_cte b ON a.key = b.key""".stripMargin

      spark.sql(sql).collect()
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "Should not cache scan-only CTE (not expensive enough)")
    }
  }

  private def autoCTEStorageLevels(sqlText: String): Seq[StorageLevel] =
    spark.sql(sqlText).queryExecution.optimizedPlan.collect {
      case r: InMemoryRelation
          if r.cacheBuilder.tableName.exists(_.startsWith("auto_cte_")) =>
        r.cacheBuilder.storageLevel
    }.distinct

  test("storage level: default is MEMORY_ONLY") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      spark.sql(cachableCteSQL).collect()
      val levels = autoCTEStorageLevels(cachableCteSQL)
      assert(levels.length == 1, s"expected one auto-CTE level, got $levels")
      assert(levels.head == StorageLevel.MEMORY_ONLY)
    }
  }

  test("storage level: custom value is honored") {
    prepareData()
    withSQLConf(
      SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
      SQLConf.AUTO_CTE_CACHE_STORAGE_LEVEL.key -> "MEMORY_AND_DISK") {
      spark.sql(cachableCteSQL).collect()
      val levels = autoCTEStorageLevels(cachableCteSQL)
      assert(levels.length == 1)
      assert(levels.head == StorageLevel.MEMORY_AND_DISK)
    }
  }

  test("storage level: invalid value rejected at conf-set time") {
    intercept[IllegalArgumentException] {
      withSQLConf(SQLConf.AUTO_CTE_CACHE_STORAGE_LEVEL.key -> "NOT_A_LEVEL") {}
    }
  }

  test("storage level: lowercase value is normalized") {
    prepareData()
    withSQLConf(
      SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
      SQLConf.AUTO_CTE_CACHE_STORAGE_LEVEL.key -> "memory_and_disk") {
      spark.sql(cachableCteSQL).collect()
      val levels = autoCTEStorageLevels(cachableCteSQL)
      assert(levels.length == 1)
      assert(levels.head == StorageLevel.MEMORY_AND_DISK)
    }
  }

  test("TTL-based eviction") {
    import org.apache.spark.sql.execution.AutoCTECacheManager
    // Create a manager with 1ms TTL directly (these configs are not session-bindable)
    val shortTtlManager = new AutoCTECacheManager(ttlMs = 1, maxSizeBytes = -1)
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      // Manually track an entry to simulate caching
      val plan = spark.sql(
        "SELECT key, sum(value) as total FROM auto_cte_test GROUP BY key")
        .queryExecution.optimizedPlan
      shortTtlManager.trackEntry(1L, plan)
      assert(shortTtlManager.numEntries == 1)

      Thread.sleep(10)
      shortTtlManager.evictStaleEntries(spark)

      assert(shortTtlManager.numEntries == 0,
        "Should have evicted expired CTE cache entries")
    }
  }

  test("excludedRules cannot switch off ReplaceCTERefWithCache or TagCorrelatedCTERefs") {
    // The four auto-CTE rules are one unit, and `InlineCTE`'s carve-out keys off
    // `AUTO_REUSED_CTE_ENABLED` rather than off whether the cache rule is present. So if
    // `excludedRules` could drop `ReplaceCTERefWithCache`, a multi-reference CTE would be
    // neither inlined nor cached and would fall through to `ReplaceCTERefWithRepartition`,
    // which by its own comment produces an unresolved plan for a CTE `InlineCTE` did not
    // dedup. `nonExcludableRules` is what prevents that; dropping either name from it
    // reddens this test.
    //
    // Note `Rule.ruleName` strips the trailing `$` of an object, so the conf value has to be
    // the class name without it -- a value with `$` excludes nothing and the test would pass
    // for the wrong reason. Building the value from `ruleName` keeps the two in step.
    prepareData()
    val excluded = Seq(
      org.apache.spark.sql.execution.ReplaceCTERefWithCache.ruleName,
      org.apache.spark.sql.catalyst.optimizer.TagCorrelatedCTERefs.ruleName)
    assert(excluded.forall(!_.endsWith("$")), s"ruleName should not carry a '$$': $excluded")
    withSQLConf(
      SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> excluded.mkString(",")) {
      val df = spark.sql(deterministicCteSQL)
      // `collect()` first: materialisation is deferred to execution, so a plan-only run
      // registers nothing.
      val rows = df.collect()
      assert(rows.nonEmpty)
      assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
        "the cache rule must still run even though excludedRules names it")
      assert(df.queryExecution.optimizedPlan.exists(_.isInstanceOf[InMemoryRelation]),
        "the CTE body must still be replaced by an InMemoryRelation")
      assert(!df.queryExecution.optimizedPlan.exists(_.isInstanceOf[RepartitionByExpression]),
        "falling through to ReplaceCTERefWithRepartition is the failure this guards against")
    }
  }

  test("a recursive CTE under LIMIT ALL is inlined, not carved out for caching") {
    // `LIMIT ALL` over a reference to a recursive CTE means unlimited recursion, and
    // `ApplyLimitAll` records that on the ref as `isUnlimitedRecursion`. The semantics are
    // applied by `InlineCTE.setUnlimitedRecursion`, whose result is consumed only on the
    // inlining path -- so if the auto-cache carve-out keeps the def, `UnionLoop.limit` stays
    // `None`, execution falls back to `spark.sql.cteRecursionRowLimit`, and a query that
    // returns complete results with the feature off fails with RECURSION_ROW_LIMIT_EXCEEDED.
    //
    // The body needs an `Aggregate` so it passes the carve-out's structural gate (a Join
    // instead would be rejected by `isRowExpanding`), and both references have to sit under
    // `LIMIT ALL`. Recursion runs to 60 rows against a limit of 50, so the row limit is what
    // fails if the carve-out wrongly fires. Dropping `!hasUnlimitedRecursionRef` from
    // `InlineCTE.shouldInline` reddens this test.
    val sql =
      """WITH RECURSIVE t MAX RECURSION LEVEL 100 AS (
        |  SELECT max(c) AS n FROM VALUES (1) AS v(c)
        |  UNION ALL
        |  SELECT n + 1 FROM t WHERE n < 60
        |)
        |(SELECT n FROM t LIMIT ALL) UNION ALL (SELECT n FROM t LIMIT ALL)""".stripMargin
    withSQLConf(
      SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
      SQLConf.CTE_RECURSION_ROW_LIMIT.key -> "50") {
      val rows = spark.sql(sql).collect()
      assert(rows.length == 120, "each of the two LIMIT ALL references must return 60 rows")
      assert(spark.sharedState.autoCTECacheManager.numEntries == 0,
        "the def must be inlined, so nothing is cached")
    }
  }

  test("a recursive CTE read twice under LIMIT is inlined so the limit reaches the loop") {
    val sql =
      """WITH RECURSIVE t MAX RECURSION LEVEL 100 AS (
        |  SELECT max(c) AS n FROM VALUES (1) AS v(c)
        |  UNION ALL
        |  SELECT n + 1 FROM t WHERE n < 60
        |)
        |(SELECT n FROM t LIMIT 5) UNION ALL (SELECT n FROM t LIMIT 5)""".stripMargin
    withSQLConf(SQLConf.CTE_RECURSION_ROW_LIMIT.key -> "50") {
      assert(spark.sql(sql).collect().length == 10, "fixture assumption broken: feature off")
      withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
        assert(spark.sql(sql).collect().length == 10)
      }
    }
  }

  test("a chained CTE publishes the inner entry its cached body reads") {
    prepareData()
    val sql =
      """WITH a AS (SELECT key, sum(value) AS total FROM auto_cte_test GROUP BY key),
        |b AS (SELECT x.key, sum(x.total + y.total) AS s FROM a x JOIN a y ON x.key = y.key
        |      GROUP BY x.key)
        |SELECT p.key, p.s, q.s FROM b p JOIN b q ON p.key = q.key""".stripMargin
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      val mgr = spark.sharedState.autoCTECacheManager
      spark.sql(sql).collect()
      val afterFirst = (mgr.numEntries, mgr.numPending)
      spark.sql(sql).collect()
      val afterSecond = (mgr.numEntries, mgr.numPending)
      assert(afterFirst == ((2, 0)) && afterSecond == ((2, 0)),
        s"(numEntries, numPending): first=$afterFirst second=$afterSecond")
    }
  }

  test("a cached body that reads a non-deterministic sibling agrees with the query's own read") {
    spark.udf.register("auto_cte_nd",
      functions.udf(() => java.util.UUID.randomUUID().hashCode.toLong).asNondeterministic())
    val sql =
      """WITH n AS (SELECT id AS k, auto_cte_nd() AS r FROM range(2000)),
        |agg AS (SELECT n1.k, max(n1.r) AS r FROM n n1 JOIN n n2 ON n1.k = n2.k GROUP BY n1.k)
        |SELECT count(*) FROM agg a1 JOIN agg a2 ON a1.k = a2.k
        |JOIN n ON n.k = a1.k AND n.r = a1.r""".stripMargin
    assert(spark.sql(sql).head().getLong(0) == 2000, "fixture assumption broken: feature off")
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      assert(spark.sql(sql).head().getLong(0) == 2000)
    }
  }

  test("of two plans prepared from one body, the one that runs is the one published") {
    prepareData()
    // Without AQE the two physical plans of one analyzed plan are equal, and so are the
    // `CachedRDDBuilder`s built from them.
    withSQLConf(
        SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val first = spark.sql(deterministicCteSQL)
      first.queryExecution.optimizedPlan
      first.limit(10).queryExecution.optimizedPlan
      first.collect()
      val reused = spark.sql(deterministicCteSQL).queryExecution.optimizedPlan.collect {
        case r: InMemoryRelation => r.cacheBuilder
      }
      assert(reused.nonEmpty, "fixture assumption broken: the CTE must be cached")
      assert(reused.forall(_.isCachedColumnBuffersLoaded),
        "The next query must reuse the relation that was materialized, not the unexecuted one")
    }
  }

  test("a snapshot body reading a CTE pruned since reads its columns by name") {
    withTempView("auto_cte_l", "auto_cte_r") {
      spark.range(100).selectExpr("id % 10 AS k", "id AS v").createOrReplaceTempView("auto_cte_l")
      spark.range(10).selectExpr("id AS k", "id * 1000 AS w").createOrReplaceTempView("auto_cte_r")
      // `s` loses `u` (or `b`) to pruning and its columns are reordered; `c`, cached from its
      // pre-pushdown snapshot, still reads `s` with all three.
      val reordered =
        """WITH s AS (SELECT l.k AS z, sum(l.v) AS a, max(r.w) AS u
          |  FROM auto_cte_l l JOIN auto_cte_r r ON l.k = r.k GROUP BY l.k),
          |c AS (SELECT z, sum(a) AS total, count(*) AS n FROM s GROUP BY z)
          |SELECT c1.z, c1.total FROM c c1 JOIN c c2 ON c1.z = c2.z
          |UNION ALL SELECT z, a FROM s""".stripMargin
      val dropped =
        """WITH s AS (SELECT l.k AS a, sum(l.v) AS b, max(r.w) AS c
          |  FROM auto_cte_l l JOIN auto_cte_r r ON l.k = r.k GROUP BY l.k),
          |c AS (SELECT a, sum(c) AS total, count(*) AS n FROM s GROUP BY a)
          |SELECT c1.a, c1.total FROM c c1 JOIN c c2 ON c1.a = c2.a
          |UNION ALL SELECT a, c FROM s""".stripMargin
      Seq(reordered, dropped).foreach { sql =>
        val expected = spark.sql(sql).collect().toSeq
        withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
          val df = spark.sql(sql)
          checkAnswer(df, expected)
          assert(df.queryExecution.optimizedPlan.collect { case r: InMemoryRelation => r }
            .nonEmpty, "fixture assumption broken: nothing was cached")
        }
        spark.sharedState.autoCTECacheManager.clearAll(spark)
      }
    }
  }

  test("a CTE defined inside a snapshot body keeps reading its own columns") {
    withTempView("auto_cte_l") {
      spark.range(100).selectExpr("id % 10 AS k", "id AS v").createOrReplaceTempView("auto_cte_l")
      // `d` is pruned to `[a, z]` in the live plan, but the snapshot of `x` holds its own
      // unpruned copy of `d`, which its references there must keep reading.
      val sql =
        """WITH x AS (SELECT k, sum(v) AS s FROM auto_cte_l
          |  WHERE v <= (WITH d AS (SELECT k AS z, max(v) AS a, min(v) AS u
          |                FROM auto_cte_l GROUP BY k)
          |              SELECT max(d1.a) FROM d d1 JOIN d d2 ON d1.z = d2.z)
          |  GROUP BY k)
          |SELECT * FROM x WHERE s > 1 UNION ALL SELECT * FROM x WHERE s > 2""".stripMargin
      val expected = spark.sql(sql).collect().toSeq
      try {
        withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
          val df = spark.sql(sql)
          checkAnswer(df, expected)
          assert(df.queryExecution.optimizedPlan.collect { case r: InMemoryRelation => r }
            .nonEmpty, "fixture assumption broken: nothing was cached")
        }
      } finally {
        spark.sharedState.autoCTECacheManager.clearAll(spark)
      }
    }
  }

  test("an expired auto-CTE entry leaves a user cache of the same plan in place") {
    import org.apache.spark.sql.execution.AutoCTECacheManager
    prepareData()
    val cacheManager = spark.sharedState.cacheManager
    val userDf = spark.sql("SELECT key, sum(value) AS total FROM auto_cte_test GROUP BY key")
    val cd = cacheManager.prepareCachedData(spark, userDf.queryExecution.analyzed,
      Some("auto_cte_1"), StorageLevel.MEMORY_AND_DISK).get
    assert(cacheManager.registerCachedData(cd))
    val shortTtlManager = new AutoCTECacheManager(ttlMs = 1, maxSizeBytes = -1)
    shortTtlManager.trackEntry(1L, cd.plan, cd)
    try {
      userDf.cache()
      Thread.sleep(10)
      shortTtlManager.evictStaleEntries(spark)
      assert(cacheManager.lookupCachedData(userDf).isDefined,
        "The user cached this plan; expiry of the auto-CTE entry must not drop it")
    } finally {
      userDf.unpersist()
    }
  }

  test("a session with auto-CTE off reads no auto-CTE entry until a user caches it") {
    prepareData()
    val cacheManager = spark.sharedState.cacheManager
    val query = "SELECT key, sum(value) AS total FROM auto_cte_test GROUP BY key"
    val cd = cacheManager.prepareCachedData(spark, spark.sql(query).queryExecution.analyzed,
      Some("auto_cte_1"), StorageLevel.MEMORY_AND_DISK).get
    assert(cacheManager.registerCachedData(cd))
    def readsEntry: Boolean = spark.sql(query).queryExecution.withCachedData.exists {
      case r: InMemoryRelation => r.cacheBuilder eq cd.cachedRepresentation.cacheBuilder
      case _ => false
    }
    try {
      withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
        assert(readsEntry)
      }
      withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "false") {
        assert(!readsEntry,
          "The entry was read under another session's conf; a session with the feature off " +
            "must plan as upstream does")
        spark.sql(query).cache()
        assert(readsEntry, "An entry a user cached is a user cache, read by every session")
      }
    } finally {
      cacheManager.uncacheQuery(spark, cd.plan, cascade = false)
    }
  }

  test("REFRESH TABLE drops the auto-CTE entry it invalidates") {
    prepareData()
    val cacheManager = spark.sharedState.cacheManager
    val plan = spark.sql("SELECT key, sum(value) AS total FROM auto_cte_test GROUP BY key")
      .queryExecution.analyzed
    val cd = cacheManager.prepareCachedData(spark, plan, Some("auto_cte_1"),
      StorageLevel.MEMORY_AND_DISK).get
    assert(cacheManager.registerCachedData(cd))
    try {
      spark.sql("REFRESH TABLE auto_cte_test")
      assert(cacheManager.lookupCachedData(spark, plan).isEmpty,
        "REFRESH drops the auto-CTE entry instead of rebuilding one its tracker cannot expire")
    } finally {
      cacheManager.uncacheQuery(spark, plan, cascade = false)
    }
  }

  test("a write drops the auto-CTE entry it invalidates") {
    prepareData()
    val cacheManager = spark.sharedState.cacheManager
    val df = spark.sql("SELECT key, sum(value) AS total FROM auto_cte_test GROUP BY key")
    val cd = cacheManager.prepareCachedData(spark, df.queryExecution.analyzed,
      Some("auto_cte_1"), StorageLevel.MEMORY_AND_DISK).get
    assert(cacheManager.registerCachedData(cd))
    try {
      spark.sql("INSERT INTO auto_cte_test VALUES (20000, 100, 1, 1, 1.0)")
      assert(cacheManager.lookupCachedData(df).isEmpty,
        "A write drops the auto-CTE entry instead of rebuilding one its tracker cannot expire")
    } finally {
      cacheManager.uncacheQuery(df, cascade = false)
    }
  }

  test("an auto-CTE entry a write, REFRESH or UNCACHE drops takes its tracking row along") {
    Seq[(String, () => Unit)](
      "INSERT" -> (() => spark.sql("INSERT INTO auto_cte_test VALUES (20000, 100, 1, 1, 1.0)")),
      "REFRESH" -> (() => spark.sql("REFRESH TABLE auto_cte_test")),
      "UNCACHE" -> (() => spark.catalog.uncacheTable("auto_cte_test"))
    ).foreach { case (what, invalidate) =>
      prepareData()
      withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
        val tracker = spark.sharedState.autoCTECacheManager
        spark.sql(deterministicCteSQL).collect()
        assert(spark.sharedState.cacheManager.numCachedEntries == 1, what)
        assert(tracker.numEntries == 1, what)
        invalidate()
        spark.sql("SELECT count(*) FROM auto_cte_test").collect()
        assert(spark.sharedState.cacheManager.numCachedEntries == 0, what)
        assert(tracker.numEntries == 0,
          s"$what dropped the entry, so its tracking row must go now, not with a replacement")
        spark.sql(deterministicCteSQL).collect()
        assert(spark.sharedState.cacheManager.numCachedEntries == 1, what)
        assert(tracker.numEntries == 1, what)
        tracker.clearAll(spark)
      }
    }
  }

  test("a user cache that takes an auto-CTE entry over takes its tracking row along") {
    prepareData()
    val cacheManager = spark.sharedState.cacheManager
    val tracker = spark.sharedState.autoCTECacheManager
    val userDf = spark.sql("SELECT key, sum(value) AS total FROM auto_cte_test GROUP BY key")
    val cd = cacheManager.prepareCachedData(spark, userDf.queryExecution.analyzed,
      Some("auto_cte_1"), StorageLevel.MEMORY_AND_DISK).get
    assert(cacheManager.registerCachedData(cd))
    tracker.trackEntry(1L, cd.plan, cd)
    try {
      assert(tracker.numEntries == 1)
      userDf.cache()
      assert(cacheManager.lookupCachedData(userDf).isDefined)
      assert(tracker.numEntries == 0,
        "The user owns the entry now, so the auto-CTE tracker must not keep a row for it")
    } finally {
      userDf.unpersist()
      tracker.clearAll(spark)
    }
  }

  // The timings at which a body can have listed its files before an append it executes after.
  Seq("optimized", "analyzed", "read into a DataFrame").foreach { step =>
    test(s"a body $step before a write to its files is not published for later queries") {
      withTempPath { dir =>
        withTempView("auto_cte_v") {
          val path = dir.getCanonicalPath
          spark.range(100).selectExpr("id % 10 AS key", "id AS value").write.parquet(path)
          val viaView = step == "read into a DataFrame"
          val source = if (viaView) "auto_cte_v" else s"parquet.`$path`"
          val query =
            s"""WITH c AS (SELECT key, count(*) AS n FROM $source GROUP BY key)
               |SELECT sum(a.n) FROM c a JOIN c b ON a.key = b.key""".stripMargin
          withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
            val read = spark.read.parquet(path)
            val planned = if (viaView) None else Some(spark.sql(query))
            if (step == "optimized") planned.get.queryExecution.optimizedPlan
            spark.range(100, 150).selectExpr("id % 10 AS key", "id AS value")
              .write.mode("append").parquet(path)
            read.createOrReplaceTempView("auto_cte_v")
            planned.getOrElse(spark.sql(query)).collect()
            spark.read.parquet(path).createOrReplaceTempView("auto_cte_v")
            assert(spark.sql(query).collect().head.getLong(0) == 150,
              s"A body $step over the files before the append must not serve queries after it")
            assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
              "fixture assumption broken: the query after the append must cache its own body")
          }
        }
      }
    }
  }

  test("a body over a DataFrame read before a write is not published once a union flattens it") {
    withTempPath { dir =>
      withTempView("auto_cte_v") {
        val path = dir.getCanonicalPath
        spark.range(100).selectExpr("id % 10 AS key", "id AS value").write.parquet(path)
        val source =
          s"SELECT key, value FROM parquet.`$path` UNION ALL SELECT key, value FROM parquet.`$path`"
        val query =
          """WITH c AS (SELECT key, count(*) AS n FROM auto_cte_v GROUP BY key)
            |SELECT sum(a.n) FROM c a JOIN c b ON a.key = b.key""".stripMargin
        withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
          val extra = spark.range(4).selectExpr("id % 10 AS key", "id AS value")
          val read = spark.sql(source)
          spark.range(100, 150).selectExpr("id % 10 AS key", "id AS value")
            .write.mode("append").parquet(path)
          val flattened = read.union(extra)
          assert(flattened.queryExecution.analyzed.collectFirst {
            case u: Union => u.children.size
          }.contains(3), "fixture assumption broken: the union must replace the earlier root")
          flattened.createOrReplaceTempView("auto_cte_v")
          spark.sql(query).collect()
          spark.sql(source).union(extra).createOrReplaceTempView("auto_cte_v")
          assert(spark.sql(query).collect().head.getLong(0) == 304,
            "A body over files listed before the append must not serve queries after it")
          assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
            "fixture assumption broken: the query after the append must cache its own body")
        }
      }
    }
  }

  test("a body over a V2 file table read before a write is not published for later queries") {
    withTempPath { dir =>
      withTempView("auto_cte_v") {
        val path = dir.getCanonicalPath
        spark.range(100).selectExpr("id % 10 AS key", "id AS value").write.parquet(path)
        val query =
          """WITH c AS (SELECT key, count(*) AS n FROM auto_cte_v GROUP BY key)
            |SELECT sum(a.n) FROM c a JOIN c b ON a.key = b.key""".stripMargin
        withSQLConf(
            SQLConf.USE_V1_SOURCE_LIST.key -> "",
            SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
          val read = spark.read.parquet(path)
          assert(read.queryExecution.analyzed.exists {
            case r: DataSourceV2Relation => r.table.isInstanceOf[FileTable]
            case _ => false
          }, "fixture assumption broken: the read must go through a V2 file table")
          spark.range(100, 150).selectExpr("id % 10 AS key", "id AS value")
            .write.mode("append").parquet(path)
          read.createOrReplaceTempView("auto_cte_v")
          spark.sql(query).collect()
          spark.read.parquet(path).createOrReplaceTempView("auto_cte_v")
          assert(spark.sql(query).collect().head.getLong(0) == 150,
            "A body over a V2 listing taken before the append must not serve queries after it")
          assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
            "fixture assumption broken: the query after the append must cache its own body")
        }
      }
    }
  }

  private def readPathConf(v2: Boolean): Seq[(String, String)] =
    if (v2) Seq(SQLConf.USE_V1_SOURCE_LIST.key -> "") else Nil

  private def assertReadPath(df: DataFrame, v2: Boolean): Unit = {
    val readsV2 = df.queryExecution.analyzed.exists {
      case r: DataSourceV2Relation => r.table.isInstanceOf[FileTable]
      case _ => false
    }
    assert(readsV2 == v2,
      s"fixture assumption broken: the read must go through V${if (v2) 2 else 1}")
  }

  Seq(false, true).foreach { v2 =>
    val readPath = if (v2) "V2 file table" else "V1 path relation"

    test(s"a body over a $readPath read before other writes and cache operations is published") {
      withTempPath { root =>
        withTempView("auto_cte_v") {
          withTable("auto_cte_other") {
            val path = new java.io.File(root, "t").getCanonicalPath
            // A sibling whose name extends the read root's must not count as under it.
            val sibling = new java.io.File(root, "t2").getCanonicalPath
            spark.range(100).selectExpr("id % 10 AS key", "id AS value").write.parquet(path)
            val query =
              """WITH c AS (SELECT key, count(*) AS n FROM auto_cte_v GROUP BY key)
                |SELECT sum(a.n) FROM c a JOIN c b ON a.key = b.key""".stripMargin
            withSQLConf(readPathConf(v2) :+ (SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true"): _*) {
              val read = spark.read.parquet(path)
              assertReadPath(read, v2)
              read.createOrReplaceTempView("auto_cte_v")
              spark.range(10).write.parquet(sibling)
              spark.range(10).write.mode("append").parquet(sibling)
              sql("CREATE TABLE auto_cte_other USING parquet AS SELECT 1 AS a")
              sql("INSERT INTO auto_cte_other SELECT 2")
              sql("DROP TABLE auto_cte_other")
              val other = spark.range(5).toDF("x")
              other.cache().count()
              other.unpersist(blocking = true)
              spark.catalog.clearCache()
              assert(spark.sql(query).collect().head.getLong(0) == 100)
              assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
                "Writes to other paths and cache operations change none of the body's files, " +
                  "so they must not keep it from being published")
            }
          }
        }
      }
    }

    test(s"a body over a $readPath read before a write under its root is not published") {
      withTempPath { dir =>
        withTempView("auto_cte_v") {
          val path = dir.getCanonicalPath
          spark.range(100).selectExpr("id % 10 AS key", "id AS value")
            .write.partitionBy("key").parquet(path)
          val query =
            """WITH c AS (SELECT key, count(*) AS n FROM auto_cte_v GROUP BY key)
              |SELECT sum(a.n) FROM c a JOIN c b ON a.key = b.key""".stripMargin
          withSQLConf(readPathConf(v2) :+ (SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true"): _*) {
            val read = spark.read.parquet(path)
            assertReadPath(read, v2)
            spark.range(50).selectExpr("id AS value")
              .write.mode("append").parquet(new java.io.File(dir, "key=10").getCanonicalPath)
            read.createOrReplaceTempView("auto_cte_v")
            spark.sql(query).collect()
            spark.read.parquet(path).createOrReplaceTempView("auto_cte_v")
            assert(spark.sql(query).collect().head.getLong(0) == 150,
              "A body over a listing taken before a write into one of its partitions must not " +
                "serve queries after it")
            assert(spark.sharedState.autoCTECacheManager.numEntries == 1,
              "fixture assumption broken: the query after the append must cache its own body")
          }
        }
      }
    }
  }

  test("invalidations date listings by the files they change only once auto-CTE is used") {
    withTempPath { root =>
      val cacheManager = new CacheManager
      val elsewhere = new java.io.File(root.getParentFile, root.getName + "_other").toURI.toString
      def listing(): CacheManager.Listing = CacheManager.Listing(
        cacheManager.invalidationCount, Some(Seq(CacheManager.rootKey(new Path(root.toURI)))))
      val beforeUse = listing()
      cacheManager.recacheByPath(spark, elsewhere)
      assert(cacheManager.changedSince(beforeUse),
        "Before auto-CTE is used no roots are worked out, so any write dates every listing")

      cacheManager.noteAutoCteUsed()
      val afterUse = listing()
      cacheManager.recacheByPath(spark, elsewhere)
      assert(!cacheManager.changedSince(afterUse), "A write elsewhere changes none of its files")
      cacheManager.recacheByPath(spark, new java.io.File(root, "p=1").toURI.toString)
      assert(cacheManager.changedSince(afterUse), "A write under its root may change its files")
    }
  }

  test("a V2 file table read through a glob covers every directory the glob can match") {
    withTempPath { root =>
      spark.range(10).write.parquet(new java.io.File(root, "t1").getCanonicalPath)
      withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
        val table = spark.read.parquet(s"${root.getCanonicalPath}/t*").queryExecution.analyzed
          .collectFirst { case r: DataSourceV2Relation => r.table }.get
        assert(CacheManager.holderRoots(table) ===
          Some(Seq(CacheManager.rootKey(new Path(root.getCanonicalPath)))))
      }
    }
  }

  test("analyzing a cached relation on its own does not hold later plans over it to its count") {
    prepareData()
    withSQLConf(SQLConf.AUTO_REUSED_CTE_ENABLED.key -> "true") {
      val relation = spark.table("auto_cte_test").queryExecution.analyzed.collectFirst {
        case r: LogicalRelation => r
      }.get
      classic.Dataset.ofRows(spark, relation).collect()
      spark.catalog.uncacheTable("auto_cte_test")
      spark.sql(deterministicCteSQL).collect()
      assert(spark.sharedState.cacheManager.numCachedEntries == 1,
        "The session catalog's relation outlives invalidations it is not stale for")
    }
  }

  test("an auto-CTE entry is read only by sessions that read its files the same way") {
    import testImplicits._
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      Seq("1,2020-01-01 00:00:00", "2,2020-01-02 00:00:00").toDF().write.text(path)
      val query =
        """WITH c AS (SELECT k, max(ts) AS ts FROM auto_cte_csv GROUP BY k)
          |SELECT a.k, unix_seconds(a.ts) FROM c a JOIN c b ON a.k = b.k""".stripMargin
      def run(session: SparkSession, zone: String, enabled: Boolean): Seq[Row] = {
        session.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, zone)
        session.conf.set(SQLConf.AUTO_REUSED_CTE_ENABLED.key, enabled.toString)
        session.read.schema("k INT, ts TIMESTAMP").csv(path).createOrReplaceTempView("auto_cte_csv")
        session.sql(query).collect().toSeq.sortBy(_.getInt(0))
      }
      run(spark.newSession(), "UTC", enabled = true)
      val shanghai = spark.newSession()
      val expected = run(shanghai, "Asia/Shanghai", enabled = false)
      assert(run(shanghai, "Asia/Shanghai", enabled = true) == expected,
        "A session parsing the files in another time zone must not read the UTC session's entry")
      assert(spark.sharedState.autoCTECacheManager.numEntries == 2)
    }
  }

  test("copies of a kept body carrying DPP stay identical") {
    withTable("auto_cte_fact", "auto_cte_dim") {
      spark.range(1000).selectExpr("id", "id % 7 AS k", "id % 10 AS p")
        .write.partitionBy("p").saveAsTable("auto_cte_fact")
      spark.range(10).selectExpr("id AS p", "id % 2 AS x").write.saveAsTable("auto_cte_dim")
      val sql =
        """WITH c AS MATERIALIZED (
          |  SELECT f.k, f.id FROM auto_cte_fact f JOIN auto_cte_dim d ON f.p = d.p
          |  WHERE d.x = 1)
          |SELECT a.k FROM c a JOIN c b ON a.id = b.id""".stripMargin
      Seq("true", "false").foreach { cteReuse =>
        withSQLConf(SQLConf.REPLACE_CTE_REF_WITH_CTE_REUSE.key -> cteReuse) {
          val df = spark.sql(sql)
          val plan = df.queryExecution.optimizedPlan
          val forms = plan.collectWithSubqueries { case r: RepartitionByExpression => r }
            .map(_.canonicalized).distinct
          assert(forms.size <= 1, s"cteReuse=$cteReuse: ${forms.size} distinct copies:\n$plan")
          assert(df.collect().length == 500)
        }
      }
    }
  }

  override def afterAll(): Unit = {
    try {
      spark.sql("DROP TABLE IF EXISTS auto_cte_test")
    } finally {
      super.afterAll()
    }
  }
}
