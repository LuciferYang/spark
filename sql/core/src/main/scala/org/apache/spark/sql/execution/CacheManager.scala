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

package org.apache.spark.sql.execution

import java.util.{Collections, IdentityHashMap}

import scala.annotation.tailrec
import scala.util.control.NonFatal

import org.apache.hadoop.fs.{FileSystem, Path}

import org.apache.spark.internal.{Logging, MessageWithContext}
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.config.ConfigEntry
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{ExternalLookupJoinEligibility,
  RelationCacheIneligible, Resolver}
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.expressions.{Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.EliminateResolvedHint
import org.apache.spark.sql.catalyst.plans.logical.{Command, LogicalPlan, ResolvedHint, SubqueryAlias, View}
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.catalyst.util.sideBySide
import org.apache.spark.sql.classic.{Dataset, SparkSession}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, CatalogV2Util}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.IdentifierHelper
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.catalog.transactions.Transaction
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.command.CommandUtils
import org.apache.spark.sql.execution.datasources.{
  ApplyCharTypePadding,
  FileIndex,
  HadoopFsRelation,
  LogicalRelation,
  LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, ChangelogTable, DataSourceV2Relation, DataSourceV2ScanRelation, ExtractV2CatalogAndIdentifier, ExtractV2Table, FileTable, V2TableRefreshUtil}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.BaseRelation
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.StorageLevel
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK

/** Holds a cached logical plan and its data */
case class CachedData(
    // A normalized resolved plan (See QueryExecution#normalized).
    plan: LogicalPlan,
    cachedRepresentation: InMemoryRelation) {
  override def toString: String =
    s"""
       |CachedData(
       |logicalPlan=$plan
       |InMemoryRelation=$cachedRepresentation)
       |""".stripMargin
}

/**
 * Provides support in a SQLContext for caching query results and automatically using these cached
 * results when subsequent queries are executed.  Data is cached using byte buffers stored in an
 * InMemoryRelation.  This relation is automatically substituted query plans that return the
 * `sameResult` as the originally cached query.
 *
 * Internal to Spark SQL. All its public APIs take analyzed plans and will normalize them before
 * further usage, or take [[Dataset]] and get its normalized plan. See `QueryExecution.normalize`
 * for more details about plan normalization.
 */
class CacheManager extends Logging with AdaptiveSparkPlanHelper {

  /**
   * Maintains the list of cached plans as an immutable sequence.  Any updates to the list
   * should be protected in a "this.synchronized" block which includes the reading of the
   * existing value and the update of the cachedData var.
   */
  @transient @volatile
  private var cachedData = IndexedSeq[CachedData]()

  // The entries `registerCachedData` added and nobody has cached explicitly since, by identity:
  // only these may be dropped by auto-CTE expiry. An equal user cache is a no-op in `cacheQuery`
  // that shares the auto entry, so matching by `sameResult` would drop the user's cache as well.
  // Each maps to the `CacheManager.fileReadConfs` of the session that ran it.
  // Synchronized on its own as well: `useCachedData` reads it without holding this manager's lock.
  @transient
  private val autoEntries = java.util.Collections.synchronizedMap(
    new java.util.IdentityHashMap[CachedData, Seq[String]])

  // Told the auto-CTE entries this manager drops on its own -- `UNCACHE`, `REFRESH`, a write, a
  // user taking one over -- so their tracking rows go with them: with `ttl=0` nothing else would
  // ever remove those rows.
  @transient @volatile
  private var autoEntriesDropped: Seq[CachedData] => Unit = _ => ()

  private[sql] def onAutoEntriesDropped(f: Seq[CachedData] => Unit): Unit = {
    autoEntriesDropped = f
  }

  // Bumped under this manager's lock by every invalidation. An auto-CTE entry is registered at
  // execution from a plan analyzed earlier; one analyzed before an invalidation may hold a
  // listing of the files it replaced, which a plan built afterwards still matches by `sameResult`.
  @transient @volatile
  private var invalidations = 0L

  private[sql] def invalidationCount: Long = invalidations

  // The count of the last invalidation that may have changed the files under each root, keyed by
  // `CacheManager.rootKey`; cache-only operations such as `clearCache` never add one. An
  // invalidation whose roots are unknown or were not worked out, and a root trimmed to bound the
  // map, move `filesChangedEverywhereAt` instead. Guarded by this manager's lock.
  @transient
  private val filesChangedAt = new java.util.LinkedHashMap[String, java.lang.Long]()
  @transient @volatile
  private var filesChangedEverywhereAt = 0L

  // Whether any session has used auto-CTE caching. Until then the roots an invalidation changed
  // are not worked out, so a session that never enables it does no more work than without it.
  @transient @volatile
  private var autoCteUsed = false

  private[sql] def noteAutoCteUsed(): Unit = autoCteUsed = true

  /**
   * Bumps `invalidations` for one that may change files. `changedRoots`, the roots whose files it
   * may change, is evaluated once auto-CTE caching has been used, and outside this manager's lock.
   */
  private def noteInvalidation(changedRoots: => Option[Seq[String]]): Unit = {
    val roots = if (autoCteUsed) changedRoots else None
    recordInvalidation(roots)
  }

  private def recordInvalidation(changedRoots: Option[Seq[String]]): Unit = this.synchronized {
    invalidations += 1
    changedRoots match {
      case None => filesChangedEverywhereAt = invalidations
      case Some(roots) =>
        roots.foreach { root =>
          filesChangedAt.remove(root)
          filesChangedAt.put(root, invalidations)
        }
        while (filesChangedAt.size > CacheManager.MaxChangedRoots) {
          val eldest = filesChangedAt.entrySet().iterator()
          filesChangedEverywhereAt = math.max(filesChangedEverywhereAt, eldest.next().getValue)
          eldest.remove()
        }
    }
  }

  /** Whether `listing` may predate a change to the files it covers. */
  private[sql] def changedSince(listing: CacheManager.Listing): Boolean = listing.roots match {
    case None => invalidations != listing.since
    case Some(roots) =>
      filesChangedEverywhereAt > listing.since || {
        val changed = filesChangedAt.entrySet().iterator()
        var found = false
        while (!found && changed.hasNext) {
          val e = changed.next()
          found = e.getValue > listing.since && roots.exists(CacheManager.overlaps(_, e.getKey))
        }
        found
      }
  }

  /** Clears all cached tables. */
  def clearCache(): Unit = this.synchronized {
    cachedData.foreach(_.cachedRepresentation.cacheBuilder.clearCache())
    cachedData = IndexedSeq[CachedData]()
    autoEntries.clear()
    recordInvalidation(Some(Nil))
    CacheManager.logCacheOperation(log"Cleared all Dataframe cache entries")
  }

  /** Checks if the cache is empty. */
  def isEmpty: Boolean = {
    cachedData.isEmpty
  }

  // Test-only
  private[sql] def numCachedEntries: Int = {
    cachedData.size
  }

  // Test-only
  def cacheQuery(query: Dataset[_]): Unit = {
    cacheQuery(query, tableName = None, storageLevel = MEMORY_AND_DISK)
  }

  /**
   * Caches the data produced by the logical representation of the given [[Dataset]].
   */
  def cacheQuery(
      query: Dataset[_],
      tableName: Option[String],
      storageLevel: StorageLevel): Unit = {
    cacheQueryInternal(
      query.sparkSession,
      query.queryExecution.analyzed,
      query.queryExecution.normalized,
      tableName,
      storageLevel
    )
  }

  /**
   * Caches the data produced by the given [[LogicalPlan]]. The given plan will be normalized
   * before being used further.
   */
  def cacheQuery(
      spark: SparkSession,
      planToCache: LogicalPlan,
      tableName: Option[String],
      storageLevel: StorageLevel): Unit = {
    val normalized = QueryExecution.normalize(spark, planToCache)
    cacheQueryInternal(spark, planToCache, normalized, tableName, storageLevel)
  }

  // The `normalizedPlan` should have been normalized. It is the cache key.
  private def cacheQueryInternal(
      spark: SparkSession,
      unnormalizedPlan: LogicalPlan,
      normalizedPlan: LogicalPlan,
      tableName: Option[String],
      storageLevel: StorageLevel): Unit = {
    if (storageLevel == StorageLevel.NONE) {
      // Do nothing for StorageLevel.NONE since it will not actually cache any data.
    } else if (unnormalizedPlan.isInstanceOf[Command]) {
      logWarning(
        log"Asked to cache a plan that is inapplicable for caching: " +
        log"${MDC(LOGICAL_PLAN, unnormalizedPlan)}"
      )
    } else if (adoptIfCached(normalizedPlan)) {
      logWarning("Asked to cache already cached data.")
    } else {
      val sessionWithConfigsOff = getOrCloneSessionWithConfigsOff(spark)
      val inMemoryRelation = sessionWithConfigsOff.withActive {
        // it creates query execution from unnormalizedPlan plan to avoid multiple normalization.
        val qe = sessionWithConfigsOff.sessionState.executePlan(unnormalizedPlan)
        InMemoryRelation(
          storageLevel,
          qe,
          tableName)
      }

      this.synchronized {
        if (adoptIfCached(normalizedPlan)) {
          logWarning("Data has already been cached.")
        } else {
          // the cache key is the normalized plan
          val cd = CachedData(normalizedPlan, inMemoryRelation)
          cachedData = cd +: cachedData
          CacheManager.logCacheOperation(log"Added Dataframe cache entry:" +
            log"${MDC(DATAFRAME_CACHE_ENTRY, cd)}")
        }
      }
    }
  }

  /**
   * Builds the `InMemoryRelation` for `planToCache` but does NOT make it reusable: the returned
   * entry is invisible to `lookupCachedData` until someone passes it to `registerCachedData`.
   *
   * This is the split auto-CTE caching needs. `cacheQuery` registers into `cachedData`, which
   * every session sharing this `SharedState` consults through `QueryExecution.useCachedData`, so
   * calling it from an optimizer rule made `EXPLAIN` -- or one read of `optimizedPlan` -- publish
   * a cache entry that unrelated queries could then hit and materialise for real. Preparing here
   * and registering at execution keeps the decision in the plan and the publication in the run.
   *
   * Returns `None` when there is nothing to cache (NONE level, or a `Command`).
   */
  private[sql] def prepareCachedData(
      spark: SparkSession,
      planToCache: LogicalPlan,
      tableName: Option[String],
      storageLevel: StorageLevel): Option[CachedData] = {
    if (storageLevel == StorageLevel.NONE || planToCache.isInstanceOf[Command]) {
      None
    } else {
      val normalized = QueryExecution.normalize(spark, planToCache)
      val sessionWithConfigsOff = getOrCloneSessionWithConfigsOff(spark)
      val inMemoryRelation = sessionWithConfigsOff.withActive {
        val qe = sessionWithConfigsOff.sessionState.executePlan(planToCache)
        InMemoryRelation(storageLevel, qe, tableName)
      }
      Some(CachedData(normalized, inMemoryRelation))
    }
  }

  /**
   * Makes an entry from `prepareCachedData` reusable, and returns whether it did. A no-op
   * returning false when an equal plan is already registered, which is what happens when two
   * executions race on the same body, or when the files of one of `listings` may have changed
   * since it was taken.
   */
  private[sql] def registerCachedData(
      cd: CachedData,
      readConf: SQLConf = SQLConf.get,
      listings: Seq[CacheManager.Listing] = Nil): Boolean = this.synchronized {
    if (listings.exists(changedSince)) {
      CacheManager.logCacheOperation(log"Auto-CTE entry prepared before an invalidation:" +
        log"${MDC(DATAFRAME_CACHE_ENTRY, cd)}")
      false
    } else if (lookupCachedDataInternal(cd.plan).nonEmpty) {
      CacheManager.logCacheOperation(log"Auto-CTE entry already registered:" +
        log"${MDC(DATAFRAME_CACHE_ENTRY, cd)}")
      false
    } else {
      autoEntries.keySet.removeIf(e => !cachedData.exists(_ eq e))
      autoEntries.put(cd, CacheManager.fileReadConfs(readConf))
      cachedData = cd +: cachedData
      CacheManager.logCacheOperation(log"Added Dataframe cache entry:" +
        log"${MDC(DATAFRAME_CACHE_ENTRY, cd)}")
      true
    }
  }

  /**
   * Un-cache the given plan or all the cache entries that refer to the given plan.
   *
   * @param query    The [[Dataset]] to be un-cached.
   * @param cascade  If true, un-cache all the cache entries that refer to the given
   *                 [[Dataset]]; otherwise un-cache the given [[Dataset]] only.
   * @param blocking Whether to block until all blocks are deleted.
   */
  def uncacheQuery(
      query: Dataset[_],
      cascade: Boolean,
      blocking: Boolean): Unit = {
    uncacheQueryInternal(query.sparkSession, query.queryExecution.normalized, cascade, blocking)
  }

  // An overload to provide default value for the `blocking` parameter.
  def uncacheQuery(
      query: Dataset[_],
      cascade: Boolean): Unit = {
    uncacheQuery(query, cascade, blocking = false)
  }

  /**
   * Un-cache the given plan or all the cache entries that refer to the given plan.
   *
   * @param spark    The Spark session.
   * @param plan     The plan to be un-cached.
   * @param cascade  If true, un-cache all the cache entries that refer to the given
   *                 plan; otherwise un-cache the given plan only.
   * @param blocking Whether to block until all blocks are deleted.
   */
  def uncacheQuery(
      spark: SparkSession,
      plan: LogicalPlan,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    uncacheQueryInternal(spark, normalized, cascade, blocking)
  }

  // An overload to provide default value for the `blocking` parameter.
  def uncacheQuery(
      spark: SparkSession,
      plan: LogicalPlan,
      cascade: Boolean): Unit = {
    uncacheQuery(spark, plan, cascade, blocking = false)
  }

  // The `plan` should have been normalized.
  private def uncacheQueryInternal(
      spark: SparkSession,
      plan: LogicalPlan,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    // Both checks share the plans without their read modes, so each is derived at most once.
    val matches = matchesAcrossReadModes(plan)
    uncacheByEntryCondition(
      spark,
      CacheManager.fileRoots(plan),
      shouldRemove = matches { (entryPlan, target) =>
        if (cascade) {
          existsWithSubqueries(entryPlan)(_.sameResult(target))
        } else {
          entryPlan.sameResult(target)
        }
      },
      refersToRemoved = matches((entryPlan, target) => entryPlan.exists(_.sameResult(target))),
      cascade,
      blocking)
  }

  def uncacheTableOrView(
      spark: SparkSession,
      name: Seq[String],
      cascade: Boolean,
      blocking: Boolean = false): Unit = {
    val resolver = spark.sessionState.conf.resolver
    val isMatched = isMatchedTableOrView(_: LogicalPlan, name, resolver, includeTimeTravel = true)
    uncacheByCondition(spark, rootsOfName(spark, name, isMatched), isMatched, cascade, blocking)
  }

  /**
   * The roots of the table or view `name`: its catalog location, and those of the matching
   * relations in cached plans. None when the session catalog cannot look the name up.
   */
  private def rootsOfName(
      spark: SparkSession,
      name: Seq[String],
      isMatched: LogicalPlan => Boolean): Option[Seq[String]] = {
    val fromCache = cachedData.flatMap { cd =>
      (cd.plan +: subqueryPlans(cd.plan)).flatMap(_.collect {
        case node if isMatched(node) => CacheManager.fileRoots(node)
      })
    }
    val fromCatalog = try {
      val ident = name match {
        case Seq(table) => Some(TableIdentifier(table))
        case Seq(db, table) => Some(TableIdentifier(table, Some(db)))
        case Seq(catalog, db, table) => Some(TableIdentifier(table, Some(db), Some(catalog)))
        case _ => None
      }
      ident.map { i =>
        spark.sessionState.catalog.getTempViewOrPermanentTableMetadata(i)
          .storage.locationUri.map(uri => CacheManager.rootKey(new Path(uri))).toSeq
      }
    } catch {
      case NonFatal(_) => None
    }
    (fromCatalog +: fromCache).foldLeft(Option(Seq.empty[String])) {
      case (Some(acc), Some(roots)) => Some(acc ++ roots)
      case _ => None
    }
  }

  private def isMatchedTableOrView(
      plan: LogicalPlan,
      name: Seq[String],
      resolver: Resolver,
      includeTimeTravel: Boolean): Boolean = {

    stripRootSubqueryAliases(plan) match {
      case LogicalRelationWithTable(relation, Some(catalogTable)) =>
        isSameName(name, catalogTable.identifier.nameParts, resolver) &&
          (includeTimeTravel || !isTimeTravelRelation(relation))

      case DataSourceV2Relation(_, _, Some(catalog), Some(v2Ident), _, timeTravelSpec) =>
        val nameInCache = v2Ident.toQualifiedNameParts(catalog)
        isSameName(name, nameInCache, resolver) && (includeTimeTravel || timeTravelSpec.isEmpty)

      case v: View =>
        isSameName(name, v.desc.identifier.nameParts, resolver)

      case r: HiveTableRelation =>
        isSameName(name, r.tableMeta.identifier.nameParts, resolver)

      case _ => false
    }
  }

  /**
   * Strips the chain of [[SubqueryAlias]] nodes at the root of the given plan. Callers that only
   * inspect the root node use this instead of `EliminateSubqueryAliases`, which rewrites the whole
   * tree. That matters because [[isMatchedTableOrView]] is evaluated on every node of every cached
   * plan, where a full rewrite per node makes cache lookups by name quadratic in plan size.
   * Inside those `exists` traversals the strip is redundant, since the alias's child is visited
   * anyway; it is needed only where the predicate is applied to an entry's root.
   */
  @tailrec
  private def stripRootSubqueryAliases(plan: LogicalPlan): LogicalPlan = plan match {
    case SubqueryAlias(_, child) => stripRootSubqueryAliases(child)
    case other => other
  }

  private def isTimeTravelRelation(relation: BaseRelation): Boolean = relation match {
    case hadoopFsRelation: HadoopFsRelation => hadoopFsRelation.location.isTimeTravel
    case _ => false
  }

  private def isSameName(
      name: Seq[String],
      nameInCache: Seq[String],
      resolver: Resolver): Boolean = {
    nameInCache.length == name.length && nameInCache.zip(name).forall(resolver.tupled)
  }

  private def uncacheByCondition(
      spark: SparkSession,
      changedRoots: => Option[Seq[String]],
      isMatchedPlan: LogicalPlan => Boolean,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    val shouldRemove: LogicalPlan => Boolean =
      if (cascade) {
        plan => existsWithSubqueries(plan)(isMatchedPlan)
      } else {
        isMatchedPlan
      }
    uncacheByEntryCondition(
      spark, changedRoots, shouldRemove, _.exists(isMatchedPlan), cascade, blocking)
  }

  /**
   * Un-caches the entries whose plan `shouldRemove` holds for. Without `cascade`, the entries
   * whose plan `refersToRemoved` holds for, and that are not loaded yet, are re-compiled.
   */
  private def uncacheByEntryCondition(
      spark: SparkSession,
      changedRoots: => Option[Seq[String]],
      shouldRemove: LogicalPlan => Boolean,
      refersToRemoved: LogicalPlan => Boolean,
      cascade: Boolean,
      blocking: Boolean): Unit = {
    lazy val roots = changedRoots
    noteInvalidation(roots)
    val plansToUncache = cachedData.filter(cd => shouldRemove(cd.plan))
    val droppedAuto = this.synchronized {
      cachedData = cachedData.filterNot(cd => plansToUncache.exists(_ eq cd))
      plansToUncache.filter(cd => autoEntries.remove(cd) != null)
    }
    if (droppedAuto.nonEmpty) autoEntriesDropped(droppedAuto)
    plansToUncache.foreach { _.cachedRepresentation.cacheBuilder.clearCache(blocking) }
    CacheManager.logCacheOperation(log"Removed ${MDC(SIZE, plansToUncache.size)} Dataframe " +
      log"cache entries, with logical plans being " +
      log"\n[${MDC(QUERY_PLAN, plansToUncache.map(_.plan).mkString(",\n"))}]")

    // Re-compile dependent cached queries after removing the cached query.
    if (!cascade) {
      recacheByCondition(spark, roots, cd => {
        // If the cache buffer has already been loaded, we don't need to recompile the cached plan,
        // as it does not rely on the plan that has been uncached anymore, it will just produce
        // data from the cache buffer.
        // Note that the `CachedRDDBuilder.isCachedColumnBuffersLoaded` call is a non-locking
        // status test and may not return the most accurate cache buffer state. So the worse case
        // scenario can be:
        // 1) The buffer has been loaded, but `isCachedColumnBuffersLoaded` returns false, then we
        //    will clear the buffer and re-compiled the plan. It is inefficient but doesn't affect
        //    correctness.
        // 2) The buffer has been cleared, but `isCachedColumnBuffersLoaded` returns true, then we
        //    will keep it as it is. It means the physical plan has been re-compiled already in the
        //    other thread.
        val cacheAlreadyLoaded = cd.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded
        !cacheAlreadyLoaded && refersToRemoved(cd.plan)
      })
    }
  }

  /**
   * Drops `cd` from the reuse registry WITHOUT releasing its storage blocks, and returns whether
   * it did: only an entry that is still an auto-CTE entry is dropped.
   *
   * The difference from `uncacheQuery` is who decides when the blocks go away. That method calls
   * `CachedRDDBuilder.clearCache`, which unpersists immediately -- correct for
   * `UNCACHE TABLE` / `Dataset.unpersist`, where the user asked for the data to be gone. It is
   * wrong for an expiry policy: a `DataFrame` built earlier and not yet executed still holds the
   * `InMemoryRelation`, and unpersisting under it turns its next `collect()` into a full
   * recompute of a body that was already materialised.
   *
   * Removing the entry from `cachedData` is enough to stop NEW plans from reusing it, which is
   * all an expiry policy needs to express. The blocks are then reclaimed by `ContextCleaner`
   * once the last plan referencing the relation becomes unreachable (`RDD.persist` registers
   * every cached RDD for GC-based cleanup, and `SparkContext.persistentRdds` holds them weakly)
   * -- the same path that frees any `persist()`ed RDD nobody unpersisted. With
   * `spark.cleaner.referenceTracking=false` they live until the application ends, again as for
   * any other cached RDD.
   *
   * No `recacheByCondition` here, unlike `uncacheQuery`: that exists to re-plan cached queries
   * built on top of data that just became invalid, and nothing became invalid.
   */
  private[sql] def stopReusing(cd: CachedData): Boolean = this.synchronized {
    val owned = isAutoEntry(cd)
    if (owned) {
      cachedData = cachedData.filterNot(_ eq cd)
      autoEntries.remove(cd)
    }
    owned
  }

  /** Uncaches `cd` if it is still an auto-CTE entry, leaving an equal user cache alone. */
  private[sql] def uncacheAutoEntry(spark: SparkSession, cd: CachedData): Unit = {
    // By identity: a user cache, or an auto-CTE entry read under other confs, can share the plan.
    if (stopReusing(cd)) {
      cd.cachedRepresentation.cacheBuilder.clearCache()
      recacheByCondition(spark, Some(Nil), other =>
        !other.cachedRepresentation.cacheBuilder.isCachedColumnBuffersLoaded &&
          other.plan.exists(_.sameResult(cd.plan)))
    }
  }

  private[sql] def isAutoEntry(cd: CachedData): Boolean =
    autoEntries.containsKey(cd) && cachedData.exists(_ eq cd)

  // A user asking to cache what an auto-CTE entry holds takes that entry over.
  private def adoptIfCached(normalizedPlan: LogicalPlan): Boolean = {
    val existing = lookupCachedDataInternal(normalizedPlan)
    existing.foreach { cd =>
      if (autoEntries.remove(cd) != null) autoEntriesDropped(Seq(cd))
    }
    existing.nonEmpty
  }

  private[sql] def stopReusing(plan: LogicalPlan): Int = this.synchronized {
    val matched = cachedData.filter(cd => cd.plan.sameResult(plan))
    if (matched.nonEmpty) {
      cachedData = cachedData.filterNot(cd => matched.exists(_ eq cd))
    }
    matched.length
  }

  // Analyzes column statistics in the given cache data
  private[sql] def analyzeColumnCacheQuery(
      sparkSession: SparkSession,
      cachedData: CachedData,
      column: Seq[Attribute]): Unit = {
    val relation = cachedData.cachedRepresentation
    val (rowCount, newColStats) =
      CommandUtils.computeColumnStats(sparkSession, relation, column)
    relation.updateStats(rowCount, newColStats)
  }

  /**
   * Tries to re-cache all the cache entries that refer to the given plan. The given plan will be
   * normalized before being used further.
   */
  def recacheByPlan(spark: SparkSession, plan: LogicalPlan): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    val matches = matchesAcrossReadModes(normalized) { (entryPlan, target) =>
      existsWithSubqueries(entryPlan)(_.sameResult(target))
    }
    recacheByCondition(spark, CacheManager.fileRoots(normalized), cd => matches(cd.plan))
  }

  /**
   * Like [[recacheByPlan]], but only re-caches the entries that refer to the given plan outside
   * subquery expressions.
   */
  private[sql] def recacheByPlanOutsideSubqueries(spark: SparkSession, plan: LogicalPlan): Unit = {
    val normalized = QueryExecution.normalize(spark, plan)
    val matches = matchesAcrossReadModes(normalized) { (entryPlan, target) =>
      entryPlan.exists(_.sameResult(target))
    }
    recacheByCondition(spark, CacheManager.fileRoots(normalized), cd => matches(cd.plan))
  }

  /**
   * Re-caches all cache entries that reference the given table name.
   */
  def recacheTableOrView(
      spark: SparkSession,
      name: Seq[String],
      includeTimeTravel: Boolean = true): Unit = {
    val resolver = spark.sessionState.conf.resolver
    val isMatched = isMatchedTableOrView(_: LogicalPlan, name, resolver, includeTimeTravel)
    def shouldInvalidate(entry: CachedData): Boolean = existsWithSubqueries(entry.plan)(isMatched)
    recacheByCondition(spark, rootsOfName(spark, name, isMatched), shouldInvalidate)
  }

  /**
   * Returns whether `f` holds for any node of `plan`, including nodes inside subquery expressions,
   * so that an entry reading the target only inside a subquery is selected like one reading it in
   * the main plan. For example, write-driven invalidation skips time-travel relations, so an entry
   * that reads a table at a pinned version and live only inside a subquery must still match
   * through the subquery.
   */
  private def existsWithSubqueries(plan: LogicalPlan)(f: LogicalPlan => Boolean): Boolean =
    plan.exists(f) || subqueryPlans(plan).exists(_.exists(f))

  /** All subquery plans of `plan`, including nested ones, or none if it has no subquery. */
  private def subqueryPlans(plan: LogicalPlan): Seq[LogicalPlan] =
    if (plan.containsPattern(PLAN_EXPRESSION)) plan.subqueriesAll else Nil

  /**
   * Returns whether `entryMatches` holds for the plan of a cache entry and `target`, the plan that
   * invalidation by plan looks for. A relation that records a CHAR/VARCHAR read mode reads the
   * same data as the padding projection that analysis builds without the read mode, see
   * spark.sql.charVarchar.readSideInScan.enabled. So when either plan has such a relation, the
   * plans are compared again with each such relation replaced by that projection, which reaches
   * an entry built under either value of the setting. Cache lookup compares the plans as they are,
   * so a scan that normalizes and a projection never share an entry.
   *
   * The checks returned for one `target` share the plans without their read modes: the target's
   * and each entry plan's are derived at most once, so one invalidation can apply several checks
   * to the same entries. The checks are not thread-safe.
   */
  private def matchesAcrossReadModes(target: LogicalPlan)
      : ((LogicalPlan, LogicalPlan) => Boolean) => LogicalPlan => Boolean = {
    lazy val targetWithoutReadModes = withoutReadModes(target)
    // Keyed by identity: the checks see the plan objects of the entries, and hashing a plan by
    // value would walk it.
    val entriesWithoutReadModes = new IdentityHashMap[LogicalPlan, Option[LogicalPlan]]()
    entryMatches => entryPlan => entryMatches(entryPlan, target) || {
      val entryWithoutReadModes = entriesWithoutReadModes.computeIfAbsent(
        entryPlan, (p: LogicalPlan) => withoutReadModes(p))
      (entryWithoutReadModes.isDefined || targetWithoutReadModes.isDefined) &&
        entryMatches(
          entryWithoutReadModes.getOrElse(entryPlan),
          targetWithoutReadModes.getOrElse(target))
    }
  }

  /**
   * `plan` with each relation that records a CHAR/VARCHAR read mode replaced by the padding
   * projection of that mode, or None if no relation of `plan` records a read mode.
   */
  private def withoutReadModes(plan: LogicalPlan): Option[LogicalPlan] = {
    val hasReadMode = existsWithSubqueries(plan) {
      case r: LogicalRelation => r.charVarcharReadMode.isDefined
      case r: HiveTableRelation => r.charVarcharReadMode.isDefined
      case r: DataSourceV2Relation => r.charVarcharReadMode.isDefined
      case _ => false
    }
    Option.when(hasReadMode) {
      plan.transformUpWithSubqueries {
        case r: LogicalRelation if r.charVarcharReadMode.isDefined =>
          ApplyCharTypePadding.withReadModeAsProjection(r)
        case r: HiveTableRelation if r.charVarcharReadMode.isDefined =>
          ApplyCharTypePadding.withReadModeAsProjection(r)
        case r: DataSourceV2Relation if r.charVarcharReadMode.isDefined =>
          r.withReadModeAsProjection
      }
    }
  }

  /**
   *  Re-caches all the cache entries that satisfies the given `condition`.
   */
  private def recacheByCondition(
      spark: SparkSession,
      changedRoots: => Option[Seq[String]],
      condition: CachedData => Boolean): Unit = {
    noteInvalidation(changedRoots)
    val needToRecache = cachedData.filter(condition)
    val dropped = this.synchronized {
      // Remove the cache entry before creating a new ones.
      cachedData = cachedData.filterNot(cd => needToRecache.exists(_ eq cd))
      // An auto-CTE entry is dropped, not rebuilt: a rebuilt copy is a new `CachedData` that
      // the auto-CTE tracker cannot expire, and the next query re-creates the entry anyway.
      needToRecache.filter(cd => autoEntries.remove(cd) != null)
    }
    if (dropped.nonEmpty) autoEntriesDropped(dropped)
    needToRecache.foreach { cd =>
      cd.cachedRepresentation.cacheBuilder.clearCache()
      if (!dropped.exists(_ eq cd)) tryRebuildCacheEntry(spark, cd).foreach { entry =>
        this.synchronized {
          if (lookupCachedDataInternal(entry.plan).nonEmpty) {
            logWarning("While recaching, data was already added to cache.")
          } else {
            cachedData = entry +: cachedData
            CacheManager.logCacheOperation(log"Re-cached Dataframe cache entry:" +
              log"${MDC(DATAFRAME_CACHE_ENTRY, entry)}")
          }
        }
      }
    }
  }

  private def tryRebuildCacheEntry(spark: SparkSession, cd: CachedData): Option[CachedData] = {
    val sessionWithConfigsOff = getOrCloneSessionWithConfigsOff(spark)
    sessionWithConfigsOff.withActive {
      tryRefreshPlan(sessionWithConfigsOff, cd.plan).map { refreshedPlan =>
        val qe = QueryExecution.create(
          sessionWithConfigsOff,
          refreshedPlan,
          refreshPhaseEnabled = false)
        val newKey = qe.normalized
        val newCache = InMemoryRelation(cd.cachedRepresentation.cacheBuilder, qe)
        cd.copy(plan = newKey, cachedRepresentation = newCache)
      }
    }
  }

  /**
   * Attempts to refresh table metadata loaded through the catalog.
   *
   * If the table state is cached (e.g., via `CACHE TABLE t`), the relation is replaced with
   * updated metadata as long as the table ID still matches, ensuring that all schema changes
   * are reflected. Otherwise, a new plan is produced using refreshed table metadata but
   * retaining the original schema, provided the schema changes are still compatible with the
   * query (e.g., adding new columns should be acceptable).
   *
   * Note this logic applies only to V2 tables at the moment.
   *
   * @return the refreshed plan if refresh succeeds, None otherwise
   */
  private def tryRefreshPlan(spark: SparkSession, plan: LogicalPlan): Option[LogicalPlan] = {
    try {
      val root = stripRootSubqueryAliases(plan)
      val unwrapped = ApplyCharTypePadding.stripV2TablePadding(root)
      // Only a scan-mode read or refresh needs the captured policy. With the switch off for
      // both, keep the original distinction between a cached table and a cached projection.
      val useReadPolicy = unwrapped match {
        case r: DataSourceV2Relation =>
          r.readPolicy.inScan || spark.sessionState.conf.getConf(
            SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED)
        case _ => false
      }
      val candidate = if (useReadPolicy) unwrapped else root
      candidate match {
        case r @ ExtractV2CatalogAndIdentifier(catalog, ident)
            if r.timeTravelSpec.isEmpty && !r.table.isInstanceOf[ChangelogTable] =>
          val table = CatalogV2Util.getTable(catalog, ident, options = r.options)
          if (r.table.id == table.id) {
            Some(if (useReadPolicy) {
              ApplyCharTypePadding.refreshedTableRead(r, table)
            } else {
              DataSourceV2Relation.create(table, Some(catalog), Some(ident), r.options)
            })
          } else {
            None
          }
        case _ =>
          Some(V2TableRefreshUtil.refresh(spark, plan))
      }
    } catch {
      case NonFatal(e) =>
        logWarning(log"Failed to refresh plan while attempting to recache", e)
        None
    }
  }

  private[sql] def lookupCachedTable(
      catalog: CatalogPlugin,
      ident: Identifier,
      tableId: Option[String],
      stateOptions: CaseInsensitiveStringMap): Option[LogicalPlan] = {
    val cachedRelation = findCachedRelation(catalog, ident, tableId, stateOptions)
    cachedRelation.foreach { r =>
      CacheManager.logCacheOperation(log"Relation cache hit for table ${MDC(TABLE_NAME, r.name)}")
    }
    cachedRelation
  }

  // finds a relation cached directly (e.g. CACHE TABLE t) for the given table and state,
  // ignoring time travel relations and tables marked ineligible for the relation cache
  private def findCachedRelation(
      catalog: CatalogPlugin,
      ident: Identifier,
      tableId: Option[String],
      stateOptions: CaseInsensitiveStringMap): Option[DataSourceV2Relation] = {
    val cachedPlans = cachedData.map(cd => stripRootSubqueryAliases(cd.plan))
    cachedPlans.collectFirst {
      case r: DataSourceV2Relation
          if !r.table.isInstanceOf[RelationCacheIneligible] &&
            r.catalog.contains(catalog) &&
            r.identifier.contains(ident) &&
            r.timeTravelSpec.isEmpty &&
            tableId.forall(_ == r.table.id) &&
            CatalogV2Util.extractTableStateOptions(catalog, r.options) == stateOptions =>
        r
    }
  }

  /**
   * Optionally returns cached data for the given [[Dataset]]
   */
  def lookupCachedData(query: Dataset[_]): Option[CachedData] = {
    lookupCachedDataInternal(query.queryExecution.normalized)
  }

  /**
   * Optionally returns cached data for the given [[LogicalPlan]]. The given plan will be normalized
   * before being used further.
   */
  def lookupCachedData(session: SparkSession, plan: LogicalPlan): Option[CachedData] = {
    val normalized = QueryExecution.normalize(session, plan)
    lookupCachedDataInternal(normalized)
  }

  private def lookupCachedDataInternal(
      plan: LogicalPlan,
      canUse: CachedData => Boolean = _ => true,
      entries: IndexedSeq[CachedData] = cachedData): Option[CachedData] = {
    val result = entries.find(cd => plan.sameResult(cd.plan) && canUse(cd) && readsAsHere(cd))
    if (result.isDefined) {
      CacheManager.logCacheOperation(log"Dataframe cache hit for input plan:" +
        log"\n${MDC(QUERY_PLAN, plan)} matched with cache entry:" +
        log"${MDC(DATAFRAME_CACHE_ENTRY, result.get)}")
    }
    result
  }

  // An auto-CTE entry holds rows its file scans read under the confs of the session that ran
  // it; a session that reads those files differently must not take them for its own.
  private def readsAsHere(cd: CachedData): Boolean = {
    val confs = autoEntries.get(cd)
    confs == null || confs == CacheManager.fileReadConfs(SQLConf.get)
  }

  // Decides whether the cached entry can be substituted into a plan being executed inside
  // the given transaction. Collects only the scans whose table belongs to the transaction's
  // catalog and asks the connector whether reusing the cached snapshot is compatible with its
  // isolation contract. Note, this function has a side effect of mutating the read set of the
  // connector.
  private def validateCachedEntryForTransaction(cd: CachedData, txn: Transaction): Boolean = {
    val txnCatalogName = txn.catalog().name()
    val txnTables = cd.cachedRepresentation.cacheBuilder.logicalPlan.collectWithSubqueries {
      case r: DataSourceV2Relation if r.catalog.exists(_.name() == txnCatalogName) => r.table
    }.toSet
    if (txnTables.isEmpty) return true

    val scans = collectWithSubqueries(cd.cachedRepresentation.cacheBuilder.cachedPlan) {
      case b: BatchScanExec if txnTables.contains(b.table) => b.scan
    }
    scans.nonEmpty && txn.registerScans(scans.toArray)
  }

  /**
   * Replaces segments of the given logical plan with cached versions where possible. The input
   * plan must be normalized.
   *
   * @param plan   the plan to rewrite.
   * @param canUse predicate filtering which cached entries are eligible for substitution.
   *               Defaults to accepting any entry.
   */
  private[sql] def useCachedData(
      plan: LogicalPlan,
      canUse: CachedData => Boolean = _ => true): LogicalPlan = {
    // An auto-CTE entry holds data read under the conf of the session that ran the CTE, so a
    // session with the feature off reads only what was cached explicitly, as it does upstream.
    val visible =
      if (autoEntries.isEmpty || SQLConf.get.getConf(SQLConf.AUTO_REUSED_CTE_ENABLED)) canUse
      else (cd: CachedData) => !autoEntries.containsKey(cd) && canUse(cd)
    useCachedEntries(plan, visible, cachedData)
  }

  // `entries` is one read of the cache list, which another thread may replace meanwhile, so that
  // an entry that is used is also one that the lookup sides were protected from.
  private def useCachedEntries(
      plan: LogicalPlan,
      canUse: CachedData => Boolean,
      entries: IndexedSeq[CachedData]): LogicalPlan = {
    // An external lookup join reads its lookup side by lookups. If cached data replaced that side
    // or a CTE definition that it reads, the join would silently read the cached data instead, or
    // fail.
    // TODO: protect only the lookup side's path, so that the other readers of a CTE definition
    //   that a lookup side reads keep using cached data. Today the whole definition is skipped.
    val lookupSidePlans =
      if (entries.isEmpty) Nil else ExternalLookupJoinEligibility.lookupSidePlans(plan)
    val newPlan = plan.transformDownWithPruning(node => !lookupSidePlans.exists(_ eq node)) {
      case command: Command => command

      case currentFragment =>
        lookupCachedDataInternal(currentFragment, canUse, entries).map { cached =>
          // After cache lookup, we should still keep the hints from the input plan.
          val hints = EliminateResolvedHint.extractHintsFromPlan(currentFragment)._2
          val cachedPlan = cached.cachedRepresentation.withOutput(currentFragment.output)
          // The returned hint list is in top-down order, we should create the hint nodes from
          // right to left.
          hints.foldRight[LogicalPlan](cachedPlan) { case (hint, p) =>
            ResolvedHint(p, hint)
          }
        }.getOrElse(currentFragment)
    }

    val result = newPlan.transformAllExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
      case s: SubqueryExpression => s.withNewPlan(useCachedEntries(s.plan, canUse, entries))
    }

    if (result.fastEquals(plan)) {
      CacheManager.logCacheOperation(
        log"Dataframe cache miss for input plan:\n${MDC(QUERY_PLAN, plan)}")
      CacheManager.logCacheOperation(log"Last 20 Dataframe cache entry logical plans:\n" +
        log"[${MDC(DATAFRAME_CACHE_ENTRY, entries.take(20).map(_.plan).mkString(",\n"))}]")
    } else {
      CacheManager.logCacheOperation(log"Dataframe cache hit plan change summary:\n" +
        log"${MDC(
          QUERY_PLAN_COMPARISON, sideBySide(plan.treeString, result.treeString).mkString("\n"))}")
    }
    result
  }

  /** Transaction-aware variant of [[useCachedData]]. */
  private[sql] def useCachedData(plan: LogicalPlan, txn: Transaction): LogicalPlan =
    useCachedData(plan, validateCachedEntryForTransaction(_, txn))

  /**
   * Tries to re-cache all the cache entries that contain `resourcePath` in one or more
   * `HadoopFsRelation` node(s) as part of its logical plan.
   */
  def recacheByPath(spark: SparkSession, resourcePath: String): Unit = {
    val path = new Path(resourcePath)
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    recacheByPath(spark, path, fs)
  }

  /**
   * Tries to re-cache all the cache entries that contain `resourcePath` in one or more
   * `HadoopFsRelation` node(s) as part of its logical plan.
   */
  def recacheByPath(spark: SparkSession, resourcePath: Path, fs: FileSystem): Unit = {
    recacheByPath(spark, resourcePath, fs, includeTimeTravel = true)
  }

  /**
   * Tries to re-cache matching entries whose logical plans contain a file-backed relation under
   * `resourcePath`. If `includeTimeTravel` is false, immutable time-travel relations are ignored
   * when deciding whether an entry must be re-cached; another matching live relation in the same
   * plan can still trigger re-caching.
   */
  def recacheByPath(
      spark: SparkSession,
      resourcePath: Path,
      fs: FileSystem,
      includeTimeTravel: Boolean): Unit = {
    val qualifiedPath = fs.makeQualified(resourcePath)
    // Cache entries can share a file index, so each index is refreshed once per call. That is
    // enough, because the condition runs for every entry before any matched entry is rebuilt.
    // Indexes are compared by reference: InMemoryFileIndex equality compares root paths only.
    val refreshedIndexes =
      Collections.newSetFromMap(new IdentityHashMap[FileIndex, java.lang.Boolean])
    recacheByCondition(
      spark,
      Some(Seq(CacheManager.rootKey(qualifiedPath))),
      entry => lookupAndRefresh(entry.plan, fs, qualifiedPath, includeTimeTravel, refreshedIndexes))
  }

  /**
   * Searches `plan`, including its subqueries, for the
   * [[org.apache.spark.sql.execution.datasources.FileIndex]] of file-backed relations under
   * `qualifiedPath`, refreshes each matching index that is not in `refreshedIndexes` yet, and
   * returns whether any was found. Unless `includeTimeTravel` is true, relations pinned to a
   * time-travel version are neither found nor refreshed. Every match is refreshed because the
   * rebuilt cache entry reuses these indexes. Each distinct index in `plan` is checked against
   * the path and the time-travel rule at most once, and an index already in `refreshedIndexes`
   * passed that check for an earlier entry of the same `recacheByPath` call.
   */
  private def lookupAndRefresh(
      plan: LogicalPlan,
      fs: FileSystem,
      qualifiedPath: Path,
      includeTimeTravel: Boolean,
      refreshedIndexes: java.util.Set[FileIndex]): Boolean = {
    def fileIndexOf(node: LogicalPlan): Option[FileIndex] = node match {
      case lr: LogicalRelation => lr.relation match {
        case hr: HadoopFsRelation => Some(hr.location)
        case _ => None
      }

      case relation @ ExtractV2Table(fileTable: FileTable)
          if includeTimeTravel || relation.timeTravelSpec.isEmpty =>
        Some(fileTable.fileIndex)

      case _ => None
    }

    val seenIndexes = Collections.newSetFromMap(new IdentityHashMap[FileIndex, java.lang.Boolean])
    val fileIndexes = (plan +: subqueryPlans(plan)).flatMap(_.flatMap(fileIndexOf)).filter {
      fileIndex => seenIndexes.add(fileIndex) && (refreshedIndexes.contains(fileIndex) ||
        needToRefresh(fileIndex, fs, qualifiedPath, includeTimeTravel))
    }
    fileIndexes.foreach { fileIndex =>
      if (refreshedIndexes.add(fileIndex)) fileIndex.refresh()
    }
    fileIndexes.nonEmpty
  }

  /**
   * Returns whether the given [[FileIndex]] must be refreshed: one of its root paths is a
   * subdirectory of `qualifiedPath`, and either `includeTimeTravel` is true or the index is not
   * an immutable time-travel snapshot.
   */
  private def needToRefresh(
      fileIndex: FileIndex,
      fs: FileSystem,
      qualifiedPath: Path,
      includeTimeTravel: Boolean): Boolean = {
    (includeTimeTravel || !fileIndex.isTimeTravel) &&
      fileIndex.rootPaths
        .map(_.makeQualified(fs.getUri, fs.getWorkingDirectory))
        .exists(isSubDir(qualifiedPath, _))
  }

  /**
   * Checks if the given child path is a sub-directory of the given parent path.
   * @param qualifiedPathChild:
   *   Fully qualified child path
   * @param qualifiedPathParent:
   *   Fully qualified parent path.
   * @return
   *   True if the child path is a sub-directory of the given parent path. Otherwise, false.
   */
  def isSubDir(qualifiedPathParent: Path, qualifiedPathChild: Path): Boolean = {
    Iterator
      .iterate(qualifiedPathChild)(_.getParent)
      .takeWhile(_ != null)
      .exists(_.equals(qualifiedPathParent))
  }

  /**
   * If `CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING` is disabled, return the session with disabled
   * `ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS` and
   * `PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED`.
   * `AUTO_BUCKETED_SCAN_ENABLED` is always disabled.
   */
  private def getOrCloneSessionWithConfigsOff(session: SparkSession): SparkSession = {
    // Bucketed scan only has one time overhead but can have multi-times benefits in cache,
    // so we always do bucketed scan in a cached plan.
    // Cache hits bypass shuffle readers. Materialize caches with regular shuffles so a
    // partially evicted cache can recompute only its missing partitions safely.
    var disableConfigs = Seq(
      SQLConf.AUTO_BUCKETED_SCAN_ENABLED, SQLConf.LOCAL_PIPELINED_SHUFFLE_ENABLED)
    if (!session.sessionState.conf.getConf(SQLConf.CAN_CHANGE_CACHED_PLAN_OUTPUT_PARTITIONING)) {
      // Allowing changing cached plan output partitioning might lead to regression as it introduces
      // extra shuffle
      disableConfigs ++= Seq(
        SQLConf.ADAPTIVE_EXECUTION_APPLY_FINAL_STAGE_SHUFFLE_OPTIMIZATIONS,
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED)
    }
    SparkSession.getOrCloneSessionWithConfigsOff(session, disableConfigs)
  }
}

object CacheManager extends Logging {
  private val MaxChangedRoots = 1024

  /**
   * A file listing taken when `CacheManager.invalidationCount` was `since`, covering `roots`
   * (`rootKey`s). With no roots, any invalidation since then counts, not only file changes.
   */
  private[sql] case class Listing(since: Long, roots: Option[Seq[String]])

  /** A root as compared for overlap: its path with a trailing slash, scheme and host dropped. */
  private[sql] def rootKey(path: Path): String = {
    val p = path.toUri.getPath
    if (p.endsWith("/")) p else p + "/"
  }

  /** Whether one root is the other or under it. */
  private[sql] def overlaps(a: String, b: String): Boolean = a.startsWith(b) || b.startsWith(a)

  /**
   * The roots `holder`, a `FileIndex` or a `FileTable`, lists under, if it can tell without
   * listing: a `FileTable` gives the paths it was created with, a glob cut back to its directory,
   * and none for a relative path.
   */
  private[sql] def holderRoots(holder: AnyRef): Option[Seq[String]] = try {
    holder match {
      case index: FileIndex => Some(index.rootPaths.map(rootKey))
      case table: FileTable =>
        val roots = table.specifiedPaths.map { p =>
          val globAt = p.indexWhere(c => "{[*?\\".indexOf(c) >= 0)
          val base = if (globAt < 0) p else p.substring(0, p.lastIndexOf('/', globAt) + 1)
          Option.when(base.nonEmpty)(new Path(base)).filter(_.isAbsolute).map(rootKey)
        }
        Option.when(roots.forall(_.isDefined))(roots.flatten)
      case _ => None
    }
  } catch {
    case NonFatal(_) => None
  }

  /**
   * The roots of the files `plan` reads, for an invalidation by that plan. Relations that do not
   * read files from a path add none; None when a file relation cannot tell its roots.
   */
  private[sql] def fileRoots(plan: LogicalPlan): Option[Seq[String]] = {
    val roots = plan.collectWithSubqueries {
      case lr: LogicalRelation if lr.relation.isInstanceOf[HadoopFsRelation] =>
        holderRoots(lr.relation.asInstanceOf[HadoopFsRelation].location)
      case r: DataSourceV2Relation if r.table.isInstanceOf[FileTable] => holderRoots(r.table)
      case s: DataSourceV2ScanRelation if s.relation.table.isInstanceOf[FileTable] =>
        holderRoots(s.relation.table)
      case h: HiveTableRelation =>
        Some(h.tableMeta.storage.locationUri.map(uri => rootKey(new Path(uri))).toSeq)
    }
    if (roots.forall(_.isDefined)) Some(roots.flatten.flatten) else None
  }

  /**
   * The confs a file scan reads when it runs, not when it is planned: plans that canonicalize
   * equal still read different values under a different parse time zone, timestamp rebase mode
   * or parser policy, and different rows when corrupt or missing files are skipped.
   */
  private val fileReadConfEntries: Seq[ConfigEntry[_]] = Seq(
    SQLConf.SESSION_LOCAL_TIMEZONE,
    SQLConf.IGNORE_CORRUPT_FILES,
    SQLConf.IGNORE_MISSING_FILES,
    SQLConf.LEGACY_TIME_PARSER_POLICY,
    SQLConf.CASE_SENSITIVE,
    SQLConf.PARQUET_REBASE_MODE_IN_READ,
    SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ,
    SQLConf.PARQUET_INT96_TIMESTAMP_CONVERSION,
    SQLConf.AVRO_REBASE_MODE_IN_READ)

  private[sql] def fileReadConfs(conf: SQLConf): Seq[String] =
    fileReadConfEntries.map(e => String.valueOf(conf.getConf(e)))

  def logCacheOperation(f: => MessageWithContext): Unit = {
    logBasedOnLevel(SQLConf.get.dataframeCacheLogLevel)(f)
  }
}
