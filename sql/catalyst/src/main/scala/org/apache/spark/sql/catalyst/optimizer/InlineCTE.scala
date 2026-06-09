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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.DeduplicateRelations
import org.apache.spark.sql.catalyst.expressions.{Alias, OuterReference, OuterScopeReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{AggregateBase, CTERelationDef, CTERelationRef, Distinct, Except, Intersect, Join, LogicalPlan, Project, Sort, Subquery, UnionLoop, Window, WithCTE}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{CTE, PLAN_EXPRESSION}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf

/**
 * Inlines CTE definitions into corresponding references if either of the conditions satisfies:
 * 1. The CTE definition does not contain any non-deterministic expressions or contains attribute
 *    references to an outer query. If this CTE definition references another CTE definition that
 *    has non-deterministic expressions, it is still OK to inline the current CTE definition.
 * 2. The CTE definition is only referenced once throughout the main query and all the subqueries.
 *
 * A user-specified `MATERIALIZED` or `NOT MATERIALIZED` option on a CTE definition overrides the
 * conditions above: a `MATERIALIZED` CTE is never inlined, and a `NOT MATERIALIZED` CTE is always
 * inlined, regardless of determinism or reference count. A CTE that is not inlined still gets
 * predicates and column pruning pushed into its definition from its references, see
 * [[PushdownPredicatesAndPruneColumnsForCTEDef]].
 *
 * CTE definitions that appear in subqueries and are not inlined will be pulled up to the main
 * query level.
 *
 * @param alwaysInline if true, inline all CTEs in the query plan.
 * @param keepDanglingRelations if true, dangling CTE relations will be kept in the original
 *                              `WithCTE` node.
 * @param isAnalysis if true, this rule runs during analysis (e.g. from `CheckAnalysis`), where
 *                   the plan may be a subplan that references `CTERelationDef`s owned by a
 *                   surrounding scope; such out-of-scope references are tolerated and left for
 *                   the owning scope to resolve. Defaults to false: every other caller (the
 *                   optimizer, `ProgressReporter`) operates on a complete plan, so a
 *                   `CTERelationRef` with no definition in the plan indicates corruption and
 *                   raises an error rather than being silently dropped. Only the scoped
 *                   `CheckAnalysis` call opts into the tolerant behavior.
 */
case class InlineCTE(
    alwaysInline: Boolean = false,
    keepDanglingRelations: Boolean = false,
    isAnalysis: Boolean = false) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!plan.isInstanceOf[Subquery] && plan.containsPattern(CTE)) {
      val cteMap = mutable.SortedMap.empty[Long, CTEReferenceInfo]
      buildCTEMap(plan, cteMap)
      cleanCTEMap(cteMap)
      val inlined = inlineCTE(plan, cteMap)
      // A CTE that opts out of inlining must be self-contained: it cannot carry an outer
      // reference across its boundary, because after the CTE is materialized there is no
      // surrounding operator to resolve that reference against. A MATERIALIZED definition is
      // checked by the optimizer only: during analysis `MaterializedCTECheck` reports the outer
      // reference as an analysis error, which this internal error would otherwise preempt.
      inlined.foreachWithSubqueries {
        case cteDef: CTERelationDef
            if cteDef.forceSkipInline || (!isAnalysis && cteDef.materialized.contains(true)) =>
          validateNoOuterReferencesAcrossCTEBoundary(cteDef)
        case _ =>
      }
      inlined
    } else {
      plan
    }
  }

  private def shouldInline(
      cteDef: CTERelationDef,
      refCount: Int,
      hasUnlimitedRecursionRef: Boolean): Boolean = {
    val kept = InlineCTE.keepsDefinition(cteDef, alwaysInline)
    !kept && (alwaysInline || (cteDef.materialized match {
      // The user-specified MATERIALIZED / NOT MATERIALIZED option overrides the default decision,
      // and the auto-CTE carve-out below as well: `NOT MATERIALIZED` is always inlined.
      case Some(materialized) => !materialized
      case None =>
        !keptForAutoCache(cteDef, refCount, hasUnlimitedRecursionRef) && (
          // We do not need to check enclosed `CTERelationRef`s for `deterministic` or
          // `OuterReference`, because:
          // 1) It is fine to inline a CTE if it references another CTE that is non-deterministic;
          // 2) Any `CTERelationRef` that contains `OuterReference` would have been inlined first.
          refCount == 1 ||
            cteDef.deterministic ||
            cteDef.child.exists(_.expressions.exists(_.isInstanceOf[OuterReference])))
    }))
  }

  /**
   * Whether auto-CTE caching wants this definition kept rather than inlined, so
   * `ReplaceCTERefWithCache` can materialize it as `InMemoryRelation`. Without this, every
   * deterministic CTE is inlined here and the auto-cache rule has nothing left to materialize on
   * real workloads (TPC-DS CTEs are virtually all deterministic).
   *
   * Each condition mirrors a gate `ReplaceCTERefWithCache.shouldAutoCache` refuses on, because
   * keeping a definition that the cache rule then declines leaves it for
   * `ReplaceCTERefWithRepartition`, which produces an unresolved plan when the multi-reference was
   * not deduplicated here:
   *  - `correlatedSubqueryRef`: the q1/q31/q39a regression guard.
   *  - non-deterministic body: cross-query reuse would change semantics. The default decision in
   *    `shouldInline` keeps such a multi-reference definition for the shuffle path instead.
   *  - `isUnlimitedRecursion` (a reference sits under `LIMIT ALL`): those semantics are applied by
   *    `setUnlimitedRecursion`, and only on the inlining path. Neither the cache rule nor
   *    `ReplaceCTERefWithRepartition` looks at the flag, so skipping inlining reverts the row limit
   *    from unlimited to `spark.sql.cteRecursionRowLimit` and the query fails with
   *    `RECURSION_ROW_LIMIT_EXCEEDED`.
   *  - a `UnionLoop` in the body: an outer `LIMIT` reaches the loop only through the
   *    `LocalLimit` that `LimitPushDown` places on it after inlining.
   */
  private def keptForAutoCache(
      cteDef: CTERelationDef,
      refCount: Int,
      hasUnlimitedRecursionRef: Boolean): Boolean = {
    refCount > 1 &&
      SQLConf.get.getConf(SQLConf.AUTO_REUSED_CTE_ENABLED) &&
      cteDef.deterministic &&
      !cteDef.correlatedSubqueryRef &&
      !cteDef.pruningVeto &&
      !hasUnlimitedRecursionRef &&
      !cteDef.child.exists(_.isInstanceOf[UnionLoop]) &&
      isAutoCacheEligible(cteDef.child)
  }

  private def validateNoOuterReferencesAcrossCTEBoundary(cteDef: CTERelationDef): Unit = {
    val outerRefs = cteDef.child.flatMap(
      _.expressions.flatMap(_.collect { case o: OuterReference => o }))
    if (outerRefs.nonEmpty) {
      throw SparkException.internalError(
        "A force-materialized CTE cannot carry an outer reference across its boundary, but " +
          s"found outer reference '${outerRefs.head.name}' in the CTE definition " +
          s"(cteId=${cteDef.id}).")
    }

    val outerScopeSubqueries = cteDef.child.flatMap(
      _.expressions.flatMap(_.collect {
        case s: SubqueryExpression if s.outerScopeAttrs.nonEmpty => s
      }))
    if (outerScopeSubqueries.nonEmpty) {
      // `outerScopeAttrs` are expressions that contain an `OuterScopeReference` and may be
      // compound (e.g. `Add(OuterScopeReference(a), Literal(1))`), so collect the reference node
      // rather than assuming the attribute itself is one.
      val outerScopeRef = outerScopeSubqueries.head.outerScopeAttrs
        .flatMap(_.collect { case r: OuterScopeReference => r }).head
      throw SparkException.internalError(
        "A force-materialized CTE cannot carry an outer reference across its boundary, but " +
          "found a subquery with outer-scope reference " +
          s"'${outerScopeRef.name}' in the CTE definition " +
          s"(cteId=${cteDef.id}).")
    }
  }

  /**
   * Returns true if the CTE body is expensive enough that
   * `ReplaceCTERefWithCache` would consider it for caching. Two gates:
   *
   *   1. Structural: contains a Join / Aggregate / Sort / Window.
   *   2. Stats: estimated `sizeInBytes` >= `AUTO_CTE_CACHE_MIN_SIZE_BYTES`.
   *      When stats are unavailable the structural gate alone applies.
   *
   * IMPORTANT: This predicate, together with the `!correlatedSubqueryRef`
   * check in the carve-out above, MUST stay in lock-step with
   * `org.apache.spark.sql.execution.ReplaceCTERefWithCache.shouldAutoCache`
   * (sql/core module). If `shouldAutoCache` adds a new gate, update the
   * carve-out here to match - otherwise this rule may keep a CTE that
   * `ReplaceCTERefWithCache` then refuses to cache, leaving it for
   * `ReplaceCTERefWithRepartition` to handle. That fallback path produces an
   * unresolved plan when the multi-reference CTE was not first deduplicated
   * by InlineCTE itself, because `ReplaceCTERefWithRepartition` does not
   * give cs1/cs2 references separate exprIds.
   *
   * The two call sites can see slightly different stats (InlineCTE runs
   * earlier, before predicate pushdown shrinks the body). For clearly
   * tiny vs clearly large CTEs the divergence is irrelevant; for
   * borderline cases the structural gate is the primary signal.
   *
   * The predicate is duplicated rather than shared because catalyst cannot
   * depend on sql/core. There is no test that catches a divergence between
   * the two definitions; reviewers should manually verify when modifying
   * either.
   */
  private def isAutoCacheEligible(plan: LogicalPlan): Boolean = {
    val structurallyExpensive = plan.exists {
      case _: Join => true
      // `AggregateBase` so this agrees with `ReplaceCTERefWithCache.isExpensiveEnough`, which
      // runs after `Batch("Partial Aggregation Optimization")` has rewritten an `Aggregate` over
      // a join into `FinalAggregate` over `PartialAggregate`. Those three are siblings under
      // `AggregateBase` with no subtyping between them, so matching `Aggregate` alone makes this
      // side see a body the other side no longer recognises -- the def is kept here, declined
      // there, and lands in the round-robin path. See `isRowExpanding`.
      case _: AggregateBase => true
      case _: Sort => true
      case _: Window => true
      case _ => false
    }
    if (!structurallyExpensive) return false

    // Row-expanding bodies are never cached; see `isRowExpanding`. Structural, so this side
    // reaches the same verdict as `ReplaceCTERefWithCache` despite running much earlier.
    if (isRowExpanding(plan)) return false

    // Reading statistics off a pre-pushdown V2 relation is illegal at this point.
    // `Optimizer` documents that statistics may only be used after the
    // `Early Filter and Projection Push-Down` batch, and `Batch("Inline CTE")` runs well before
    // it; `DataSourceV2Relation.computeStats` enforces that by throwing under `Utils.isTesting`,
    // while outside testing it builds a scan and estimates the UNPRUNED table. Leaving that to
    // the `NonFatal` catch below would make this gate a no-op for every V2 source in test runs
    // while production compared against a full-table estimate and paid an extra scan-build per
    // CTE per query -- the two environments would gate differently, which is worse than not
    // gating. `ReplaceCTERefWithCache` runs after pushdown and still applies the size gate
    // there, where it is legal.
    if (plan.exists(_.isInstanceOf[DataSourceV2Relation])) return true

    val threshold = SQLConf.get.getConf(SQLConf.AUTO_CTE_CACHE_MIN_SIZE_BYTES)
    try {
      // BigInt comparison; do not call .toLong. Without CBO + column stats,
      // multi-way join size estimates compound past Long.MaxValue and
      // BigInt#toLong silently wraps. See AutoCTECache.isExpensiveEnough.
      plan.stats.sizeInBytes >= BigInt(threshold)
    } catch {
      // NonFatal: swallow stats-provider bugs, let fatal errors propagate.
      // Permissive fallback for consistency with
      // ReplaceCTERefWithCache.isExpensiveEnough.
      case scala.util.control.NonFatal(_) => true
    }
  }

  /**
   * Mirror of `org.apache.spark.sql.execution.ReplaceCTERefWithCache.isRowExpanding`
   * (sql/core). True when the body has a Join with nothing above it that can collapse rows, so
   * caching it can only store more rows than it reads.
   *
   * Unlike the size gates this predicate reads no statistics, which is exactly why it can live
   * on both sides: this rule runs before predicate pushdown and column pruning, so any
   * estimate-based gate would disagree with the cache rule's verdict, and a disagreement in
   * this direction (keep here, decline there) is what sends a def down
   * `ReplaceCTERefWithRepartition` -- measured at 22 min on TPC-DS q95 against 1.4 min for
   * inlining, and an unresolved plan for q14a-shaped bodies. Mirroring an estimate-based cap
   * was tried and rejected: `InlineCTE` runs before pushdown, its estimates are systematically
   * larger, and q14a was killed even at a 1000 TiB threshold.
   *
   * Kept as a duplicate rather than shared because catalyst cannot depend on sql/core. The two
   * copies MUST stay identical; there is no test that catches a divergence directly.
   *
   * `AggregateBase`, not `Aggregate`: this rule runs before the batch
   * "Partial Aggregation Optimization" so it always sees a plain `Aggregate`, but
   * `ReplaceCTERefWithCache` runs after it and sees `FinalAggregate` over `PartialAggregate`
   * when `spark.sql.optimizer.partialAggregationOptimization.enabled` is on. Matching
   * `AggregateBase` on both sides is what keeps the two verdicts identical across that rewrite.
   */
  private def isRowExpanding(plan: LogicalPlan): Boolean = {
    def collapsesRows(p: LogicalPlan): Boolean = p match {
      case _: AggregateBase => true
      case _: Distinct => true
      case _: Intersect => true
      case _: Except => true
      case _ => false
    }
    plan.exists(_.isInstanceOf[Join]) && !plan.exists(collapsesRows)
  }

  /**
   * Accumulates all the CTEs from a plan into a special map.
   *
   * @param plan The plan to collect the CTEs from
   * @param cteMap A mutable map that accumulates the CTEs and their reference information by CTE
   *               ids.
   * @param outerCTEId While collecting the map we use this optional CTE id to identify the
   *                   current outer CTE.
   */
  private def buildCTEMap(
      plan: LogicalPlan,
      cteMap: mutable.Map[Long, CTEReferenceInfo],
      outerCTEId: Option[Long] = None): Unit = {
    plan match {
      case WithCTE(child, cteDefs) =>
        val isDuplicated = cteDefs.forall(cteDef => cteMap.contains(cteDef.id))
        if (isDuplicated) {
          // If we have seen this `WithCTE` node then it must be self-contained so we can clear
          // the references from containers to the definitions, and we don't need to process it
          // again

          cteDefs.foreach { cteDef =>
            cteMap(cteDef.id).container.foreach(c => cteMap(c).outgoingRefs -= cteDef.id)
          }
        } else {
          cteDefs.foreach { cteDef =>
            cteMap(cteDef.id) = CTEReferenceInfo(
              cteDef = cteDef,
              refCount = 0,
              outgoingRefs = mutable.Map.empty.withDefaultValue(0),
              shouldInline = true,
              container = outerCTEId
            )
          }

          cteDefs.foreach { cteDef =>
            buildCTEMap(cteDef, cteMap, Some(cteDef.id))
          }
          buildCTEMap(child, cteMap, outerCTEId)
        }

      case ref: CTERelationRef => cteMap.get(ref.cteId) match {
        case Some(refInfo) =>
          cteMap(ref.cteId) = refInfo.withRefCountIncreased(1)
          if (ref.isUnlimitedRecursion) {
            cteMap(ref.cteId) = cteMap(ref.cteId).withUnlimitedRecursionRef()
          }

          // The `outerCTEId` CTE definition can either reference `cteId` definition if `cteId` is
          // in the same or in an outer `WithCTE` node, or `outerCTEId` can contain `cteId`
          // definition if `cteId` is an inner `WithCTE` node inside `outerCTEId`.
          // In both cases we can track the relations in `outgoingRefs` when we see a definition the
          // first time. But if we encounter a conflicting duplicated contains relation later, then
          // we will remove the references of the first contains relation.
          outerCTEId.foreach { cteId =>
            cteMap(cteId).increaseOutgoingRefCount(ref.cteId, 1)
          }

        case None =>
          // The referenced CTE definition is not present in this plan. During analysis
          // (`isAnalysis` = true) this legitimately happens when a check runs on a subplan that
          // contains the reference but not its enclosing `WithCTE` -- e.g.
          // `ResolveSQLTableFunctions` calls `checkAnalysis` (which runs `InlineCTE`) on a resolved
          // SQL table function whose argument is a scalar subquery referencing an outer CTE. The
          // reference is resolved by the scope that owns the definition, so there is nothing to
          // count here. Otherwise (`isAnalysis` = false) the plan is complete, so a missing
          // definition indicates corruption -- fail loudly rather than silently dropping the
          // reference.
          if (!isAnalysis) {
            throw SparkException.internalError(
              "No CTERelationDef found for CTERelationRef with id " +
                s"${ref.cteId} while building the CTE map.")
          }
      }

      case _ =>
        if (plan.containsPattern(CTE)) {
          plan.children.foreach { child =>
            buildCTEMap(child, cteMap, outerCTEId)
          }

          plan.expressions.foreach { expr =>
            if (expr.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
              expr.foreach {
                case e: SubqueryExpression => buildCTEMap(e.plan, cteMap, outerCTEId)
                case _ =>
              }
            }
          }
        }
    }
  }

  /**
   * Cleans the CTE map by removing those CTEs that are not referenced at all and corrects those
   * CTE's reference counts where the removed CTE referred to.
   *
   * @param cteMap A mutable map that accumulates the CTEs and their reference information by CTE
   *               ids. Needs to be sorted to speed up cleaning.
   */
  private def cleanCTEMap(cteMap: mutable.SortedMap[Long, CTEReferenceInfo]): Unit = {
    cteMap.keys.toSeq.reverse.foreach { currentCTEId =>
      val refInfo = cteMap(currentCTEId)
      if (refInfo.refCount == 0) {
        refInfo.outgoingRefs.foreach { case (referencedCTEId, uselessRefCount) =>
          cteMap(referencedCTEId) = cteMap(referencedCTEId).withRefCountDecreased(uselessRefCount)
        }
      }
    }
  }

  private def inlineCTE(
      plan: LogicalPlan,
      cteMap: mutable.Map[Long, CTEReferenceInfo]): LogicalPlan = {
    plan match {
      case WithCTE(child, cteDefs) =>
        val notInlined = cteDefs.flatMap {cteDef =>
          val refInfo = cteMap(cteDef.id)
          if (refInfo.refCount > 0) {
            val newDef = refInfo.cteDef.copy(child = inlineCTE(refInfo.cteDef.child, cteMap))
            val inlineDecision =
              shouldInline(newDef, refInfo.refCount, refInfo.hasUnlimitedRecursionRef)
            cteMap(cteDef.id) = cteMap(cteDef.id).copy(
              cteDef = newDef, shouldInline = inlineDecision
            )
            if (!inlineDecision) {
              Seq(newDef)
            } else {
              Nil
            }
          } else if (keepDanglingRelations) {
            Seq(refInfo.cteDef)
          } else {
            Nil
          }
        }
        val inlined = inlineCTE(child, cteMap)
        if (notInlined.isEmpty) {
          inlined
        } else {
          // Retain the not-inlined CTE relations in place.
          WithCTE(inlined, notInlined)
        }

      case ref: CTERelationRef => cteMap.get(ref.cteId) match {
        case None =>
          // Out-of-scope reference whose definition is not in this plan (mirrors the guard in
          // `buildCTEMap`). During analysis it is left unchanged for the scope that owns the
          // definition; otherwise a missing definition is corruption.
          if (!isAnalysis) {
            throw SparkException.internalError(
              "No CTERelationDef found for CTERelationRef with id " +
                s"${ref.cteId} while inlining CTEs.")
          }
          ref

        case Some(refInfo) =>
          val cteBody = if (ref.isUnlimitedRecursion) {
            setUnlimitedRecursion(refInfo.cteDef.child, ref.cteId)
          } else {
            refInfo.cteDef.child
          }
          if (refInfo.shouldInline) {
            InlineCTE.inlineReference(ref, refInfo.cteDef, cteBody)
          } else {
            ref
          }
      }

      case _ if plan.containsPattern(CTE) =>
        plan
          .withNewChildren(plan.children.map(child => inlineCTE(child, cteMap)))
          .transformExpressionsWithPruning(_.containsAllPatterns(PLAN_EXPRESSION, CTE)) {
            case e: SubqueryExpression =>
              e.withNewPlan(inlineCTE(e.plan, cteMap))
          }

      case _ => plan
    }
  }

  // Helper function to set unlimited recursion.
  private def setUnlimitedRecursion(plan: LogicalPlan, id: Long): LogicalPlan = {
    plan match {
      case ul: UnionLoop if ul.id == id =>
        // Since there is exactly one UnionLoop node with this id in the CTE body, we can stop the
        // recursion here.
        ul.copy(limit = Some(-1))
      case other =>
        other.withNewChildren(plan.children.map(child => setUnlimitedRecursion(child, id)))
    }
  }
}

object InlineCTE {
  /**
   * Whether InlineCTE keeps `cteDef` whatever its references. A CTE definition that requests to
   * skip inlining is never inlined, even in `alwaysInline` mode, so that a producer can guarantee
   * the CTE is materialized rather than duplicated. A `MATERIALIZED` CTE is not inlined either,
   * except in `alwaysInline` mode.
   */
  private[sql] def keepsDefinition(
      cteDef: CTERelationDef,
      alwaysInline: Boolean = false): Boolean =
    cteDef.forceSkipInline || !alwaysInline && cteDef.materialized.contains(true)

  /**
   * The plan that replaces `ref` when its CTE definition, whose plan is `cteBody`, is inlined.
   * When attribute de-duplication gave the reference other attributes than the definition, the
   * plan is a copy of `cteBody` under a projection to the reference's attributes.
   */
  private[sql] def inlineReference(
      ref: CTERelationRef,
      cteDef: CTERelationDef,
      cteBody: LogicalPlan): LogicalPlan = {
    if (ref.outputSet == cteDef.outputSet) {
      cteBody
    } else {
      val ctePlan = DeduplicateRelations.deduplicateRight(cteBody, cteBody)
      val projectList = ref.output.zip(ctePlan.output).map { case (tgtAttr, srcAttr) =>
        if (srcAttr.semanticEquals(tgtAttr)) {
          tgtAttr
        } else {
          Alias(srcAttr, tgtAttr.name)(exprId = tgtAttr.exprId)
        }
      }
      Project(projectList, ctePlan)
    }
  }
}

/**
 * The bookkeeping information for tracking CTE relation references.
 *
 * @param cteDef The CTE relation definition
 * @param refCount The number of incoming references to this CTE relation. This includes references
 *                 from other CTE relations and regular places.
 * @param outgoingRefs A mutable map that tracks outgoing reference counts to other CTE relations.
 * @param shouldInline If true, this CTE relation should be inlined in the places that reference it.
 * @param container The container of a CTE definition is another CTE definition in which the
 *                  `WithCTE` node of the definition resides.
 * @param hasUnlimitedRecursionRef True if any incoming reference carries
 *                                 `isUnlimitedRecursion`, i.e. sits under `LIMIT ALL`. The flag
 *                                 lives on the reference while the inline decision is made per
 *                                 definition, so it has to be collected here.
 */
case class CTEReferenceInfo(
    cteDef: CTERelationDef,
    refCount: Int,
    outgoingRefs: mutable.Map[Long, Int],
    shouldInline: Boolean,
    container: Option[Long],
    hasUnlimitedRecursionRef: Boolean = false) {

  def withRefCountIncreased(count: Int): CTEReferenceInfo = {
    copy(refCount = refCount + count)
  }

  def withUnlimitedRecursionRef(): CTEReferenceInfo = {
    copy(hasUnlimitedRecursionRef = true)
  }

  def withRefCountDecreased(count: Int): CTEReferenceInfo = {
    copy(refCount = refCount - count)
  }

  def increaseOutgoingRefCount(cteDefId: Long, count: Int): Unit = {
    outgoingRefs(cteDefId) += count
  }
}
