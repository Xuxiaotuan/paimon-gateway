package com.company.paimon.queryserver.paimon

import com.company.paimon.queryserver.plan.RowPredicate
import org.apache.paimon.table.source.{ReadBuilder, Split}
import org.apache.paimon.types.RowType

/**
 * Immutable ownership envelope for a planned scan.
 *
 * `snapshotId` and `readBuilder` are both empty only for a never-written table whose split vector is
 * fixed as empty immediately after observing no latest snapshot. A present `ReadBuilder` is mutable
 * third-party state. The planner gives it to exactly one planned scan and never mutates it after
 * construction; consumers must preserve that single-owner boundary.
 */
final case class PlannedScan(
    snapshotId: Option[Long],
    readType: RowType,
    readBuilder: Option[ReadBuilder],
    splits: Vector[Split],
    residual: RowPredicate,
    outputIndexes: Vector[Int])
