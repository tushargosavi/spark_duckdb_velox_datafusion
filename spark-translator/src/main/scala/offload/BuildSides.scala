package offload

import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildSide}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, InnerLike, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan, Project}
import org.apache.spark.sql.execution.{QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, ShuffledHashJoinExec}

/**
 * Spark picks the build side of a join while planning physically, but only the
 * logical plan can be exported to Substrait. This rewrites the optimized logical
 * plan so that the side Spark builds on is always the right one, the convention
 * the replayed plans use.
 */
object BuildSides {

  def onRight(qe: QueryExecution): LogicalPlan = {
    val chosen = sides(qe.sparkPlan)

    def rewrite(plan: LogicalPlan): LogicalPlan = {
      val withChildren = plan.mapChildren(rewrite)
      (plan, withChildren) match {
        case (original: Join, join: Join) if buildsLeft(original, chosen) =>
          val swapped = join.joinType match {
            case Inner | Cross => Some(join.joinType)
            case LeftOuter => Some(RightOuter)
            case RightOuter => Some(LeftOuter)
            case _ => None // semi and anti joins always build the right side
          }
          swapped.fold[LogicalPlan](join) { t =>
            Project(join.output, join.copy(left = join.right, right = join.left, joinType = t))
          }
        case _ => withChildren
      }
    }
    rewrite(qe.optimizedPlan)
  }

  private def sides(plan: SparkPlan): Map[LogicalPlan, BuildSide] =
    plan.collect {
      case j: BroadcastHashJoinExec => j.logicalLink.map(_ -> j.buildSide)
      case j: ShuffledHashJoinExec => j.logicalLink.map(_ -> j.buildSide)
      case j: BroadcastNestedLoopJoinExec => j.logicalLink.map(_ -> j.buildSide)
    }.flatten.toMap

  /** A sort-merge join builds neither side: take the one Spark thinks is smaller. */
  private def buildsLeft(join: Join, chosen: Map[LogicalPlan, BuildSide]): Boolean =
    chosen.get(join) match {
      case Some(side) => side == BuildLeft
      case None =>
        join.joinType match {
          case _: InnerLike | LeftOuter | RightOuter =>
            join.left.stats.sizeInBytes < join.right.stats.sizeInBytes
          case _ => false
        }
    }
}
