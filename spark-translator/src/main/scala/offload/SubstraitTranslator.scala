package offload

import io.substrait.plan.PlanProtoConverter
import io.substrait.spark.logical.ToSubstraitRel
import org.apache.spark.sql.Dataset

/** Converts a Spark Dataset's optimized logical plan to Substrait proto bytes. */
object SubstraitTranslator {

  /** Returns the serialized Substrait `Plan` protobuf for the given Dataset. */
  def toProtoBytes(ds: Dataset[_]): Array[Byte] = {
    val optimized = ds.queryExecution.optimizedPlan
    val substraitPlan = new ToSubstraitRel().convert(optimized) // io.substrait.plan.Plan
    val protoPlan = new PlanProtoConverter().toProto(substraitPlan) // io.substrait.proto.Plan
    protoPlan.toByteArray
  }
}
