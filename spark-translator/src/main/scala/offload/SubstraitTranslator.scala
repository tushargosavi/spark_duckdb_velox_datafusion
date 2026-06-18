package offload

import io.substrait.plan.PlanProtoConverter
import io.substrait.spark.logical.ToSubstraitRel
import org.apache.spark.sql.Dataset

/** Converts a Spark Dataset's optimized logical plan to Substrait. */
object SubstraitTranslator {

  /** Returns the Substrait `Plan` protobuf message for the given Dataset. */
  def toProto(ds: Dataset[_]): io.substrait.proto.Plan = {
    val optimized = ds.queryExecution.optimizedPlan
    val substraitPlan = new ToSubstraitRel().convert(optimized) // io.substrait.plan.Plan
    new PlanProtoConverter().toProto(substraitPlan)             // io.substrait.proto.Plan
  }

  /** Returns the serialized Substrait `Plan` protobuf for the given Dataset. */
  def toProtoBytes(ds: Dataset[_]): Array[Byte] = toProto(ds).toByteArray
}
