package offload

import io.substrait.proto.{Plan, ReadRel, Rel}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class SubstraitTranslatorSpec extends AnyFunSuite {

  test("parquet scan becomes a ReadRel with LocalFiles carrying the path") {
    val spark = SparkSession.builder().master("local[1]").appName("t").getOrCreate()
    try {
      import spark.implicits._
      val dir = Files.createTempDirectory("scan").toFile
      val path = new java.io.File(dir, "data.parquet").getAbsolutePath
      Seq(1, 2, 3).toDF("id").write.mode("overwrite").parquet(path)

      val df = spark.read.parquet(path)
      val bytes = SubstraitTranslator.toProtoBytes(df)

      val plan = Plan.parseFrom(bytes)
      // Walk to the leaf rel and assert it is a ReadRel with local_files.
      val root: Rel = plan.getRelations(0).getRoot.getInput
      val readRel: ReadRel = findRead(root)
      assert(readRel.hasLocalFiles, "expected ReadRel.local_files for a parquet scan")
      val items = readRel.getLocalFiles.getItemsList
      assert(items.size() >= 1)
      assert(items.get(0).getUriFile.contains("data.parquet"),
             s"expected the parquet path, got '${items.get(0).getUriFile}'")
    } finally {
      spark.stop()
    }
  }

  /** Descends single-input rels until it finds the ReadRel. */
  private def findRead(rel: Rel): ReadRel = {
    if (rel.hasRead) rel.getRead
    else if (rel.hasProject) findRead(rel.getProject.getInput)
    else if (rel.hasFilter) findRead(rel.getFilter.getInput)
    else fail(s"no ReadRel found; rel type = ${rel.getRelTypeCase}")
  }
}
