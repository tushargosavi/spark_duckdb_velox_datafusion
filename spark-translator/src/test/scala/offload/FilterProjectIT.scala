package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class FilterProjectIT extends AnyFunSuite with RoundTripSupport {

  test("filter + project: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("filter").toFile
    val path = new java.io.File(dir, "data.parquet").getAbsolutePath
    val ss = spark
    import ss.implicits._
    (1 to 20).map(i => (i, s"name_$i")).toDF("id", "name")
      .write.mode("overwrite").parquet(path)

    val df = spark.read.parquet(path)
      .filter($"id" > 12)
      .select($"id")
    assertOffloadMatchesSpark(df)
  }
}
