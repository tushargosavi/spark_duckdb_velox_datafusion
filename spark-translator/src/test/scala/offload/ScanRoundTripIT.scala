package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class ScanRoundTripIT extends AnyFunSuite with RoundTripSupport {

  test("parquet scan: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("e2e").toFile
    val path = new java.io.File(dir, "data.parquet").getAbsolutePath
    val ss = spark
    import ss.implicits._
    (1 to 17).toDF("id").write.mode("overwrite").parquet(path)

    val df = spark.read.parquet(path)
    assertOffloadMatchesSpark(df)
  }
}
