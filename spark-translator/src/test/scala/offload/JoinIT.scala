package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class JoinIT extends AnyFunSuite with RoundTripSupport {

  test("inner join: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("join").toFile
    val leftPath = new java.io.File(dir, "left.parquet").getAbsolutePath
    val rightPath = new java.io.File(dir, "right.parquet").getAbsolutePath
    val ss = spark
    import ss.implicits._
    (1 to 10).map(i => (i, s"L$i")).toDF("id", "lval")
      .write.mode("overwrite").parquet(leftPath)
    (1 to 10).filter(_ % 2 == 0).map(i => (i, s"R$i")).toDF("id", "rval")
      .write.mode("overwrite").parquet(rightPath)

    val left = spark.read.parquet(leftPath)
    val right = spark.read.parquet(rightPath)
    val df = left.join(right, Seq("id"), "inner").select($"id", $"lval", $"rval")
    assertOffloadMatchesSpark(df)
  }
}
