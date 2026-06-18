package offload

import org.apache.spark.sql.functions.{count, sum}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class AggregateIT extends AnyFunSuite with RoundTripSupport {

  // Works on DuckDB 1.4.3 + newer substrait extension (segfaulted on 1.2.2).
  test("group-by aggregate: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("agg").toFile
    val path = new java.io.File(dir, "data.parquet").getAbsolutePath
    val ss = spark
    import ss.implicits._
    (1 to 30).map(i => (i % 3, i)).toDF("k", "v")
      .write.mode("overwrite").parquet(path)

    val df = spark.read.parquet(path)
      .groupBy($"k")
      .agg(sum($"v").as("sum_v"), count($"v").as("cnt"))
      .select($"k", $"sum_v", $"cnt")
    assertOffloadMatchesSpark(df)
  }
}
