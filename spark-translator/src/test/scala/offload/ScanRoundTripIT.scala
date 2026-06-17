package offload

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Paths}

class ScanRoundTripIT extends AnyFunSuite {

  private def startServer(): Process = {
    val exe = Paths.get("..", "duckdb-server", "build", "flight_server").toAbsolutePath.toString
    val p = new ProcessBuilder(exe).inheritIO().start()
    Thread.sleep(3000) // server installs/loads substrait on boot
    p
  }

  test("DuckDB row count over Flight equals Spark's count for a parquet scan") {
    val server = startServer()
    val spark = SparkSession.builder().master("local[1]").appName("e2e").getOrCreate()
    try {
      import spark.implicits._
      // Shared filesystem: absolute path the server can also open.
      val dir = Files.createTempDirectory("e2e").toFile
      val path = new java.io.File(dir, "data.parquet").getAbsolutePath
      (1 to 17).toDF("id").write.mode("overwrite").parquet(path)

      val df = spark.read.parquet(path)
      val sparkCount = df.count()

      val bytes = SubstraitTranslator.toProtoBytes(df)
      val duckCount = FlightSender.sendAndCountRows("127.0.0.1", 33333, bytes)

      assert(duckCount == sparkCount, s"duck=$duckCount spark=$sparkCount")
    } finally {
      spark.stop()
      server.destroy()
    }
  }
}
