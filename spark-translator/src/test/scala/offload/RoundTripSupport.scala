package offload

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.nio.file.Paths

/**
 * Boots the DuckDB Flight server once per suite and provides a Spark-vs-DuckDB
 * value comparison. Suites run sequentially (scalatest default), so the fixed
 * port 33333 is safe.
 */
trait RoundTripSupport extends BeforeAndAfterAll { this: Suite =>
  protected val host = "127.0.0.1"
  protected val port = 33333
  private var server: Process = _
  protected var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    val exe = Paths.get("..", "duckdb-server", "build", "flight_server").toAbsolutePath.toString
    server = new ProcessBuilder(exe).inheritIO().start()
    Thread.sleep(3000) // server installs/loads substrait on boot
    spark = SparkSession.builder().master("local[1]").appName(suiteName).getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      if (server != null) server.destroy()
      super.afterAll()
    }
  }

  /** Canonical, order-independent comparison of the offloaded result vs Spark. */
  protected def assertOffloadMatchesSpark(df: DataFrame): Unit = {
    val sparkRows: List[List[String]] =
      df.collect().toList.map { row =>
        (0 until row.size).map { i =>
          val o = row.get(i)
          if (o == null) "∅" else o.toString
        }.toList
      }
    val bytes = SubstraitTranslator.toProtoBytes(df)
    val duckRows = FlightSender.sendAndCollectRows(host, port, bytes)

    val sortKey = (r: List[String]) => r.mkString("")
    val sparkSorted = sparkRows.sortBy(sortKey)
    val duckSorted = duckRows.sortBy(sortKey)
    assert(duckSorted == sparkSorted,
      s"offload mismatch\n  spark=${sparkSorted.take(20)}\n  duck =${duckSorted.take(20)}")
  }
}
