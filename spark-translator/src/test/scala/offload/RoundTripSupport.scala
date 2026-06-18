package offload

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.net.{InetSocketAddress, Socket}
import java.nio.file.Paths

/**
 * Boots the selected offload engine server(s) once per suite and provides a
 * Spark-vs-offload value comparison run against each engine. Suites run
 * sequentially (scalatest default), so the fixed ports are safe.
 */
trait RoundTripSupport extends BeforeAndAfterAll { this: Suite =>
  protected val host = "127.0.0.1"
  protected def engines: Seq[OffloadEngine] = OffloadEngine.selected()

  /** Port of the first selected engine. For single-engine callers (e.g. the
    * TPC-H benchmark) that send to one server rather than asserting across all. */
  protected def port: Int = engines.head.port

  private var servers: Map[OffloadEngine, Process] = Map.empty
  protected var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    // Track started processes as we go so a boot failure tears down every server
    // already launched (scalatest skips afterAll when beforeAll throws). Leaking a
    // server here would keep its port held and silently mask the failure in later
    // suites whose waitForPort would connect to the stale process.
    val started = scala.collection.mutable.Map.empty[OffloadEngine, Process]
    try {
      engines.foreach { eng =>
        val exe = Paths.get(eng.exePath).toAbsolutePath.toString
        val proc = new ProcessBuilder(exe).inheritIO().start()
        started += (eng -> proc)
        if (!waitForPort(host, eng.port, 30000)) {
          throw new RuntimeException(s"${eng.name} server did not open port ${eng.port} in time")
        }
      }
      servers = started.toMap
    } catch {
      case t: Throwable =>
        started.values.foreach(_.destroy())
        throw t
    }
    // local[*] uses all cores so the native-Spark baseline is a fair comparison
    // against engines that also use all cores by default.
    spark = SparkSession.builder().master("local[*]").appName(suiteName).getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      servers.values.foreach(_.destroy())
      super.afterAll()
    }
  }

  /** Canonical, order-independent comparison of the offloaded result vs Spark,
    * asserted for every selected engine. */
  protected def assertOffloadMatchesSpark(df: DataFrame): Unit = {
    val sparkRows: List[List[String]] =
      df.collect().toList.map { row =>
        (0 until row.size).map { i =>
          val o = row.get(i)
          if (o == null) "∅" else o.toString
        }.toList
      }
    val bytes = SubstraitTranslator.toProtoBytes(df)
    engines.foreach { eng =>
      val offloadRows = FlightSender.sendAndCollectRows(host, eng.port, bytes)
      assert(
        RowCompare.equalUnordered(sparkRows, offloadRows),
        s"[${eng.name}] offload mismatch\n" + RowCompare.describe(sparkRows, offloadRows)
      )
    }
  }

  /** Poll a TCP connect until the server's Flight port accepts connections. */
  private def waitForPort(host: String, port: Int, timeoutMs: Int): Boolean = {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (System.currentTimeMillis() < deadline) {
      val s = new Socket()
      try {
        s.connect(new InetSocketAddress(host, port), 500)
        return true
      } catch {
        case _: Throwable => Thread.sleep(200)
      } finally {
        try s.close()
        catch { case _: Throwable => () }
      }
    }
    false
  }
}
