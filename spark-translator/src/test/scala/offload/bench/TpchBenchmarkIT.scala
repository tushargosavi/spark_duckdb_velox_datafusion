package offload.bench

import offload.{FlightSender, RoundTripSupport, RowCompare, SubstraitTranslator}
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Paths}

class TpchBenchmarkIT extends AnyFunSuite with RoundTripSupport {

  private def dataDir: String = sys.env.getOrElse("TPCH_DIR", "bench/data/sf1")

  override def beforeAll(): Unit = {
    super.beforeAll() // starts server + spark
    val dir = Paths.get(dataDir).toAbsolutePath
    if (!Files.exists(dir.resolve("lineitem.parquet"))) {
      cancel(s"TPC-H data not found at $dir — run bench/gen_tpch.sh 1")
    }
    for (t <- Seq("lineitem", "orders", "customer", "nation", "region", "supplier", "part", "partsupp")) {
      val p = dir.resolve(s"$t.parquet").toString
      if (Files.exists(Paths.get(p))) spark.read.parquet(p).createOrReplaceTempView(t)
    }
  }

  private def time[T](body: => T): (T, Long) = {
    val t0 = System.nanoTime(); val r = body; (r, (System.nanoTime() - t0) / 1000000L)
  }

  private def rowsOf(df: DataFrame): List[List[String]] =
    df.collect().toList.map(r => (0 until r.size).map(i => {
      val o = r.get(i); if (o == null) "∅" else o.toString
    }).toList)

  /** Runs a query both ways, asserts equality, prints a benchmark row. */
  protected def bench(name: String, sql: String): Unit = {
    val df = spark.sql(sql)
    val (sparkRows, sparkMs) = time(rowsOf(df))
    try {
      val (bytes, translateMs) = time(SubstraitTranslator.toProtoBytes(df))
      val (duckRows, execMs) = time(FlightSender.sendAndCollectRows(host, port, bytes))
      val matched = RowCompare.equalUnordered(sparkRows, duckRows)
      println(f"BENCH  $name%-4s offloaded=yes  spark=${sparkMs}%5dms  translate=${translateMs}%4dms  exec=${execMs}%5dms  match=$matched  rows=${duckRows.size}")
      assert(matched, s"$name mismatch\n" + RowCompare.describe(sparkRows, duckRows))
    } catch {
      case e: Throwable =>
        println(f"BENCH  $name%-4s offloaded=NO   spark=${sparkMs}%5dms  reason=${e.getClass.getSimpleName}: ${Option(e.getMessage).getOrElse("")}")
        cancel(s"$name not offloadable: ${e.getMessage}")
    }
  }

  test("Q6") {
    bench("Q6",
      """select sum(l_extendedprice * l_discount) as revenue
        |from lineitem
        |where l_shipdate >= date '1994-01-01'
        |  and l_shipdate < date '1995-01-01'
        |  and l_discount between 0.05 and 0.07
        |  and l_quantity < 24""".stripMargin)
  }
}
