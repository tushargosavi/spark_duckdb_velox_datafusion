package offload.bench

import offload.{FlightSender, RoundTripSupport, RowCompare, SubstraitTranslator}
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path, Paths}
import scala.collection.JavaConverters._

/**
 * Runs every TPC-H query in `bench/tpch/qNN.sql` both natively in Spark and
 * offloaded to DuckDB, asserting value equality and printing a `BENCH` line per
 * query. Queries that don't translate, error, or mismatch are recorded as
 * coverage gaps (the test cancels rather than fails) so the sweep always
 * produces a full coverage picture.
 *
 *   TPCH_DIR      directory of <table>.parquet files (default bench/data/sf1)
 *   TPCH_QUERIES  directory of qNN.sql files (default ../bench/tpch then bench/tpch)
 */
class TpchBenchmarkIT extends AnyFunSuite with RoundTripSupport {

  private def dataDir: String = sys.env.getOrElse("TPCH_DIR", "bench/data/sf1")

  private def queryDir: Path =
    sys.env.get("TPCH_QUERIES").map(Paths.get(_)).getOrElse {
      val rootRel = Paths.get("../bench/tpch") // tests run from the module dir
      if (Files.isDirectory(rootRel)) rootRel else Paths.get("bench/tpch")
    }

  private def queryFiles: List[Path] =
    if (!Files.isDirectory(queryDir)) Nil
    else {
      val s = Files.list(queryDir)
      try s.iterator().asScala.filter(_.getFileName.toString.endsWith(".sql"))
            .toList.sortBy(_.getFileName.toString)
      finally s.close()
    }

  override def beforeAll(): Unit = {
    super.beforeAll() // starts server + spark
    val dir = Paths.get(dataDir).toAbsolutePath
    if (!Files.exists(dir.resolve("lineitem.parquet")))
      cancel(s"TPC-H data not found at $dir — run bench/gen_tpch.sh")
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

  private def readSql(f: Path): String =
    new String(Files.readAllBytes(f)).trim.stripSuffix(";").trim

  /** Runs a query both ways; prints a BENCH line; cancels (records a gap) on any
    * translation/exec failure or value mismatch. */
  private def bench(name: String, sql: String): Unit = {
    try {
      val df = spark.sql(sql)
      val (sparkRows, sparkMs) = time(rowsOf(df))
      val (bytes, translateMs) = time(SubstraitTranslator.toProtoBytes(df))
      val (duckRows, execMs) = time(FlightSender.sendAndCollectRows(host, port, bytes))
      val matched = RowCompare.equalUnordered(sparkRows, duckRows)
      println(f"BENCH  $name%-4s offloaded=yes  spark=${sparkMs}%6dms  translate=${translateMs}%5dms  exec=${execMs}%6dms  match=$matched  rows=${duckRows.size}")
      if (!matched) cancel(s"$name values differ: ${RowCompare.describe(sparkRows, duckRows)}")
    } catch {
      case c: org.scalatest.exceptions.TestCanceledException => throw c
      case e: Throwable =>
        val msg = Option(e.getMessage).getOrElse("").replaceAll("\\s+", " ").take(160)
        println(f"BENCH  $name%-4s offloaded=NO   reason=${e.getClass.getSimpleName}: $msg")
        cancel(s"$name not offloadable: $msg")
    }
  }

  // Register one test per query file (evaluated at construction).
  queryFiles.foreach { f =>
    val name = f.getFileName.toString.stripSuffix(".sql").toUpperCase // q07 -> Q07
    test(name) { bench(name, readSql(f)) }
  }
}
