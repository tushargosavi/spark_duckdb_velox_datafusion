package offload

import org.apache.spark.sql.SparkSession

import java.nio.file.{Files, Path, Paths}
import scala.collection.JavaConverters._

/**
 * Runs one Spark SQL query by offloading it to the DuckDB Flight server and
 * prints the results. Inputs are passed as system properties so the SQL (which
 * contains spaces) survives the Maven exec:java boundary:
 *
 *   -Doffload.dir=<parquet path>   directory of <name>.parquet files (each
 *                                  registered as temp view <name>), OR a single
 *                                  parquet file / Spark part-dir (view "data").
 *   -Doffload.sql=<query>          Spark SQL over the registered views.
 *   -Doffload.host=<host>          Flight server host (default 127.0.0.1).
 *   -Doffload.port=<port>          Flight server port (default 33333).
 */
object OffloadQuery {

  def main(args: Array[String]): Unit = {
    val dir = System.getProperty("offload.dir")
    val sql = System.getProperty("offload.sql")
    val host = Option(System.getProperty("offload.host")).getOrElse("127.0.0.1")
    val port = Option(System.getProperty("offload.port")).map(_.toInt).getOrElse(33333)
    if (dir == null || sql == null) {
      System.err.println("Required: -Doffload.dir=<parquet path> -Doffload.sql=<query>")
      sys.exit(1)
    }

    val spark = SparkSession.builder().master("local[*]").appName("offload-query").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val views = registerViews(spark, Paths.get(dir).toAbsolutePath)
      System.err.println(s"Registered views: ${views.mkString(", ")}")

      val df = spark.sql(sql)
      val cols = df.columns.toList

      val t0 = System.nanoTime()
      val bytes =
        try SubstraitTranslator.toProtoBytes(df)
        catch {
          case e: Throwable =>
            System.err.println(s"NOT OFFLOADABLE (translation failed): ${e.getMessage}")
            sys.exit(2)
        }
      val translateMs = (System.nanoTime() - t0) / 1000000L

      val t1 = System.nanoTime()
      val rows = FlightSender.sendAndCollectRows(host, port, bytes)
      val execMs = (System.nanoTime() - t1) / 1000000L

      println(cols.mkString("\t"))
      println(cols.map(_ => "---").mkString("\t"))
      rows.foreach(r => println(r.mkString("\t")))
      System.err.println(
        s"\n${rows.size} rows  (translate=${translateMs}ms, duckdb exec+transport=${execMs}ms)")
    } finally {
      spark.stop()
    }
  }

  /** Registers parquet input(s) as temp views; returns the view names. */
  private def registerViews(spark: SparkSession, path: Path): Seq[String] = {
    val isSparkPartDir = Files.isDirectory(path) && {
      val children = Files.list(path)
      try children.iterator().asScala.exists { c =>
        val n = c.getFileName.toString; n == "_SUCCESS" || n.startsWith("part-")
      } finally children.close()
    }
    if (!Files.isDirectory(path) || isSparkPartDir) {
      spark.read.parquet(path.toString).createOrReplaceTempView("data")
      Seq("data")
    } else {
      val stream = Files.list(path)
      val files =
        try stream.iterator().asScala.filter(_.getFileName.toString.endsWith(".parquet")).toList
        finally stream.close()
      files.map { f =>
        val name = f.getFileName.toString.stripSuffix(".parquet")
        spark.read.parquet(f.toString).createOrReplaceTempView(name)
        name
      }
    }
  }
}
