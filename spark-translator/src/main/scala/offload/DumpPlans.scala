package offload

import com.google.protobuf.util.JsonFormat
import org.apache.spark.sql.SparkSession

import java.nio.file.{Files, Path, Paths}
import scala.collection.JavaConverters._

/**
 * Writes the Substrait plan (JSON) for every `bench/tpch/qNN.sql` to
 * `<out>/qNN.substrait.json`. Translation is Spark-side only (no DuckDB server
 * needed), but the parquet tables must exist so the optimized plan resolves.
 *
 *   -Doffload.dir=<parquet dir>   tables to register (default bench/data/sf1)
 *   -Doffload.queries=<dir>       qNN.sql files (default bench/tpch)
 *   -Doffload.out=<dir>           output dir (default bench/tpch/plans)
 *   -Doffload.stage=physical      also put the build side Spark's physical plan
 *                                 chose on the right of every join, and write
 *                                 `<out>/qNN.physical.txt` (default logical)
 */
object DumpPlans {

  def main(args: Array[String]): Unit = {
    val dataDir = Paths.get(System.getProperty("offload.dir", "bench/data/sf1")).toAbsolutePath
    val queryDir = Paths.get(System.getProperty("offload.queries", "bench/tpch")).toAbsolutePath
    val outDir = Paths.get(System.getProperty("offload.out", "bench/tpch/plans")).toAbsolutePath
    val physical = System.getProperty("offload.stage", "logical") == "physical"
    Files.createDirectories(outDir)

    val spark = SparkSession.builder().master("local[*]").appName("dump-plans")
      // The planner's own choices, not the ones AQE revises while running.
      .config("spark.sql.adaptive.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val printer = JsonFormat.printer()
    try {
      for (t <- Seq("lineitem", "orders", "customer", "nation", "region", "supplier", "part", "partsupp")) {
        val p = dataDir.resolve(s"$t.parquet")
        if (Files.exists(p)) spark.read.parquet(p.toString).createOrReplaceTempView(t)
      }

      for (f <- sqlFiles(queryDir)) {
        val name = f.getFileName.toString.stripSuffix(".sql")
        val sql = new String(Files.readAllBytes(f)).trim.stripSuffix(";").trim
        try {
          val df = spark.sql(sql)
          val proto =
            if (physical) SubstraitTranslator.toProto(BuildSides.onRight(df.queryExecution))
            else SubstraitTranslator.toProto(df)
          if (physical)
            Files.write(outDir.resolve(s"$name.physical.txt"),
              df.queryExecution.executedPlan.treeString.getBytes("UTF-8"))
          val json = printer.print(proto)
          val out = outDir.resolve(s"$name.substrait.json")
          Files.write(out, json.getBytes("UTF-8"))
          println(f"$name%-4s OK    ${json.length}%7d bytes -> $out")
        } catch {
          case e: Throwable =>
            val msg = Option(e.getMessage).getOrElse("").replaceAll("\\s+", " ").take(120)
            println(f"$name%-4s FAIL  ${e.getClass.getSimpleName}: $msg")
        }
      }
    } finally spark.stop()
  }

  private def sqlFiles(dir: Path): List[Path] = {
    val s = Files.list(dir)
    try s.iterator().asScala.filter(_.getFileName.toString.endsWith(".sql"))
          .toList.sortBy(_.getFileName.toString)
    finally s.close()
  }
}
