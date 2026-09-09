package offload

/** A backend offload engine: how to launch its Flight server and where it listens. */
case class OffloadEngine(name: String, exePath: String, port: Int)

object OffloadEngine {
  val DuckDb: OffloadEngine =
    OffloadEngine("duckdb", "../duckdb-server/build/flight_server", 33333)
  val DataFusion: OffloadEngine =
    OffloadEngine("datafusion", "../datafusion-server/target/release/datafusion-server", 33334)
  val Velox: OffloadEngine =
    OffloadEngine("velox", "../velox-server/build/velox_server", 33335)
  val Zig: OffloadEngine =
    OffloadEngine("zig", "../zig-server/build/zig_server", 33336)

  /** Engines under test. Override with -Doffload.engines=duckdb,datafusion,velox,zig (default: all).
    * A missing or blank value selects all engines; the build forwards an empty default
    * for the property into the forked test JVM, so blank must mean "all", not "none". */
  def selected(): Seq[OffloadEngine] = {
    val all = Map("duckdb" -> DuckDb, "datafusion" -> DataFusion, "velox" -> Velox, "zig" -> Zig)
    val names = Option(System.getProperty("offload.engines"))
      .map(_.split(",").map(_.trim).filter(_.nonEmpty).toList)
      .getOrElse(Nil)
    if (names.isEmpty) List(DuckDb, DataFusion, Velox, Zig)
    else names.map { n =>
      all.getOrElse(n, throw new IllegalArgumentException(
        s"unknown offload engine '$n'; valid: ${all.keys.toList.sorted.mkString(", ")}"))
    }
  }
}
