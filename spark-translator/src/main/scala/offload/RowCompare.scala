package offload

import scala.util.Try

/** Order-independent comparison of result rows, tolerant to decimal/float
  * formatting differences between Spark and DuckDB (numeric cells compared at
  * 2 decimal places — adequate for TPC-H money/quantity values). */
object RowCompare {

  /** Canonical cell: numeric -> fixed 2dp string; null -> "∅"; else raw string. */
  def cell(s: String): String =
    if (s == "∅") s
    else Try(s.toDouble).toOption match {
      case Some(d) => f"$d%.2f"
      case None    => s
    }

  private def canon(rows: List[List[String]]): List[List[String]] =
    rows.map(_.map(cell)).sortBy(_.mkString(""))

  /** True if the two row sets are equal as canonicalized multisets. */
  def equalUnordered(a: List[List[String]], b: List[List[String]]): Boolean =
    canon(a) == canon(b)

  /** A short human-readable diff summary for assertion messages. */
  def describe(spark: List[List[String]], duck: List[List[String]]): String = {
    val cs = canon(spark); val cd = canon(duck)
    s"rows spark=${cs.size} duck=${cd.size}\n  spark=${cs.take(8)}\n  duck =${cd.take(8)}"
  }
}
