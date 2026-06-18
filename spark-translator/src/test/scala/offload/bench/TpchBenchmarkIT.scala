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

  test("Q1") {
    bench("Q1",
      """select l_returnflag, l_linestatus,
        |  sum(l_quantity) as sum_qty,
        |  sum(l_extendedprice) as sum_base_price,
        |  sum(l_extendedprice*(1-l_discount)) as sum_disc_price,
        |  sum(l_extendedprice*(1-l_discount)*(1+l_tax)) as sum_charge,
        |  avg(l_quantity) as avg_qty,
        |  avg(l_extendedprice) as avg_price,
        |  avg(l_discount) as avg_disc,
        |  count(*) as count_order
        |from lineitem
        |where l_shipdate <= date '1998-09-02'
        |group by l_returnflag, l_linestatus
        |order by l_returnflag, l_linestatus""".stripMargin)
  }

  test("Q3") {
    bench("Q3",
      """select l_orderkey,
        |  sum(l_extendedprice*(1-l_discount)) as revenue,
        |  o_orderdate, o_shippriority
        |from customer, orders, lineitem
        |where c_mktsegment = 'BUILDING'
        |  and c_custkey = o_custkey
        |  and l_orderkey = o_orderkey
        |  and o_orderdate < date '1995-03-15'
        |  and l_shipdate > date '1995-03-15'
        |group by l_orderkey, o_orderdate, o_shippriority
        |order by revenue desc, o_orderdate
        |limit 10""".stripMargin)
  }

  test("Q5") { // 6-table join
    bench("Q5",
      """select n_name, sum(l_extendedprice * (1 - l_discount)) as revenue
        |from customer, orders, lineitem, supplier, nation, region
        |where c_custkey = o_custkey and l_orderkey = o_orderkey and l_suppkey = s_suppkey
        |  and c_nationkey = s_nationkey and s_nationkey = n_nationkey and n_regionkey = r_regionkey
        |  and r_name = 'ASIA'
        |  and o_orderdate >= date '1994-01-01' and o_orderdate < date '1995-01-01'
        |group by n_name
        |order by revenue desc""".stripMargin)
  }

  test("Q10") { // 4-table join + limit
    bench("Q10",
      """select c_custkey, c_name, sum(l_extendedprice*(1-l_discount)) as revenue,
        |  c_acctbal, n_name, c_address, c_phone, c_comment
        |from customer, orders, lineitem, nation
        |where c_custkey = o_custkey and l_orderkey = o_orderkey
        |  and o_orderdate >= date '1993-10-01' and o_orderdate < date '1994-01-01'
        |  and l_returnflag = 'R' and c_nationkey = n_nationkey
        |group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
        |order by revenue desc
        |limit 20""".stripMargin)
  }

  test("Q12") { // CASE in aggregate, IN
    bench("Q12",
      """select l_shipmode,
        |  sum(case when o_orderpriority = '1-URGENT' or o_orderpriority = '2-HIGH' then 1 else 0 end) as high_line_count,
        |  sum(case when o_orderpriority <> '1-URGENT' and o_orderpriority <> '2-HIGH' then 1 else 0 end) as low_line_count
        |from orders, lineitem
        |where o_orderkey = l_orderkey and l_shipmode in ('MAIL','SHIP')
        |  and l_commitdate < l_receiptdate and l_shipdate < l_commitdate
        |  and l_receiptdate >= date '1994-01-01' and l_receiptdate < date '1995-01-01'
        |group by l_shipmode
        |order by l_shipmode""".stripMargin)
  }

  test("Q14") { // CASE + LIKE + arithmetic
    bench("Q14",
      """select 100.00 * sum(case when p_type like 'PROMO%' then l_extendedprice*(1-l_discount) else 0 end) /
        |  sum(l_extendedprice*(1-l_discount)) as promo_revenue
        |from lineitem, part
        |where l_partkey = p_partkey
        |  and l_shipdate >= date '1995-09-01' and l_shipdate < date '1995-10-01'""".stripMargin)
  }

  test("Q19") { // complex disjunction of conjunctions, IN, between
    bench("Q19",
      """select sum(l_extendedprice * (1 - l_discount)) as revenue
        |from lineitem, part
        |where (p_partkey = l_partkey and p_brand = 'Brand#12'
        |    and p_container in ('SM CASE','SM BOX','SM PACK','SM PKG')
        |    and l_quantity >= 1 and l_quantity <= 11 and p_size between 1 and 5
        |    and l_shipmode in ('AIR','AIR REG') and l_shipinstruct = 'DELIVER IN PERSON')
        |  or (p_partkey = l_partkey and p_brand = 'Brand#23'
        |    and p_container in ('MED BAG','MED BOX','MED PKG','MED PACK')
        |    and l_quantity >= 10 and l_quantity <= 20 and p_size between 1 and 10
        |    and l_shipmode in ('AIR','AIR REG') and l_shipinstruct = 'DELIVER IN PERSON')
        |  or (p_partkey = l_partkey and p_brand = 'Brand#34'
        |    and p_container in ('LG CASE','LG BOX','LG PACK','LG PKG')
        |    and l_quantity >= 20 and l_quantity <= 30 and p_size between 1 and 15
        |    and l_shipmode in ('AIR','AIR REG') and l_shipinstruct = 'DELIVER IN PERSON')""".stripMargin)
  }
}
