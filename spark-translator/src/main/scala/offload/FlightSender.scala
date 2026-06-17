package offload

import org.apache.arrow.flight.{FlightClient, Location, Ticket}
import org.apache.arrow.memory.RootAllocator

/** Sends plan bytes to the DuckDB Flight server and counts the rows returned. */
object FlightSender {

  /** Returns the total number of rows across all returned record batches. */
  def sendAndCountRows(host: String, port: Int, planBytes: Array[Byte]): Long = {
    val allocator = new RootAllocator()
    val client = FlightClient.builder(allocator, Location.forGrpcInsecure(host, port)).build()
    try {
      val stream = client.getStream(new Ticket(planBytes))
      var rows = 0L
      val root = stream.getRoot
      while (stream.next()) {
        rows += root.getRowCount.toLong
      }
      stream.close()
      rows
    } finally {
      client.close()
      allocator.close()
    }
  }

  /**
   * Sends plan bytes and returns every result row as a list of stringified cells
   * (column order matches the plan's output schema).
   */
  def sendAndCollectRows(host: String, port: Int, planBytes: Array[Byte]): List[List[String]] = {
    import scala.collection.JavaConverters._
    val allocator = new RootAllocator()
    val client = FlightClient.builder(allocator, Location.forGrpcInsecure(host, port)).build()
    try {
      val stream = client.getStream(new Ticket(planBytes))
      val root = stream.getRoot
      val out = scala.collection.mutable.ListBuffer.empty[List[String]]
      while (stream.next()) {
        val vectors = root.getFieldVectors.asScala.toList
        val n = root.getRowCount
        var r = 0
        while (r < n) {
          out += vectors.map { v =>
            val o = v.getObject(r)
            if (o == null) "∅" else o.toString
          }
          r += 1
        }
      }
      stream.close()
      out.toList
    } finally {
      client.close()
      allocator.close()
    }
  }
}
