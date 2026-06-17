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
}
