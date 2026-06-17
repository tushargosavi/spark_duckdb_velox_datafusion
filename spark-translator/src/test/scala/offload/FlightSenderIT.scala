package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Paths

class FlightSenderIT extends AnyFunSuite {

  /** Boots the C++ skeleton server, waits until the port answers, returns the Process. */
  private def startServer(): Process = {
    val exe = Paths.get("..", "duckdb-server", "build", "flight_server").toAbsolutePath.toString
    val p = new ProcessBuilder(exe).inheritIO().start()
    Thread.sleep(1500) // give it time to bind; replace with a real port poll if flaky
    p
  }

  test("round-trips the fixed 3-row batch from the skeleton server") {
    val server = startServer()
    try {
      val rows = FlightSender.sendAndCountRows("127.0.0.1", 33333, Array[Byte](1, 2, 3))
      assert(rows == 3L)
    } finally {
      server.destroy()
    }
  }
}
