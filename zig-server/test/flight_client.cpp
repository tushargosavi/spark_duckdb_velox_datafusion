// Minimal Flight client: sends each plan to a running zig_server as a ticket
// and checks the result imports cleanly.
//
// This is the wire-path smoke test. The Scala suites in spark-translator are
// the real end-to-end check (they compare against Spark), but they need Spark,
// a JDK and a generated dataset; this needs only a running server, so it can
// gate the C++ side on its own. `zig-server/test/flight_roundtrip.sh` boots a
// server, runs this against every dumped TPC-H plan, and shuts it down.
#include <arrow/api.h>
#include <arrow/flight/client.h>
#include <google/protobuf/util/json_util.h>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include "substrait/plan.pb.h"

int main(int argc, char** argv) {
  if (argc < 3) { std::fprintf(stderr, "usage: %s <port> <plan.json>...\n", argv[0]); return 2; }
  int port = std::atoi(argv[1]);
  auto loc = arrow::flight::Location::ForGrpcTcp("127.0.0.1", port);
  auto client_res = arrow::flight::FlightClient::Connect(*loc);
  if (!client_res.ok()) { std::fprintf(stderr, "connect: %s\n",
      client_res.status().ToString().c_str()); return 1; }
  auto client = std::move(*client_res);

  int failures = 0;
  for (int i = 2; i < argc; i++) {
    std::ifstream f(argv[i]); std::stringstream ss; ss << f.rdbuf();
    substrait::Plan plan;
    auto st = google::protobuf::util::JsonStringToMessage(ss.str(), &plan);
    if (!st.ok()) { std::fprintf(stderr, "%s: json: %s\n", argv[i], st.ToString().c_str());
      failures++; continue; }
    std::string bytes; plan.SerializeToString(&bytes);

    auto stream = client->DoGet(arrow::flight::Ticket{bytes});
    if (!stream.ok()) { std::fprintf(stderr, "%s: DoGet: %s\n", argv[i],
        stream.status().ToString().c_str()); failures++; continue; }
    auto table = (*stream)->ToTable();
    if (!table.ok()) { std::fprintf(stderr, "%s: ToTable: %s\n", argv[i],
        table.status().ToString().c_str()); failures++; continue; }
    auto st2 = (*table)->ValidateFull();
    if (!st2.ok()) { std::fprintf(stderr, "%s: ValidateFull: %s\n", argv[i],
        st2.ToString().c_str()); failures++; continue; }
    std::printf("%-42s rows=%-6lld cols=%d\n", argv[i],
                (long long)(*table)->num_rows(), (*table)->num_columns());
  }
  std::printf(failures ? "FAILURES=%d\n" : "ALL OK\n", failures);
  return failures ? 1 : 0;
}
