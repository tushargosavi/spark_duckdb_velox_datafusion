#include <arrow/flight/server.h>
#include <duckdb.h>

#include <iostream>
#include <memory>
#include <string>

#include "execute_substrait.hpp"
#include "plan_service.hpp"

int main() {
  duckdb_database db;
  duckdb_connection con;
  std::string err;
  if (!offload::OpenDuckDBWithSubstrait(&db, &con, &err)) {
    std::cerr << "DuckDB init failed: " << err << std::endl;
    return 1;
  }

  auto loc = arrow::flight::Location::ForGrpcTcp("0.0.0.0", 33333);
  if (!loc.ok()) {
    std::cerr << loc.status().ToString() << std::endl;
    return 1;
  }
  arrow::flight::FlightServerOptions options(loc.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>(con);
  if (auto st = server->Init(options); !st.ok()) {
    std::cerr << "Init failed: " << st.ToString() << std::endl;
    return 1;
  }
  std::cout << "flight_server listening on grpc://0.0.0.0:33333" << std::endl;
  if (auto st = server->Serve(); !st.ok()) {
    std::cerr << "Serve failed: " << st.ToString() << std::endl;
    return 1;
  }

  duckdb_disconnect(&con);
  duckdb_close(&db);
  return 0;
}
