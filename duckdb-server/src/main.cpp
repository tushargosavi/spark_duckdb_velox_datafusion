#include <arrow/flight/server.h>
#include <duckdb.h>

#include <iostream>
#include <memory>
#include <string>

#include "plan_service.hpp"

static bool RunSql(duckdb_connection con, const std::string& sql) {
  duckdb_result r;
  bool ok = duckdb_query(con, sql.c_str(), &r) == DuckDBSuccess;
  if (!ok) std::cerr << "SQL failed (" << sql << "): " << duckdb_result_error(&r) << std::endl;
  duckdb_destroy_result(&r);
  return ok;
}

int main() {
  duckdb_database db;
  duckdb_connection con;
  if (duckdb_open(nullptr, &db) != DuckDBSuccess) { std::cerr << "open failed\n"; return 1; }
  if (duckdb_connect(db, &con) != DuckDBSuccess) { std::cerr << "connect failed\n"; return 1; }
  if (!RunSql(con, "INSTALL substrait FROM community;")) return 1;
  if (!RunSql(con, "LOAD substrait;")) return 1;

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
