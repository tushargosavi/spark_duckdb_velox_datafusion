// Self-contained: builds a Parquet file and a Substrait plan entirely within
// DuckDB (COPY ... TO, then get_substrait), then runs that plan back through
// ExecuteSubstrait and checks the row count. No JVM dependency.
#include <duckdb.h>

#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>

#include "execute_substrait.hpp"

static bool RunSql(duckdb_connection con, const std::string& sql) {
  duckdb_result r;
  bool ok = duckdb_query(con, sql.c_str(), &r) == DuckDBSuccess;
  if (!ok) std::cerr << "SQL failed: " << sql << "\n  -> " << duckdb_result_error(&r) << std::endl;
  duckdb_destroy_result(&r);
  return ok;
}

int main() {
  duckdb_database db;
  duckdb_connection con;
  if (duckdb_open(nullptr, &db) != DuckDBSuccess || duckdb_connect(db, &con) != DuckDBSuccess) {
    std::cerr << "open/connect failed\n";
    return 2;
  }

  // Load substrait (community install needs network on first run).
  if (!RunSql(con, "INSTALL substrait FROM community;")) return 2;
  if (!RunSql(con, "LOAD substrait;")) return 2;

  // Write a 5-row Parquet file.
  const std::string path = "test_scan.parquet";
  if (!RunSql(con, "COPY (SELECT i AS id FROM range(5) t(i)) TO '" + path + "' (FORMAT PARQUET);"))
    return 2;

  // Plan: scan the Parquet file by path (-> Substrait ReadRel.local_files).
  // Doubled single quotes embed the inner SQL as a SQL literal.
  duckdb_result pr;
  std::string q = "SELECT * FROM get_substrait('SELECT id FROM read_parquet(''" + path + "'')')";
  if (duckdb_query(con, q.c_str(), &pr) != DuckDBSuccess) {
    std::cerr << "get_substrait failed: " << duckdb_result_error(&pr) << std::endl;
    return 2;
  }
  duckdb_blob blob = duckdb_value_blob(&pr, 0, 0);
  std::string plan(static_cast<const char*>(blob.data), blob.size);
  duckdb_free(blob.data);
  duckdb_destroy_result(&pr);

  auto table_res = offload::ExecuteSubstrait(con, plan);
  std::remove(path.c_str());

  duckdb_disconnect(&con);
  duckdb_close(&db);

  if (!table_res.ok()) {
    std::cerr << "ExecuteSubstrait failed: " << table_res.status().ToString() << std::endl;
    return 1;
  }
  auto table = table_res.ValueOrDie();
  std::cerr << "rows=" << table->num_rows() << std::endl;
  if (table->num_rows() != 5) {
    std::cerr << "FAIL: expected 5 rows, got " << table->num_rows() << std::endl;
    return 1;
  }
  std::cerr << "PASS" << std::endl;
  return 0;
}
