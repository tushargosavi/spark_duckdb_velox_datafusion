#include "execute_substrait.hpp"

#include <arrow/c/abi.h>     // ArrowSchema / ArrowArray (C Data Interface)
#include <arrow/c/bridge.h>  // arrow::ImportSchema / ImportRecordBatch

#include <vector>

namespace offload {

// DuckDB 1.2.2's C Arrow API uses opaque handles whose underlying value is the
// address of a caller-provided C-Data-Interface struct. Casting our ArrowSchema*
// / ArrowArray* to the handle type lets DuckDB write directly into our struct.
// (Validated against the prebuilt libduckdb.so; the C++ API is not linkable from
// the release bundle.)
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    duckdb_connection con, const std::string& plan_bytes) {
  duckdb_prepared_statement stmt = nullptr;
  if (duckdb_prepare(con, "SELECT * FROM from_substrait(?)", &stmt) != DuckDBSuccess) {
    const char* e = duckdb_prepare_error(stmt);
    std::string err = e ? e : "prepare failed";
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb prepare: ", err);
  }
  if (duckdb_bind_blob(stmt, 1, plan_bytes.data(), plan_bytes.size()) != DuckDBSuccess) {
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb bind_blob failed");
  }

  duckdb_arrow ares = nullptr;
  if (duckdb_execute_prepared_arrow(stmt, &ares) != DuckDBSuccess) {
    const char* e = duckdb_query_arrow_error(ares);
    std::string err = e ? e : "execute failed";
    duckdb_destroy_arrow(&ares);
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb from_substrait: ", err);
  }

  auto cleanup = [&]() {
    duckdb_destroy_arrow(&ares);
    duckdb_destroy_prepare(&stmt);
  };

  // Schema (DuckDB writes into our ArrowSchema via the opaque handle).
  ArrowSchema c_schema;
  duckdb_arrow_schema sh = reinterpret_cast<duckdb_arrow_schema>(&c_schema);
  if (duckdb_query_arrow_schema(ares, &sh) != DuckDBSuccess) {
    cleanup();
    return arrow::Status::Invalid("duckdb_query_arrow_schema failed");
  }
  auto schema_res = arrow::ImportSchema(&c_schema);
  if (!schema_res.ok()) { cleanup(); return schema_res.status(); }
  auto schema = schema_res.ValueOrDie();

  // Fetch chunks until an empty/released array signals end-of-stream.
  std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
  while (true) {
    ArrowArray c_array;
    c_array.release = nullptr;
    c_array.length = 0;
    duckdb_arrow_array ah = reinterpret_cast<duckdb_arrow_array>(&c_array);
    if (duckdb_query_arrow_array(ares, &ah) != DuckDBSuccess) {
      cleanup();
      return arrow::Status::Invalid("duckdb_query_arrow_array failed");
    }
    if (c_array.release == nullptr || c_array.length == 0) {
      if (c_array.release) c_array.release(&c_array);
      break;
    }
    auto batch_res = arrow::ImportRecordBatch(&c_array, schema);
    if (!batch_res.ok()) { cleanup(); return batch_res.status(); }
    batches.push_back(batch_res.ValueOrDie());
  }

  cleanup();
  return arrow::Table::FromRecordBatches(schema, batches);
}

}  // namespace offload
