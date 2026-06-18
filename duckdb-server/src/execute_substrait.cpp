#include "execute_substrait.hpp"

#include <arrow/c/abi.h>     // ArrowSchema / ArrowArray (C Data Interface)
#include <arrow/c/bridge.h>  // arrow::ImportSchema / ImportRecordBatch

#include <cstdlib>
#include <vector>

namespace offload {

bool OpenDuckDBWithSubstrait(duckdb_database* db, duckdb_connection* con, std::string* err) {
  duckdb_config cfg;
  duckdb_create_config(&cfg);
  duckdb_set_config(cfg, "allow_unsigned_extensions", "true");
  char* open_err = nullptr;
  if (duckdb_open_ext(nullptr, db, cfg, &open_err) != DuckDBSuccess) {
    if (err) *err = std::string("open_ext: ") + (open_err ? open_err : "?");
    duckdb_free(open_err);
    duckdb_destroy_config(&cfg);
    return false;
  }
  duckdb_destroy_config(&cfg);
  if (duckdb_connect(*db, con) != DuckDBSuccess) {
    if (err) *err = "duckdb_connect failed";
    return false;
  }
  const char* env = std::getenv("SUBSTRAIT_EXTENSION_PATH");
  std::string ext_path = env ? env : SUBSTRAIT_EXT_PATH;
  duckdb_result r;
  std::string load = "LOAD '" + ext_path + "';";
  if (duckdb_query(*con, load.c_str(), &r) != DuckDBSuccess) {
    if (err) *err = std::string("LOAD substrait: ") + duckdb_result_error(&r);
    duckdb_destroy_result(&r);
    return false;
  }
  duckdb_destroy_result(&r);
  return true;
}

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

  duckdb_result result;
  if (duckdb_execute_prepared(stmt, &result) != DuckDBSuccess) {
    const char* e = duckdb_result_error(&result);
    std::string err = e ? e : "execute failed";
    duckdb_destroy_result(&result);
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb from_substrait: ", err);
  }

  // Arrow conversion options + column metadata from the materialized result.
  duckdb_arrow_options arrow_options = duckdb_result_get_arrow_options(&result);
  idx_t ncols = duckdb_column_count(&result);
  std::vector<duckdb_logical_type> types(ncols);
  std::vector<const char*> names(ncols);
  for (idx_t i = 0; i < ncols; i++) {
    types[i] = duckdb_column_logical_type(&result, i);
    names[i] = duckdb_column_name(&result, i);
  }
  auto cleanup = [&]() {
    for (idx_t i = 0; i < ncols; i++) duckdb_destroy_logical_type(&types[i]);
    duckdb_destroy_arrow_options(&arrow_options);
    duckdb_destroy_result(&result);
    duckdb_destroy_prepare(&stmt);
  };

  // DuckDB schema -> Arrow C Data Interface schema -> arrow::Schema.
  ArrowSchema c_schema;
  {
    duckdb_error_data e =
        duckdb_to_arrow_schema(arrow_options, types.data(), names.data(), ncols, &c_schema);
    if (duckdb_error_data_has_error(e)) {
      std::string msg = duckdb_error_data_message(e);
      duckdb_destroy_error_data(&e);
      cleanup();
      return arrow::Status::Invalid("duckdb_to_arrow_schema: ", msg);
    }
    duckdb_destroy_error_data(&e);
  }
  auto schema_res = arrow::ImportSchema(&c_schema);
  if (!schema_res.ok()) { cleanup(); return schema_res.status(); }
  auto schema = schema_res.ValueOrDie();

  // Fetch chunks until exhausted, converting each to an Arrow record batch.
  std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
  while (true) {
    duckdb_data_chunk chunk = duckdb_fetch_chunk(result);
    if (chunk == nullptr) break;  // no more data
    ArrowArray c_array;
    duckdb_error_data e = duckdb_data_chunk_to_arrow(arrow_options, chunk, &c_array);
    if (duckdb_error_data_has_error(e)) {
      std::string msg = duckdb_error_data_message(e);
      duckdb_destroy_error_data(&e);
      duckdb_destroy_data_chunk(&chunk);
      cleanup();
      return arrow::Status::Invalid("duckdb_data_chunk_to_arrow: ", msg);
    }
    duckdb_destroy_error_data(&e);
    auto batch_res = arrow::ImportRecordBatch(&c_array, schema);
    duckdb_destroy_data_chunk(&chunk);
    if (!batch_res.ok()) { cleanup(); return batch_res.status(); }
    batches.push_back(batch_res.ValueOrDie());
  }

  cleanup();
  return arrow::Table::FromRecordBatches(schema, batches);
}

}  // namespace offload
