#pragma once
#include <arrow/api.h>
#include <duckdb.h>  // DuckDB C API (stable ABI; the prebuilt .so exports only this)
#include <string>

namespace offload {

// Executes a serialized Substrait plan (raw protobuf bytes) on the given DuckDB
// connection via `from_substrait(?)` and returns the full result as an Arrow
// Table. The substrait extension must already be LOADed on `con`.
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    duckdb_connection con, const std::string& plan_bytes);

}  // namespace offload
