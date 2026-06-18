#pragma once
#include <arrow/api.h>
#include <duckdb.h>  // DuckDB C API (stable ABI)

#include <string>

namespace offload {

// Opens an in-memory DuckDB (unsigned extensions allowed) and LOADs the substrait
// extension from $SUBSTRAIT_EXTENSION_PATH, falling back to the compiled-in
// SUBSTRAIT_EXT_PATH. Returns true on success; on failure sets *err.
bool OpenDuckDBWithSubstrait(duckdb_database* db, duckdb_connection* con, std::string* err);

// Executes a serialized Substrait plan (raw protobuf bytes) on the given DuckDB
// connection via `from_substrait(?)` and returns the result as an Arrow Table.
// The substrait extension must already be LOADed on `con`.
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    duckdb_connection con, const std::string& plan_bytes);

}  // namespace offload
