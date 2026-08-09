#pragma once

namespace offload {
inline constexpr const char* kHiveConnectorId = "offload-hive";
// One-time process init: memory manager, local filesystem, parquet reader,
// Presto scalar + aggregate functions, Hive connector. Safe to call twice.
void InitVelox();
}  // namespace offload
