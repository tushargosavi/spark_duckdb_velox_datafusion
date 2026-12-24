#pragma once
#include <arrow/api.h>
#include <arrow/result.h>

#include <string>
#include <string_view>
#include <vector>

#include "substrait_to_velox.hpp"

namespace offload {
// Decode Substrait Plan bytes, translate, execute serially with Velox, return
// results. Any translation/execution failure -> arrow::Status::Invalid with
// the engine message.
//
// `report`, if set, receives the executed plan and its operator statistics.
struct OperatorReport {
  std::string planNodeId;
  std::string type;  // Velox operator, e.g. "HashBuild"
  uint64_t cpuNanos = 0;
  uint64_t wallNanos = 0;
  uint64_t inputRows = 0;
  uint64_t outputRows = 0;
  uint64_t peakMemoryBytes = 0;
};
struct ExecutionReport {
  std::vector<OperatorReport> operators;
  std::string plan;  // Velox's annotated plan
};
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes, const TranslateOptions& options = {},
    ExecutionReport* report = nullptr);
}  // namespace offload
