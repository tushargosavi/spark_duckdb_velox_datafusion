#pragma once
#include <arrow/api.h>
#include <arrow/result.h>

#include <string_view>

namespace offload {
// Decode Substrait Plan bytes, translate, execute serially with Velox, return
// results. Any translation/execution failure -> arrow::Status::Invalid with
// the engine message.
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes);
}  // namespace offload
