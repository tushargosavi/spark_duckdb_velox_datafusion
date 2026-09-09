#include "execute_substrait.hpp"

#include <arrow/c/abi.h>     // ArrowSchema / ArrowArray (C Data Interface)
#include <arrow/c/bridge.h>  // arrow::ImportSchema / ImportRecordBatch

#include <google/protobuf/util/json_util.h>

#include <memory>
#include <vector>

#include "substrait/plan.pb.h"

namespace offload {

ZigEngine::ZigEngine(uint32_t threads) : engine_(sqlz_engine_open(threads)) {}

ZigEngine::~ZigEngine() {
  if (engine_ != nullptr) sqlz_engine_close(engine_);
}

void ZigEngine::SetPathPrefix(const std::string& from, const std::string& to) {
  if (engine_ == nullptr) return;
  if (from.empty() && to.empty()) {
    sqlz_engine_set_path_prefix(engine_, nullptr, nullptr);
  } else {
    sqlz_engine_set_path_prefix(engine_, from.c_str(), to.c_str());
  }
}

namespace {

// Releases an Arrow C structure exactly once, so an early return cannot leak it
// or double-release it.
template <typename T>
struct Released {
  T value{};
  ~Released() {
    if (value.release != nullptr) value.release(&value);
  }
};

}  // namespace

arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    const ZigEngine& engine, const std::string& plan_bytes) {
  if (!engine.ok()) return arrow::Status::Invalid("zig engine not initialized");

  // The ticket carries the binary protobuf; the engine reads protobuf JSON.
  substrait::Plan plan;
  if (!plan.ParseFromArray(plan_bytes.data(), static_cast<int>(plan_bytes.size()))) {
    return arrow::Status::Invalid("could not parse the Substrait plan protobuf");
  }
  std::string plan_json;
  if (auto st = google::protobuf::util::MessageToJsonString(plan, &plan_json); !st.ok()) {
    return arrow::Status::Invalid("rendering the Substrait plan as JSON: ", st.ToString());
  }

  sqlz_result* result = nullptr;
  char* err = nullptr;
  if (sqlz_execute_substrait_json(engine.handle(), plan_json.data(), plan_json.size(),
                                  &result, &err) != 0) {
    std::string message = err != nullptr ? err : "unknown error";
    sqlz_free(err);
    return arrow::Status::Invalid("sql_engine_zig: ", message);
  }

  // The engine's schema and batches cross as Arrow C structures. Batches hold
  // copies, so the result can be released before they are used; freeing it here
  // returns the query's whole arena while the stream is still being built.
  Released<ArrowSchema> c_schema;
  if (sqlz_result_schema(result, &c_schema.value) != 0) {
    sqlz_result_free(result);
    return arrow::Status::Invalid("sql_engine_zig: could not export the result schema");
  }
  auto schema_res = arrow::ImportSchema(&c_schema.value);
  if (!schema_res.ok()) {
    sqlz_result_free(result);
    return schema_res.status();
  }
  auto schema = schema_res.ValueOrDie();

  std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
  for (;;) {
    Released<ArrowArray> c_array;
    const int rc = sqlz_result_next(result, &c_array.value);
    if (rc == 0) break;
    if (rc < 0) {
      sqlz_result_free(result);
      return arrow::Status::Invalid("sql_engine_zig: could not export a result batch");
    }
    auto batch_res = arrow::ImportRecordBatch(&c_array.value, schema);
    if (!batch_res.ok()) {
      sqlz_result_free(result);
      return batch_res.status();
    }
    // ImportRecordBatch has moved the array; leave nothing for Released to do.
    c_array.value.release = nullptr;
    batches.push_back(batch_res.ValueOrDie());
  }
  sqlz_result_free(result);

  return arrow::Table::FromRecordBatches(schema, batches);
}

}  // namespace offload
