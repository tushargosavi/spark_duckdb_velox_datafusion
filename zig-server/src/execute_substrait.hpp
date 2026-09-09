#pragma once
#include <arrow/api.h>

#include <string>

#include "sqlengine.h"

namespace offload {

// Owns the engine handle for the process. The engine holds a worker pool
// reused across queries, so there is one of these, not one per request.
class ZigEngine {
 public:
  // `threads` is the degree of parallelism; 0 means one per core.
  explicit ZigEngine(uint32_t threads = 0);
  ~ZigEngine();

  ZigEngine(const ZigEngine&) = delete;
  ZigEngine& operator=(const ZigEngine&) = delete;

  bool ok() const { return engine_ != nullptr; }

  // Rewrite a leading path prefix on every file a plan reads. Substrait plans
  // embed absolute paths from the machine that produced them, which need not be
  // where this server sees the same data. Both empty clears the rewrite.
  void SetPathPrefix(const std::string& from, const std::string& to);

  sqlz_engine* handle() const { return engine_; }

 private:
  sqlz_engine* engine_ = nullptr;
};

// Executes a serialized Substrait plan (raw protobuf bytes, as carried in a
// Flight ticket) and returns the result as an Arrow Table.
//
// The plan is re-rendered as protobuf JSON before crossing into the engine,
// which has no protobuf decoder of its own; see the backend design spec. The
// engine's answer arrives over the Arrow C Data Interface and is imported here.
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    const ZigEngine& engine, const std::string& plan_bytes);

}  // namespace offload
