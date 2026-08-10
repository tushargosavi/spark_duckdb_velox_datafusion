#pragma once
#include <string>
#include <unordered_map>
#include <vector>

#include "substrait/plan.pb.h"
#include "velox/connectors/Connector.h"
#include "velox/core/Expressions.h"
#include "velox/core/PlanNode.h"
#include "velox/type/Type.h"

namespace offload {

struct ScanSplits {
  facebook::velox::core::PlanNodeId scanNodeId;
  std::vector<std::shared_ptr<facebook::velox::connector::ConnectorSplit>> splits;
};

struct TranslateResult {
  facebook::velox::core::PlanNodePtr root;
  std::vector<ScanSplits> scans;
};

// Scoped Substrait->Velox translator for the plans the io.substrait spark35
// producer emits (spec 0.87, URN extensions). Unsupported constructs throw
// std::runtime_error naming the construct.
class SubstraitToVelox {
 public:
  // `parallel` emits exchange-aware shapes (partial/final aggregation, gathers
  // before sort/limit/distinct-agg) so plans run correctly with multiple
  // drivers. `false` reproduces the serial single-driver shapes.
  explicit SubstraitToVelox(bool parallel = true) : parallel_(parallel) {}

  TranslateResult Translate(const substrait::Plan& plan);

  // Exposed for tests.
  facebook::velox::TypePtr TranslateType(const substrait::Type& t);
  facebook::velox::core::TypedExprPtr TranslateExpr(
      const substrait::Expression& e,
      const facebook::velox::RowTypePtr& input);
  void LoadFunctions(const substrait::Plan& plan);

 private:
  std::string FreshName();  // "c0", "c1", ... globally unique per plan
  std::string NextPlanNodeId();
  std::string VeloxFunctionName(uint32_t anchor);

  facebook::velox::core::PlanNodePtr TranslateRel(const substrait::Rel& r);
  facebook::velox::core::PlanNodePtr TranslateRead(const substrait::ReadRel& r);
  facebook::velox::core::PlanNodePtr TranslateAggregate(
      const substrait::AggregateRel& agg);
  facebook::velox::core::PlanNodePtr TranslateJoin(const substrait::JoinRel& j);
  facebook::velox::core::PlanNodePtr TranslateCross(const substrait::CrossRel& c);
  // Wrap `side` in a rename project when any of its column names collide with
  // `other` (Velox requires globally unique names across join inputs).
  facebook::velox::core::PlanNodePtr RenameIfColliding(
      const facebook::velox::core::PlanNodePtr& side,
      const facebook::velox::RowTypePtr& other);
  // N-to-1 local exchange; identity when !parallel_.
  facebook::velox::core::PlanNodePtr Gather(
      const facebook::velox::core::PlanNodePtr& input);
  // N-to-N hash exchange on the first `nKeys` output columns; identity when
  // !parallel_.
  facebook::velox::core::PlanNodePtr RepartitionByKeys(
      const facebook::velox::core::PlanNodePtr& input, size_t nKeys);
  facebook::velox::core::PlanNodePtr ApplyEmit(
      const substrait::RelCommon& common,
      const facebook::velox::core::PlanNodePtr& full);

  // Estimated input bytes per subtree (sum of its table scans' file bytes) —
  // drives hash-join build-side selection.
  uint64_t EstimateBytes(const facebook::velox::core::PlanNodePtr& node) const;

  std::unordered_map<uint32_t, std::string> fnByAnchor_;
  std::vector<ScanSplits> scans_;
  std::unordered_map<std::string, uint64_t> scanBytes_;  // scan node id -> bytes
  int nameCounter_ = 0;
  int planNodeCounter_ = 0;
  bool parallel_ = true;
};

}  // namespace offload
