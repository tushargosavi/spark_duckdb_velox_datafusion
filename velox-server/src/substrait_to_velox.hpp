#pragma once
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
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
  // Shared-scan detection metadata.
  std::string filesetKey;              // sorted resolved paths, '\n'-joined
  std::vector<std::string> paths;
  facebook::velox::RowTypePtr schema;  // full base schema
  uint64_t bytes = 0;                  // total file bytes
};

// Materialized data substituted for repeated reads of one file set.
struct SharedScanData {
  facebook::velox::RowTypePtr rowType;  // live-column subset of the schema
  std::vector<facebook::velox::RowVectorPtr> vectors;
};

struct TranslateResult {
  facebook::velox::core::PlanNodePtr root;
  std::vector<ScanSplits> scans;
};

// Plan-replay behaviour, all off by default: the Flight server keeps its own
// choices. `velox_plan_tool` turns both on to run another optimizer's plan.
struct TranslateOptions {
  // Build every hash join on its right input, as the plan says, instead of
  // choosing a side from file sizes.
  bool keepJoinSides = false;
  // Use the operators Velox has for a shape: filters evaluated inside the scan,
  // TopN for sort + limit, merge of per-driver sorts, IN over a constant list.
  bool nativeOperators = false;
  // Velox query settings that differ from its defaults.
  std::unordered_map<std::string, std::string> queryConfig;
};

// Scoped Substrait->Velox translator for the plans the io.substrait spark35
// producer emits (spec 0.87, URN extensions). Unsupported constructs throw
// std::runtime_error naming the construct.
class SubstraitToVelox {
 public:
  // `parallel` emits exchange-aware shapes (partial/final aggregation, gathers
  // before sort/limit/distinct-agg) so plans run correctly with multiple
  // drivers. `false` reproduces the serial single-driver shapes.
  explicit SubstraitToVelox(bool parallel = true, TranslateOptions options = {})
      : parallel_(parallel), options_(options) {}

  TranslateResult Translate(const substrait::Plan& plan);

  // Shared-scan support: reads whose file set appears in `shared` translate to
  // an in-memory parallel feed instead of a table scan. `drivers` sizes the
  // chunked feed. Set before Translate().
  void SetSharedScans(
      std::unordered_map<std::string, SharedScanData> shared, uint32_t drivers);
  // Raw parallel scan of `paths` producing `rowType` — used by the executor to
  // materialize a shared scan once.
  std::pair<facebook::velox::core::PlanNodePtr, ScanSplits> BuildRawScan(
      const std::vector<std::string>& paths,
      const facebook::velox::RowTypePtr& rowType);
  // Backward live-column analysis: for every table scan under `node`, the set
  // of its output columns that can affect the plan result (identity
  // passthrough projections do not keep a column alive). Returns false if the
  // tree contains a node kind the analysis doesn't cover (caller must not
  // share on an under-approximation).
  static bool ScanLiveColumns(
      const facebook::velox::core::PlanNodePtr& node,
      const std::unordered_set<std::string>& liveOut,
      std::unordered_map<std::string, std::unordered_set<std::string>>& scanLive);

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
  // `condition`, if set, is a predicate over the read's output to evaluate
  // inside the scan.
  facebook::velox::core::PlanNodePtr TranslateRead(
      const substrait::ReadRel& r,
      const substrait::Expression* condition = nullptr);
  // Sort, or sort + limit when `limit` is set.
  facebook::velox::core::PlanNodePtr TranslateSort(
      const substrait::SortRel& s, std::optional<int64_t> limit);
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

  // Ranged parquet splits for `paths` appended to `ss` (fills bytes too).
  void AppendRangedSplits(const std::vector<std::string>& paths, ScanSplits& ss);
  // The in-memory substitute subgraph for a shared read (chunked values ->
  // repartition -> full-schema padding project).
  facebook::velox::core::PlanNodePtr BuildSharedSubstitute(
      const SharedScanData& data, const facebook::velox::RowTypePtr& baseSchema);

  std::unordered_map<uint32_t, std::string> fnByAnchor_;
  std::vector<ScanSplits> scans_;
  std::unordered_map<std::string, SharedScanData> sharedScans_;
  uint32_t sharedScanDrivers_ = 1;
  std::unordered_map<std::string, uint64_t> scanBytes_;  // scan node id -> bytes
  int nameCounter_ = 0;
  int planNodeCounter_ = 0;
  bool parallel_ = true;
  TranslateOptions options_;
};

}  // namespace offload
