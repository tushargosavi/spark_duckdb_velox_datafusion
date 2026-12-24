#include "execute_substrait.hpp"

#include <arrow/c/bridge.h>
#include <arrow/device.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include <atomic>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <thread>
#include <unordered_set>

#include "substrait_to_velox.hpp"
#include "velox_init.hpp"

#include "velox/core/QueryCtx.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/Task.h"
#include "velox/vector/arrow/Bridge.h"

namespace offload {

using namespace facebook::velox;

namespace {

// Driver parallelism: VELOX_MAX_DRIVERS env, default all cores; 1 = the
// original serial Task::next() path.
uint32_t maxDrivers() {
  static uint32_t n = [] {
    if (const char* e = std::getenv("VELOX_MAX_DRIVERS")) {
      int v = std::atoi(e);
      if (v >= 1) return static_cast<uint32_t>(v);
    }
    auto hw = std::thread::hardware_concurrency();
    return hw > 0 ? hw : 1u;
  }();
  return n;
}

folly::CPUThreadPoolExecutor* driverExecutor() {
  static auto* e = new folly::CPUThreadPoolExecutor(
      maxDrivers(),
      std::make_shared<folly::NamedThreadFactory>("velox-driver"));
  return e;
}

// Shared-scan materialization is an OPT-IN experiment (OFFLOAD_SHARED_SCAN=1).
// Measured at SF10 it LOSES: parallel columnar decode of the few live columns
// is cheaper than materialize + deep-copy + re-feed (q21 8.5s -> 21.8s, q17
// 3.7s -> 4.8s). Kept for future scenarios (remote/cold storage, many
// consumers) where decode is genuinely expensive.
bool sharedScanEnabled() {
  const char* e = std::getenv("OFFLOAD_SHARED_SCAN");
  return e && std::string(e) == "1";
}

uint64_t sharedScanBudget() {
  if (const char* e = std::getenv("OFFLOAD_SHARED_SCAN_BUDGET")) {
    long long v = std::atoll(e);
    if (v > 0) return static_cast<uint64_t>(v);
  }
  return 4ull << 30;  // 4 GB
}

// Run a plan fragment in parallel and collect its output as flattened
// RowVectors deep-copied into `pool` (so they outlive the task's own pools).
std::vector<RowVectorPtr> runAndMaterialize(
    const core::PlanNodePtr& root,
    const offload::ScanSplits& splits,
    const std::shared_ptr<memory::MemoryPool>& pool,
    std::vector<std::shared_ptr<exec::Task>>& keepAlive) {
  // Consumer callbacks run on driver threads and can fire after the
  // completion future resolves — state must be shared-owned, never stack
  // references (a by-reference capture here was a use-after-free).
  struct State {
    std::mutex mu;
    std::vector<RowVectorPtr> out;
    std::exception_ptr error;
    std::shared_ptr<memory::MemoryPool> pool;
  };
  auto state = std::make_shared<State>();
  state->pool = pool;
  static std::atomic<int64_t> seq{0};
  exec::Consumer consumer = [state](RowVectorPtr data, bool /*drained*/,
                                    ContinueFuture* /*future*/) {
    if (data) {
      std::lock_guard<std::mutex> g(state->mu);
      try {
        VectorPtr flat = std::static_pointer_cast<BaseVector>(data);
        BaseVector::flattenVector(flat);
        state->out.push_back(std::static_pointer_cast<RowVector>(
            BaseVector::copy(*flat, state->pool.get())));
      } catch (...) {
        if (!state->error) state->error = std::current_exception();
      }
    }
    return exec::BlockingReason::kNotBlocked;
  };
  auto task = exec::Task::create(
      "shared-scan-" + std::to_string(seq++), core::PlanFragment{root}, 0,
      core::QueryCtx::create(driverExecutor()),
      exec::Task::ExecutionMode::kParallel, consumer);
  for (auto split : splits.splits) {
    task->addSplit(splits.scanNodeId, exec::Split(std::move(split)));
  }
  task->noMoreSplits(splits.scanNodeId);
  task->start(maxDrivers());
  task->taskCompletionFuture().wait();
  if (task->error()) std::rethrow_exception(task->error());
  // Driver threads may still be finalizing; dropping the last Task reference
  // here races their close (observed as "pure virtual method called"). The
  // caller holds the task until the whole request completes.
  keepAlive.push_back(task);
  std::lock_guard<std::mutex> g(state->mu);
  if (state->error) std::rethrow_exception(state->error);
  return std::move(state->out);
}

void fillReport(
    const core::PlanNode& root, const exec::TaskStats& stats,
    ExecutionReport& report) {
  report.operators.clear();
  for (const auto& pipeline : stats.pipelineStats) {
    for (const auto& op : pipeline.operatorStats) {
      OperatorReport r;
      r.planNodeId = op.planNodeId;
      r.type = op.operatorType;
      for (const auto* t : {&op.addInputTiming, &op.getOutputTiming,
                            &op.finishTiming, &op.isBlockedTiming}) {
        r.cpuNanos += t->cpuNanos;
        r.wallNanos += t->wallNanos;
      }
      r.cpuNanos += op.backgroundTiming.cpuNanos;
      r.wallNanos += op.backgroundTiming.wallNanos;
      r.inputRows = op.inputPositions;
      r.outputRows = op.outputPositions;
      r.peakMemoryBytes = op.memoryStats.peakTotalMemoryReservation;
      report.operators.push_back(std::move(r));
    }
  }
  report.plan = exec::printPlanWithStats(root, stats, true);
}

}  // namespace

arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes, const TranslateOptions& options,
    ExecutionReport* report) {
  try {
    substrait::Plan plan;
    if (!plan.ParseFromArray(plan_bytes.data(),
                             static_cast<int>(plan_bytes.size()))) {
      return arrow::Status::Invalid("could not parse Substrait Plan protobuf");
    }

    const bool parallel = maxDrivers() > 1;
    // Declared before the translation result: shared-scan vectors are
    // allocated from this pool and must be destroyed (with the plan) first.
    auto pool = memory::memoryManager()->addLeafPool();
    SubstraitToVelox translator(parallel, options);
    auto translated = translator.Translate(plan);

    static std::atomic<int64_t> taskSeq{0};

    // Shared-scan pre-pass: if the plan reads the same file set more than
    // once, materialize the live columns once and re-translate with the reads
    // substituted by in-memory feeds. Structural trigger only; fails open.
    std::vector<std::shared_ptr<exec::Task>> sharedScanTasks;
    if (parallel && sharedScanEnabled()) {
      try {
        std::unordered_map<std::string, std::vector<const ScanSplits*>> groups;
        for (const auto& s : translated.scans) {
          groups[s.filesetKey].push_back(&s);
        }
        std::unordered_set<std::string> rootLive;
        {
          auto rt = translated.root->outputType();
          for (uint32_t i = 0; i < rt->size(); ++i) rootLive.insert(rt->nameOf(i));
        }
        std::unordered_map<std::string, std::unordered_set<std::string>> scanLive;
        bool analyzable = SubstraitToVelox::ScanLiveColumns(
            translated.root, rootLive, scanLive);
        if (std::getenv("OFFLOAD_SHARED_SCAN_DEBUG")) {
          std::cerr << "[shared-scan] analyzable=" << analyzable << " groups:";
          for (auto& [k, v] : groups) {
            std::cerr << " " << v.size() << "x"
                      << (k.empty() ? "<emptykey>" : k.substr(0, k.find('\n')));
          }
          std::cerr << std::endl;
        }
        std::unordered_map<std::string, SharedScanData> shared;
        uint64_t budget = sharedScanBudget();
        if (analyzable) {
          for (auto& [key, scans] : groups) {
            if (scans.size() < 2) continue;
            const auto& schema = scans.front()->schema;
            std::unordered_set<std::string> groupLive;
            for (const auto* s : scans) {
              auto it = scanLive.find(s->scanNodeId);
              if (it != scanLive.end()) {
                groupLive.insert(it->second.begin(), it->second.end());
              }
            }
            std::vector<std::string> liveNames;
            std::vector<TypePtr> liveTypes;
            for (uint32_t i = 0; i < schema->size(); ++i) {
              if (groupLive.count(schema->nameOf(i))) {
                liveNames.push_back(schema->nameOf(i));
                liveTypes.push_back(schema->childAt(i));
              }
            }
            if (liveNames.empty()) {
              liveNames.push_back(schema->nameOf(0));
              liveTypes.push_back(schema->childAt(0));
            }
            uint64_t estimate = scans.front()->bytes * 2ull *
                liveNames.size() / std::max<size_t>(1, schema->size());
            if (std::getenv("OFFLOAD_SHARED_SCAN_DEBUG")) {
              std::cerr << "[shared-scan] group bytes="
                        << scans.front()->bytes << " live=" << liveNames.size()
                        << "/" << schema->size() << " estimate=" << estimate
                        << " budget=" << budget << std::endl;
            }
            if (estimate == 0 || estimate > budget) continue;
            budget -= estimate;

            auto liveType = ROW(
                std::vector<std::string>(liveNames),
                std::vector<TypePtr>(liveTypes));
            SubstraitToVelox scratch(true);
            auto [scanNode, scanSplits] =
                scratch.BuildRawScan(scans.front()->paths, liveType);
            auto vectors = runAndMaterialize(scanNode, scanSplits, pool, sharedScanTasks);
            if (vectors.empty()) continue;  // empty table: nothing to gain
            shared[key] = SharedScanData{liveType, std::move(vectors)};
          }
        }
        if (!shared.empty()) {
          SubstraitToVelox sharedTranslator(true, options);
          sharedTranslator.SetSharedScans(std::move(shared), maxDrivers());
          translated = sharedTranslator.Translate(plan);
        }
      } catch (const std::exception& e) {
        std::cerr << "shared-scan pass failed, falling back: " << e.what()
                  << std::endl;
        SubstraitToVelox fallback(parallel, options);
        translated = fallback.Translate(plan);
      }
    }
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    std::shared_ptr<arrow::Schema> schema;

    // Flatten (join probe output wraps columns in lazy/dictionary vectors),
    // export over the C-ABI bridge, deep-copy into Arrow-owned memory so the
    // batch outlives the task and pool.
    auto collect = [&](const RowVectorPtr& rowVector)
        -> arrow::Status {
      VectorPtr flat = std::static_pointer_cast<BaseVector>(rowVector);
      BaseVector::flattenVector(flat);
      ArrowArray arr;
      ArrowSchema sch;
      exportToArrow(flat, arr, pool.get());
      exportToArrow(flat, sch);
      ARROW_ASSIGN_OR_RAISE(auto batch, arrow::ImportRecordBatch(&arr, &sch));
      ARROW_ASSIGN_OR_RAISE(
          batch, batch->CopyTo(arrow::default_cpu_memory_manager()));
      if (!schema) {
        schema = batch->schema();
      }
      batches.push_back(std::move(batch));
      return arrow::Status::OK();
    };

    if (!parallel) {
      auto task = exec::Task::create(
          "offload-" + std::to_string(taskSeq++),
          core::PlanFragment{translated.root}, 0,
          core::QueryCtx::create(nullptr, core::QueryConfig(options.queryConfig)),
          exec::Task::ExecutionMode::kSerial);
      for (auto& scan : translated.scans) {
        for (auto& split : scan.splits) {
          task->addSplit(scan.scanNodeId, exec::Split(std::move(split)));
        }
        task->noMoreSplits(scan.scanNodeId);
      }
      while (auto rowVector = task->next()) {
        ARROW_RETURN_NOT_OK(collect(rowVector));
      }
      if (report) fillReport(*translated.root, task->taskStats(), *report);
      if (std::getenv("OFFLOAD_STATS")) {
        std::cerr << exec::printPlanWithStats(
                         *translated.root, task->taskStats(), true)
                  << std::endl;
      }
    } else {
      std::mutex mu;
      std::exception_ptr consumerError;
      exec::Consumer consumer = [&](RowVectorPtr data, bool /*drained*/,
                                    ContinueFuture* /*future*/) {
        if (data) {
          std::lock_guard<std::mutex> g(mu);
          try {
            auto st = collect(data);
            if (!st.ok()) {
              throw std::runtime_error(st.ToString());
            }
          } catch (...) {
            if (!consumerError) consumerError = std::current_exception();
          }
        }
        return exec::BlockingReason::kNotBlocked;
      };

      auto task = exec::Task::create(
          "offload-" + std::to_string(taskSeq++),
          core::PlanFragment{translated.root}, 0,
          core::QueryCtx::create(
              driverExecutor(), core::QueryConfig(options.queryConfig)),
          exec::Task::ExecutionMode::kParallel, consumer);
      for (auto& scan : translated.scans) {
        for (auto& split : scan.splits) {
          task->addSplit(scan.scanNodeId, exec::Split(std::move(split)));
        }
        task->noMoreSplits(scan.scanNodeId);
      }
      task->start(maxDrivers());
      task->taskCompletionFuture().wait();
      if (task->error()) {
        std::rethrow_exception(task->error());
      }
      if (consumerError) {
        std::rethrow_exception(consumerError);
      }
      if (report) fillReport(*translated.root, task->taskStats(), *report);
      if (std::getenv("OFFLOAD_STATS")) {
        std::cerr << exec::printPlanWithStats(
                         *translated.root, task->taskStats(), true)
                  << std::endl;
      }
    }

    if (!schema) {
      // Zero batches: derive the schema from the plan's output type.
      auto rowType = translated.root->outputType();
      ArrowSchema sch;
      auto empty = BaseVector::create(rowType, 0, pool.get());
      exportToArrow(empty, sch);
      ARROW_ASSIGN_OR_RAISE(auto imported, arrow::ImportSchema(&sch));
      return arrow::Table::MakeEmpty(imported);
    }
    return arrow::Table::FromRecordBatches(schema, batches);
  } catch (const std::exception& e) {
    return arrow::Status::Invalid("velox offload failed: ", e.what());
  }
}

}  // namespace offload
