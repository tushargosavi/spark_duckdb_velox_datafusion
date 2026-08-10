#include "execute_substrait.hpp"

#include <arrow/c/bridge.h>
#include <arrow/device.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include <atomic>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <thread>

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

}  // namespace

arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes) {
  try {
    substrait::Plan plan;
    if (!plan.ParseFromArray(plan_bytes.data(),
                             static_cast<int>(plan_bytes.size()))) {
      return arrow::Status::Invalid("could not parse Substrait Plan protobuf");
    }

    const bool parallel = maxDrivers() > 1;
    SubstraitToVelox translator(parallel);
    auto translated = translator.Translate(plan);

    static std::atomic<int64_t> taskSeq{0};
    auto pool = memory::memoryManager()->addLeafPool();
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
          core::PlanFragment{translated.root}, 0, core::QueryCtx::create(),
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
          core::QueryCtx::create(driverExecutor()),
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
