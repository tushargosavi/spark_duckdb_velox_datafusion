#include "execute_substrait.hpp"

#include <arrow/c/bridge.h>
#include <arrow/device.h>

#include <atomic>

#include "substrait_to_velox.hpp"
#include "velox_init.hpp"

#include "velox/core/QueryCtx.h"
#include "velox/exec/Task.h"
#include "velox/vector/arrow/Bridge.h"

namespace offload {

using namespace facebook::velox;

arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes) {
  try {
    substrait::Plan plan;
    if (!plan.ParseFromArray(plan_bytes.data(),
                             static_cast<int>(plan_bytes.size()))) {
      return arrow::Status::Invalid("could not parse Substrait Plan protobuf");
    }

    SubstraitToVelox translator;
    auto translated = translator.Translate(plan);

    static std::atomic<int64_t> taskSeq{0};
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

    auto pool = memory::memoryManager()->addLeafPool();
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    std::shared_ptr<arrow::Schema> schema;
    while (auto rowVector = task->next()) {
      // Recursively load lazy vectors and flatten dictionary wrappings (join
      // probe output wraps columns) before export — loadedVector() alone only
      // unwraps the top-level row.
      VectorPtr flat = std::static_pointer_cast<BaseVector>(rowVector);
      BaseVector::flattenVector(flat);
      ArrowArray arr;
      ArrowSchema sch;
      exportToArrow(flat, arr, pool.get());
      exportToArrow(flat, sch);
      ARROW_ASSIGN_OR_RAISE(auto batch, arrow::ImportRecordBatch(&arr, &sch));
      // The imported batch zero-copy references Velox pool memory; deep-copy
      // into Arrow-owned memory so the batch outlives the task and pool.
      ARROW_ASSIGN_OR_RAISE(
          batch, batch->CopyTo(arrow::default_cpu_memory_manager()));
      if (!schema) {
        schema = batch->schema();
      }
      batches.push_back(std::move(batch));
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
