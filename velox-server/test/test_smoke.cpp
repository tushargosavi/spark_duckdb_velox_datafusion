// Proves: Velox init + serial Task execution + Arrow/Flight linkage coexist.
#include <arrow/api.h>
#include <arrow/flight/server.h>
#include <cassert>
#include <iostream>

#include "velox_init.hpp"
#include "velox/core/PlanNode.h"
#include "velox/exec/Task.h"
#include "velox/vector/FlatVector.h"

using namespace facebook::velox;

int main() {
  offload::InitVelox();
  auto pool = memory::memoryManager()->addLeafPool("smoke");

  // values([1,2,3]) -> Task serial -> expect 3 rows back.
  auto flat = BaseVector::create<FlatVector<int64_t>>(BIGINT(), 3, pool.get());
  for (int i = 0; i < 3; ++i) flat->set(i, i + 1);
  auto row = std::make_shared<RowVector>(
      pool.get(), ROW({"v"}, {BIGINT()}), nullptr, 3,
      std::vector<VectorPtr>{flat});
  auto values = std::make_shared<core::ValuesNode>(
      "0", std::vector<RowVectorPtr>{row});

  auto task = exec::Task::create(
      "smoke-task", core::PlanFragment{values}, 0,
      core::QueryCtx::create(), exec::Task::ExecutionMode::kSerial);
  int64_t rows = 0;
  while (auto batch = task->next()) rows += batch->size();
  assert(rows == 3);

  // Arrow + Flight symbols usable in the same binary.
  auto schema = arrow::schema({arrow::field("x", arrow::int64())});
  assert(schema->num_fields() == 1);
  auto loc = arrow::flight::Location::ForGrpcTcp("127.0.0.1", 0);
  assert(loc.ok());

  std::cout << "smoke OK" << std::endl;
  return 0;
}
