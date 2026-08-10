#include <google/protobuf/util/json_util.h>
#include <arrow/api.h>
#include <cassert>
#include <cmath>
#include <fstream>
#include <iostream>
#include <sstream>

#include "execute_substrait.hpp"
#include "substrait/plan.pb.h"
#include "velox_init.hpp"

static std::string slurpWithRepoRoot(const std::string& path) {
  std::ifstream in(path);
  assert(in.good());
  std::stringstream ss;
  ss << in.rdbuf();
  std::string s = ss.str();
  const std::string ph = "@REPO@";
  for (size_t p; (p = s.find(ph)) != std::string::npos;) {
    s.replace(p, ph.size(), REPO_ROOT);
  }
  return s;
}

static std::shared_ptr<arrow::Table> run(const std::string& jsonPath) {
  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(
      slurpWithRepoRoot(jsonPath), &plan);
  assert(st.ok());
  std::string bytes;
  bool serOk = plan.SerializeToString(&bytes);
  assert(serOk);
  auto result = offload::ExecuteSubstrait(bytes);
  if (!result.ok()) {
    std::cerr << result.status().ToString() << std::endl;
    std::abort();
  }
  return *result;
}

int main() {
  offload::InitVelox();

  // Join: 25 nations, each matches exactly one region -> 25 rows, 2 cols.
  auto joined =
      run(std::string(FIXTURE_DIR) + "/nation_region_join.substrait.json");
  assert(joined->num_columns() == 2);
  assert(joined->schema()->field(0)->name() == "nation_name");
  assert(joined->num_rows() == 25);

  // Real TPC-H q06 (agg over filtered lineitem, decimal arithmetic, dates).
  // SF1 reference answer: revenue = 123141078.2283.
  auto q06 = run(std::string(REPO_ROOT) + "/bench/tpch/plans/q06.substrait.json");
  assert(q06->num_columns() == 1);
  assert(q06->num_rows() == 1);
  auto scalar = *q06->column(0)->chunk(0)->GetScalar(0);
  double revenue = 0;
  if (scalar->type->id() == arrow::Type::DECIMAL128) {
    auto dec = std::static_pointer_cast<arrow::Decimal128Scalar>(scalar);
    revenue = dec->value.ToDouble(
        std::static_pointer_cast<arrow::Decimal128Type>(dec->type)->scale());
  } else {
    revenue = std::static_pointer_cast<arrow::DoubleScalar>(scalar)->value;
  }
  if (std::fabs(revenue - 123141078.2283) >= 1.0) {
    std::cerr << "q06 revenue mismatch: " << revenue << std::endl;
    return 1;
  }

  // TPC-H construct regressions (semi join; IN-list) — stable SF1 row counts.
  auto q04 = run(std::string(REPO_ROOT) + "/bench/tpch/plans/q04.substrait.json");
  assert(q04->num_rows() == 5);
  auto q12 = run(std::string(REPO_ROOT) + "/bench/tpch/plans/q12.substrait.json");
  assert(q12->num_rows() == 2);

  std::cout << "agg_join OK" << std::endl;
  return 0;
}
