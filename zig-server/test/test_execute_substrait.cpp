// Runs a real dumped TPC-H plan through the Zig engine and checks the answer,
// without Spark and without Flight. Mirrors duckdb-server's and velox-server's
// unit tests.
#include <google/protobuf/util/json_util.h>

#include <cassert>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>

#include <arrow/api.h>

#include "execute_substrait.hpp"
#include "substrait/plan.pb.h"

namespace {

// The absolute prefix the plan dumps were generated against.
constexpr const char* kDumpPrefix = "/home/tushar/devel/spark_duckdb/bench/data/sf1";

std::string Slurp(const std::string& path) {
  std::ifstream in(path);
  if (!in.good()) return {};
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

bool Exists(const std::string& path) {
  std::ifstream in(path);
  return in.good();
}

// The plan dumps carry SF1 paths from the machine that produced them. Prefer a
// generated SF1 dataset in this repo; otherwise fall back to the small dataset
// in the engine checkout. Returns the directory and the q06 answer expected of
// it, or an empty directory when neither is present.
struct Dataset {
  std::string dir;
  std::string q06_revenue;  // as Arrow renders decimal128(38,4)
};

Dataset FindDataset() {
  const std::string repo = REPO_ROOT;
  if (Exists(repo + "/bench/data/sf1/lineitem.parquet")) {
    return {repo + "/bench/data/sf1", "123141078.2283"};
  }
  const char* engine_dir = std::getenv("SQL_ENGINE_ZIG_DIR");
  const std::string engine = engine_dir != nullptr ? std::string(engine_dir)
                                                   : repo + "/../sql_engine_zig";
  if (Exists(engine + "/data/tpch/sf0.05/lineitem.parquet")) {
    return {engine + "/data/tpch/sf0.05", "5933507.8335"};
  }
  return {};
}

std::string LoadPlanBytes(const std::string& path) {
  const std::string json = Slurp(path);
  assert(!json.empty() && "plan dump not found");
  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(json, &plan);
  assert(st.ok() && "plan dump is not valid Substrait JSON");
  std::string bytes;
  const bool ok = plan.SerializeToString(&bytes);
  assert(ok);
  return bytes;
}

}  // namespace

int main() {
  offload::ZigEngine engine(1);
  assert(engine.ok() && "engine failed to open");

  // Garbage bytes come back as an error, not a crash.
  auto bad = offload::ExecuteSubstrait(engine, "not a plan");
  assert(!bad.ok());

  // A well-formed plan naming a function the consumer does not know fails with
  // that name in the message, rather than silently producing wrong answers.
  {
    std::string json = Slurp(std::string(REPO_ROOT) + "/bench/tpch/plans/q06.substrait.json");
    assert(!json.empty());
    const std::string needle = "gte:date_date";
    const size_t at = json.find(needle);
    assert(at != std::string::npos);
    json.replace(at, needle.size(), "nonesuch:x");
    substrait::Plan plan;
    auto st = google::protobuf::util::JsonStringToMessage(json, &plan);
    assert(st.ok());
    std::string bytes;
    assert(plan.SerializeToString(&bytes));
    auto unsupported = offload::ExecuteSubstrait(engine, bytes);
    assert(!unsupported.ok());
    assert(unsupported.status().ToString().find("nonesuch") != std::string::npos);
  }

  const Dataset data = FindDataset();
  if (data.dir.empty()) {
    std::cout << "execute OK (no TPC-H dataset; ran error paths only)" << std::endl;
    return 0;
  }
  engine.SetPathPrefix(kDumpPrefix, data.dir);

  const std::string bytes =
      LoadPlanBytes(std::string(REPO_ROOT) + "/bench/tpch/plans/q06.substrait.json");
  auto result = offload::ExecuteSubstrait(engine, bytes);
  if (!result.ok()) {
    std::cerr << result.status().ToString() << std::endl;
    return 1;
  }
  auto table = *result;
  assert(table->ValidateFull().ok());
  assert(table->num_columns() == 1);
  assert(table->schema()->field(0)->name() == "revenue");
  assert(table->num_rows() == 1);

  const auto cell = table->column(0)->GetScalar(0);
  assert(cell.ok());
  const std::string got = (*cell)->ToString();
  if (got != data.q06_revenue) {
    std::cerr << "q06 revenue: got " << got << ", expected " << data.q06_revenue
              << " (dataset " << data.dir << ")" << std::endl;
    return 1;
  }

  std::cout << "execute OK (q06 revenue " << got << " over " << data.dir << ")" << std::endl;
  return 0;
}
