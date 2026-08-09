#include <google/protobuf/util/json_util.h>
#include <cassert>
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

int main() {
  offload::InitVelox();
  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(
      slurpWithRepoRoot(std::string(FIXTURE_DIR) + "/region_scan.substrait.json"),
      &plan);
  assert(st.ok());
  std::string bytes;
  bool serOk = plan.SerializeToString(&bytes);
  assert(serOk);

  auto result = offload::ExecuteSubstrait(bytes);
  if (!result.ok()) {
    std::cerr << result.status().ToString() << std::endl;
    return 1;
  }
  auto table = *result;
  // region.parquet keys 0..4; filter r_regionkey >= 2 -> keys 2,3,4 -> 3 rows.
  assert(table->num_columns() == 1);
  assert(table->schema()->field(0)->name() == "region_name");
  assert(table->num_rows() == 3);

  // Garbage bytes -> Invalid, not a crash.
  auto bad = offload::ExecuteSubstrait("not a plan");
  assert(!bad.ok());

  std::cout << "execute OK" << std::endl;
  return 0;
}
