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

  // LIMIT/OFFSET over the same 3 rows: count_expr/offset_expr (substrait-java
  // >= 0.97) and the older plain count must both be honoured.
  auto rowsWithFetch = [&](auto setup) {
    substrait::Plan p = plan;
    auto* root = p.mutable_relations(0)->mutable_root();
    substrait::Rel fetchRel;
    auto* fetch = fetchRel.mutable_fetch();
    *fetch->mutable_input() = root->input();
    setup(fetch);
    *root->mutable_input() = fetchRel;
    auto r = offload::ExecuteSubstrait(p.SerializeAsString());
    if (!r.ok()) std::cerr << r.status().ToString() << std::endl;
    assert(r.ok());
    return (*r)->num_rows();
  };
  assert(rowsWithFetch([](auto* f) {
           f->mutable_count_expr()->mutable_literal()->set_i64(2);
         }) == 2);
  assert(rowsWithFetch([](auto* f) {
           f->mutable_offset_expr()->mutable_literal()->set_i64(1);
         }) == 2);
  assert(rowsWithFetch([](auto* f) { f->set_count(2); }) == 2);

  // Garbage bytes -> Invalid, not a crash.
  auto bad = offload::ExecuteSubstrait("not a plan");
  assert(!bad.ok());

  std::cout << "execute OK" << std::endl;
  return 0;
}
