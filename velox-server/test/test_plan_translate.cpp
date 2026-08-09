#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <fstream>
#include <iostream>
#include <sstream>

#include "substrait_to_velox.hpp"
#include "velox_init.hpp"

using namespace facebook::velox;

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

  offload::SubstraitToVelox tr;
  auto result = tr.Translate(plan);

  // Root output: single column named per RelRoot.names.
  auto out = result.root->outputType();
  assert(out->size() == 1);
  assert(out->nameOf(0) == "region_name");
  assert(out->childAt(0)->kindName() == std::string("VARCHAR"));

  // Exactly one scan with one split for the single uriFile.
  assert(result.scans.size() == 1);
  assert(result.scans[0].splits.size() == 1);

  // Root node is the rename project.
  auto* proj = dynamic_cast<const core::ProjectNode*>(result.root.get());
  assert(proj != nullptr);

  std::cout << "plan_translate OK" << std::endl;
  return 0;
}
