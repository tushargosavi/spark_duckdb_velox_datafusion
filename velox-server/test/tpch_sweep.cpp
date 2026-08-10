// Offline TPC-H sweep: run every dumped plan through ExecuteSubstrait.
// Reporting tool, not a ctest — exit code is the failure count.
#include <google/protobuf/util/json_util.h>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>

#include "execute_substrait.hpp"
#include "substrait/plan.pb.h"
#include "velox_init.hpp"

int main() {
  offload::InitVelox();
  int failures = 0;
  const char* only = std::getenv("TPCH_ONLY");  // e.g. "q13" to run one query
  for (int i = 1; i <= 22; ++i) {
    char name[8];
    std::snprintf(name, sizeof(name), "q%02d", i);
    if (only && std::string(only) != name) continue;
    const char* plansDir = std::getenv("TPCH_PLANS_DIR");
    std::string path =
        (plansDir ? std::string(plansDir)
                  : std::string(REPO_ROOT) + "/bench/tpch/plans") +
        "/" + name + ".substrait.json";
    std::ifstream in(path);
    if (!in.good()) {
      std::printf("SWEEP %s SKIP  no dump at %s\n", name, path.c_str());
      continue;
    }
    std::stringstream ss;
    ss << in.rdbuf();
    substrait::Plan plan;
    auto st = google::protobuf::util::JsonStringToMessage(ss.str(), &plan);
    if (!st.ok()) {
      std::printf("SWEEP %s FAIL  json: %s\n", name, st.ToString().c_str());
      ++failures;
      continue;
    }
    std::string bytes;
    if (!plan.SerializeToString(&bytes)) {
      std::printf("SWEEP %s FAIL  serialize\n", name);
      ++failures;
      continue;
    }
    auto t0 = std::chrono::steady_clock::now();
    auto result = offload::ExecuteSubstrait(bytes);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - t0).count();
    if (result.ok()) {
      std::printf("SWEEP %s OK    rows=%lld  ms=%lld\n", name,
                  (long long)(*result)->num_rows(), (long long)ms);
    } else {
      std::string msg(result.status().message());
      if (std::getenv("TPCH_SWEEP_VERBOSE") == nullptr) {
        auto nl = msg.find('\n');
        if (nl != std::string::npos) msg = msg.substr(0, nl);
      }
      std::printf("SWEEP %s FAIL  %s\n", name, msg.c_str());
      ++failures;
    }
    std::fflush(stdout);
  }
  return failures;
}
