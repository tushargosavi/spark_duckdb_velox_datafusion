// Replays Substrait JSON plans on Velox without re-optimizing them, and writes
// timings, per-operator CPU and the result rows. Driven by bench/plan_bench.py.
//
//   velox_plan_tool --plans DIR --out DIR [--runs N] [--threads N] [--only q01,q02]
//                   [--config velox_setting=value]...
//
// For every DIR/<name>.substrait.json writes <out>/<name>.json, .plan.txt and
// .rows.tsv. The first run is a warm-up and is reported separately.
#include <arrow/api.h>
#include <google/protobuf/util/json_util.h>
#include <sys/resource.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>

#include "execute_substrait.hpp"
#include "velox_init.hpp"

namespace fs = std::filesystem;

namespace {

double cpuMs() {
  rusage u{};
  getrusage(RUSAGE_SELF, &u);
  auto ms = [](const timeval& t) { return t.tv_sec * 1e3 + t.tv_usec / 1e3; };
  return ms(u.ru_utime) + ms(u.ru_stime);
}

std::string jsonString(const std::string& s) {
  std::string out = "\"";
  for (unsigned char c : s) {
    if (c == '"' || c == '\\') { out += '\\'; out += c; }
    else out += c < 0x20 ? ' ' : c;
  }
  return out + "\"";
}

struct Outcome {
  std::string error;  // empty on success
  std::string json;
};

Outcome failure(std::string message) {
  message = message.substr(0, 600);
  return {message, "{\"error\":" + jsonString(message) + "}"};
}

void writeRows(const arrow::Table& table, const fs::path& path) {
  std::ofstream out(path);
  auto combined = table.CombineChunks().ValueOrDie();
  for (int64_t r = 0; r < combined->num_rows(); ++r) {
    for (int c = 0; c < combined->num_columns(); ++c) {
      auto v = combined->column(c)->GetScalar(r).ValueOrDie();
      out << (c ? "\t" : "") << (v->is_valid ? v->ToString() : "NULL");
    }
    out << "\n";
  }
}

Outcome replay(
    const fs::path& planFile, const std::string& name, const fs::path& outDir,
    int runs, const std::unordered_map<std::string, std::string>& config) {
  std::ifstream in(planFile);
  std::stringstream json;
  json << in.rdbuf();
  substrait::Plan plan;
  if (auto st = google::protobuf::util::JsonStringToMessage(json.str(), &plan);
      !st.ok()) {
    return failure("plan JSON: " + st.ToString());
  }
  const auto bytes = plan.SerializeAsString();

  offload::TranslateOptions options;
  options.keepJoinSides = true;
  options.nativeOperators = true;
  options.queryConfig = config;

  std::stringstream wall, cpu;
  double warmup = 0;
  offload::ExecutionReport report;
  std::shared_ptr<arrow::Table> table;
  for (int i = 0; i <= runs; ++i) {
    const double cpu0 = cpuMs();
    const auto t0 = std::chrono::steady_clock::now();
    auto result = offload::ExecuteSubstrait(bytes, options, &report);
    const double ms = std::chrono::duration<double, std::milli>(
                          std::chrono::steady_clock::now() - t0).count();
    if (!result.ok()) {
      return failure(result.status().message());
    }
    table = *result;
    if (i == 0) {
      warmup = ms;
    } else {
      wall << (i > 1 ? "," : "") << ms;
      cpu << (i > 1 ? "," : "") << cpuMs() - cpu0;
    }
  }
  writeRows(*table, outDir / (name + ".rows.tsv"));
  std::ofstream(outDir / (name + ".plan.txt")) << report.plan;

  std::stringstream json_out;
  json_out << "{\"warmup_ms\":" << warmup << ",\"wall_ms\":[" << wall.str()
           << "],\"cpu_ms\":[" << cpu.str() << "],\"rows\":" << table->num_rows()
           << ",\"operators\":[";
  const char* sep = "";
  for (const auto& op : report.operators) {
    json_out << sep << "{\"name\":" << jsonString(op.type) << ",\"id\":"
             << jsonString(op.planNodeId) << ",\"cpu_ms\":" << op.cpuNanos / 1e6
             << ",\"wall_ms\":" << op.wallNanos / 1e6 << ",\"rows_in\":"
             << op.inputRows << ",\"rows_out\":" << op.outputRows
             << ",\"peak_bytes\":" << op.peakMemoryBytes << "}";
    sep = ",";
  }
  json_out << "]}";
  return {"", json_out.str()};
}

}  // namespace

int main(int argc, char** argv) {
  std::string plans, out, only;
  int runs = 5;
  std::unordered_map<std::string, std::string> config;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string flag = argv[i], value = argv[i + 1];
    if (flag == "--plans") plans = value;
    else if (flag == "--out") out = value;
    else if (flag == "--runs") runs = std::max(1, std::atoi(value.c_str()));
    else if (flag == "--threads") setenv("VELOX_MAX_DRIVERS", value.c_str(), 1);
    else if (flag == "--config" && value.find('=') != std::string::npos)
      config[value.substr(0, value.find('='))] = value.substr(value.find('=') + 1);
    else if (flag == "--only") only = "," + value + ",";
    else { std::cerr << "unknown flag " << flag << std::endl; return 2; }
  }
  if (plans.empty() || out.empty()) {
    std::cerr << "usage: velox_plan_tool --plans DIR --out DIR [--runs N] "
                 "[--threads N] [--only q01,q02]" << std::endl;
    return 2;
  }
  offload::InitVelox();
  fs::create_directories(out);
  const std::string suffix = ".substrait.json";
  std::vector<fs::path> files;
  for (const auto& e : fs::directory_iterator(plans)) {
    if (e.path().filename().string().ends_with(suffix)) files.push_back(e.path());
  }
  std::sort(files.begin(), files.end());
  for (const auto& f : files) {
    auto name = f.filename().string();
    name.resize(name.size() - suffix.size());
    if (!only.empty() && only.find("," + name + ",") == std::string::npos) continue;
    auto r = replay(f, name, out, runs, config);
    std::ofstream(fs::path(out) / (name + ".json")) << r.json << "\n";
    std::cout << "velox " << name << " "
              << (r.error.empty() ? "ok" : "FAIL " + r.error.substr(0, 200)) << std::endl;
  }
  return 0;
}
