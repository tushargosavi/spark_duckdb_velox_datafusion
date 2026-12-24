// Exports DuckDB's optimized plans as Substrait JSON, and replays Substrait
// JSON plans on DuckDB without changing their shape. Driven by
// bench/plan_bench.py.
//
//   duckdb_plan_tool dump --data DIR --queries DIR --out DIR [--only q01,q02]
//   duckdb_plan_tool run  --plans DIR --out DIR [--runs N] [--threads N] [--only ..]
//
// dump writes <name>.substrait.json (the plan after DuckDB's optimizer: join
// order, build sides, pushed filters and pruned columns are all decided) and
// <name>.physical.txt (EXPLAIN of the SQL).
// run writes <name>.json (timings, per-operator time), .plan.txt, .rows.tsv.
// The first run is a warm-up and is reported separately.
#include <duckdb.h>
#include <sys/resource.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "execute_substrait.hpp"

namespace fs = std::filesystem;

namespace {

// Passes that would replace the plan being replayed by one of DuckDB's own.
// Passes that only tune how the given operators run stay on.
constexpr const char* kShapePasses =
    "join_order,build_side_probe_side,deliminator,cte_inlining,common_subplan,"
    "join_elimination,filter_pullup";

double cpuMs() {
  rusage u{};
  getrusage(RUSAGE_SELF, &u);
  auto ms = [](const timeval& t) { return t.tv_sec * 1e3 + t.tv_usec / 1e3; };
  return ms(u.ru_utime) + ms(u.ru_stime);
}

using Rows = std::vector<std::vector<std::string>>;

Rows query(duckdb_connection con, const std::string& sql, bool fetch = true) {
  duckdb_result r;
  if (duckdb_query(con, sql.c_str(), &r) != DuckDBSuccess) {
    std::string e = duckdb_result_error(&r);
    duckdb_destroy_result(&r);
    throw std::runtime_error(e);
  }
  Rows rows;
  if (fetch) {
    for (idx_t i = 0; i < duckdb_row_count(&r); ++i) {
      std::vector<std::string> row;
      for (idx_t c = 0; c < duckdb_column_count(&r); ++c) {
        char* v = duckdb_value_varchar(&r, c, i);
        row.push_back(v ? v : "NULL");
        duckdb_free(v);
      }
      rows.push_back(std::move(row));
    }
  }
  duckdb_destroy_result(&r);
  return rows;
}

std::string sqlString(const std::string& s) {
  std::string out = "'";
  for (char c : s) { out += c; if (c == '\'') out += c; }
  return out + "'";
}

std::string jsonString(const std::string& s) {
  std::string out = "\"";
  for (unsigned char c : s) {
    if (c == '"' || c == '\\') { out += '\\'; out += c; }
    else if (c == '\n') out += "\\n";
    else if (c < 0x20) out += ' ';
    else out += c;
  }
  return out + "\"";
}

std::string readFile(const fs::path& p) {
  std::ifstream in(p);
  if (!in) throw std::runtime_error("cannot read " + p.string());
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

std::vector<fs::path> listFiles(
    const std::string& dir, const std::string& suffix, const std::string& only) {
  std::vector<fs::path> files;
  for (const auto& e : fs::directory_iterator(dir)) {
    auto name = e.path().filename().string();
    if (!name.ends_with(suffix)) continue;
    name.resize(name.size() - suffix.size());
    if (only.empty() || ("," + only + ",").find("," + name + ",") != std::string::npos)
      files.push_back(e.path());
  }
  std::sort(files.begin(), files.end());
  return files;
}

std::string stem(const fs::path& p, const std::string& suffix) {
  auto name = p.filename().string();
  return name.substr(0, name.size() - suffix.size());
}

int dump(duckdb_connection con, std::map<std::string, std::string>& a) {
  for (const auto& f : listFiles(a["--data"], ".parquet", "")) {
    query(con, "CREATE VIEW \"" + stem(f, ".parquet") +
                   "\" AS SELECT * FROM read_parquet(" +
                   sqlString(fs::absolute(f).string()) + ")");
  }
  int failures = 0;
  for (const auto& f : listFiles(a["--queries"], ".sql", a["--only"])) {
    auto name = stem(f, ".sql");
    auto sql = readFile(f);
    while (!sql.empty() && (std::isspace((unsigned char)sql.back()) || sql.back() == ';'))
      sql.pop_back();
    try {
      auto plan = query(con, "CALL get_substrait_json(" + sqlString(sql) + ")").at(0).at(0);
      std::ofstream(fs::path(a["--out"]) / (name + ".substrait.json")) << plan << "\n";
      std::ofstream(fs::path(a["--out"]) / (name + ".physical.txt"))
          << query(con, "EXPLAIN " + sql).at(0).at(1);
      std::cout << "duckdb dump " << name << " ok" << std::endl;
    } catch (const std::exception& e) {
      ++failures;
      std::cout << "duckdb dump " << name << " FAIL " << e.what() << std::endl;
    }
  }
  return failures;
}

void replay(duckdb_connection con, const fs::path& file, const std::string& name,
            const fs::path& out, int runs) {
  const auto from = "from_substrait_json(" + sqlString(readFile(file)) + ")";
  const auto profile = out / (name + ".profile.json");
  std::ofstream(out / (name + ".plan.txt"))
      << query(con, "EXPLAIN SELECT * FROM " + from).at(0).at(1);

  std::stringstream wall, cpu;
  double warmup = 0;
  auto timed = [&]() {
    const auto t0 = std::chrono::steady_clock::now();
    query(con, "SELECT * FROM " + from, /*fetch=*/false);
    return std::chrono::duration<double, std::milli>(
               std::chrono::steady_clock::now() - t0).count();
  };
  for (int i = 0; i <= runs; ++i) {
    const double cpu0 = cpuMs();
    const double ms = timed();
    if (i == 0) { warmup = ms; continue; }
    wall << (i > 1 ? "," : "") << ms;
    cpu << (i > 1 ? "," : "") << cpuMs() - cpu0;
  }
  // Operator times come from one extra run, so profiling cannot slow the
  // timed ones.
  query(con, "PRAGMA enable_profiling='json'");
  query(con, "PRAGMA profiling_output=" + sqlString(profile.string()));
  timed();
  query(con, "PRAGMA disable_profiling");

  auto rows = query(con, "SELECT * FROM " + from);
  std::ofstream tsv(out / (name + ".rows.tsv"));
  for (const auto& r : rows) {
    for (size_t c = 0; c < r.size(); ++c) tsv << (c ? "\t" : "") << r[c];
    tsv << "\n";
  }
  // plan_bench.py flattens the profile's operator tree.
  std::ofstream(out / (name + ".json"))
      << "{\"warmup_ms\":" << warmup << ",\"wall_ms\":[" << wall.str()
      << "],\"cpu_ms\":[" << cpu.str() << "],\"rows\":" << rows.size()
      << ",\"profile\":" << jsonString(profile.filename().string()) << "}\n";
}

int run(duckdb_connection con, std::map<std::string, std::string>& a) {
  if (!a["--threads"].empty()) query(con, "SET threads=" + a["--threads"]);
  query(con, std::string("SET disabled_optimizers='") + kShapePasses + "'");
  const int runs = a["--runs"].empty() ? 5 : std::max(1, std::atoi(a["--runs"].c_str()));
  for (const auto& f : listFiles(a["--plans"], ".substrait.json", a["--only"])) {
    auto name = stem(f, ".substrait.json");
    try {
      replay(con, f, name, a["--out"], runs);
      std::cout << "duckdb " << name << " ok" << std::endl;
    } catch (const std::exception& e) {
      std::string msg = std::string(e.what()).substr(0, 600);
      std::ofstream(fs::path(a["--out"]) / (name + ".json"))
          << "{\"error\":" << jsonString(msg) << "}\n";
      std::cout << "duckdb " << name << " FAIL " << msg.substr(0, 200) << std::endl;
    }
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  const std::string mode = argc > 1 ? argv[1] : "";
  std::map<std::string, std::string> args;
  for (int i = 2; i + 1 < argc; i += 2) args[argv[i]] = argv[i + 1];
  const bool ok = !args["--out"].empty() &&
      ((mode == "dump" && !args["--data"].empty() && !args["--queries"].empty()) ||
       (mode == "run" && !args["--plans"].empty()));
  if (!ok) {
    std::cerr << "usage: duckdb_plan_tool dump --data DIR --queries DIR --out DIR\n"
                 "       duckdb_plan_tool run --plans DIR --out DIR [--runs N] "
                 "[--threads N]\n  both: [--only q01,q02]" << std::endl;
    return 2;
  }
  fs::create_directories(args["--out"]);
  duckdb_database db;
  duckdb_connection con;
  std::string err;
  if (!offload::OpenDuckDBWithSubstrait(&db, &con, &err)) {
    std::cerr << err << std::endl;
    return 1;
  }
  int rc = 0;
  try {
    rc = mode == "dump" ? dump(con, args) : run(con, args);
  } catch (const std::exception& e) {
    std::cerr << e.what() << std::endl;
    rc = 1;
  }
  duckdb_disconnect(&con);
  duckdb_close(&db);
  return rc;
}
