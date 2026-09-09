#include <arrow/flight/server.h>
#include <sys/resource.h>

#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>

#include "execute_substrait.hpp"
#include "plan_service.hpp"

namespace {

// Read an unsigned environment variable, or `fallback` when unset or unparsable.
uint32_t EnvUInt(const char* name, uint32_t fallback) {
  const char* raw = std::getenv(name);
  if (raw == nullptr || *raw == '\0') return fallback;
  char* end = nullptr;
  const unsigned long value = std::strtoul(raw, &end, 10);
  if (end == raw) return fallback;
  return static_cast<uint32_t>(value);
}

std::string EnvString(const char* name) {
  const char* raw = std::getenv(name);
  return raw != nullptr ? std::string(raw) : std::string();
}

}  // namespace

int main() {
  // Optional address-space limit. A query that outgrows it fails inside the
  // engine with a clean OutOfMemory, which DoGet reports as a Flight error,
  // instead of the process being killed and every later query in a benchmark
  // failing against a dead server.
  if (const uint32_t limit_mb = EnvUInt("ZIG_ENGINE_MEMORY_LIMIT_MB", 0); limit_mb > 0) {
    rlimit lim{};
    lim.rlim_cur = lim.rlim_max = static_cast<rlim_t>(limit_mb) * 1024ull * 1024ull;
    if (setrlimit(RLIMIT_AS, &lim) != 0) {
      std::cerr << "warning: could not apply ZIG_ENGINE_MEMORY_LIMIT_MB" << std::endl;
    } else {
      std::cout << "address space limited to " << limit_mb << " MB" << std::endl;
    }
  }

  // 0 threads means one worker per core. One engine for the process: it owns
  // the worker pool and serialises requests internally.
  offload::ZigEngine engine(EnvUInt("ZIG_ENGINE_THREADS", 0));
  if (!engine.ok()) {
    std::cerr << "sql_engine_zig init failed" << std::endl;
    return 1;
  }

  // Optional path rewrite for plans whose embedded absolute paths differ from
  // where this server sees the same data.
  const std::string prefix_from = EnvString("ZIG_PATH_PREFIX_FROM");
  const std::string prefix_to = EnvString("ZIG_PATH_PREFIX_TO");
  if (!prefix_from.empty() || !prefix_to.empty()) {
    engine.SetPathPrefix(prefix_from, prefix_to);
    std::cout << "rewriting plan paths: " << prefix_from << " -> " << prefix_to << std::endl;
  }

  const int port = static_cast<int>(EnvUInt("ZIG_FLIGHT_PORT", 33336));
  auto loc = arrow::flight::Location::ForGrpcTcp("0.0.0.0", port);
  if (!loc.ok()) {
    std::cerr << loc.status().ToString() << std::endl;
    return 1;
  }
  arrow::flight::FlightServerOptions options(loc.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>(engine);
  if (auto st = server->Init(options); !st.ok()) {
    std::cerr << "Init failed: " << st.ToString() << std::endl;
    return 1;
  }
  std::cout << "zig_server listening on grpc://0.0.0.0:" << port << std::endl;
  if (auto st = server->Serve(); !st.ok()) {
    std::cerr << "Serve failed: " << st.ToString() << std::endl;
    return 1;
  }
  return 0;
}
