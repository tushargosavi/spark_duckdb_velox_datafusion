#include <arrow/flight/server.h>

#include <cstdlib>
#include <iostream>
#include <memory>

#include "plan_service.hpp"
#include "velox_init.hpp"

int main() {
  offload::InitVelox();

  int port = 33335;
  if (const char* p = std::getenv("VELOX_FLIGHT_PORT")) {
    port = std::atoi(p);
  }
  auto loc = arrow::flight::Location::ForGrpcTcp("0.0.0.0", port);
  if (!loc.ok()) {
    std::cerr << loc.status().ToString() << std::endl;
    return 1;
  }
  arrow::flight::FlightServerOptions options(loc.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>();
  if (auto st = server->Init(options); !st.ok()) {
    std::cerr << "Init failed: " << st.ToString() << std::endl;
    return 1;
  }
  std::cout << "velox_server listening on grpc://0.0.0.0:" << port << std::endl;
  if (auto st = server->Serve(); !st.ok()) {
    std::cerr << "Serve failed: " << st.ToString() << std::endl;
    return 1;
  }
  return 0;
}
