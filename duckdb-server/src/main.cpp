#include <arrow/flight/server.h>
#include <iostream>
#include <memory>

#include "plan_service.hpp"

int main() {
  auto loc_result = arrow::flight::Location::ForGrpcTcp("0.0.0.0", 33333);
  if (!loc_result.ok()) {
    std::cerr << loc_result.status().ToString() << std::endl;
    return 1;
  }
  arrow::flight::FlightServerOptions options(loc_result.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>();
  if (auto st = server->Init(options); !st.ok()) {
    std::cerr << "Init failed: " << st.ToString() << std::endl;
    return 1;
  }
  std::cout << "flight_server listening on grpc://0.0.0.0:33333" << std::endl;
  if (auto st = server->Serve(); !st.ok()) {
    std::cerr << "Serve failed: " << st.ToString() << std::endl;
    return 1;
  }
  return 0;
}
