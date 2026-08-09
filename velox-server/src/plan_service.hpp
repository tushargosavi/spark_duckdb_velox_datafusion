#pragma once
#include <arrow/flight/server.h>

namespace offload {

// Flight server. DoGet runs the Substrait plan carried in the ticket through
// Velox and streams the resulting Arrow batches back.
class PlanService : public arrow::flight::FlightServerBase {
 public:
  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;
};

}  // namespace offload
