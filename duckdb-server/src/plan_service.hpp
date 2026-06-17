#pragma once
#include <arrow/flight/server.h>
#include <memory>

namespace offload {

// Flight server. In the skeleton, DoGet returns a fixed batch and ignores the
// ticket. Later tasks make DoGet execute the Substrait plan carried in the ticket.
class PlanService : public arrow::flight::FlightServerBase {
 public:
  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;
};

}  // namespace offload
