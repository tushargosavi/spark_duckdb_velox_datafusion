#pragma once
#include <arrow/flight/server.h>

#include <memory>

#include "execute_substrait.hpp"

namespace offload {

// Flight server. DoGet runs the Substrait plan carried in the ticket through
// the Zig SQL engine and streams the resulting Arrow batches back.
class PlanService : public arrow::flight::FlightServerBase {
 public:
  // `engine` must outlive this service.
  explicit PlanService(const ZigEngine& engine) : engine_(engine) {}

  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;

 private:
  const ZigEngine& engine_;
};

}  // namespace offload
