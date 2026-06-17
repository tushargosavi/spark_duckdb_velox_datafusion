#pragma once
#include <arrow/flight/server.h>
#include <duckdb.h>

#include <memory>

namespace offload {

// Flight server. DoGet runs the Substrait plan carried in the ticket against
// DuckDB and streams the resulting Arrow batches back.
class PlanService : public arrow::flight::FlightServerBase {
 public:
  // `con` must have the substrait extension already LOADed and must outlive this.
  explicit PlanService(duckdb_connection con) : con_(con) {}

  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;

 private:
  duckdb_connection con_;
};

}  // namespace offload
