#include "plan_service.hpp"

#include <arrow/api.h>
#include <arrow/flight/server.h>

#include <utility>

#include "execute_substrait.hpp"

namespace offload {

namespace flight = arrow::flight;

namespace {
// A RecordBatchReader that keeps the source Arrow Table alive for as long as the
// reader (and thus the Flight stream) needs it.
struct OwningReader : arrow::RecordBatchReader {
  std::shared_ptr<arrow::Table> table;
  arrow::TableBatchReader inner;
  explicit OwningReader(std::shared_ptr<arrow::Table> t)
      : table(std::move(t)), inner(*table) {}
  std::shared_ptr<arrow::Schema> schema() const override { return inner.schema(); }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    return inner.ReadNext(out);
  }
};
}  // namespace

arrow::Status PlanService::DoGet(
    const flight::ServerCallContext&, const flight::Ticket& request,
    std::unique_ptr<flight::FlightDataStream>* stream) {
  // request.ticket holds the raw Substrait protobuf bytes.
  ARROW_ASSIGN_OR_RAISE(auto table, ExecuteSubstrait(con_, request.ticket));
  auto owning = std::make_shared<OwningReader>(table);
  *stream = std::make_unique<flight::RecordBatchStream>(owning);
  return arrow::Status::OK();
}

}  // namespace offload
