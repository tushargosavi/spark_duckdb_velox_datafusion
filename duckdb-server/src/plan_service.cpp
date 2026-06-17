#include "plan_service.hpp"

#include <arrow/api.h>
#include <arrow/flight/server.h>

namespace offload {

namespace flight = arrow::flight;

arrow::Status PlanService::DoGet(
    const flight::ServerCallContext&, const flight::Ticket&,
    std::unique_ptr<flight::FlightDataStream>* stream) {
  // Build a fixed 1-column ("n": int64) batch: [1, 2, 3].
  arrow::Int64Builder builder;
  ARROW_RETURN_NOT_OK(builder.AppendValues({1, 2, 3}));
  std::shared_ptr<arrow::Array> arr;
  ARROW_RETURN_NOT_OK(builder.Finish(&arr));

  auto schema = arrow::schema({arrow::field("n", arrow::int64())});
  auto batch = arrow::RecordBatch::Make(schema, arr->length(), {arr});

  // Wrap in an OWNING reader so it outlives the stream.
  ARROW_ASSIGN_OR_RAISE(auto reader,
      arrow::RecordBatchReader::Make({batch}, schema));
  *stream = std::make_unique<flight::RecordBatchStream>(reader);
  return arrow::Status::OK();
}

}  // namespace offload
