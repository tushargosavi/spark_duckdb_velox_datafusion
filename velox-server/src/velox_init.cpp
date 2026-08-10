#include "velox_init.hpp"

#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/Memory.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"

namespace offload {

void InitVelox() {
  static bool done = [] {
    facebook::velox::memory::MemoryManager::initialize(
        facebook::velox::memory::MemoryManager::Options{});
    facebook::velox::filesystems::registerLocalFileSystem();
    facebook::velox::parquet::registerParquetReaderFactory();
    facebook::velox::functions::prestosql::registerAllScalarFunctions();
    facebook::velox::aggregate::prestosql::registerAllAggregateFunctions();

    auto hive =
        facebook::velox::connector::hive::HiveConnectorFactory().newConnector(
            kHiveConnectorId,
            std::make_shared<const facebook::velox::config::ConfigBase>(
                std::unordered_map<std::string, std::string>{
                    // Map requested columns to file columns by NAME, not
                    // index — required for subset scans (shared-scan
                    // materialization reads only live columns).
                    {"hive.use-column-names", "true"},
                }));
    facebook::velox::connector::registerConnector(hive);
    return true;
  }();
  (void)done;
}

}  // namespace offload
