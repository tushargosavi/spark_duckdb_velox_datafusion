cmake_minimum_required(VERSION 3.28)
project(velox_server CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

find_package(Arrow REQUIRED)
find_package(ArrowFlight REQUIRED)
find_package(Protobuf REQUIRED)

# ---- Velox (pinned checkout, monolithic lib) ----
set(VELOX_ROOT "${CMAKE_SOURCE_DIR}/../third_party/velox" CACHE PATH "Velox checkout")
if(NOT EXISTS "${VELOX_ROOT}/CMakeLists.txt")
  message(FATAL_ERROR "Velox not found at ${VELOX_ROOT}; run bin/build-velox.sh first")
endif()
set(VELOX_MONO_LIBRARY ON CACHE BOOL "" FORCE)
set(VELOX_BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(VELOX_ENABLE_PARQUET ON CACHE BOOL "" FORCE)
set(VELOX_ENABLE_EXAMPLES OFF CACHE BOOL "" FORCE)
set(VELOX_ENABLE_BENCHMARKS OFF CACHE BOOL "" FORCE)
# Unused here, and its s2geometry needs a newer Abseil than Ubuntu 24.04 has.
set(VELOX_ENABLE_GEO OFF CACHE BOOL "" FORCE)
add_subdirectory(${VELOX_ROOT} velox EXCLUDE_FROM_ALL)

# ---- Substrait protos (system protoc, same protobuf Arrow Flight links) ----
file(GLOB_RECURSE SUBSTRAIT_PROTOS ${CMAKE_SOURCE_DIR}/proto/substrait/*.proto)
# macOS archives leave binary "._name.proto" siblings that the glob would match.
list(FILTER SUBSTRAIT_PROTOS EXCLUDE REGEX "/\\._[^/]*$")
add_library(substrait_proto STATIC ${SUBSTRAIT_PROTOS})
protobuf_generate(
  TARGET substrait_proto
  LANGUAGE cpp
  IMPORT_DIRS ${CMAKE_SOURCE_DIR}/proto
  PROTOC_OUT_DIR ${CMAKE_BINARY_DIR}/proto_gen)
target_include_directories(substrait_proto PUBLIC ${CMAKE_BINARY_DIR}/proto_gen)
target_link_libraries(substrait_proto PUBLIC protobuf::libprotobuf)

# ---- velox-server libraries ----
add_library(velox_init STATIC src/velox_init.cpp)
target_include_directories(velox_init PUBLIC src ${VELOX_ROOT})
target_link_libraries(velox_init PUBLIC velox)

add_library(substrait_to_velox STATIC src/substrait_to_velox.cpp)
target_include_directories(substrait_to_velox PUBLIC src ${VELOX_ROOT})
target_link_libraries(substrait_to_velox PUBLIC substrait_proto velox_init)

add_library(execute_substrait STATIC src/execute_substrait.cpp)
target_include_directories(execute_substrait PUBLIC src)
target_link_libraries(execute_substrait PUBLIC substrait_to_velox Arrow::arrow_shared)

# ---- server binary ----
add_executable(velox_server src/main.cpp src/plan_service.cpp)
target_link_libraries(velox_server PRIVATE
  execute_substrait ArrowFlight::arrow_flight_shared Arrow::arrow_shared)

# ---- plan replay benchmark (driven by bench/plan_bench.py) ----
add_executable(velox_plan_tool src/plan_tool.cpp)
target_link_libraries(velox_plan_tool PRIVATE execute_substrait)

# ---- tests ----
enable_testing()

# Tests use plain assert(); keep asserts live even in Release builds.
set(TEST_TARGETS test_smoke test_decode test_expr test_plan_translate test_execute test_agg_join)

add_executable(test_smoke test/test_smoke.cpp)
target_link_libraries(test_smoke PRIVATE velox_init ArrowFlight::arrow_flight_shared Arrow::arrow_shared)
add_test(NAME smoke COMMAND test_smoke)

add_executable(test_decode test/test_decode.cpp)
target_compile_definitions(test_decode PRIVATE REPO_ROOT="${CMAKE_SOURCE_DIR}/..")
target_link_libraries(test_decode PRIVATE substrait_proto)
add_test(NAME decode COMMAND test_decode)

add_executable(test_expr test/test_expr.cpp)
target_link_libraries(test_expr PRIVATE substrait_to_velox)
add_test(NAME expr COMMAND test_expr)

add_executable(test_plan_translate test/test_plan_translate.cpp)
target_compile_definitions(test_plan_translate PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/.."
  FIXTURE_DIR="${CMAKE_SOURCE_DIR}/test/fixtures")
target_link_libraries(test_plan_translate PRIVATE substrait_to_velox)
add_test(NAME plan_translate COMMAND test_plan_translate)

add_executable(test_execute test/test_execute.cpp)
target_compile_definitions(test_execute PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/.."
  FIXTURE_DIR="${CMAKE_SOURCE_DIR}/test/fixtures")
target_link_libraries(test_execute PRIVATE execute_substrait)
add_test(NAME execute COMMAND test_execute)

add_executable(test_agg_join test/test_agg_join.cpp)
target_compile_definitions(test_agg_join PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/.."
  FIXTURE_DIR="${CMAKE_SOURCE_DIR}/test/fixtures")
target_link_libraries(test_agg_join PRIVATE execute_substrait)
add_test(NAME agg_join COMMAND test_agg_join)

foreach(t ${TEST_TARGETS})
  target_compile_options(${t} PRIVATE -UNDEBUG)
endforeach()

# Offline TPC-H sweep over bench/tpch/plans (reporting tool, not a ctest).
add_executable(tpch_sweep test/tpch_sweep.cpp)
target_compile_definitions(tpch_sweep PRIVATE REPO_ROOT="${CMAKE_SOURCE_DIR}/..")
target_link_libraries(tpch_sweep PRIVATE execute_substrait)
