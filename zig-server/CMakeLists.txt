cmake_minimum_required(VERSION 3.25)
project(zig_server CXX)

# Arrow 24+ headers use std::span, which requires C++20.
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Arrow's CMake config does NOT support COMPONENTS — use two find_package calls.
find_package(Arrow REQUIRED)
find_package(ArrowFlight REQUIRED)
find_package(Protobuf REQUIRED)

# protoc and libprotobuf must be the same generation: generated sources include
# runtime headers that only exist in their own. CMake takes whichever protoc is
# first on PATH, which need not match the library it found (this host has a
# newer protoc in ~/.local alongside the system protobuf Arrow links). Pick a
# matching one instead of failing later with a missing runtime header.
function(pick_matching_protoc want out_var)
  set(candidates "${Protobuf_PROTOC_EXECUTABLE}" /usr/bin/protoc /usr/local/bin/protoc)
  foreach(candidate IN LISTS candidates)
    if(NOT EXISTS "${candidate}")
      continue()
    endif()
    execute_process(COMMAND "${candidate}" --version
      OUTPUT_VARIABLE raw ERROR_QUIET OUTPUT_STRIP_TRAILING_WHITESPACE)
    string(REGEX MATCH "[0-9]+\\.[0-9]+\\.[0-9]+" version "${raw}")
    if(version VERSION_EQUAL want)
      set(${out_var} "${candidate}" PARENT_SCOPE)
      return()
    endif()
  endforeach()
  set(${out_var} "" PARENT_SCOPE)
endfunction()

pick_matching_protoc("${Protobuf_VERSION}" MATCHING_PROTOC)
if(MATCHING_PROTOC STREQUAL "")
  message(FATAL_ERROR
    "no protoc matching libprotobuf ${Protobuf_VERSION} was found. "
    "Install one, or pass -DProtobuf_PROTOC_EXECUTABLE=/path/to/protoc.")
endif()
if(NOT MATCHING_PROTOC STREQUAL "${Protobuf_PROTOC_EXECUTABLE}")
  message(STATUS "using protoc ${MATCHING_PROTOC} to match libprotobuf ${Protobuf_VERSION}")
  set(Protobuf_PROTOC_EXECUTABLE "${MATCHING_PROTOC}" CACHE FILEPATH "" FORCE)
endif()
if(TARGET protobuf::protoc)
  set_target_properties(protobuf::protoc PROPERTIES IMPORTED_LOCATION "${Protobuf_PROTOC_EXECUTABLE}")
endif()

# ---- sql_engine_zig (sibling checkout, built by `zig build lib`) ----
# Override with -DSQL_ENGINE_ZIG_DIR=/path/to/sql_engine_zig.
if(NOT DEFINED SQL_ENGINE_ZIG_DIR)
  set(SQL_ENGINE_ZIG_DIR "${CMAKE_SOURCE_DIR}/../../sql_engine_zig")
endif()
set(SQLENGINE_LIB "${SQL_ENGINE_ZIG_DIR}/zig-out/lib/libsqlengine.a")
set(SQLENGINE_INCLUDE "${SQL_ENGINE_ZIG_DIR}/zig-out/include")
if(NOT EXISTS "${SQLENGINE_LIB}")
  message(FATAL_ERROR
    "libsqlengine.a not found at ${SQLENGINE_LIB}. "
    "Run `zig build lib` in ${SQL_ENGINE_ZIG_DIR}, or set -DSQL_ENGINE_ZIG_DIR=...")
endif()

add_library(sqlengine STATIC IMPORTED)
set_target_properties(sqlengine PROPERTIES
  IMPORTED_LOCATION "${SQLENGINE_LIB}"
  INTERFACE_INCLUDE_DIRECTORIES "${SQLENGINE_INCLUDE}")
# The Zig archive bundles compiler-rt but still needs libc's threading.
find_package(Threads REQUIRED)
target_link_libraries(sqlengine INTERFACE Threads::Threads)

# ---- Substrait protos ----
# Shared with velox-server rather than copied: both consume the same dialect,
# and one vendored set means one thing to update.
set(SUBSTRAIT_PROTO_DIR "${CMAKE_SOURCE_DIR}/../velox-server/proto")
file(GLOB_RECURSE SUBSTRAIT_PROTOS ${SUBSTRAIT_PROTO_DIR}/substrait/*.proto)
# macOS archives leave binary "._name.proto" siblings that the glob would match.
list(FILTER SUBSTRAIT_PROTOS EXCLUDE REGEX "/\\._[^/]*$")
if(NOT SUBSTRAIT_PROTOS)
  message(FATAL_ERROR "no Substrait .proto files under ${SUBSTRAIT_PROTO_DIR}")
endif()
# protoc does not create its output directory, and the generator does not
# either for a custom PROTOC_OUT_DIR.
file(MAKE_DIRECTORY ${CMAKE_BINARY_DIR}/proto_gen)
add_library(zig_substrait_proto STATIC ${SUBSTRAIT_PROTOS})
protobuf_generate(
  TARGET zig_substrait_proto
  LANGUAGE cpp
  IMPORT_DIRS ${SUBSTRAIT_PROTO_DIR}
  PROTOC_OUT_DIR ${CMAKE_BINARY_DIR}/proto_gen)
target_include_directories(zig_substrait_proto PUBLIC ${CMAKE_BINARY_DIR}/proto_gen)
target_link_libraries(zig_substrait_proto PUBLIC protobuf::libprotobuf)

# ---- server ----
add_library(zig_execute_substrait STATIC src/execute_substrait.cpp)
target_include_directories(zig_execute_substrait PUBLIC src)
target_link_libraries(zig_execute_substrait PUBLIC
  Arrow::arrow_shared sqlengine zig_substrait_proto)

add_executable(zig_server src/main.cpp src/plan_service.cpp)
target_include_directories(zig_server PRIVATE src)
target_link_libraries(zig_server PRIVATE
  ArrowFlight::arrow_flight_shared zig_execute_substrait)

# ---- tests ----
enable_testing()

# Tests use plain assert(); keep asserts live even in Release builds.
add_executable(test_execute_substrait test/test_execute_substrait.cpp)
target_compile_definitions(test_execute_substrait PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/..")
target_link_libraries(test_execute_substrait PRIVATE
  zig_execute_substrait Arrow::arrow_shared)
add_test(NAME execute_substrait COMMAND test_execute_substrait)

# Wire-path smoke test: boots a server and drives it over Arrow Flight. The
# Scala suites are the real end-to-end check, but they need Spark and a JDK;
# this needs only the built server, so it can gate the C++ side on its own.
add_executable(flight_client test/flight_client.cpp)
target_link_libraries(flight_client PRIVATE
  zig_substrait_proto ArrowFlight::arrow_flight_shared Arrow::arrow_shared)
add_test(NAME flight
  COMMAND ${CMAKE_SOURCE_DIR}/test/flight_roundtrip.sh ${CMAKE_BINARY_DIR})
