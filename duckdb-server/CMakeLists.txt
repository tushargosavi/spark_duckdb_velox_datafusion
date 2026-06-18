cmake_minimum_required(VERSION 3.25)
project(duckdb_server CXX)

# Arrow 24 headers use std::span, which requires C++20.
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Arrow's CMake config does NOT support COMPONENTS — use two find_package calls.
find_package(Arrow REQUIRED)
find_package(ArrowFlight REQUIRED)

# DuckDB 1.4.3 (built with the matching substrait extension). Defaults to the
# vendored copy under third_party/duckdb143; override with -DDUCKDB_DIR.
if(NOT DEFINED DUCKDB_DIR)
  set(DUCKDB_DIR "${CMAKE_SOURCE_DIR}/../third_party/duckdb143")
endif()
if(NOT EXISTS "${DUCKDB_DIR}/duckdb.h")
  message(FATAL_ERROR "duckdb.h not found in DUCKDB_DIR='${DUCKDB_DIR}'")
endif()
# Absolute path to the (unsigned, locally built) substrait extension to LOAD.
set(SUBSTRAIT_EXT_PATH "${DUCKDB_DIR}/substrait.duckdb_extension" CACHE STRING "substrait extension path")

add_library(duckdb SHARED IMPORTED)
set_target_properties(duckdb PROPERTIES
  IMPORTED_LOCATION "${DUCKDB_DIR}/libduckdb.so"
  INTERFACE_INCLUDE_DIRECTORIES "${DUCKDB_DIR}")

# Make the runtime loader find libduckdb.so from the build tree.
set(CMAKE_BUILD_RPATH "${DUCKDB_DIR}")

add_library(execute_substrait STATIC src/execute_substrait.cpp)
target_include_directories(execute_substrait PUBLIC src)
target_link_libraries(execute_substrait PUBLIC Arrow::arrow_shared duckdb)
target_compile_definitions(execute_substrait PUBLIC SUBSTRAIT_EXT_PATH="${SUBSTRAIT_EXT_PATH}")

add_executable(flight_server src/main.cpp src/plan_service.cpp)
target_include_directories(flight_server PRIVATE src)
target_link_libraries(flight_server PRIVATE ArrowFlight::arrow_flight_shared execute_substrait)

enable_testing()
add_executable(test_execute_substrait test/test_execute_substrait.cpp)
target_link_libraries(test_execute_substrait PRIVATE execute_substrait Arrow::arrow_shared duckdb)
add_test(NAME execute_substrait COMMAND test_execute_substrait)
