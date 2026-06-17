cmake_minimum_required(VERSION 3.25)
project(duckdb_server CXX)

# Arrow 24 headers use std::span, which requires C++20.
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Arrow's CMake config does NOT support COMPONENTS — use two find_package calls.
# Version pin relaxed to system Arrow (24.0.0 on this host); the Flight wire
# format is stable across versions and the round-trip test is the interop gate.
find_package(Arrow REQUIRED)
find_package(ArrowFlight REQUIRED)

add_executable(flight_server
  src/main.cpp
  src/plan_service.cpp)
target_include_directories(flight_server PRIVATE src)
# arrow_flight_shared transitively brings in arrow_shared.
target_link_libraries(flight_server PRIVATE ArrowFlight::arrow_flight_shared)
