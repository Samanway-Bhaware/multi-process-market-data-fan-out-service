cmake_minimum_required(VERSION 3.18)
project(mktdata VERSION 1.0.0 LANGUAGES CXX)

# ─── C++ standard & compiler flags ───────────────────────────────────────────
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Release optimizations
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

add_compile_options(
  $<$<CONFIG:Release>:-O3>
  $<$<CONFIG:Release>:-march=native>
  $<$<CONFIG:Release>:-DNDEBUG>
  $<$<CONFIG:Debug>:-O0>
  $<$<CONFIG:Debug>:-g3>
  $<$<CONFIG:Debug>:-fsanitize=address,undefined>
  -Wall -Wextra -Wpedantic
  -Wno-unused-parameter
)

add_link_options(
  $<$<CONFIG:Debug>:-fsanitize=address,undefined>
)

# ─── Include paths ────────────────────────────────────────────────────────────
include_directories(${PROJECT_SOURCE_DIR}/include)

# ─── Dependencies ────────────────────────────────────────────────────────────
find_package(Boost 1.81 REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# yaml-cpp (for Config::load)
find_package(yaml-cpp REQUIRED)

# nlohmann/json (header-only; installed via package manager or vcpkg)
find_package(nlohmann_json 3.10 REQUIRED)

# ─── Common library ───────────────────────────────────────────────────────────
add_library(mktdata_common STATIC
  src/common/config.cpp
)
target_link_libraries(mktdata_common PUBLIC
  yaml-cpp::yaml-cpp
  Threads::Threads
)
target_include_directories(mktdata_common PUBLIC
  ${PROJECT_SOURCE_DIR}/include
)

# ─── Ingress binary ──────────────────────────────────────────────────────────
add_executable(ingress
  src/ingress/binance_feed.cpp
  src/ingress/main_ingress.cpp
)
target_link_libraries(ingress PRIVATE
  mktdata_common
  Boost::headers
  OpenSSL::SSL
  OpenSSL::Crypto
  nlohmann_json::nlohmann_json
  $<$<NOT:$<PLATFORM_ID:Darwin>>:rt>
)
if(APPLE)
  target_link_libraries(ingress PRIVATE "-framework Security")
endif()

# ─── Shard worker binary ──────────────────────────────────────────────────────
add_executable(shard_worker
  src/shard/shard_worker.cpp
)
target_link_libraries(shard_worker PRIVATE
  mktdata_common
  $<$<NOT:$<PLATFORM_ID:Darwin>>:rt>
)

# ─── Consumer binary ──────────────────────────────────────────────────────────
add_executable(consumer
  src/egress/main_consumer.cpp
)
target_link_libraries(consumer PRIVATE
  mktdata_common
  $<$<NOT:$<PLATFORM_ID:Darwin>>:rt>
)

# ─── Benchmark ───────────────────────────────────────────────────────────────
add_executable(bench_throughput
  benchmarks/bench_throughput.cpp
)
target_link_libraries(bench_throughput PRIVATE
  mktdata_common
  $<$<NOT:$<PLATFORM_ID:Darwin>>:rt>
)
target_compile_options(bench_throughput PRIVATE -O3 -march=native)

# ─── Unit tests ──────────────────────────────────────────────────────────────
enable_testing()

find_package(GTest QUIET)
if(GTest_FOUND)
  add_executable(test_ring_buffer
    tests/test_ring_buffer.cpp
  )
  target_link_libraries(test_ring_buffer PRIVATE
    mktdata_common
    GTest::gtest_main
    $<$<NOT:$<PLATFORM_ID:Darwin>>:rt>
  )

  add_executable(test_consistent_hash
    tests/test_consistent_hash.cpp
  )
  target_link_libraries(test_consistent_hash PRIVATE
    mktdata_common
    GTest::gtest_main
  )

  add_executable(test_sequence_tracker
    tests/test_sequence_tracker.cpp
  )
  target_link_libraries(test_sequence_tracker PRIVATE
    mktdata_common
    GTest::gtest_main
  )

  add_executable(test_binance_anchoring
    tests/test_binance_anchoring.cpp
  )
  target_link_libraries(test_binance_anchoring PRIVATE
    mktdata_common
    GTest::gtest_main
  )

  add_executable(test_clock_resolution
    tests/test_clock_resolution.cpp
  )
  target_link_libraries(test_clock_resolution PRIVATE
    mktdata_common
    GTest::gtest_main
    $<$<NOT:$<PLATFORM_ID:Darwin>>:rt>
  )

  include(GoogleTest)
  gtest_discover_tests(test_ring_buffer)
  gtest_discover_tests(test_consistent_hash)
  gtest_discover_tests(test_sequence_tracker)
  gtest_discover_tests(test_binance_anchoring)
  gtest_discover_tests(test_clock_resolution)
else()
  message(WARNING "GTest not found – unit tests will not be built")
endif()

# ─── Install ─────────────────────────────────────────────────────────────────
install(TARGETS ingress shard_worker consumer bench_throughput
        RUNTIME DESTINATION bin)
