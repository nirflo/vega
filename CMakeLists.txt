cmake_minimum_required(VERSION 3.20)
project(hotcool CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
add_compile_options(-Wall -Wextra)

find_package(SQLite3 REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(Boost REQUIRED)   # header-only: Asio, Beast, JSON

add_executable(collector src/collector.cpp)
target_link_libraries(collector SQLite::SQLite3 Threads::Threads
                      OpenSSL::SSL OpenSSL::Crypto Boost::headers)

# Alat ukur read-only, terpisah dari collector.
add_executable(soak_check src/soak_check.cpp)
target_link_libraries(soak_check SQLite::SQLite3 Threads::Threads)
add_executable(lat_probe src/lat_probe.cpp)
add_executable(live_reader src/live_reader.cpp)
add_executable(loop_probe src/loop_probe.cpp)
target_link_libraries(lat_probe SQLite::SQLite3 Threads::Threads)

# Exporter butuh DuckDB (libduckdb + duckdb.hpp).
# Dicari dulu di third_party/duckdb (khusus project ini), baru path sistem.
# Dilewati kalau tidak ketemu.
set(DUCKDB_LOCAL ${CMAKE_SOURCE_DIR}/third_party/duckdb)
find_library(DUCKDB_LIB duckdb HINTS ${DUCKDB_LOCAL})
find_path(DUCKDB_INC duckdb.hpp HINTS ${DUCKDB_LOCAL})
if(DUCKDB_LIB AND DUCKDB_INC)
  add_executable(exporter src/exporter.cpp)
  target_include_directories(exporter SYSTEM PRIVATE ${DUCKDB_INC})
  target_link_libraries(exporter ${DUCKDB_LIB} SQLite::SQLite3 Threads::Threads)
else()
  message(WARNING "DuckDB tidak ditemukan, target exporter dilewati")
endif()