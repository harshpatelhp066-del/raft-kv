cmake_minimum_required(VERSION 3.16)
project(raft_kv CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug)
endif()

add_compile_options(-Wall -Wextra -Wpedantic)

include_directories(src)

add_library(raftkv_core
  src/log.cpp
  src/kv_store.cpp
  src/sim_network.cpp
  src/raft_node.cpp
)

add_executable(kv_repl
  src/main.cpp
)
target_link_libraries(kv_repl raftkv_core)

add_executable(election_demo
  src/election_demo.cpp
)
target_link_libraries(election_demo raftkv_core)

# --- Tests ---
enable_testing()
add_executable(tests
  tests/test_log.cpp
  tests/test_kv_store.cpp
  tests/test_raft_node.cpp
  tests/test_main.cpp
)
target_link_libraries(tests raftkv_core)
add_test(NAME unit_tests COMMAND tests)
