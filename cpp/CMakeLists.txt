# The tests of mxl_handover.hpp (the header itself needs no build: vendor it).
#   cmake -S cpp -B build/cpp && cmake --build build/cpp && ctest --test-dir build/cpp
cmake_minimum_required(VERSION 3.16)
project(mxl_handover_cpp CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_library(mxl_handover INTERFACE)
target_include_directories(mxl_handover INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

enable_testing()
add_executable(mxl_handover_tests tests/tests.cpp)
target_link_libraries(mxl_handover_tests PRIVATE mxl_handover)
target_compile_options(mxl_handover_tests PRIVATE -Wall -Wextra -Werror)
add_test(NAME mxl_handover_tests COMMAND mxl_handover_tests)
