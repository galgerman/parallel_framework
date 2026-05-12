cmake_minimum_required(VERSION 3.20)

project(cycle_framework
    VERSION 0.1.0
    LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_library(cycle_framework
    src/runtime.cpp
)

target_include_directories(cycle_framework
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(cycle_framework
    PUBLIC
        Threads::Threads
)

if(MSVC)
    target_compile_options(cycle_framework PRIVATE /W4 /permissive-)
else()
    target_compile_options(cycle_framework PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(cycle_demo
    apps/cycle_demo.cpp
)
target_link_libraries(cycle_demo PRIVATE cycle_framework)

add_executable(cycle_unit_tests
    tests/cycle_unit_tests.cpp
)
target_link_libraries(cycle_unit_tests PRIVATE cycle_framework)

add_executable(cycle_stress_tests
    tests/cycle_stress_tests.cpp
)
target_link_libraries(cycle_stress_tests PRIVATE cycle_framework)

enable_testing()
add_test(NAME cycle_unit_tests COMMAND cycle_unit_tests)
