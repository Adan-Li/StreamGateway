cmake_minimum_required(VERSION 3.16)

project(StreamGateway VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

# --- Sanitizer support (GCC/Clang only) -----------------------------------
# Configure with e.g. -DSTREAMGATEWAY_SANITIZER=asan into a SEPARATE build
# directory: sanitizer flags must not mix with the normal build.
set(STREAMGATEWAY_SANITIZER "" CACHE STRING
    "Enable a sanitizer: asan, ubsan or tsan (leave empty for a normal build)")
set_property(CACHE STREAMGATEWAY_SANITIZER PROPERTY STRINGS "" asan ubsan tsan)

if(STREAMGATEWAY_SANITIZER)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        message(FATAL_ERROR
            "STREAMGATEWAY_SANITIZER requires GCC or Clang, got ${CMAKE_CXX_COMPILER_ID}")
    endif()

    set(SANITIZER_FLAGS "")
    if(STREAMGATEWAY_SANITIZER STREQUAL "asan")
        set(SANITIZER_FLAGS -fsanitize=address -fno-omit-frame-pointer)
    elseif(STREAMGATEWAY_SANITIZER STREQUAL "ubsan")
        # -fno-sanitize-recover: any UB aborts the process instead of
        # printing and continuing, so ctest fails loudly.
        set(SANITIZER_FLAGS -fsanitize=undefined -fno-sanitize-recover=all
                            -fno-omit-frame-pointer)
    elseif(STREAMGATEWAY_SANITIZER STREQUAL "tsan")
        set(SANITIZER_FLAGS -fsanitize=thread -fno-omit-frame-pointer)
    else()
        message(FATAL_ERROR
            "Unknown STREAMGATEWAY_SANITIZER='${STREAMGATEWAY_SANITIZER}' (asan|ubsan|tsan)")
    endif()

    add_compile_options(${SANITIZER_FLAGS} -g)
    add_link_options(${SANITIZER_FLAGS})
    message(STATUS "Sanitizer enabled: ${STREAMGATEWAY_SANITIZER}")
endif()
# ---------------------------------------------------------------------------

add_library(stream_gateway_core STATIC
    src/broker.cpp
    src/can_decoder.cpp
    src/can_log_reader.cpp
    src/eventfd_notifier.cpp
    src/log_replay_source.cpp
    src/signal_repository.cpp
    src/socket_can_source.cpp
)
target_include_directories(stream_gateway_core
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_compile_features(stream_gateway_core PUBLIC cxx_std_17)
target_link_libraries(stream_gateway_core PUBLIC Threads::Threads)

if(MSVC)
    target_compile_options(stream_gateway_core PUBLIC /W4 /permissive-)
else()
    target_compile_options(stream_gateway_core PUBLIC -Wall -Wextra -Wpedantic)
endif()

add_executable(stream_gateway src/main.cpp)
target_link_libraries(stream_gateway PRIVATE stream_gateway_core)

# In-process load test / benchmark tool (not part of the library).
add_executable(load_test tools/load_test.cpp)
target_link_libraries(load_test PRIVATE stream_gateway_core)

find_package(GTest QUIET)
if(GTest_FOUND)
    enable_testing()

    add_executable(stream_gateway_tests
        tests/bounded_queue_test.cpp
        tests/broker_test.cpp
        tests/can_decoder_test.cpp
        tests/can_log_reader_test.cpp
        tests/eventfd_notifier_test.cpp
        tests/log_replay_source_test.cpp
        tests/signal_repository_test.cpp
        tests/socket_can_source_test.cpp
    )
    target_link_libraries(stream_gateway_tests
        PRIVATE
            stream_gateway_core
            GTest::gtest_main
    )

    include(GoogleTest)
    gtest_discover_tests(stream_gateway_tests)

    # Small load-test run as a regression smoke test; the tool exits
    # non-zero when its invariants fail.
    add_test(
        NAME load_test_smoke
        COMMAND load_test 4 20000 512
    )
else()
    message(STATUS "GTest not found; stream_gateway_tests is disabled")
endif()
