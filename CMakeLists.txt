cmake_minimum_required(VERSION 3.20)
project(FlowGate VERSION 0.1.0 LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
add_compile_options(-Wall -Wextra -Wpedantic)

find_package(Threads REQUIRED)
find_package(CURL 7.85 REQUIRED)
find_package(Boost 1.74 REQUIRED)
find_path(MUDUO_INCLUDE muduo/net/TcpServer.h REQUIRED)
find_library(MUDUO_NET muduo_net REQUIRED)
find_library(MUDUO_BASE muduo_base REQUIRED)

add_library(scheduling src/scheduling/dispatcher.cpp)
target_include_directories(scheduling PUBLIC src)
target_link_libraries(scheduling PUBLIC Threads::Threads)

add_library(relay src/http/relay.cpp src/http/downstream.cpp)
target_include_directories(relay PUBLIC src)
target_include_directories(relay SYSTEM PUBLIC ${MUDUO_INCLUDE})
target_link_libraries(relay PUBLIC ${MUDUO_NET} ${MUDUO_BASE} Threads::Threads Boost::headers
                            PRIVATE CURL::libcurl)

add_executable(flowgate src/gateway/main.cpp)
target_link_libraries(flowgate PRIVATE scheduling relay CURL::libcurl)

include(CTest)
if(BUILD_TESTING)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_executable(dispatcher_test tests/dispatcher_test.cpp)
    target_link_libraries(dispatcher_test PRIVATE scheduling)
    add_test(NAME scheduling COMMAND dispatcher_test)
    add_test(NAME gateway COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration.py
             $<TARGET_FILE:flowgate>)
    set_tests_properties(scheduling gateway PROPERTIES TIMEOUT 30)
endif()
