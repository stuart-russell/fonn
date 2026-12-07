cmake_minimum_required(VERSION 3.20)
project(fonn_c C)

set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)

add_library(fonn STATIC
    fonn.c
    vendor/cJSON/cJSON.c
)
target_include_directories(fonn PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/vendor/cJSON
)
if(WIN32)
    target_link_libraries(fonn PUBLIC ws2_32)
endif()

add_executable(fonn-c-example ${CMAKE_CURRENT_SOURCE_DIR}/../../examples/c-minimal/main.c)
target_link_libraries(fonn-c-example PRIVATE fonn)

add_executable(fonn-c-hello ${CMAKE_CURRENT_SOURCE_DIR}/tests/hello.c)
target_link_libraries(fonn-c-hello PRIVATE fonn)
