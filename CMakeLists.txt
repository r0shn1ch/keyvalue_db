cmake_minimum_required(VERSION 3.16)
project(vk_kv_storage LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
#add_compile_options(-Wall -Wextra -Wpedantic -Werror)

# main target
add_library(kv_store STATIC src/kv_store.cpp)
target_include_directories(kv_store PUBLIC ${CMAKE_SOURCE_DIR}/include)

add_executable(kv_example src/main.cpp)
target_link_libraries(kv_example PRIVATE kv_store)
