cmake_minimum_required(VERSION 3.16)
project(temporalstore_cachelib LANGUAGES CXX)

find_package(Threads REQUIRED)
find_package(cachelib CONFIG REQUIRED)
find_package(glog CONFIG REQUIRED)
find_package(GTest CONFIG REQUIRED)
find_package(magic_enum CONFIG REQUIRED)
find_path(NUMA_INCLUDE_DIR numa.h REQUIRED)
find_library(NUMA_LIBRARY numa REQUIRED)
if(NOT TARGET NUMA::NUMA)
  add_library(NUMA::NUMA UNKNOWN IMPORTED)
  set_target_properties(NUMA::NUMA PROPERTIES
    IMPORTED_LOCATION "${NUMA_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${NUMA_INCLUDE_DIR}")
endif()

add_library(temporalstore_cachelib SHARED bridge.cpp navy.cpp)
target_compile_features(temporalstore_cachelib PRIVATE cxx_std_20)
target_include_directories(temporalstore_cachelib PRIVATE "${CACHELIB_INCLUDE_DIR}/..")
target_link_libraries(temporalstore_cachelib PRIVATE cachelib)
target_link_options(temporalstore_cachelib PRIVATE -Wl,--no-undefined -Wl,--exclude-libs,ALL)
