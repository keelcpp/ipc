cmake_minimum_required(VERSION 3.21)
project(keel_ipc VERSION 1.0.1 LANGUAGES CXX)

option(KEEL_IPC_NO_EXCEPTIONS_RTTI "Compile keel_ipc without C++ exceptions and RTTI" OFF)
option(KEEL_IPC_BUILD_TESTS "Build keel_ipc unit tests and header purity checks" ${PROJECT_IS_TOP_LEVEL})
option(KEEL_IPC_WARNINGS_AS_ERRORS "Treat compiler warnings as errors" ${PROJECT_IS_TOP_LEVEL})

if(NOT TARGET keel::keel)
    find_package(keel QUIET CONFIG)
endif()
if(NOT TARGET keel::keel)
    include(FetchContent)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/keel/CMakeLists.txt" AND NOT DEFINED FETCHCONTENT_SOURCE_DIR_KEEL)
        set(FETCHCONTENT_SOURCE_DIR_KEEL "${CMAKE_CURRENT_SOURCE_DIR}/third_party/keel" CACHE PATH "Local keel checkout")
    elseif(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../keel/CMakeLists.txt" AND NOT DEFINED FETCHCONTENT_SOURCE_DIR_KEEL)
        set(FETCHCONTENT_SOURCE_DIR_KEEL "${CMAKE_CURRENT_SOURCE_DIR}/../keel" CACHE PATH "Local keel checkout")
    endif()
    if(KEEL_IPC_NO_EXCEPTIONS_RTTI)
        set(KEEL_NO_EXCEPTIONS_RTTI ON CACHE BOOL "" FORCE)
    endif()
    FetchContent_Declare(
        keel
        GIT_REPOSITORY https://github.com/keelcpp/keel.git
        GIT_TAG        9a08c7cab496943545b5b0849547a8dc63305535
    )
    FetchContent_MakeAvailable(keel)
endif()

add_library(keel_ipc STATIC
    src/ipc_internal.hpp
    src/framing.cpp
    src/channel_pair.cpp
    src/channel_win32.cpp
    src/channel_posix.cpp
    src/channel_wasm.cpp
    src/shm.cpp
)
add_library(keel::ipc ALIAS keel_ipc)

target_compile_features(keel_ipc PUBLIC cxx_std_20)
set_target_properties(keel_ipc PROPERTIES
    CXX_STANDARD 20
    CXX_STANDARD_REQUIRED ON
    CXX_EXTENSIONS OFF
    POSITION_INDEPENDENT_CODE ON
)

target_include_directories(keel_ipc PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)

target_link_libraries(keel_ipc PUBLIC keel::keel)

if(NOT WIN32 AND NOT EMSCRIPTEN AND NOT KEEL_FREESTANDING AND NOT CMAKE_SYSTEM_NAME STREQUAL "Generic")
    find_package(Threads REQUIRED)
    target_link_libraries(keel_ipc PRIVATE Threads::Threads)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        target_link_libraries(keel_ipc PRIVATE rt)
    endif()
endif()

if(MSVC)
    if(KEEL_IPC_NO_EXCEPTIONS_RTTI)
        string(REGEX REPLACE "/EH[a-z]+" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
        string(REGEX REPLACE "/GR" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
        target_compile_options(keel_ipc PUBLIC /EHs-c- /GR-)
        target_compile_definitions(keel_ipc PUBLIC _HAS_EXCEPTIONS=0)
    endif()
else()
    if(KEEL_IPC_NO_EXCEPTIONS_RTTI)
        target_compile_options(keel_ipc PUBLIC -fno-exceptions -fno-rtti)
    endif()
endif()

if(KEEL_IPC_BUILD_TESTS)
    enable_testing()
endif()

if(COMMAND keel_enforce_guidelines)
    keel_enforce_guidelines(keel_ipc
        SCOPE ALL
        BAN_STL ON
        BAN_RAW_INTS ALL
        BAN_RAW_FLOATS ALL
        BAN_ARITHMETIC_STATIC_CAST ALL
        ALLOW_STDEXCEPT OFF
        ALLOW_STDEXCEPT_IN_HEADERS OFF
        HEADERS_DIR "${CMAKE_CURRENT_SOURCE_DIR}/include"
        SCAN_DIRS "${CMAKE_CURRENT_SOURCE_DIR}/src"
        STANDALONE_HEADERS ${KEEL_IPC_BUILD_TESTS}
        TEST_NAME test_guidelines_headers
        WARNINGS ON
        WARNINGS_AS_ERRORS ${KEEL_IPC_WARNINGS_AS_ERRORS}
    )
endif()

include(CMakePackageConfigHelpers)
install(TARGETS keel_ipc EXPORT keel_ipcTargets
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
    RUNTIME DESTINATION bin
)
install(DIRECTORY include/keel DESTINATION include)
install(EXPORT keel_ipcTargets
    FILE keel_ipcTargets.cmake
    NAMESPACE keel::
    DESTINATION lib/cmake/keel_ipc
)
configure_package_config_file(
    "${CMAKE_CURRENT_SOURCE_DIR}/cmake/keel_ipcConfig.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/keel_ipcConfig.cmake"
    INSTALL_DESTINATION lib/cmake/keel_ipc
)
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/keel_ipcConfigVersion.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)
install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/keel_ipcConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/keel_ipcConfigVersion.cmake"
    DESTINATION lib/cmake/keel_ipc
)

if(KEEL_IPC_BUILD_TESTS)
    add_executable(test_ipc tests/test_ipc.cpp)
    target_link_libraries(test_ipc PRIVATE keel::ipc)
    if(COMMAND keel_enforce_guidelines)
        keel_enforce_guidelines(test_ipc
            SCOPE ALL
            BAN_STL ON
            BAN_RAW_INTS ALL
            BAN_RAW_FLOATS ALL
            BAN_ARITHMETIC_STATIC_CAST ALL
            ALLOW_STDEXCEPT OFF
            ALLOW_STDEXCEPT_IN_HEADERS OFF
            WARNINGS ON
            WARNINGS_AS_ERRORS ${KEEL_IPC_WARNINGS_AS_ERRORS}
        )
    endif()

    add_test(NAME test_ipc COMMAND test_ipc)

    set(KEEL_STD_INC_ALL ${CMAKE_CXX_STANDARD_INCLUDE_DIRECTORIES} ${CMAKE_CXX_IMPLICIT_INCLUDE_DIRECTORIES})
    string(REPLACE ";" "|" KEEL_STD_INC_JOINED "${KEEL_STD_INC_ALL}")
    get_target_property(KEEL_CORE_INC_DIRS keel::keel INTERFACE_INCLUDE_DIRECTORIES)
    set(KEEL_DEP_INC_LIST "")
    foreach(INC_ENTRY IN LISTS KEEL_CORE_INC_DIRS)
        string(REGEX REPLACE "^\\$<BUILD_INTERFACE:(.+)>$" "\\1" CLEAN_INC "${INC_ENTRY}")
        if(EXISTS "${CLEAN_INC}")
            list(APPEND KEEL_DEP_INC_LIST "${CLEAN_INC}")
        endif()
    endforeach()
    string(REPLACE ";" "|" KEEL_DEP_INC_JOINED "${KEEL_DEP_INC_LIST}")

    add_test(
        NAME test_header_purity
        COMMAND ${CMAKE_COMMAND}
            "-DKEEL_INCLUDE_DIR=${CMAKE_CURRENT_SOURCE_DIR}/include"
            "-DKEEL_DEP_INC_DIRS=${KEEL_DEP_INC_JOINED}"
            "-DCOMPILER_PATH=${CMAKE_CXX_COMPILER}"
            "-DCOMPILER_ID=${CMAKE_CXX_COMPILER_ID}"
            "-DSTD_INC_DIRS=${KEEL_STD_INC_JOINED}"
            "-DCMAKE_BINARY_DIR=${CMAKE_CURRENT_BINARY_DIR}"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/CheckHeaderPurity.cmake"
    )
endif()
