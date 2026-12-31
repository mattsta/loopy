cmake_minimum_required(VERSION 3.16)
project(loopy
    VERSION 1.0.0
    DESCRIPTION "High-performance event loop library for C"
    LANGUAGES C)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_DISABLE_IN_SOURCE_BUILD ON)
# Not CMAKE_DISABLE_SOURCE_CHANGES: DepsManager must create the deps/<name>
# links in this source tree (the sources include dependencies as
# "../deps/<name>/..."), and that flag makes a fresh clone's first
# configure fail.  The links are gitignored (deps/.gitignore).

if (TARGET ${PROJECT_NAME})
    return()
endif()

# Enable CTest for parallel test execution
enable_testing()

# ============================================================================
# Build Options
# ============================================================================
option(USE_TLS "Enable TLS support (requires mbedtls)" ON)

# ============================================================================
# Dependency Management
# ============================================================================
# Use DepsManager for automatic dependency fetching and local development
include(cmake/deps-manager/DepsManager.cmake)
deps_init(
    CMAKE_MIN_VERSION 3.16        # Patch all dependencies to cmake_minimum_required 3.16
    DEFAULT_GIT_SHALLOW           # Enable shallow clones by default
    DEFAULT_GIT_PROGRESS          # Show git progress by default
)

# Load dependency declarations
include(deps/deps.cmake)

# ============================================================================
# mbedtls 4.x Python requirements (only if TLS enabled)
# ============================================================================
if(USE_TLS)
    # mbedtls 4.x requires Python with jsonschema module for driver wrapper generation.
    # Set up virtual environment before resolving dependencies.
    find_package(Python3 REQUIRED COMPONENTS Interpreter)

    set(MBEDTLS_VENV_DIR "${CMAKE_CURRENT_BINARY_DIR}/mbedtls_venv")
    set(MBEDTLS_VENV_PYTHON "${MBEDTLS_VENV_DIR}/bin/python3")
    set(MBEDTLS_VENV_PIP "${MBEDTLS_VENV_DIR}/bin/pip")

    if(NOT EXISTS "${MBEDTLS_VENV_PYTHON}")
        message(STATUS "Creating Python virtual environment for mbedtls build...")
        execute_process(
            COMMAND ${Python3_EXECUTABLE} -m venv "${MBEDTLS_VENV_DIR}"
            RESULT_VARIABLE VENV_RESULT
        )
        if(NOT VENV_RESULT EQUAL 0)
            message(FATAL_ERROR "Failed to create virtual environment for mbedtls")
        endif()

        message(STATUS "Installing mbedtls Python dependencies (jsonschema, jinja2)...")
        execute_process(
            COMMAND ${MBEDTLS_VENV_PIP} install --quiet jsonschema jinja2
            RESULT_VARIABLE PIP_RESULT
        )
        if(NOT PIP_RESULT EQUAL 0)
            message(FATAL_ERROR "Failed to install mbedtls Python dependencies")
        endif()
    endif()

    # Tell mbedtls to use our venv Python.
    #
    # The find_package above left a NORMAL variable Python3_EXECUTABLE naming
    # the interpreter it found first, and a normal variable shadows a cache
    # entry of the same name (CMP0126 NEW keeps it across the cache set).  On
    # the first configure of an empty build directory mbedtls would therefore
    # run its generators with that first interpreter, which has no jsonschema.
    # Dropping the normal variable and finding again makes the first configure
    # resolve exactly as every later one does: from the cache entry.
    set(Python3_EXECUTABLE "${MBEDTLS_VENV_PYTHON}" CACHE FILEPATH "" FORCE)
    unset(Python3_EXECUTABLE)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)

    message(STATUS "TLS support: ENABLED (using mbedtls)")
else()
    message(STATUS "TLS support: DISABLED")
endif()

# Enable verbose FetchContent to see actual git commands
set(FETCHCONTENT_QUIET OFF)

# Disable -Werror for all dependencies (CI builds have different compiler warnings)
set(CMAKE_COMPILE_WARNING_AS_ERROR OFF CACHE BOOL "Don't treat warnings as errors in dependencies")

# Capture loopy's own BuildTestBinary choice BEFORE deps_resolve(): dependency
# OPTIONS (datakit's BuildTestBinary=OFF) are FORCE-written into the shared
# cache on every configure, so reading the variable afterwards only ever sees
# the dependency's value.  Standalone builds default to ON; a parent project
# that set BuildTestBinary (e.g. via DepsManager OPTIONS BuildTestBinary=OFF)
# keeps its choice.
if(DEFINED BuildTestBinary)
    set(LOOPY_BUILD_TEST_BINARY ${BuildTestBinary})
else()
    set(LOOPY_BUILD_TEST_BINARY ON)
endif()

# Save current flags and disable ALL warnings for dependencies (CI has different warnings)
set(LOOPY_SAVED_C_FLAGS "${CMAKE_C_FLAGS}")
set(LOOPY_SAVED_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
# Strip all warning-related flags and add -w to suppress all warnings
# FOR THE DEPENDENCIES THIS DIRECTORY RESOLVES, AND FOR NOTHING ELSE.
# These are NORMAL (directory-scoped) variables, never cache writes:
# a `set(... CACHE STRING ... FORCE)` here would rewrite the whole
# build's CMAKE_C_FLAGS cache entry — the parent's warning flags
# stripped, one more `-w` per configure — and every directory the
# parent configures afterwards would compile with warnings off.  A
# normal variable is inherited by the subdirectories deps_resolve()
# adds and by nobody else; the restore below returns the parent's
# value to this directory, and the cache is never touched.
string(REGEX REPLACE "-W[^ ]*" "" CMAKE_C_FLAGS "${CMAKE_C_FLAGS}")
string(REGEX REPLACE "-W[^ ]*" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -w")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -w")

# Resolve all dependencies (fetches if needed, finds local if available)
# DepsManager automatically creates symlinks in deps/ for backward compatibility
deps_resolve()

# Restore flags for main project
set(CMAKE_C_FLAGS "${LOOPY_SAVED_C_FLAGS}")
set(CMAKE_CXX_FLAGS "${LOOPY_SAVED_CXX_FLAGS}")

# Restore the choice captured above, undoing whatever a dependency forced.
set(BuildTestBinary ${LOOPY_BUILD_TEST_BINARY} CACHE BOOL "Build loopy test binaries" FORCE)

add_subdirectory(deps)
add_subdirectory(src)

# Examples build by default standalone; embedding projects can pass
# LOOPY_BUILD_EXAMPLES=OFF to skip them.
option(LOOPY_BUILD_EXAMPLES "Build loopy examples" ON)
if(LOOPY_BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()

# Override inherited cppcheck targets to only check loopy src/ directory
add_custom_target(loopy-cppcheck
    COMMAND cppcheck --enable=all --std=c23
        --suppress=missingIncludeSystem
        --suppress=toomanyconfigs
        --suppress=normalCheckLevelMaxBranches
        --error-exitcode=1
        --quiet
        ${CMAKE_CURRENT_SOURCE_DIR}/src
    COMMENT "Running cppcheck on loopy src/ directory only"
    VERBATIM)

add_custom_target(loopy-cppcheck-full
    COMMAND cppcheck --enable=all --std=c23
        --suppress=missingIncludeSystem
        --suppress=toomanyconfigs
        --error-exitcode=1
        --quiet
        ${CMAKE_CURRENT_SOURCE_DIR}/src
    COMMENT "Running full cppcheck on loopy src/ directory only"
    VERBATIM)

add_custom_target(loopy-cppcheck-xml
    COMMAND cppcheck --enable=all --std=c23
        --suppress=missingIncludeSystem
        --suppress=toomanyconfigs
        --xml-version=2
        ${CMAKE_CURRENT_SOURCE_DIR}/src > cppcheck-loopy.xml
    COMMENT "Running cppcheck with XML output on loopy src/ directory only"
    VERBATIM)

# ============================================================================
# `ctest` runs loopy's tests only
# ============================================================================
# Dependencies (stem, datakit's imath, ...) register tests of their own, but
# they are added EXCLUDE_FROM_ALL, so their test programs are never built
# here and a plain `ctest` reported them as "Not Run" and exited non-zero
# although every loopy test passed.  Tell CTest to ignore every test
# defined outside loopy's own src/ and examples/ directories, found by
# walking the directory tree so no dependency's test is named by hand.
# Only when loopy is the top-level project (CMAKE_SOURCE_DIR, which works on
# loopy's minimum CMake, unlike PROJECT_IS_TOP_LEVEL): an embedding project
# owns its own CTestCustom.cmake.
function(_loopy_foreign_tests dir out)
    set(found "")
    get_property(subdirs DIRECTORY "${dir}" PROPERTY SUBDIRECTORIES)
    foreach(sub IN LISTS subdirs)
        string(FIND "${sub}/" "${PROJECT_SOURCE_DIR}/src/" in_src)
        string(FIND "${sub}/" "${PROJECT_SOURCE_DIR}/examples/" in_examples)
        if(NOT in_src EQUAL 0 AND NOT in_examples EQUAL 0)
            get_property(tests DIRECTORY "${sub}" PROPERTY TESTS)
            list(APPEND found ${tests})
        endif()
        _loopy_foreign_tests("${sub}" nested)
        list(APPEND found ${nested})
    endforeach()
    set(${out} "${found}" PARENT_SCOPE)
endfunction()

if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    _loopy_foreign_tests("${PROJECT_SOURCE_DIR}" _loopy_foreign)
    list(REMOVE_DUPLICATES _loopy_foreign)
    list(JOIN _loopy_foreign "\n    " _loopy_foreign_lines)
    file(WRITE "${CMAKE_BINARY_DIR}/CTestCustom.cmake"
        "# Generated by loopy's CMakeLists.txt: tests of dependencies,\n"
        "# whose programs this build does not compile.\n"
        "set(CTEST_CUSTOM_TESTS_IGNORE\n    ${_loopy_foreign_lines}\n)\n")
endif()

# vi:ai et sw=4 ts=4:
