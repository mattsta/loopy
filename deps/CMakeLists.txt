# Dependencies are managed by DepsManager (see deps/deps.cmake)
# This file only handles optional manual dependencies

# stem - radix tree for topic routing (optional dependency)
# Only build stem-dependent features if deps/stem exists
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/stem/src/CMakeLists.txt")
    message(STATUS "Found stem dependency - enabling pub/sub features")
    # A project that embeds loopy may have added stem already
    if(NOT TARGET stem)
        add_subdirectory(stem EXCLUDE_FROM_ALL)
    endif()
    set(LOOPY_HAVE_STEM ON PARENT_SCOPE)
else()
    message(STATUS "stem not found in deps/ - pub/sub features disabled")
    set(LOOPY_HAVE_STEM OFF PARENT_SCOPE)
endif()
# vi:ai et sw=4 ts=4:
