# DepsManager.cmake - shared CMake dependency manager          VERSION 2
# =====================================================================
#
# ONE SOURCE, MANY COPIES.  This file is developed in the depsmanager
# repository (base/depsmanager) and copied, byte for byte, into each
# project that uses it (<project>/cmake/deps-manager/DepsManager.cmake).
# Do not change a project's copy for the long term: edit it there only to
# test or bisect a fix, then make the change in depsmanager (with a test
# and a changelog entry), bump DEPS_MANAGER_VERSION, and sync every copy
# with `depsmanager sync`.  `depsmanager status` shows each copy's version
# and whether it was edited in place.
#
# Each dependency resolves, in order, to:
#   - a copy already provided: resolved earlier in this configure (by this
#     or any other project), populated by FetchContent elsewhere, or an
#     existing target named in TARGETS, or named <name> (an embedding
#     project built it);
#   - a local checkout (Edit mode): DEPS_<NAME>_PATH (environment or -D),
#     FETCHCONTENT_SOURCE_DIR_<NAME>, LOCAL_PATH, <project>/deps/<name>/,
#     then $DEPS_LOCAL_ROOT/<name>/ (default ~/repos; empty disables);
#   - a vendored copy: <project>/<vendor dir>/<name>/ (DEPS_VENDOR_DIRS);
#   - its git repository at TAG (Remote mode), cloned into the build tree.
# DEPS_MODE (environment or -D DEPS_DEFAULT_MODE): auto (the order above),
# local (never fetch), remote (always fetch).
#
# Whatever a dependency resolves to is linked as <project>/deps/<name>, so
# sources that include "../deps/<name>/..." work in every mode (NO_SYMLINK
# opts out).  A link that names another copy than the one built is
# reported; a dangling link is replaced.
#
# USAGE:
#   include(cmake/deps-manager/DepsManager.cmake)
#   deps_init()                  # once per project, before deps_add()
#   include(deps/deps.cmake)     # deps_add() declarations (committed)
#   deps_resolve()               # resolves THIS project's declarations
#
#   deps/.local.cmake (gitignored) may set DEPS_<NAME>_PATH and other
#   overrides; it is read by deps_resolve().
#
# NESTING: projects that use DepsManager may depend on each other.  The
# first copy loaded runs the whole configure; a nested copy of a newer
# version warns so the older one gets synced.  Each project's settings
# (deps_init) and declarations (deps_add) are its own: a nested project
# never changes its parent's settings, never resolves its parent's
# dependencies, and never links them into its own deps/.  A name two
# projects declare is built once, from the first resolution; differing
# GIT/TAG declarations are reported.
#
# OPTIONS k=v are set as variables in the scope the dependency is added
# from (policies CMP0077 and CMP0126 NEW), so they reach that dependency
# and nothing else.  CACHE_OPTIONS k=v write the cache (global, persistent)
# for the rare option that must be a cache entry.  Dependencies inherit
# no other variable from the manager: its own are all _dm_-prefixed.
#
# ENVIRONMENT:  DEPS_MODE, DEPS_LOCAL_ROOT, DEPS_<NAME>_PATH, DEPS_UPDATE
# CACHE (-D):   DEPS_DEFAULT_MODE, DEPS_LOCAL_ROOT, DEPS_VENDOR_DIRS,
#               DEPS_CMAKE_MIN_VERSION, DEPS_DEFAULT_GIT_SHALLOW,
#               DEPS_DEFAULT_GIT_PROGRESS, DEPS_UPDATE, DEPS_<NAME>_PATH
# The manager never writes these; they are the user's.
# =====================================================================

set(_dm_file_version 2)

# ---------------------------------------------------------------------
# One copy runs per configure: the first loaded.  Later copies (nested or
# sibling projects) return here; a newer one says so.  A global property,
# not the cache (functions do not survive into the next configure) and not
# include_guard (each copy has its own path).  The directory variable of
# the same name stops copies older than version 1 that test it.
#
# Directory variables set at load are visible only below the directory
# that loaded the file, so the functions read nothing of the kind: the
# running version comes from the global property (_dm_version), and every
# setting from the cache or the manager's own global properties.
# ---------------------------------------------------------------------
get_property(_dm_loaded GLOBAL PROPERTY _DEPS_MANAGER_LOADED)
if(_dm_loaded)
    get_property(_dm_active GLOBAL PROPERTY _DEPS_MANAGER_VERSION)
    get_property(_dm_active_path GLOBAL PROPERTY _DEPS_MANAGER_PATH)
    if(NOT _dm_active)
        set(_dm_active 0)
        set(_dm_active_path "an unversioned copy")
    endif()
    if(_dm_file_version GREATER _dm_active)
        message(WARNING
            "[DepsManager] ${CMAKE_CURRENT_LIST_FILE} is version "
            "${_dm_file_version}, but this configure runs version ${_dm_active} "
            "(${_dm_active_path}), loaded first by an enclosing project. "
            "Sync the older copy (depsmanager sync).")
    endif()
    set(_DEPS_MANAGER_LOADED TRUE)
    # This including directory reads the version that runs.
    set(DEPS_MANAGER_VERSION ${_dm_active})
    return()
endif()
set_property(GLOBAL PROPERTY _DEPS_MANAGER_LOADED TRUE)
set_property(GLOBAL PROPERTY _DEPS_MANAGER_VERSION ${_dm_file_version})
set_property(GLOBAL PROPERTY _DEPS_MANAGER_PATH "${CMAKE_CURRENT_LIST_FILE}")
set(_DEPS_MANAGER_LOADED TRUE)
set(DEPS_MANAGER_VERSION ${_dm_file_version})

include(FetchContent)

# User-facing defaults (cache, never FORCE-written by the manager).
set(DEPS_DEFAULT_MODE "auto" CACHE STRING "Dependency mode: auto, local, remote")
set(DEPS_LOCAL_ROOT "$ENV{HOME}/repos" CACHE PATH "Root of local checkouts (empty: none)")
set(DEPS_VENDOR_DIRS "vendor;external;third_party" CACHE STRING "Project directories searched for vendored deps")
set(DEPS_CMAKE_MIN_VERSION "" CACHE STRING "cmake_minimum_required version patched into fetched deps (empty: none)")
set(DEPS_DEFAULT_GIT_SHALLOW ON CACHE BOOL "Shallow-clone fetched deps by default")
set(DEPS_DEFAULT_GIT_PROGRESS ON CACHE BOOL "Show git progress for fetched deps by default")
set(DEPS_UPDATE OFF CACHE BOOL "Refresh already-fetched deps to their TAG's current commit at configure")

# ---------------------------------------------------------------------
# State lives in global properties (fresh every configure):
#   _DM:CURRENT                    the project whose deps_init() ran last
#   _DM:P:<project>:<key>          a project's settings and its dep list
#   _DM:D:<project>:<name>:<key>   a project's declaration of <name>
#   _DM:R:<name>:<key>             how <name> was resolved, and by whom
#   _DM:ALL                        every declared name
# ---------------------------------------------------------------------
function(_dm_set scope key value)
    set_property(GLOBAL PROPERTY "_DM:${scope}:${key}" "${value}")
endfunction()

function(_dm_get out scope key)
    get_property(v GLOBAL PROPERTY "_DM:${scope}:${key}")
    set(${out} "${v}" PARENT_SCOPE)
endfunction()

function(_dm_current out)
    get_property(p GLOBAL PROPERTY "_DM:CURRENT")
    if(NOT p)
        message(FATAL_ERROR "[DepsManager] call deps_init() before deps_add()/deps_resolve()")
    endif()
    set(${out} "${p}" PARENT_SCOPE)
endfunction()

function(_dm_version out)
    get_property(v GLOBAL PROPERTY _DEPS_MANAGER_VERSION)
    set(${out} "${v}" PARENT_SCOPE)
endfunction()

function(_dm_say project msg)
    _dm_get(quiet "P:${project}" QUIET)
    if(NOT quiet)
        message(STATUS "[DepsManager] ${msg}")
    endif()
endfunction()

# ============================================================================
# PUBLIC API
# ============================================================================

#[[
deps_init([QUIET] [LOCAL_ROOT path] [VENDOR_DIRS dirs...]
          [CMAKE_MIN_VERSION v] [DEFAULT_GIT_SHALLOW] [DEFAULT_GIT_PROGRESS]
          [SYMLINK_DIR path])

Begins this project's declarations.  Every setting is this project's own;
one not given takes the cache default (-D / environment).
]]
function(deps_init)
    set(options QUIET DEFAULT_GIT_SHALLOW DEFAULT_GIT_PROGRESS)
    set(oneValueArgs LOCAL_ROOT CMAKE_MIN_VERSION SYMLINK_DIR)
    set(multiValueArgs VENDOR_DIRS)
    cmake_parse_arguments(ARG "${options}" "${oneValueArgs}" "${multiValueArgs}" ${ARGN})

    set(project "${CMAKE_CURRENT_SOURCE_DIR}")
    set_property(GLOBAL PROPERTY "_DM:CURRENT" "${project}")
    set(scope "P:${project}")

    _dm_set("${scope}" QUIET "${ARG_QUIET}")

    if(DEFINED ENV{DEPS_LOCAL_ROOT})
        set(local_root "$ENV{DEPS_LOCAL_ROOT}")
    elseif(DEFINED ARG_LOCAL_ROOT)
        set(local_root "${ARG_LOCAL_ROOT}")
    else()
        set(local_root "${DEPS_LOCAL_ROOT}")
    endif()
    _dm_set("${scope}" LOCAL_ROOT "${local_root}")

    if(ARG_VENDOR_DIRS)
        _dm_set("${scope}" VENDOR_DIRS "${ARG_VENDOR_DIRS}")
    else()
        _dm_set("${scope}" VENDOR_DIRS "${DEPS_VENDOR_DIRS}")
    endif()

    if(DEFINED ARG_CMAKE_MIN_VERSION)
        _dm_set("${scope}" CMAKE_MIN_VERSION "${ARG_CMAKE_MIN_VERSION}")
    else()
        _dm_set("${scope}" CMAKE_MIN_VERSION "${DEPS_CMAKE_MIN_VERSION}")
    endif()

    # A flag given turns its setting on; a flag absent keeps the default
    # (it never turns the setting off for anyone).
    if(ARG_DEFAULT_GIT_SHALLOW)
        _dm_set("${scope}" GIT_SHALLOW ON)
    else()
        _dm_set("${scope}" GIT_SHALLOW "${DEPS_DEFAULT_GIT_SHALLOW}")
    endif()
    if(ARG_DEFAULT_GIT_PROGRESS)
        _dm_set("${scope}" GIT_PROGRESS ON)
    else()
        _dm_set("${scope}" GIT_PROGRESS "${DEPS_DEFAULT_GIT_PROGRESS}")
    endif()

    if(ARG_SYMLINK_DIR)
        _dm_set("${scope}" SYMLINK_DIR "${ARG_SYMLINK_DIR}")
    else()
        _dm_set("${scope}" SYMLINK_DIR "${project}/deps")
    endif()

    if(DEFINED ENV{DEPS_MODE})
        set(mode "$ENV{DEPS_MODE}")
    else()
        set(mode "${DEPS_DEFAULT_MODE}")
    endif()
    _dm_set("${scope}" MODE "${mode}")
    _dm_set("${scope}" DEPS "")
    _dm_set("${scope}" RESOLVED "")

    # Compatibility: projects that test this after deps_init().
    set(_DEPS_INITIALIZED TRUE PARENT_SCOPE)
    _dm_version(version)
    _dm_say("${project}" "v${version} for ${project} (mode=${mode}, local_root=${local_root})")
endfunction()

#[[
deps_add(name
    [GIT url] [TAG tag]              # TAG defaults to main
    [TARGETS t...]                   # targets it provides (an existing one
                                     # means an enclosing project built it)
    [OPTIONS k=v...]                 # variables set for this dependency only
    [CACHE_OPTIONS k=v...]           # cache entries (global; use sparingly)
    [MODE auto|local|remote|vendored] [LOCAL_PATH path]
    [SUBDIRECTORY dir]               # CMakeLists.txt below the checkout root
    [EXCLUDE_FROM_ALL] [NO_SYMLINK]
    [GIT_SHALLOW] [GIT_PROGRESS] [GIT_SUBMODULES_DISABLE]
    [PATCH_CMAKE_VERSION v]          # this dep's cmake_minimum_required patch
    [PATCH_SCRIPT file.cmake])       # run (cmake -P) on a fresh clone, with
                                     # DEPS_SOURCE_DIR set
COMPONENTS, GIT_SUBMODULES, GIT_SUBMODULES_SHALLOW and CREATE_SYMLINK are
accepted for compatibility and have no effect.
]]
function(deps_add name)
    set(options EXCLUDE_FROM_ALL GIT_SHALLOW GIT_PROGRESS GIT_SUBMODULES_DISABLE
                CREATE_SYMLINK NO_SYMLINK)
    set(oneValueArgs GIT TAG MODE LOCAL_PATH SUBDIRECTORY GIT_SUBMODULES_SHALLOW
                     PATCH_CMAKE_VERSION PATCH_SCRIPT)
    set(multiValueArgs TARGETS OPTIONS CACHE_OPTIONS COMPONENTS GIT_SUBMODULES)
    cmake_parse_arguments(ARG "${options}" "${oneValueArgs}" "${multiValueArgs}" ${ARGN})

    _dm_current(project)
    set(scope "D:${project}:${name}")

    foreach(opt IN LISTS ARG_OPTIONS ARG_CACHE_OPTIONS)
        if(NOT opt MATCHES "^[A-Za-z_][A-Za-z0-9_]*=")
            message(FATAL_ERROR "[DepsManager] ${name}: option '${opt}' is not NAME=value")
        endif()
    endforeach()

    if(NOT ARG_TAG)
        set(ARG_TAG main)
    endif()
    _dm_get(shallow "P:${project}" GIT_SHALLOW)
    _dm_get(progress "P:${project}" GIT_PROGRESS)
    if(ARG_GIT_SHALLOW)
        set(shallow ON)
    endif()
    if(ARG_GIT_PROGRESS)
        set(progress ON)
    endif()
    if(DEFINED ARG_PATCH_CMAKE_VERSION)
        set(patch_cmake "${ARG_PATCH_CMAKE_VERSION}")
    else()
        _dm_get(patch_cmake "P:${project}" CMAKE_MIN_VERSION)
    endif()
    set(patch_script "")
    if(ARG_PATCH_SCRIPT)
        get_filename_component(patch_script "${ARG_PATCH_SCRIPT}" ABSOLUTE
                               BASE_DIR "${project}")
    endif()

    foreach(key GIT TAG MODE LOCAL_PATH SUBDIRECTORY TARGETS OPTIONS CACHE_OPTIONS
                EXCLUDE_FROM_ALL GIT_SUBMODULES_DISABLE NO_SYMLINK)
        _dm_set("${scope}" ${key} "${ARG_${key}}")
    endforeach()
    _dm_set("${scope}" GIT_SHALLOW "${shallow}")
    _dm_set("${scope}" GIT_PROGRESS "${progress}")
    _dm_set("${scope}" PATCH_CMAKE_VERSION "${patch_cmake}")
    _dm_set("${scope}" PATCH_SCRIPT "${patch_script}")

    _dm_get(deps "P:${project}" DEPS)
    list(APPEND deps "${name}")
    list(REMOVE_DUPLICATES deps)
    _dm_set("P:${project}" DEPS "${deps}")
    set_property(GLOBAL APPEND PROPERTY "_DM:ALL" "${name}")

    _dm_say("${project}" "Declared: ${name}")
endfunction()

#[[
deps_resolve([QUIET])

Resolves the dependencies THIS project declared (see NESTING above), in
declaration order, and sets <name>_SOURCE_DIR for each in the caller.
]]
function(deps_resolve)
    # Every variable here is _dm_-prefixed: dependencies are added from
    # inside this call, and each inherits this scope's variables.
    cmake_parse_arguments(_dm_ARG "QUIET" "" "" ${ARGN})
    _dm_current(_dm_project)

    _dm_get(_dm_done "P:${_dm_project}" RESOLVED)
    if(_dm_done)
        message(WARNING "[DepsManager] ${_dm_project}: dependencies already resolved; skipping")
        return()
    endif()

    # Local overrides, in this scope so each resolution sees them.
    if(EXISTS "${_dm_project}/deps/.local.cmake")
        _dm_say("${_dm_project}" "Loading local overrides from ${_dm_project}/deps/.local.cmake")
        include("${_dm_project}/deps/.local.cmake")
    endif()

    _dm_get(_dm_deps "P:${_dm_project}" DEPS)
    list(LENGTH _dm_deps _dm_count)
    _dm_say("${_dm_project}" "Resolving ${_dm_count} dependencies for ${_dm_project}")

    foreach(_dm_dep IN LISTS _dm_deps)
        _dm_resolve_one("${_dm_project}" "${_dm_dep}")
        # A nested project's deps_init() moved CURRENT; it is ours again.
        set_property(GLOBAL PROPERTY "_DM:CURRENT" "${_dm_project}")
        _dm_get(_dm_src "R:${_dm_dep}" SOURCE_DIR)
        if(_dm_src)
            set(${_dm_dep}_SOURCE_DIR "${_dm_src}" PARENT_SCOPE)
        endif()
    endforeach()

    _dm_set("P:${_dm_project}" RESOLVED TRUE)
    set(_DEPS_RESOLVED TRUE PARENT_SCOPE)
    if(NOT _dm_ARG_QUIET)
        deps_status()
    endif()
endfunction()

#[[
deps_status()

Print every dependency resolved so far: its mode, source and the project
whose declaration was built.
]]
function(deps_status)
    get_property(all GLOBAL PROPERTY "_DM:ALL")
    list(REMOVE_DUPLICATES all)
    _dm_version(version)
    message(STATUS "[DepsManager] Dependency status (v${version}):")
    foreach(dep IN LISTS all)
        _dm_get(mode "R:${dep}" MODE)
        if(NOT mode)
            continue()
        endif()
        _dm_get(source "R:${dep}" SOURCE)
        _dm_get(by "R:${dep}" BY)
        get_filename_component(by_name "${by}" NAME)
        message(STATUS "[DepsManager]   ${dep}: ${mode} ${source} (declared by ${by_name})")
    endforeach()
endfunction()

#[[ deps_get_mode(name out): LOCAL, VENDORED, REMOTE or PROVIDED. ]]
function(deps_get_mode name output_var)
    _dm_get(v "R:${name}" MODE)
    set(${output_var} "${v}" PARENT_SCOPE)
endfunction()

#[[ deps_get_source(name out): the path, or url@tag, it was built from. ]]
function(deps_get_source name output_var)
    _dm_get(v "R:${name}" SOURCE)
    set(${output_var} "${v}" PARENT_SCOPE)
endfunction()

#[[ deps_is_local(name out): TRUE for a local or vendored source. ]]
function(deps_is_local name output_var)
    _dm_get(mode "R:${name}" MODE)
    if(mode STREQUAL "LOCAL" OR mode STREQUAL "VENDORED")
        set(${output_var} TRUE PARENT_SCOPE)
    else()
        set(${output_var} FALSE PARENT_SCOPE)
    endif()
endfunction()

#[[ deps_list(out): every dependency any project declared. ]]
function(deps_list output_var)
    get_property(all GLOBAL PROPERTY "_DM:ALL")
    list(REMOVE_DUPLICATES all)
    set(${output_var} "${all}" PARENT_SCOPE)
endfunction()

# ============================================================================
# RESOLUTION
# ============================================================================

# deps/<name> -> the source the build uses.  A dangling link is replaced;
# a link or checkout that names another copy is reported, never replaced.
function(_dm_link project name source)
    _dm_get(dir "P:${project}" SYMLINK_DIR)
    set(link "${dir}/${name}")
    if(IS_SYMLINK "${link}" AND NOT EXISTS "${link}")
        file(REMOVE "${link}")
    endif()
    if(EXISTS "${link}")
        file(REAL_PATH "${link}" linked)
        file(REAL_PATH "${source}" used)
        if(NOT linked STREQUAL used)
            message(WARNING
                "[DepsManager] ${link} is ${linked}, but ${name} is built from "
                "${used}: sources including ../deps/${name}/ read the other copy. "
                "Remove the link, or resolve ${name} to it.")
        endif()
        return()
    endif()
    file(MAKE_DIRECTORY "${dir}")
    file(CREATE_LINK "${source}" "${link}" SYMBOLIC)
    _dm_say("${project}" "Linked ${link} -> ${source}")
endfunction()

# Record how <name> was resolved (first resolution wins).
function(_dm_record name project mode source source_dir)
    _dm_set("R:${name}" BY "${project}")
    _dm_set("R:${name}" MODE "${mode}")
    _dm_set("R:${name}" SOURCE "${source}")
    _dm_set("R:${name}" SOURCE_DIR "${source_dir}")
    _dm_get(git "D:${project}:${name}" GIT)
    _dm_get(tag "D:${project}:${name}" TAG)
    _dm_set("R:${name}" GIT "${git}")
    _dm_set("R:${name}" TAG "${tag}")
endfunction()

# The local checkout <name> resolves to, or "".  The deps/<name> link a
# previous configure of THIS build made to its own fetched copy is not a
# local checkout: that dependency stays fetched (and DEPS_UPDATE applies).
function(_dm_find_local out project name)
    _dm_get(local_path "D:${project}:${name}" LOCAL_PATH)
    _dm_get(dir "P:${project}" SYMLINK_DIR)
    _dm_get(root "P:${project}" LOCAL_ROOT)
    set(candidates "${local_path}" "${dir}/${name}" "${project}/deps/${name}")
    if(root)
        list(APPEND candidates "${root}/${name}")
    endif()
    _dm_get(sub "D:${project}:${name}" SUBDIRECTORY)
    string(TOLOWER "${name}" lower)
    set(own_fetch "")
    if(EXISTS "${FETCHCONTENT_BASE_DIR}/${lower}-src")
        file(REAL_PATH "${FETCHCONTENT_BASE_DIR}/${lower}-src" own_fetch)
    endif()
    foreach(c IN LISTS candidates)
        if(c AND own_fetch AND EXISTS "${c}")
            file(REAL_PATH "${c}" real)
            if(real STREQUAL own_fetch)
                continue()
            endif()
        endif()
        if(c AND EXISTS "${c}/${sub}/CMakeLists.txt")
            set(${out} "${c}" PARENT_SCOPE)
            return()
        endif()
    endforeach()
    set(${out} "" PARENT_SCOPE)
endfunction()

# Split NAME=value into the variables named by kout and vout.
function(_dm_kv opt kout vout)
    string(FIND "${opt}" "=" eq)
    string(SUBSTRING "${opt}" 0 ${eq} k)
    math(EXPR vstart "${eq} + 1")
    string(SUBSTRING "${opt}" ${vstart} -1 v)
    set(${kout} "${k}" PARENT_SCOPE)
    set(${vout} "${v}" PARENT_SCOPE)
endfunction()

# Resolve one declaration.  The dependency is added from inside this
# function, so every variable set here is _dm_-prefixed except the
# declaration's own OPTIONS, which are the point.
function(_dm_resolve_one _dm_project _dm_name)
    string(TOUPPER "${_dm_name}" _dm_upper)
    string(TOLOWER "${_dm_name}" _dm_lower)
    foreach(_dm_key GIT TAG MODE TARGETS OPTIONS CACHE_OPTIONS SUBDIRECTORY
                    EXCLUDE_FROM_ALL GIT_SUBMODULES_DISABLE NO_SYMLINK GIT_SHALLOW
                    GIT_PROGRESS PATCH_CMAKE_VERSION PATCH_SCRIPT)
        _dm_get(_dm_${_dm_key} "D:${_dm_project}:${_dm_name}" ${_dm_key})
    endforeach()

    # ---- Already provided ------------------------------------------------
    _dm_get(_dm_by "R:${_dm_name}" BY)
    if(_dm_by)
        if(_dm_by STREQUAL _dm_project)
            return()
        endif()
        _dm_get(_dm_by_git "R:${_dm_name}" GIT)
        _dm_get(_dm_by_tag "R:${_dm_name}" TAG)
        if(_dm_GIT AND _dm_by_git AND
           (NOT _dm_GIT STREQUAL _dm_by_git OR NOT _dm_TAG STREQUAL _dm_by_tag))
            message(WARNING
                "[DepsManager] ${_dm_name}: ${_dm_project} declares "
                "${_dm_GIT}@${_dm_TAG}, but ${_dm_by} declared "
                "${_dm_by_git}@${_dm_by_tag} first; that one is built.")
        endif()
        _dm_get(_dm_src "R:${_dm_name}" SOURCE_DIR)
        _dm_say("${_dm_project}" "${_dm_name}: provided (resolved by ${_dm_by})")
        if(_dm_src AND NOT _dm_NO_SYMLINK)
            _dm_link("${_dm_project}" "${_dm_name}" "${_dm_src}")
        endif()
        return()
    endif()

    FetchContent_GetProperties(${_dm_name})
    set(_dm_provided_target "")
    set(_dm_probe ${_dm_TARGETS})
    if(NOT _dm_probe)
        set(_dm_probe ${_dm_name})
    endif()
    foreach(_dm_t IN LISTS _dm_probe)
        if(TARGET ${_dm_t})
            set(_dm_provided_target "${_dm_t}")
            break()
        endif()
    endforeach()
    if(${_dm_lower}_POPULATED OR _dm_provided_target)
        if(${_dm_lower}_POPULATED)
            set(_dm_src "${${_dm_lower}_SOURCE_DIR}")
            set(_dm_why "populated by FetchContent elsewhere")
        else()
            set(_dm_src "")
            set(_dm_why "target ${_dm_provided_target} already exists")
        endif()
        _dm_record("${_dm_name}" "${_dm_project}" PROVIDED "${_dm_why}" "${_dm_src}")
        _dm_say("${_dm_project}" "${_dm_name}: provided (${_dm_why})")
        if(_dm_src AND NOT _dm_NO_SYMLINK)
            _dm_link("${_dm_project}" "${_dm_name}" "${_dm_src}")
        endif()
        return()
    endif()

    # ---- Mode ------------------------------------------------------------
    _dm_get(_dm_mode "P:${_dm_project}" MODE)
    if(_dm_MODE)
        set(_dm_mode "${_dm_MODE}")
    endif()
    set(_dm_forced "")
    if(DEFINED ENV{DEPS_${_dm_upper}_PATH})
        set(_dm_forced "$ENV{DEPS_${_dm_upper}_PATH}")
    elseif(DEPS_${_dm_upper}_PATH)
        set(_dm_forced "${DEPS_${_dm_upper}_PATH}")
    elseif(FETCHCONTENT_SOURCE_DIR_${_dm_upper})
        set(_dm_forced "${FETCHCONTENT_SOURCE_DIR_${_dm_upper}}")
    endif()

    set(_dm_resolved "")
    set(_dm_root "")
    if(_dm_forced)
        if(NOT EXISTS "${_dm_forced}/${_dm_SUBDIRECTORY}/CMakeLists.txt")
            message(FATAL_ERROR "[DepsManager] ${_dm_name}: ${_dm_forced} holds no CMakeLists.txt")
        endif()
        set(_dm_resolved LOCAL)
        set(_dm_root "${_dm_forced}")
    elseif(_dm_mode STREQUAL "auto" OR _dm_mode STREQUAL "local")
        _dm_find_local(_dm_root "${_dm_project}" "${_dm_name}")
        if(_dm_root)
            set(_dm_resolved LOCAL)
        endif()
    endif()
    if(NOT _dm_resolved AND (_dm_mode STREQUAL "auto" OR _dm_mode STREQUAL "vendored"))
        _dm_get(_dm_vendor_dirs "P:${_dm_project}" VENDOR_DIRS)
        foreach(_dm_v IN LISTS _dm_vendor_dirs)
            if(EXISTS "${_dm_project}/${_dm_v}/${_dm_name}/${_dm_SUBDIRECTORY}/CMakeLists.txt")
                set(_dm_resolved VENDORED)
                set(_dm_root "${_dm_project}/${_dm_v}/${_dm_name}")
                break()
            endif()
        endforeach()
    endif()
    if(NOT _dm_resolved AND (_dm_mode STREQUAL "auto" OR _dm_mode STREQUAL "remote"))
        if(NOT _dm_GIT)
            message(FATAL_ERROR "[DepsManager] ${_dm_name}: no local source and no GIT url")
        endif()
        set(_dm_resolved REMOTE)
    endif()
    if(NOT _dm_resolved)
        message(FATAL_ERROR "[DepsManager] ${_dm_name}: not found (mode=${_dm_mode})")
    endif()

    # ---- Declare ---------------------------------------------------------
    set(_dm_extra "")
    if(_dm_SUBDIRECTORY)
        list(APPEND _dm_extra SOURCE_SUBDIR "${_dm_SUBDIRECTORY}")
    endif()
    if(_dm_EXCLUDE_FROM_ALL AND CMAKE_VERSION VERSION_GREATER_EQUAL 3.28)
        list(APPEND _dm_extra EXCLUDE_FROM_ALL)
    endif()

    if(_dm_resolved STREQUAL "REMOTE")
        set(_dm_source "${_dm_GIT}@${_dm_TAG}")
        set(_dm_src "${FETCHCONTENT_BASE_DIR}/${_dm_lower}-src")
        if(_dm_GIT_SHALLOW)
            _dm_fetch_script(_dm_script "${_dm_name}" "${_dm_src}")
            if(DEPS_UPDATE OR "$ENV{DEPS_UPDATE}")
                _dm_refresh("${_dm_name}" "${_dm_src}" "${_dm_TAG}")
            endif()
            FetchContent_Declare(${_dm_name}
                DOWNLOAD_COMMAND ${CMAKE_COMMAND} -P "${_dm_script}"
                SOURCE_DIR "${_dm_src}"
                UPDATE_DISCONNECTED TRUE
                ${_dm_extra})
        else()
            set(_dm_progress "")
            if(_dm_GIT_PROGRESS)
                set(_dm_progress GIT_PROGRESS TRUE)
            endif()
            FetchContent_Declare(${_dm_name}
                GIT_REPOSITORY "${_dm_GIT}"
                GIT_TAG "${_dm_TAG}"
                ${_dm_progress}
                SOURCE_DIR "${_dm_src}"
                UPDATE_DISCONNECTED TRUE
                ${_dm_extra})
        endif()
    else()
        set(_dm_source "${_dm_root}")
        set(_dm_src "${_dm_root}")
        FetchContent_Declare(${_dm_name} SOURCE_DIR "${_dm_root}" ${_dm_extra})
    endif()
    _dm_say("${_dm_project}" "${_dm_name}: ${_dm_resolved} -> ${_dm_source}")

    # Recorded before it is added, so a nested project that declares the
    # same name sees it as provided.
    _dm_record("${_dm_name}" "${_dm_project}" "${_dm_resolved}" "${_dm_source}" "${_dm_src}")

    # ---- Options: this dependency's scope only ---------------------------
    set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
    set(CMAKE_POLICY_DEFAULT_CMP0126 NEW)
    foreach(_dm_opt IN LISTS _dm_OPTIONS)
        _dm_kv("${_dm_opt}" _dm_k _dm_v)
        set(${_dm_k} "${_dm_v}")
        _dm_say("${_dm_project}" "${_dm_name}: ${_dm_k}=${_dm_v}")
    endforeach()
    foreach(_dm_opt IN LISTS _dm_CACHE_OPTIONS)
        _dm_kv("${_dm_opt}" _dm_k _dm_v)
        set(${_dm_k} "${_dm_v}" CACHE STRING "" FORCE)
        _dm_say("${_dm_project}" "${_dm_name}: ${_dm_k}=${_dm_v} (cache)")
    endforeach()

    FetchContent_MakeAvailable(${_dm_name})
    set_property(GLOBAL PROPERTY "_DM:CURRENT" "${_dm_project}")

    if(NOT _dm_NO_SYMLINK)
        _dm_link("${_dm_project}" "${_dm_name}" "${_dm_src}")
    endif()
endfunction()

# The cmake -P script that shallow-clones <name> into <src> (FetchContent's
# own GIT_SHALLOW adds --no-single-branch), then initialises submodules,
# patches cmake_minimum_required and runs the declaration's PATCH_SCRIPT.
# Reads the caller's _dm_GIT, _dm_TAG, _dm_GIT_SUBMODULES_DISABLE,
# _dm_PATCH_CMAKE_VERSION and _dm_PATCH_SCRIPT.
function(_dm_fetch_script out name src)
    string(TOLOWER "${name}" lower)
    set(script "${FETCHCONTENT_BASE_DIR}/${lower}-download.cmake")
    set(submodules ON)
    if(_dm_GIT_SUBMODULES_DISABLE)
        set(submodules OFF)
    endif()
    _dm_version(version)
    file(WRITE "${script}" "
# Generated by DepsManager v${version}: shallow clone of ${name}
if(NOT EXISTS \"${src}/.git\" AND NOT EXISTS \"${src}/CMakeLists.txt\")
    find_program(GIT_EXECUTABLE git REQUIRED)
    message(STATUS \"[DepsManager] cloning ${_dm_GIT} @ ${_dm_TAG}\")
    execute_process(
        COMMAND \${GIT_EXECUTABLE} clone --depth 1 --single-branch --branch \"${_dm_TAG}\" --no-tags \"${_dm_GIT}\" \"${src}\"
        RESULT_VARIABLE rc ERROR_VARIABLE err)
    if(NOT rc EQUAL 0)
        message(FATAL_ERROR \"[DepsManager] cloning ${name} failed: \${err}\")
    endif()
    if(${submodules})
        execute_process(
            COMMAND \${GIT_EXECUTABLE} submodule update --init --recursive --depth 1 --recommend-shallow
            WORKING_DIRECTORY \"${src}\" RESULT_VARIABLE rc ERROR_VARIABLE err)
        if(NOT rc EQUAL 0)
            message(WARNING \"[DepsManager] submodules of ${name}: \${err}\")
        endif()
    endif()
    set(patch_version \"${_dm_PATCH_CMAKE_VERSION}\")
    if(patch_version)
        file(GLOB_RECURSE cmake_files \"${src}/CMakeLists.txt\")
        foreach(f IN LISTS cmake_files)
            file(READ \"\${f}\" content)
            string(REGEX REPLACE \"cmake_minimum_required\\\\(VERSION [0-9]+\\\\.[0-9]+\\\\.?[0-9]*\"
                   \"cmake_minimum_required(VERSION \${patch_version}\" patched \"\${content}\")
            if(NOT content STREQUAL patched)
                file(WRITE \"\${f}\" \"\${patched}\")
            endif()
        endforeach()
    endif()
    set(DEPS_SOURCE_DIR \"${src}\")
    if(EXISTS \"${_dm_PATCH_SCRIPT}\")
        include(\"${_dm_PATCH_SCRIPT}\")
    endif()
    # Legacy: mbedtls's tf-psa-crypto writes doxygen files into its source
    # tree.  Kept until its declaring project passes a PATCH_SCRIPT.
    if(\"${name}\" STREQUAL \"mbedtls\" AND EXISTS \"${src}/tf-psa-crypto/CMakeLists.txt\")
        file(READ \"${src}/tf-psa-crypto/CMakeLists.txt\" c)
        string(REPLACE \"set(version_number_files\\n        doxygen/input/doc_mainpage.h\\n        doxygen/tfpsacrypto.doxyfile)\"
               \"set(version_number_files) # Disabled by DepsManager\" p \"\${c}\")
        if(NOT c STREQUAL p)
            file(WRITE \"${src}/tf-psa-crypto/CMakeLists.txt\" \"\${p}\")
        endif()
    endif()
endif()
")
    set(${out} "${script}" PARENT_SCOPE)
endfunction()

# DEPS_UPDATE: move an existing shallow clone to <tag>'s current commit.
function(_dm_refresh name src tag)
    if(NOT EXISTS "${src}/.git")
        return()
    endif()
    find_program(GIT_EXECUTABLE git REQUIRED)
    execute_process(
        COMMAND ${GIT_EXECUTABLE} fetch --depth 1 origin "${tag}"
        WORKING_DIRECTORY "${src}" RESULT_VARIABLE rc ERROR_VARIABLE err)
    if(NOT rc EQUAL 0)
        message(WARNING "[DepsManager] ${name}: refresh failed: ${err}")
        return()
    endif()
    execute_process(
        COMMAND ${GIT_EXECUTABLE} reset --hard FETCH_HEAD
        WORKING_DIRECTORY "${src}" OUTPUT_QUIET)
    message(STATUS "[DepsManager] ${name}: refreshed to ${tag}")
endfunction()
