cmake_minimum_required(VERSION 3.26)   # HDF5 2.x needs 3.26

project(
  parallel-imaris-writer
  VERSION 1.5.0
  LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED True)

# Release unless another build type is given. CMAKE_CXX_FLAGS and CMAKE_C_FLAGS are left to the user
# (-DCMAKE_CXX_FLAGS=... reaches everything built here); the dependencies build with their own flags.
get_property(PIW_MULTI_CONFIG GLOBAL PROPERTY GENERATOR_IS_MULTI_CONFIG)
if(NOT CMAKE_BUILD_TYPE AND NOT PIW_MULTI_CONFIG)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type: Release (default), RelWithDebInfo, Debug or MinSizeRel" FORCE)
endif()

include(GNUInstallDirs)
include(FetchContent)

# For all C and C++ code built here, the fetched dependencies included (so set before they are added):
# * -ffp-contract=off: GCC fuses multiply-adds where the CPU has FMA (arm64), which moves the display
#   range ImarisWriter derives from a Gauss-filtered histogram, so an ARM build wrote another ColorRange
#   and thumbnail than an x86-64 one.
# * -ffile-prefix-map: the source and build folders are recorded as "." in __FILE__ (assertions and
#   messages of HDF5, libtiff, blosc and the like) and in debug information, so the binaries carry no
#   absolute path of the machine that built them (checked by the releaseFolder test). The build folder
#   comes last: where it is inside the source folder, its own mapping is the one that applies.
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  add_compile_options(-ffp-contract=off
                      "-ffile-prefix-map=${CMAKE_SOURCE_DIR}=."
                      "-ffile-prefix-map=${CMAKE_BINARY_DIR}=.")
  # (and the dependencies' folder where FETCHCONTENT_BASE_DIR puts it outside the build folder)
  string(FIND "${FETCHCONTENT_BASE_DIR}/" "${CMAKE_BINARY_DIR}/" PIW_DEPS_IN_BUILD)
  if(NOT PIW_DEPS_IN_BUILD EQUAL 0)
    add_compile_options("-ffile-prefix-map=${FETCHCONTENT_BASE_DIR}=.")
  endif()
endif()

# Compiler warnings for this project's own code (piw_warnings(<target>)), not for the dependencies.
function(piw_warnings target)
  if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(${target} PRIVATE -Wall -Wextra)
  endif()
endfunction()

# Sanitizer builds, for testing only (off by default). -DPIW_SANITIZE=address (AddressSanitizer,
# with LeakSanitizer) or -DPIW_SANITIZE=thread (ThreadSanitizer) compiles and links everything built
# here -- this project, ImarisWriter and the fetched dependencies, C and C++ -- with
# -fsanitize=<value>, frame pointers and debug info. Use a fresh build directory and
# CMAKE_BUILD_TYPE=RelWithDebInfo, then build and run ctest as usual; never ship such a build.
set(PIW_SANITIZE "" CACHE STRING "Build with -fsanitize=<value> (address or thread) for testing; empty: off")
if(PIW_SANITIZE)
  add_compile_options(-fsanitize=${PIW_SANITIZE} -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=${PIW_SANITIZE})
  message(STATUS "PIW_SANITIZE: building everything with -fsanitize=${PIW_SANITIZE} (testing only)")
endif()

# Build the fetched static deps with position-independent code so they can be
# linked into our (shared) libraries and the executable.
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Everything we fetch is linked statically except the two abc libraries below,
# which are declared SHARED explicitly and are therefore unaffected by this.
set(BUILD_SHARED_LIBS OFF)

# Set the RPATH so the executable finds the shared libraries shipped next to it.
# Flat layout: everything lives in one folder. macOS uses @loader_path, not $ORIGIN.
if(APPLE)
  set(CMAKE_INSTALL_RPATH "@loader_path")
else()
  set(CMAKE_INSTALL_RPATH "$ORIGIN")
endif()
# Bake that RPATH into the binaries as they are built (not only at install time), so
# the executable/libraries are relocatable straight out of the build tree. A compiler can
# add its own library folder to it (GCC installations that link -rpath <their lib64>);
# the `release` target below sets the staged copies' RPATH to exactly $ORIGIN / @loader_path.
set(CMAKE_BUILD_WITH_INSTALL_RPATH ON)

# OpenMP is required for C++ only (main.cpp and the abc libraries use it; the C
# deps do not, and requiring it for C would break Apple Clang's C compiler).
find_package(OpenMP REQUIRED COMPONENTS CXX)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# zlib -- one in-tree build shared by this project's own code, ImarisWriter and libtiff (inside cpp-tiff).
# Declaring it here first means cpp-tiff's own FetchContent(zlib) deduplicates to this one instead of
# creating a second, conflicting zlibstatic target; cpp-tiff pins 1.3.1 itself and gets 1.4 here.
# cpp-zarr (1.9.0) does not use it: it compiles zlib-ng 2.0.7 from c-blosc2's sources into a static library
# of its own (zlibngstaticCPPZARR) for c-blosc, c-blosc2 and itself, makes no target under a name of zlib's,
# and reads and sets no zlib cache entry, so nothing here is set for it.
# zlib 1.4's CMake (rewritten in 1.3.1.2, continued in 1.3.2) builds a shared "zlib" target and its
# tests unless told not to. The shared target would also make the global alias ZLIB::ZLIB, which FindZLIB then
# leaves in place, and libtiff would link the shared zlib: only the static one may exist.
# (SKIP_INSTALL_ALL and ZLIB_BUILD_EXAMPLES, which 1.3.1 read, are gone; cpp-tiff sets them itself.)
# ---------------------------------------------------------------------------
set(ZLIB_BUILD_SHARED  OFF CACHE BOOL "" FORCE)
set(ZLIB_BUILD_STATIC  ON  CACHE BOOL "" FORCE)
set(ZLIB_BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(ZLIB_INSTALL       OFF CACHE BOOL "" FORCE)
FetchContent_Declare(zlib
    URL      https://github.com/madler/zlib/releases/download/v1.4/zlib-1.4.tar.gz
             https://zlib.net/fossils/zlib-1.4.tar.gz
             https://sources.voidlinux.org/zlib-1.4/zlib-1.4.tar.gz
    URL_HASH SHA256=02dd159783677a749c04adbdd02b55b8a2bcc7e054f51b76b549199a916ad584
)
# zlib's CMake writes zconf.h.cmakein (and from it zconf.h) only while the cached ZLIB_CONF_WRITTEN is unset, so a
# build folder reused across a zlib version change would keep the old version's header: unset it every configure.
unset(ZLIB_CONF_WRITTEN CACHE)
FetchContent_MakeAvailable(zlib)
if(TARGET zlib)
  message(FATAL_ERROR "zlib's shared library target exists (ZLIB_BUILD_SHARED): libtiff would link it")
endif()
set_property(TARGET zlibstatic PROPERTY POSITION_INDEPENDENT_CODE ON)
if(WIN32)
  # zlib 1.4 names its MinGW archive libzs.a (1.3.1: libzlibstatic.a), and libzsd.a in a Debug
  # build. cpp-tiff 1.9.0 links ${zlib_BINARY_DIR}/libzlibstatic.a by path (its ZLIB_STATIC_NAME), so
  # keep that name; this goes once cpp-tiff links the zlibstatic target instead of the file.
  set_target_properties(zlibstatic PROPERTIES ARCHIVE_OUTPUT_NAME zlibstatic DEBUG_POSTFIX "")
endif()
# cpp-tiff points libtiff's FindZLIB at this zlib itself (ZLIB_INCLUDE_DIR, both dirs, since zconf.h is
# generated into the binary dir, and ZLIB_LIBRARY, forced just before libtiff). (1.4 no longer
# renames the source dir's zconf.h, and zlib.h includes it as "zconf.h", so code outside zlib's own
# build reads that one; with the _LARGEFILE64_SOURCE=1 zlibstatic passes on (Linux), MinGW's 32-bit off_t,
# or on macOS, where HAVE_OFF64_T is false so no such define is passed but long and off_t are both 64-bit,
# it gives the same types as the generated one, z_off_t of crc32_combine included.)

# ---------------------------------------------------------------------------
# lz4 -- ImarisWriter registers an HDF5 LZ4 filter (bpH5LZ4) and links liblz4.
# ---------------------------------------------------------------------------
set(LZ4_BUILD_CLI OFF CACHE BOOL "" FORCE)
FetchContent_Declare(lz4
    URL      https://github.com/lz4/lz4/releases/download/v1.10.0/lz4-1.10.0.tar.gz
    URL_HASH SHA256=537512904744b35e232912055ccf8ec66d768639ff3abe5788d90d792ec5f48b
    SOURCE_SUBDIR build/cmake
)
FetchContent_MakeAvailable(lz4)
set(LZ4_INCLUDE_DIR "${lz4_SOURCE_DIR}/lib")

# ---------------------------------------------------------------------------
# HDF5 -- core C library only. ImarisWriter uses core H5Dwrite_chunk (no
# high-level lib). Built without zlib/szip: this tool only ever writes with LZ4
# (eCompressionAlgorithmLShuffleLZ4), and H5Pset_deflate still links fine without
# the deflate filter -- so we skip the fragile "point HDF5 at an in-tree zlib" wiring.
# ---------------------------------------------------------------------------
set(HDF5_ENABLE_ZLIB_SUPPORT OFF CACHE BOOL "" FORCE)
set(HDF5_ENABLE_SZIP_SUPPORT  OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_HL_LIB   OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_CPP_LIB  OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_FORTRAN  OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_JAVA     OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_TOOLS    OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(HDF5_BUILD_UTILS    OFF CACHE BOOL "" FORCE)
set(BUILD_TESTING       OFF CACHE BOOL "" FORCE)
# HDF5's _Float16 support uses FLT16_MAX, which GCC 15's MinGW headers don't define
# (the HDF5 build fails); the .ims files never store 16-bit floats.
set(HDF5_ENABLE_NONSTANDARD_FEATURE_FLOAT16 OFF CACHE BOOL "" FORCE)
# Without thread support, as 1.14 was built: with it, HDF5 2.3 keeps one error stack per thread, while
# ImarisWriter turns HDF5's error printing off once, on the thread that creates the converter, and writes
# from its writer thread (which probes for each dataset with H5Dopen first), so every probe would print
# HDF5-DIAG text. PIW calls HDF5 from one thread at a time, as before.
set(HDF5_ENABLE_THREADS OFF CACHE BOOL "" FORCE)
FetchContent_Declare(hdf5
    URL      https://github.com/HDFGroup/hdf5/releases/download/2.3.0/hdf5-2.3.0.tar.gz
    URL_HASH SHA256=cd462ef0578927ae75f9e010a806b0dd28f19152db2abf6919cb94f9d5b9b8b0
)
FetchContent_MakeAvailable(hdf5)
# HDF5's config/CacheURLs.cmake caches ZLIB_VERSION "1.3.2", which libtiff's FindZLIB would report for PIW's zlib.
unset(ZLIB_VERSION CACHE)
# HDF5 compiles its configure summary into every binary that links it (H5build_settings.c, printed
# when a program's HDF5 headers and library disagree); the compilers' absolute paths in it are
# replaced by their file names.
set(PIW_H5_SETTINGS "${hdf5_BINARY_DIR}/src/H5build_settings.c")
if(EXISTS "${PIW_H5_SETTINGS}")
  file(READ "${PIW_H5_SETTINGS}" PIW_TEXT)
  set(PIW_NEW_TEXT "${PIW_TEXT}")
  foreach(PIW_C IN ITEMS "${CMAKE_C_COMPILER}" "${CMAKE_CXX_COMPILER}")
    if(PIW_C)
      get_filename_component(PIW_NAME "${PIW_C}" NAME)
      string(REPLACE "${PIW_C}" "${PIW_NAME}" PIW_NEW_TEXT "${PIW_NEW_TEXT}")
    endif()
  endforeach()
  if(NOT PIW_NEW_TEXT STREQUAL PIW_TEXT)
    file(WRITE "${PIW_H5_SETTINGS}" "${PIW_NEW_TEXT}")
  endif()
else()
  message(WARNING "${PIW_H5_SETTINGS} not found: HDF5's configure summary keeps the compilers' paths")
endif()

# ---------------------------------------------------------------------------
# cpp-tiff and cpp-zarr -- your reader libraries, built as libcppTiff/libcppZarr.
# Pinned to release tags for reproducibility; bump the GIT_TAGs to pick up new
# versions. cpp-tiff v1.5.1+ carries the Z-range readTiffParallelWrapper overload
# the -C block feature needs.
# ---------------------------------------------------------------------------
# The two libraries link their C++ runtime (libstdc++), LZ4, zlib, blosc, zstd and libtiff
# statically, and up to 1.7.3 exported all of it (1.8.0 keeps the C++ runtime private by default, and
# on Linux cpp-tiff 1.8.1 and later its zstd, libdeflate and zlib too; cpp-tiff still exports the libtiff API,
# and on macOS and Windows both export zstd's). Built here they export only
# their own API (piw_reader_exports below), and every program and library of this project brings
# its own runtime, LZ4 and zlib (piw_link_like_executable): none of them binds a symbol of these
# to a reader library. Bound to the readers' copies, a program ran two C++ runtimes at once (on
# macOS iostreams, locales and std::filesystem copies aborted silently), and the LZ4 compressing
# every .ims chunk was whichever one cpp-zarr bundled. tests/runtime_isolation.cmake checks it.
# CPPTIFF_PRIVATE_RUNTIME and CPPZARR_PRIVATE_RUNTIME, the libraries' own switches for this (on by
# default since 1.8.0: a version script on Linux, an unexported-symbols list on macOS), are off:
# piw_reader_exports gives both readers a version script and an exported-symbols list of its own,
# which keep the runtime private already, and a second one fails the link (GNU ld: "anonymous
# version tag cannot be combined with other version tags"; ld64 refuses an exported- and an
# unexported-symbols list together). Windows ignores both. What cpp-tiff 1.9.0 adds on Linux
# whatever its switch says, --exclude-libs for its zstd, libdeflate and zlib archives, is no version
# script and goes with ours (whose --exclude-libs,ALL covers those archives already).
# zstd: each library links one zstd 1.6.0 of its own, built from zstd's release tarball, which each fetches under a
# FetchContent name of its own: cpp-tiff 1.9.0 as "zstd" (libzstd.a for libtiff, with zstd's own CMake), cpp-zarr
# 1.9.0 as "cppzarr_zstd" (zstdstaticCPPZARR for c-blosc, c-blosc2 and itself; its configure stops if they are not
# zstd 1.6.0, or if either blosc library would compile its bundled zstd or take another). cpp-zarr 1.9.0 also
# sets no BUILD_*, ZSTD_* or PREFER_EXTERNAL_ZSTD cache entry, so the order of the two below no longer
# matters for zstd (built in either order, this file passed its tests, with readers of the same imports and
# exports); cpp-tiff stays first, as before. This file sets
# none of the blosc, zstd or zlib options. (zlib: cpp-tiff forces ZLIB_INCLUDE_DIR and ZLIB_LIBRARY to the zlib
# above; cpp-zarr 1.9.0 reads no zlib cache entry and searches for no zlib, and its configure stops if c-blosc or
# c-blosc2 would compile, link or include a zlib or LZ4 other than its own.)
set(CPPTIFF_PRIVATE_RUNTIME OFF CACHE BOOL "" FORCE)
set(CPPZARR_PRIVATE_RUNTIME OFF CACHE BOOL "" FORCE)
FetchContent_Declare(cpptiff
    GIT_REPOSITORY https://github.com/abcucberkeley/cpp-tiff.git
    GIT_TAG        v1.9.0
)
FetchContent_Declare(cppzarr
    GIT_REPOSITORY https://github.com/abcucberkeley/cpp-zarr.git
    GIT_TAG        v1.9.0
)
FetchContent_MakeAvailable(cpptiff cppzarr)

# Windows (MinGW): ld exports every global symbol of a DLL but those of the archives --exclude-libs
# names. Not ALL: under CMake's Makefile generators ("MinGW Makefiles", "MSYS Makefiles"; not Ninja)
# a DLL's own objects are linked from an archive too (<target>.dir/objects.a, CMake's Windows-GNU
# rules), and ALL took them as well: the readers exported nothing. Named instead: every static archive
# the target links, as the linker matches them (the file name, no folder), found from its link
# libraries and theirs (this build's static libraries by $<TARGET_FILE_NAME:...>, archives named by
# path or name, -l<name>), so that a dependency a newer cpp-tiff or cpp-zarr adds is excluded too;
# and the compiler's runtime archives (its implicit libraries; libgcc_eh, the unwinder -static-libgcc
# links, which ld's default exclusions leave exported, and libsupc++). An archive named but not linked
# changes nothing.
# piw_genex_value(<$<condition:value>> <out>): the value, whatever the condition (an archive excluded
# that a configuration does not link changes nothing).
function(piw_genex_value item out)
    set(${out} "" PARENT_SCOPE)
    string(LENGTH "${item}" n)
    math(EXPR last "${n} - 2")
    if(last LESS 2)
        return()
    endif()
    set(depth 0)
    set(prev "")
    foreach(i RANGE 2 ${last})
        string(SUBSTRING "${item}" ${i} 1 c)
        if(prev STREQUAL "$" AND c STREQUAL "<")
            math(EXPR depth "${depth} + 1")
        elseif(c STREQUAL ">" AND depth GREATER 0)
            math(EXPR depth "${depth} - 1")
        elseif(c STREQUAL ":" AND depth EQUAL 0)
            math(EXPR start "${i} + 1")
            math(EXPR len "${n} - 1 - ${start}")
            string(SUBSTRING "${item}" ${start} ${len} value)
            set(${out} "${value}" PARENT_SCOPE)
            return()
        endif()
        set(prev "${c}")
    endforeach()
endfunction()
# piw_static_archives(<target> <out>): the file names of the static archives <target> links.
function(piw_static_archives target out)
    set(archives libgcc_eh.a libsupc++.a)
    set(todo ${CMAKE_C_IMPLICIT_LINK_LIBRARIES} ${CMAKE_CXX_IMPLICIT_LINK_LIBRARIES})
    get_target_property(libs ${target} LINK_LIBRARIES)
    if(libs)
        list(APPEND todo ${libs})
    endif()
    set(seen "")
    while(todo)
        list(POP_FRONT todo item)
        set(conditional FALSE)
        while(item MATCHES "^\\$<.*>$")
            piw_genex_value("${item}" item)
            set(conditional TRUE)
        endwhile()
        # (::@(<directory>): the directory marks of a target_link_libraries called from another one)
        if(item STREQUAL "" OR item MATCHES "^::@" OR item IN_LIST seen)
            continue()
        endif()
        list(APPEND seen "${item}")
        if(TARGET "${item}")
            get_target_property(real "${item}" ALIASED_TARGET)
            if(NOT real)
                set(real "${item}")
            endif()
            get_target_property(type "${real}" TYPE)
            get_target_property(imported "${real}" IMPORTED)
            if(imported AND NOT type STREQUAL "INTERFACE_LIBRARY")
                # (its files, every configuration's: the archives among them by the rules below)
                get_target_property(location "${real}" IMPORTED_LOCATION)
                if(location)
                    list(APPEND todo "${location}")
                endif()
                get_target_property(configs "${real}" IMPORTED_CONFIGURATIONS)
                foreach(config IN LISTS configs)
                    string(TOUPPER "${config}" config)
                    get_target_property(location "${real}" IMPORTED_LOCATION_${config})
                    if(location)
                        list(APPEND todo "${location}")
                    endif()
                endforeach()
            elseif(type STREQUAL "STATIC_LIBRARY")
                list(APPEND archives "$<TARGET_FILE_NAME:${real}>")
            endif()
            get_target_property(deps "${real}" INTERFACE_LINK_LIBRARIES)
            if(deps)
                list(APPEND todo ${deps})
            endif()
        elseif(item MATCHES "^-l:(.+)$")
            list(APPEND archives "${CMAKE_MATCH_1}")
        elseif(item MATCHES "^-l(.+)$")
            list(APPEND archives "lib${CMAKE_MATCH_1}.a")
        elseif(item MATCHES "^-")
            # (a linker flag: -static-libstdc++, -pthread, ...)
        elseif(item MATCHES "\\.a$")
            get_filename_component(name "${item}" NAME)
            list(APPEND archives "${name}")
        elseif(item MATCHES "::|[$<>]")
            # An imported target of a find module, made in a dependency's directory and not visible
            # here: its library as the module caches it (ZLIB::ZLIB: ZLIB_LIBRARY). One of a condition
            # need not exist (MPI::MPI_C of a HDF5 without MPI).
            set(found "")
            if(item MATCHES "^([A-Za-z0-9_]+)::")
                set(found ${${CMAKE_MATCH_1}_LIBRARY} ${${CMAKE_MATCH_1}_LIBRARY_RELEASE})
            endif()
            if(found)
                list(APPEND todo ${found})
            elseif(NOT conditional)
                message(WARNING "${target}: the link library ${item} is not a target here: the symbols "
                    "of its static libraries may be exported (piw_static_archives)")
            endif()
        elseif(NOT item MATCHES "[/\\\\.]")
            # (a library's name: kernel32, gcc)
            list(APPEND archives "lib${item}.a")
        endif()
    endwhile()
    list(REMOVE_DUPLICATES archives)
    set(${out} "${archives}" PARENT_SCOPE)
endfunction()
# piw_static_exports_off(<target>): no symbol of the static archives <target> links exported
# (Windows; ld takes the names separated by ":" -- a "," would end -Wl's argument).
function(piw_static_exports_off target)
    piw_static_archives(${target} archives)
    string(REPLACE ";" ":" archives "${archives}")
    target_link_options(${target} PRIVATE "-Wl,--exclude-libs,${archives}")
endfunction()

# The readers' exports: their API alone, the functions of the global namespace (_Z<length><name>...,
# all of cpp-tiff's and cpp-zarr's, listed by the length's first digit to keep to plain * patterns)
# and cpp-zarr's zarr class; the template code of namespace std and
# nlohmann/json their own objects instantiate is left out too (it keeps default visibility whatever
# -fvisibility says). Linux: no symbol of a static library exported (--exclude-libs,ALL) and a
# version script; macOS: an exported-symbols list (Mach-O names have one more leading underscore).
# Windows (MinGW, which exports every global symbol of a DLL): no symbol of a static library
# exported (piw_static_exports_off); the DLLs' own template instantiations stay exported, but nothing
# of ours imports them.
set(PIW_READER_API _Z1* _Z2* _Z3* _Z4* _Z5* _Z6* _Z7* _Z8* _Z9* _ZN4zarr* _ZNK4zarr*)
function(piw_reader_exports target)
    if(WIN32)
        piw_static_exports_off(${target})
        return()
    endif()
    if(APPLE)
        list(TRANSFORM PIW_READER_API PREPEND "_" OUTPUT_VARIABLE syms)
        string(REPLACE ";" "\n" text "${syms}")
        set(file "${CMAKE_CURRENT_BINARY_DIR}/${target}.exports")
        file(WRITE "${file}" "${text}\n")
        target_link_options(${target} PRIVATE "LINKER:-exported_symbols_list,${file}")
    else()
        string(REPLACE ";" "; " text "${PIW_READER_API}")
        set(file "${CMAKE_CURRENT_BINARY_DIR}/${target}.map")
        file(WRITE "${file}" "{\n  global: ${text};\n  local: *;\n};\n")
        # (__cxa_pure_virtual: see piw_link_like_executable)
        target_link_options(${target} PRIVATE -Wl,--exclude-libs,ALL "-Wl,--version-script=${file}"
                            -Wl,--undefined=__cxa_pure_virtual)
    endif()
    set_property(TARGET ${target} APPEND PROPERTY LINK_DEPENDS "${file}")
endfunction()
piw_reader_exports(cppTiff_shared)
piw_reader_exports(cppZarr_shared)
# Windows: the build stops at the readers, with one clear error, when a DLL exports none of its API
# (rather than with undefined references in every program linked to it); every program and the
# Python package's library wait for this check (piw_link_like_executable). runtimeIsolation checks
# the same on every system.
if(WIN32 AND CMAKE_OBJDUMP)
    set(PIW_READER_API_STAMP "${CMAKE_CURRENT_BINARY_DIR}/reader_api.stamp")
    set(PIW_READER_API_CHECK ${CMAKE_COMMAND} -DPLATFORM=${CMAKE_SYSTEM_NAME} "-DNM=${CMAKE_NM}"
        "-DOBJDUMP=${CMAKE_OBJDUMP}" -DBINARIES= -DAPI_ONLY=ON)
    set(PIW_ISOLATION_SCRIPT ${CMAKE_CURRENT_SOURCE_DIR}/tests/runtime_isolation.cmake)
    add_custom_command(OUTPUT "${PIW_READER_API_STAMP}"
        COMMAND ${PIW_READER_API_CHECK} "-DREADERS=$<TARGET_FILE:cppTiff_shared>" -P ${PIW_ISOLATION_SCRIPT}
        COMMAND ${PIW_READER_API_CHECK} "-DREADERS=$<TARGET_FILE:cppZarr_shared>" -P ${PIW_ISOLATION_SCRIPT}
        COMMAND ${CMAKE_COMMAND} -E touch "${PIW_READER_API_STAMP}"
        DEPENDS cppTiff_shared cppZarr_shared ${PIW_ISOLATION_SCRIPT}
        COMMENT "Checking the exports of libcppTiff and libcppZarr"
        VERBATIM)
    add_custom_target(piw_reader_api DEPENDS "${PIW_READER_API_STAMP}")
endif()

# ---------------------------------------------------------------------------
# ImarisWriter -- fetched but NOT configured with its own CMakeLists (which does
# find_package(HDF5/ZLIB/LZ4 REQUIRED) and fights FetchContent). Pointing
# SOURCE_SUBDIR at a headers-only dir makes MakeAvailable populate the source
# without calling add_subdirectory; we then compile it ourselves below.
# ---------------------------------------------------------------------------
FetchContent_Declare(imariswriter
    GIT_REPOSITORY https://github.com/imaris/ImarisWriter.git
    GIT_TAG        b128e6e7d1a147261e9d5caf24ebc6b5c9c63779
    SOURCE_SUBDIR  interfaceC
)
FetchContent_MakeAvailable(imariswriter)

# A few ImarisWriter files are replaced by modified copies kept in third_party/imariswriter/
# (a failed write ends the conversion with an error instead of hanging it; the README there
# lists every change). ImarisWriter is compiled from a copy of the fetched tree with those
# files in place; configuring stops if a fetched file is not the one its override was made from.
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/imariswriter_overrides.cmake)
piw_imariswriter_tree("${imariswriter_SOURCE_DIR}" IW_DIR IW_SRCS)

add_library(ImarisWriter_static STATIC ${IW_SRCS})
# ImarisWriter is C++14; keep it isolated from the C++11 used for the rest.
set_target_properties(ImarisWriter_static PROPERTIES CXX_STANDARD 14 CXX_STANDARD_REQUIRED ON)
# We link ImarisWriter statically, but its C interface header defaults to
# __declspec(dllimport) on Windows -- which makes MinGW look for __imp_* symbols that
# a static lib doesn't have. EXPORT_IMARISWRITER_DLL switches it to dllexport (plain
# symbols); PUBLIC so main.cpp sees it too. No-op on Linux/macOS (visibility default
# either way).
target_compile_definitions(ImarisWriter_static PUBLIC EXPORT_IMARISWRITER_DLL)
target_include_directories(ImarisWriter_static
    PUBLIC
        ${IW_DIR}
        ${IW_DIR}/interface
        ${IW_DIR}/interfaceC
        ${IW_DIR}/writer
    PRIVATE
        ${hdf5_SOURCE_DIR}/src
        ${hdf5_BINARY_DIR}/src
        ${zlib_SOURCE_DIR}
        ${zlib_BINARY_DIR}
        ${LZ4_INCLUDE_DIR}
)
# PUBLIC so the executable that links ImarisWriter_static inherits these static deps.
target_link_libraries(ImarisWriter_static PUBLIC
    hdf5-static
    zlibstatic
    lz4_static
    Threads::Threads
)

# ---------------------------------------------------------------------------
# Converter core (piw_core) and the parallelimariswriter executable
# ---------------------------------------------------------------------------
set(SRC_DIR "${CMAKE_CURRENT_SOURCE_DIR}/src")
# Every src/*.cpp except main.cpp is the converter core: converter.cpp (piw::convert and
# piw::writeVolumes, the library API of parallelimariswriter.h), imsread.cpp (piw::imsInfo and
# piw::readIms), cli.cpp (the command line, piw::runCli) and parallel.cpp (the cluster
# subcommands; it reads zarr chunks and writes raw HDF5 chunks directly, so it needs the
# HDF5 + lz4 headers). Compiled once, linked into the executable
# and into the tests that call the API. After adding a source file, use a fresh build
# directory (a re-configure breaks cpp-zarr's libuuid step).
file(GLOB PIW_CORE_SOURCES CONFIGURE_DEPENDS ${SRC_DIR}/*.cpp)
list(REMOVE_ITEM PIW_CORE_SOURCES ${SRC_DIR}/main.cpp)
add_library(piw_core OBJECT ${PIW_CORE_SOURCES})
# mono*.cpp: the single-file cluster output core (placement VFD, claims, sidecars), compiled on
# their own into the mono-core test, and mono.cpp, the steps built on it (monoplace, monofinish, ...);
# all part of piw_core through the glob.
set(MONO_SRCS ${SRC_DIR}/monovfd.cpp ${SRC_DIR}/monoclaim.cpp ${SRC_DIR}/monoidx.cpp)

# cpp-tiff's src dir is listed before cpp-zarr's on purpose: both ship a
# helperfunctions.h and converter.cpp includes it unqualified -- cpp-tiff's must win,
# matching the original gccImaris.txt include order.
set(PIW_INCLUDE_DIRS
    ${IW_DIR}/interfaceC        # bpImageConverterInterfaceC.h + bpConverterTypesC.h
    ${IW_DIR}/writer            # bpDeriche.h (parallel.cpp reuses the Gaussian for channel ColorRange)
    ${cpptiff_SOURCE_DIR}/src   # parallelreadtiff.h, helperfunctions.h
    ${cppzarr_SOURCE_DIR}/src   # zarr.h, parallelreadzarr.h
    ${hdf5_SOURCE_DIR}/src      # hdf5.h (parallel.cpp writes raw chunks)
    ${hdf5_BINARY_DIR}/src      # H5pubconf.h (generated)
    ${LZ4_INCLUDE_DIR}          # lz4.h (parallel.cpp compresses chunks, imsread.cpp decodes them)
    ${zlib_SOURCE_DIR}          # zlib.h (imsread.cpp: crc32 checksums)
    ${zlib_BINARY_DIR}          # zconf.h (generated)
)
# hdf5-static, zlibstatic and lz4_static (ImarisWriter_static's own, which CMake would put after the
# readers) are named before the two readers, so that on the link line this project's static HDF5, zlib and
# LZ4 come before the readers' import libraries (Windows): PIW's own zlib and LZ4 calls bind to them even
# if a reader DLL exported such a name (neither does; runtimeIsolation checks it).
set(PIW_LINK_LIBRARIES
    ImarisWriter_static
    hdf5-static
    zlibstatic
    lz4_static
    cppTiff_shared
    cppZarr_shared
    nlohmann_json::nlohmann_json   # zarr.h includes <nlohmann/json.hpp>
    OpenMP::OpenMP_CXX
    Threads::Threads
    ${CMAKE_DL_LIBS}
)
target_include_directories(piw_core PRIVATE ${PIW_INCLUDE_DIRS})
target_compile_definitions(piw_core PRIVATE PIW_VERSION="${PROJECT_VERSION}")
target_link_libraries(piw_core PRIVATE ${PIW_LINK_LIBRARIES})   # usage requirements only (object library)
piw_warnings(piw_core)
if(NOT WIN32)
    # The shared library (PIW_BUILD_PYTHON_LIB) then exports only the PIW_API functions of
    # parallelimariswriter.h (MinGW DLLs export everything). The executable works as before; it
    # only exports fewer symbols (the readers, linked -Bsymbolic, never bound to them).
    target_compile_options(piw_core PRIVATE -fvisibility=hidden -fvisibility-inlines-hidden)
endif()

add_executable(parallelimariswriter ${SRC_DIR}/main.cpp $<TARGET_OBJECTS:piw_core>)
target_include_directories(parallelimariswriter PRIVATE ${PIW_INCLUDE_DIRS})
target_link_libraries(parallelimariswriter PRIVATE ${PIW_LINK_LIBRARIES})
piw_warnings(parallelimariswriter)

# Each program (and the Python package's library) links its own C++ runtime statically, so the
# only dynamic dependencies are the three libraries we ship in the folder (libcppTiff, libcppZarr,
# libgomp) plus the system's libraries; it takes no runtime symbol from the readers, which keep
# theirs private (piw_reader_exports). Exceptions the readers throw (std::string, std::exception)
# are caught across the two runtimes: the unwinder is one for the whole process and the catch
# compares type names. Linux: the unwinder is the system's libgcc_s, which the readers use too
# (measured: a caller with a static libgcc of its own aborted when it caught a reader's exception);
# macOS: it is libSystem's whatever -static-libgcc says (which keeps Homebrew's libgcc_s out);
# Windows: SEH unwinds through the system, each module with its own static libgcc, as the readers'
# DLLs have. Only valid for GNU; Apple Clang rejects these flags (build on macOS with Homebrew gcc).
# Used for the executable and every test program; on Windows each also waits for the check of the
# readers' exports (piw_reader_api).
function(piw_link_like_executable target)
    if(TARGET piw_reader_api)
        add_dependencies(${target} piw_reader_api)
    endif()
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_link_options(${target} PRIVATE -static-libstdc++)
        if(APPLE OR WIN32)
            target_link_options(${target} PRIVATE -static-libgcc)
        else()
            # libstdc++.a refers to __cxa_pure_virtual weakly only: pulled in, it is the program's own
            # too, not left to whatever other library of the process defines one.
            target_link_options(${target} PRIVATE -Wl,--undefined=__cxa_pure_virtual)
        endif()
        if(NOT APPLE AND NOT WIN32)
            # Emit DT_RPATH (searched before LD_LIBRARY_PATH) instead of DT_RUNPATH, so the
            # bundled libgomp/libcppTiff/libcppZarr always take precedence -- matching the
            # $ORIGIN RPATH of the previous release. ELF-only, so not on macOS or Windows/MinGW.
            target_link_options(${target} PRIVATE -Wl,--disable-new-dtags)
        endif()
        if(WIN32)
            # Releases of libcppTiff.dll / libcppZarr.dll (built with -static-libgcc) export libgcc's
            # unwind symbols, which clashed with the program's own static libgcc (_Unwind_Resume).
            # Ours export none (piw_reader_exports); kept so that a stray duplicate cannot stop the
            # Windows build: what a program imports from the readers is checked by runtimeIsolation.
            target_link_options(${target} PRIVATE -Wl,--allow-multiple-definition)
        endif()
    endif()
endfunction()
piw_link_like_executable(parallelimariswriter)

# ---------------------------------------------------------------------------
# Release layout. Everything is linked statically EXCEPT the three libraries we
# ship next to the executable and load through the $ORIGIN / @loader_path RPATH:
#   * libcppTiff, libcppZarr  -- your reader libraries
#   * the OpenMP runtime (libgomp, for GCC)
# ---------------------------------------------------------------------------

# Locate the OpenMP runtime object (libgomp) to ship next to the executable, and the
# file name the loader asks for. Bundled only on Linux/macOS (ELF/Mach-O); on Windows
# the MinGW runtime DLLs (libgomp-1.dll, libwinpthread-1.dll) are resolved from the
# executable's directory / PATH, as in the previous Windows release.
# OpenMP_gomp_LIBRARY can be a linker script (a text file naming the real library; GCC toolsets
# of RHEL-family systems such as manylinux have one): then the compiler's own libgomp is taken.
function(piw_is_binary file out)
    set(${out} FALSE PARENT_SCOPE)
    if(EXISTS "${file}" AND NOT IS_DIRECTORY "${file}")
        file(READ "${file}" magic LIMIT 4 HEX)
        # ELF; Mach-O 64-/32-bit (either byte order) and universal
        if(magic MATCHES "^(7f454c46|cffaedfe|cefaedfe|feedfacf|feedface|cafebabe)$")
            set(${out} TRUE PARENT_SCOPE)
        endif()
    endif()
endfunction()
set(BUNDLE_OPENMP FALSE)
if(NOT WIN32)
    if(OpenMP_gomp_LIBRARY)
        if(APPLE)
            set(OPENMP_RUNTIME_SONAME "libgomp.1.dylib")
        else()
            set(OPENMP_RUNTIME_SONAME "libgomp.so.1")
        endif()
        get_filename_component(OPENMP_RUNTIME "${OpenMP_gomp_LIBRARY}" REALPATH)
        piw_is_binary("${OPENMP_RUNTIME}" PIW_GOMP_OK)
        if(NOT PIW_GOMP_OK)
            execute_process(COMMAND ${CMAKE_CXX_COMPILER} -print-file-name=${OPENMP_RUNTIME_SONAME}
                            OUTPUT_VARIABLE PIW_GOMP_FILE OUTPUT_STRIP_TRAILING_WHITESPACE)
            get_filename_component(PIW_GOMP_FILE "${PIW_GOMP_FILE}" REALPATH)
            piw_is_binary("${PIW_GOMP_FILE}" PIW_GOMP_OK)
            if(NOT PIW_GOMP_OK)
                message(FATAL_ERROR "The OpenMP runtime to bundle is not a binary: ${OpenMP_gomp_LIBRARY} "
                    "(${OPENMP_RUNTIME}) nor what ${CMAKE_CXX_COMPILER} -print-file-name=${OPENMP_RUNTIME_SONAME} "
                    "names (${PIW_GOMP_FILE})")
            endif()
            message(STATUS "OpenMP runtime: ${OPENMP_RUNTIME} is not a binary (a linker script?); "
                           "bundling ${PIW_GOMP_FILE}")
            set(OPENMP_RUNTIME "${PIW_GOMP_FILE}")
        endif()
        set(BUNDLE_OPENMP TRUE)
    else()
        message(WARNING "OpenMP runtime (libgomp) not located -- it will not be bundled. "
                        "Building with GCC is expected.")
    endif()
endif()

set(RUNTIME_PERMS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)

# The release folder, the folder that is shipped:  <build>/Parallel_Imaris_Writer/
#   parallelimariswriter  libcppTiff.so  libcppZarr.so  libgomp.so.1     (macOS: .dylib; Windows: .exe,
#   .dll and no libgomp)
#   LICENSE  THIRD_PARTY_NOTICES.md  licenses/...                         (the license files, as in the
#   repository: this project's and those of the works the binaries contain or ship with)
# assembled by every build (target `release`, part of the default build) from fresh copies of the
# build tree's files whenever one of them changed: the RPATH of each binary is exactly $ORIGIN
# (@loader_path on macOS), on macOS they load the bundled libgomp, and in a Release (or MinSizeRel)
# build they are stripped, keeping the dynamic symbols (cmake/stage_release.cmake; checked by the
# releaseFolder test). A PIW_SANITIZE build (never shipped) keeps the linker's RPATH, which can be
# what finds the sanitizer's runtime, and is not stripped.
set(RELEASE_DIR "${CMAKE_BINARY_DIR}/Parallel_Imaris_Writer")
set(RELEASE_EXE "${RELEASE_DIR}/parallelimariswriter${CMAKE_EXECUTABLE_SUFFIX}")
set(RELEASE_STRIP "")
if(CMAKE_STRIP AND NOT PIW_SANITIZE AND NOT CMAKE_BUILD_TYPE MATCHES "^(Debug|RelWithDebInfo)$")
    set(RELEASE_STRIP "${CMAKE_STRIP}")
endif()
# (the license files: their names relative to the source folder, as the release folder has them)
file(GLOB_RECURSE PIW_LICENSE_FILES LIST_DIRECTORIES false CONFIGURE_DEPENDS
     RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}" "${CMAKE_CURRENT_SOURCE_DIR}/licenses/*")
list(SORT PIW_LICENSE_FILES)
set(PIW_DOCUMENTS LICENSE THIRD_PARTY_NOTICES.md ${PIW_LICENSE_FILES})
list(TRANSFORM PIW_DOCUMENTS PREPEND "${CMAKE_CURRENT_SOURCE_DIR}/" OUTPUT_VARIABLE PIW_DOCUMENT_PATHS)
set(RELEASE_ARGS
    -DPLATFORM=${CMAKE_SYSTEM_NAME} -DRELEASE_DIR=${RELEASE_DIR}
    -DEXECUTABLE=$<TARGET_FILE:parallelimariswriter>
    "-DLIBRARIES=$<TARGET_FILE:cppTiff_shared>|$<TARGET_FILE:cppZarr_shared>"
    -DDOCUMENTS_DIR=${CMAKE_CURRENT_SOURCE_DIR} "-DDOCUMENTS=LICENSE|THIRD_PARTY_NOTICES.md|licenses"
    -DSTRIP=${RELEASE_STRIP} -DOBJDUMP=${CMAKE_OBJDUMP})
if(PIW_SANITIZE)
    list(APPEND RELEASE_ARGS -DKEEP_RPATH=ON)
endif()
set(RELEASE_DEPENDS parallelimariswriter cppTiff_shared cppZarr_shared
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/stage_release.cmake ${PIW_DOCUMENT_PATHS})
if(BUNDLE_OPENMP)
    list(APPEND RELEASE_ARGS -DOPENMP_RUNTIME=${OPENMP_RUNTIME} -DOPENMP_RUNTIME_SONAME=${OPENMP_RUNTIME_SONAME})
    list(APPEND RELEASE_DEPENDS ${OPENMP_RUNTIME})
    if(APPLE)
        # Homebrew's libgomp records an absolute install-name, so the copied binaries are
        # repointed at the bundled copy (@loader_path) -- otherwise the release only runs
        # on Macs that have Homebrew GCC.
        list(APPEND RELEASE_ARGS -DMACOS_BUNDLE_OPENMP=${CMAKE_CURRENT_SOURCE_DIR}/cmake/macos_bundle_openmp.sh)
        list(APPEND RELEASE_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/cmake/macos_bundle_openmp.sh)
    endif()
endif()
add_custom_command(OUTPUT "${RELEASE_EXE}"
    COMMAND ${CMAKE_COMMAND} ${RELEASE_ARGS} -P ${CMAKE_CURRENT_SOURCE_DIR}/cmake/stage_release.cmake
    DEPENDS ${RELEASE_DEPENDS}
    COMMENT "Assembling self-contained release in ${RELEASE_DIR}"
    VERBATIM)
add_custom_target(release ALL DEPENDS "${RELEASE_EXE}")

# `cmake --install <build> --prefix <dir>` installs the release folder's files into <dir>/bin.
install(DIRECTORY "${RELEASE_DIR}/" DESTINATION ${CMAKE_INSTALL_BINDIR} USE_SOURCE_PERMISSIONS)

# ---------------------------------------------------------------------------
# libparallelImarisWriter: the converter core as a shared library, for the Python package
# (python/setup.py configures with -DPIW_BUILD_PYTHON_LIB=ON). Its API is
# src/parallelimariswriter.h. Same objects as the executable; the default build is unchanged.
#     cmake --build <build> --target parallelImarisWriter_shared
#     cmake --install <build> --component python     (lib/: the three libraries; include/: the headers)
# ---------------------------------------------------------------------------
option(PIW_BUILD_PYTHON_LIB "Build libparallelImarisWriter, the shared library of the Python package" OFF)
if(PIW_BUILD_PYTHON_LIB)
    add_library(parallelImarisWriter_shared SHARED $<TARGET_OBJECTS:piw_core>)
    set_target_properties(parallelImarisWriter_shared PROPERTIES OUTPUT_NAME parallelImarisWriter)
    target_link_libraries(parallelImarisWriter_shared PRIVATE ${PIW_LINK_LIBRARIES})
    if(TARGET piw_reader_api)
        add_dependencies(parallelImarisWriter_shared piw_reader_api)
    endif()
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        # Its own static C++ runtime, as the executable's (piw_link_like_executable), kept private
        # like the readers': only the piw:: functions exported (the template instantiations of
        # namespace std keep default visibility despite -fvisibility=hidden).
        target_link_options(parallelImarisWriter_shared PRIVATE -static-libstdc++)
        if(APPLE OR WIN32)
            target_link_options(parallelImarisWriter_shared PRIVATE -static-libgcc)
        endif()
        if(APPLE)
            # (exported, the runtime's weak definitions would be shared with every other image of
            # the process that exports the same: macOS's loader merges them)
            set(PIW_EXPORTS_LIST "${CMAKE_CURRENT_BINARY_DIR}/parallelImarisWriter.exports")
            file(WRITE "${PIW_EXPORTS_LIST}" "__ZN3piw*\n__ZNK3piw*\n")
            target_link_options(parallelImarisWriter_shared PRIVATE "LINKER:-exported_symbols_list,${PIW_EXPORTS_LIST}")
            set_property(TARGET parallelImarisWriter_shared APPEND PROPERTY LINK_DEPENDS "${PIW_EXPORTS_LIST}")
        elseif(WIN32)
            # As the executable; no symbol of a static library exported (HDF5, LZ4, zlib, libgcc's
            # unwinder). And ImarisWriter's dllexport declarations would turn off MinGW's export of
            # everything, leaving the piw:: functions unexported.
            target_link_options(parallelImarisWriter_shared PRIVATE
                -Wl,--allow-multiple-definition -Wl,--export-all-symbols)
            piw_static_exports_off(parallelImarisWriter_shared)
        else()
            # Static HDF5, LZ4, zlib, ImarisWriter and C++ runtime hidden (__cxa_pure_virtual included:
            # see piw_link_like_executable). The unwinder is the shared libgcc_s (never -static-libgcc
            # on Linux: see piw_link_like_executable).
            set(PIW_VERSION_SCRIPT "${CMAKE_CURRENT_BINARY_DIR}/parallelImarisWriter.map")
            file(WRITE "${PIW_VERSION_SCRIPT}" "{\n  global:\n    extern \"C++\" { piw::*; };\n  local: *;\n};\n")
            target_link_options(parallelImarisWriter_shared PRIVATE -Wl,--undefined=__cxa_pure_virtual
                -Wl,--exclude-libs,ALL "-Wl,--version-script=${PIW_VERSION_SCRIPT}")
            set_property(TARGET parallelImarisWriter_shared APPEND PROPERTY LINK_DEPENDS "${PIW_VERSION_SCRIPT}")
        endif()
    endif()
    install(TARGETS parallelImarisWriter_shared COMPONENT python
            LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
            ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
            RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
    if(WIN32)
        set(PIW_READERS_DESTINATION ${CMAKE_INSTALL_BINDIR})
    else()
        set(PIW_READERS_DESTINATION ${CMAKE_INSTALL_LIBDIR})
    endif()
    install(FILES $<TARGET_FILE:cppTiff_shared> $<TARGET_FILE:cppZarr_shared> COMPONENT python
            DESTINATION ${PIW_READERS_DESTINATION} PERMISSIONS ${RUNTIME_PERMS})
    # (parallel.h: the cluster steps, with mono.h's results; the Python module binds them too)
    install(FILES ${SRC_DIR}/parallelimariswriter.h ${SRC_DIR}/parallel.h ${SRC_DIR}/mono.h COMPONENT python
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()

# ---------------------------------------------------------------------------
# Tests (CTest). Each test program generates its inputs on the fly (no committed
# test data), runs the shipped executable on them and checks the .ims it writes with
# tests/imsutil.h (header-only .ims decoder and comparison; HDF5 + lz4). Enable with
# -DPIW_BUILD_TESTS=ON:
#     cmake --build <build>
#     ctest --test-dir <build> --output-on-failure
# A project-specific option name avoids clashing with dependencies' BUILD_TESTS.
# ---------------------------------------------------------------------------
option(PIW_BUILD_TESTS "Build and register the round-trip, block- and parallel-equivalence tests" OFF)
if(PIW_BUILD_TESTS)
    enable_testing()

    # The test binary and the executable it spawns both need the shared libs
    # co-located ($ORIGIN / @loader_path / same-dir), which the build-tree binaries
    # can't satisfy (libs live under _deps/). The setup fixture assembles the
    # pristine release folder, then mirrors it -- plus the test binaries -- into a
    # separate staging dir, so the tests run self-contained WITHOUT leaking a test
    # binary into the shipped release.
    set(ROUNDTRIP_STAGE "${CMAKE_BINARY_DIR}/roundtrip_stage")
    add_custom_target(piw_tests)   # holds the list of test binaries to stage (PIW_TEST_FILES)

    # piw_add_test(<name> <source> [LIBS <lib>...] [ENTRIES <entry>...])
    # Builds <source> into <name>Test and registers the CTest test <name>, run from the
    # staging dir as `<name>Test <staged parallelimariswriter> <build>/<name>_work`.
    # Every test gets HDF5, lz4 (tests/imsutil.h), nlohmann_json and OpenMP, and the
    # cpp-tiff and cpp-zarr headers; LIBS adds the reader libraries it needs. Linked like the
    # executable (its own static C++ runtime).
    # ENTRIES, for a long test: instead of <name> the tests <name>_<entry>, each with <entry> as a third argument and a
    # work folder of its own. The test's list of parts must name these entries and no others (tests/testparts.h).
    # The names of the tests are in <name>_TESTS.
    function(piw_add_test name source)
        cmake_parse_arguments(PIW_T "" "" "LIBS;ENTRIES" ${ARGN})
        set(tgt ${name}Test)
        add_executable(${tgt} ${source})
        set_target_properties(${tgt} PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
        target_compile_definitions(${tgt} PRIVATE PIW_VERSION="${PROJECT_VERSION}")   # the expected ImarisDataSet Version
        # cpp-tiff before cpp-zarr: both ship a helperfunctions.h (see the executable).
        target_include_directories(${tgt} PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/tests
            ${cpptiff_SOURCE_DIR}/src ${cppzarr_SOURCE_DIR}/src
            ${hdf5_SOURCE_DIR}/src ${hdf5_BINARY_DIR}/src
            ${LZ4_INCLUDE_DIR})
        target_link_libraries(${tgt} PRIVATE
            ${PIW_T_LIBS} nlohmann_json::nlohmann_json OpenMP::OpenMP_CXX
            hdf5-static lz4_static Threads::Threads ${CMAKE_DL_LIBS})
        piw_link_like_executable(${tgt})
        piw_warnings(${tgt})
        add_dependencies(release ${tgt})
        set_property(TARGET piw_tests APPEND PROPERTY PIW_TEST_FILES "$<TARGET_FILE:${tgt}>")
        if(PIW_T_ENTRIES)
            list(JOIN PIW_T_ENTRIES "," entries)
            target_compile_definitions(${tgt} PRIVATE PIW_TEST_ENTRIES="${entries}")
        else()
            set(PIW_T_ENTRIES "whole")   # no third argument
        endif()
        set(tests)
        foreach(entry IN LISTS PIW_T_ENTRIES)
            set(test ${name}_${entry})
            if(entry STREQUAL "whole")
                set(test ${name})
                set(entry)
            endif()
            add_test(NAME ${test}
                COMMAND "${ROUNDTRIP_STAGE}/$<TARGET_FILE_NAME:${tgt}>"
                        "${ROUNDTRIP_STAGE}/$<TARGET_FILE_NAME:parallelimariswriter>"
                        "${CMAKE_CURRENT_BINARY_DIR}/${test}_work" ${entry})
            list(APPEND tests ${test})
        endforeach()
        set_tests_properties(${tests} PROPERTIES FIXTURES_REQUIRED piw_release)
        set(${name}_TESTS ${tests} PARENT_SCOPE)
    endfunction()

    # Stages the release folder and every test binary added with piw_add_test (the
    # list is read at generate time, so tests may be added below this line too).
    add_test(NAME roundtrip_setup COMMAND ${CMAKE_COMMAND}
        -DRELEASE_DIR=${RELEASE_DIR} -DSTAGE_DIR=${ROUNDTRIP_STAGE}
        "-DTEST_EXES=$<JOIN:$<TARGET_GENEX_EVAL:piw_tests,$<TARGET_PROPERTY:piw_tests,PIW_TEST_FILES>>,|>"
        -DBUILD_DIR=${CMAKE_BINARY_DIR} -DCFG=$<CONFIG>
        -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/stage_roundtrip.cmake)
    set_tests_properties(roundtrip_setup PROPERTIES FIXTURES_SETUP piw_release)

    # Voxels out == voxels in (TIFF/Zarr x uint8/uint16/float32), level 1 == box
    # average of level 0, extents, histogram, 2 channels x 3 timepoints, imsCompare self-test.
    piw_add_test(roundtrip tests/roundtrip.cpp LIBS cppTiff_shared cppZarr_shared)
    # -C block processing yields the same .ims as a whole-timepoint read.
    piw_add_test(blockEquivalence tests/blocktest.cpp LIBS cppTiff_shared cppZarr_shared)
    # The cluster subcommands assemble a single .ims with the same data as the
    # monolithic conversion, through both stores of the tile workers (packs and the
    # single file). Zarr-only (the parallel path reads Zarr).
    piw_add_test(parallelEquivalence tests/paralleltest.cpp LIBS cppZarr_shared)
    # piw::convert (the core objects, linked like the executable) writes the same .ims as
    # the executable, and fails cleanly: error returns, cancel, progress, concurrent calls.
    piw_add_test(apiEquivalence tests/apitest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(apiEquivalenceTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(apiEquivalenceTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(apiEquivalence PROPERTIES TIMEOUT 600)   # about 30 s; a histogram that never ends would hang it

    # Calls that share a process, and what a process has once: threads and fork. Links the core like apiEquivalence.
    piw_add_test(process tests/processtest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(processTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(processTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(process PROPERTIES TIMEOUT 600)

    # The OpenMP threads of a thread that ends are joined first (src/teamend.h, which does nothing on other systems).
    # A test program names the compiler's libgomp and the staged readers the bundled one, so that a test runs with both and
    # each has its teams. This test needs one for all, as in what is shipped: the bundled one, by DYLD_LIBRARY_PATH.
    if(APPLE)
        piw_add_test(teamEnd tests/teamendtest.cpp LIBS ${PIW_LINK_LIBRARIES})
        target_sources(teamEndTest PRIVATE $<TARGET_OBJECTS:piw_core>)
        target_include_directories(teamEndTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
        set_tests_properties(teamEnd PROPERTIES TIMEOUT 300 ENVIRONMENT "DYLD_LIBRARY_PATH=${ROUNDTRIP_STAGE}")
    endif()

    # The direct engine (src/engine.h) writes ImarisWriter's file but for the chunks' places: its arithmetic, whole
    # files over sizes, blocks, slabs, threads and data, the ways of writing and failed writes. Links the core
    # like apiEquivalence. Reports "skipped" on Windows, where the engine is not built.
    piw_add_test(engine tests/enginetest.cpp LIBS ${PIW_LINK_LIBRARIES} ENTRIES files order shared)
    target_sources(engineTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(engineTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(${engine_TESTS} PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 600)
    # Its float32 and uint32 files: the order in which the histograms are counted (every platform), and
    # random files against ImarisWriter's (skipped on Windows).
    piw_add_test(engineChains tests/enginechainstest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_include_directories(engineChainsTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    piw_add_test(engineFloat tests/enginefloattest.cpp LIBS ${PIW_LINK_LIBRARIES} ENTRIES first second third fourth)
    target_sources(engineFloatTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(engineFloatTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(${engineFloat_TESTS} PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 600)

    # Thin, long images, whose chunks had 1 voxel along an axis that the next level halves (a crash up to 1.4.0): every
    # sample type, with ImarisWriter, the direct engine and the cluster steps (not on Windows).
    piw_add_test(thin tests/thintest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(thinTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(thinTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(thin PROPERTIES TIMEOUT 600)

    # No chunk is stored with exactly its raw size, which HDF5's LZ4 filter reads as not compressed: the
    # engine, ImarisWriter and a tile plan's tasks (not on Windows); and readIms of files that have one.
    piw_add_test(chunkSize tests/chunksizetest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(chunkSizeTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(chunkSizeTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(chunkSize PROPERTIES TIMEOUT 300)

    # Inputs that are not all alike (a bounding box over TIFFs and Zarrs of different sizes: every voxel) or that
    # change during a run (an error). Links the core like apiEquivalence.
    piw_add_test(inputs tests/inputtest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(inputsTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(inputsTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(inputs PROPERTIES TIMEOUT 600)

    # Channels whose files do not belong together, by their names (src/pairing.cpp). Links the core like apiEquivalence.
    piw_add_test(pairing tests/pairingtest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(pairingTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(pairingTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(pairing PROPERTIES TIMEOUT 300)

    # A call that runs out of memory (one allocation after the other fails) returns an error, leaves nothing open and
    # works when called again: readIms, writeVolumes and, not on Windows, the cluster steps. Links the core like apiEquivalence.
    set(PIW_MEMORY_ENTRIES calls)
    if(NOT WIN32)
        list(APPEND PIW_MEMORY_ENTRIES series tiles packs)
    endif()
    piw_add_test(memory tests/memorytest.cpp LIBS ${PIW_LINK_LIBRARIES} ENTRIES ${PIW_MEMORY_ENTRIES})
    target_sources(memoryTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(memoryTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(${memory_TESTS} PROPERTIES TIMEOUT 600)

    # Reads of a file with a damaged chunk index (an error, never zeros) and of one with chunks never written (zeros).
    # Links the core like apiEquivalence.
    piw_add_test(readError tests/readerrortest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(readErrorTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(readErrorTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})

    # Files in which HDF5 cannot look a link or an attribute up: errors of imsInfo, verifyIms, linkparts and monoPlace,
    # never "not there". Links the core like apiEquivalence.
    piw_add_test(lookupError tests/lookuperrortest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(lookupErrorTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(lookupErrorTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})

    # The cluster steps while something else happens: two finishes of one workdir, changed inputs, killed duplicates,
    # failed writes, a finished workdir. Links the core like apiEquivalence and runs itself for each step. Reports
    # "skipped" on Windows, where the single-file path is not supported.
    piw_add_test(finish tests/finishtest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(finishTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(finishTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(finish PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 600)

    # readIms and imsInfo's checksums on files made with HDF5 directly: 262,144 chunks, chunks not stored, chunks that
    # left a filter out, outputs of every layout, damaged files and files cut or replaced while they are read.
    piw_add_test(chunkRead tests/chunkreadtest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(chunkReadTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(chunkReadTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(chunkRead PROPERTIES TIMEOUT 600)

    # imscompare: compares two .ims files chunk by chunk (--all: also the metadata),
    # --map (t,c) pairs between files, or checks one (--deep). A test and validation
    # tool (HDF5 + lz4 only): staged next to the test binaries, never released.
    add_executable(imscompare tests/imscompare.cpp)
    set_target_properties(imscompare PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
    target_include_directories(imscompare PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/tests ${hdf5_SOURCE_DIR}/src ${hdf5_BINARY_DIR}/src ${LZ4_INCLUDE_DIR})
    target_link_libraries(imscompare PRIVATE hdf5-static lz4_static Threads::Threads ${CMAKE_DL_LIBS})
    piw_link_like_executable(imscompare)
    piw_warnings(imscompare)
    add_dependencies(release imscompare)
    set_property(TARGET piw_tests APPEND PROPERTY PIW_TEST_FILES "$<TARGET_FILE:imscompare>")
    # The tool's exit codes and messages on synthetic files with known differences.
    piw_add_test(imscompare tests/imscomparetest.cpp LIBS cppZarr_shared)
    add_dependencies(imscompareTest imscompare)

    # ImarisWriter's adaptive histogram (float32, uint32) as changed in third_party/imariswriter, against
    # upstream's. The test includes both bpHistogram.cxx, no executable to stage. On x86-64 a second build
    # without __SSE2__ runs the plain loop that other processors use.
    set(PIW_HISTOGRAM_TESTS histogram)
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
        list(APPEND PIW_HISTOGRAM_TESTS histogramScalar)
    endif()
    foreach(name IN LISTS PIW_HISTOGRAM_TESTS)
        add_executable(${name}Test ${CMAKE_CURRENT_SOURCE_DIR}/tests/histogramtest.cpp)
        set_target_properties(${name}Test PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
        target_include_directories(${name}Test PRIVATE ${IW_DIR}/writer ${imariswriter_SOURCE_DIR})   # changed, upstream's
        piw_link_like_executable(${name}Test)
        piw_warnings(${name}Test)
        target_compile_options(${name}Test PRIVATE -Wno-reorder)   # upstream's constructor
        add_test(NAME ${name} COMMAND ${name}Test)
        set_tests_properties(${name} PROPERTIES TIMEOUT 300)   # a few seconds; over a minute at -O0 or under ThreadSanitizer. Without the change some of their values never end
    endforeach()
    if(TARGET histogramScalarTest)
        target_compile_options(histogramScalarTest PRIVATE -U__SSE2__)
    endif()

    # Mono-core test: placement VFD, claim allocator and sidecars of the single-file
    # cluster output, on synthetic data (HDF5 + lz4 only, no executable to stage).
    # Reports "skipped" on Windows, where the single-file path is not supported.
    add_executable(monoCoreTest ${CMAKE_CURRENT_SOURCE_DIR}/tests/monocoretest.cpp ${MONO_SRCS} ${SRC_DIR}/piwfile.cpp)
    set_target_properties(monoCoreTest PROPERTIES CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
    target_include_directories(monoCoreTest PRIVATE
        ${SRC_DIR} ${hdf5_SOURCE_DIR}/src ${hdf5_BINARY_DIR}/src ${LZ4_INCLUDE_DIR})
    target_link_libraries(monoCoreTest PRIVATE hdf5-static lz4_static Threads::Threads ${CMAKE_DL_LIBS})
    piw_link_like_executable(monoCoreTest)
    piw_warnings(monoCoreTest)
    add_test(NAME monoCore COMMAND monoCoreTest "${CMAKE_CURRENT_BINARY_DIR}/monocore_work")
    set_tests_properties(monoCore PROPERTIES SKIP_RETURN_CODE 77)

    # Single-file cluster output of the time-series path (setup/monoinit, monoplace, monostatus,
    # monofinish): equal to a single-node conversion of the same volumes, /Thumbnail included, in the
    # same storage order; restart and failure cases. Reports "skipped" on Windows.
    piw_add_test(mono tests/monotest.cpp LIBS cppZarr_shared)
    set_tests_properties(mono PROPERTIES SKIP_RETURN_CODE 77)

    # The cluster steps as a plan of tasks (plan, task, status, finish; src/parallel.h), every task a
    # separate process: a time series and a tiled plan (both stores) equal to a single-node conversion,
    # failure and restart cases. Reports "skipped" on Windows.
    piw_add_test(cluster tests/clustertest.cpp LIBS cppZarr_shared)
    target_sources(clusterTest PRIVATE ${MONO_SRCS} ${SRC_DIR}/piwfile.cpp)   # reads the sidecars and the journal
    target_include_directories(clusterTest PRIVATE ${SRC_DIR})
    set_tests_properties(cluster PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 1200)

    # uint8 and float32 through the single-file cluster output: uint8 parts, series plan and tiles identical to a
    # single-node conversion; float32 data identical, its histograms and ColorRange within the documented bound
    # (src/mono.h); the refused types. Reports "skipped" on Windows.
    piw_add_test(types tests/typestest.cpp LIBS cppZarr_shared)
    set_tests_properties(types PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 1200)

    # The converter's command line: options, values, input discovery and exit codes (every error
    # exits 1 with one ERROR line, never 0 or a signal); the POSIX-only cases are skipped on Windows.
    piw_add_test(clitest tests/clitest.cpp LIBS cppTiff_shared cppZarr_shared)
    set_tests_properties(clitest PROPERTIES TIMEOUT 600)

    # An output that cannot be written (file-size limit, a directory in the way) ends the
    # conversion with exit code 1 and an error, not a hang. POSIX only (setrlimit, fork).
    # Each run is killed after 30 s and counted as a hang; the timeout only backs that up.
    if(NOT WIN32)
        piw_add_test(failtest tests/failtest.cpp LIBS cppZarr_shared)
        set_tests_properties(failtest PROPERTIES TIMEOUT 300)
        if(CMAKE_SYSTEM_NAME MATCHES "^(Linux|Darwin)$" AND NOT PIW_SANITIZE)
            # write errors that come late, as from a network file system (a sanitizer's runtime must be loaded first)
            if(APPLE)
                add_library(failshim SHARED tests/failshim_macos.cpp)   # (a bundle cannot be inserted)
            else()
                add_library(failshim MODULE tests/failshim.cpp)
            endif()
            target_link_libraries(failshim PRIVATE ${CMAKE_DL_LIBS})
            add_dependencies(release failshim)
            set_property(TEST failtest APPEND PROPERTY ENVIRONMENT "PIW_FAILTEST_SHIM=$<TARGET_FILE:failshim>")
        endif()
    endif()

    # The single-file finisher of a tile workdir (setup's mono store) from generated sidecars, without
    # image data: a small layout here; run by hand with a 100 TB-class layout for the scale check
    # (tests/monoscaletest.cpp). Links the core like apiEquivalence. Reports "skipped" on Windows.
    piw_add_test(monoScale tests/monoscaletest.cpp LIBS ${PIW_LINK_LIBRARIES})
    target_sources(monoScaleTest PRIVATE $<TARGET_OBJECTS:piw_core>)
    target_include_directories(monoScaleTest PRIVATE ${SRC_DIR} ${PIW_INCLUDE_DIRS})
    set_tests_properties(monoScale PROPERTIES SKIP_RETURN_CODE 77)

    # The file format of every kind of output (converter, series and tile plans' single files, packs, a link
    # file and its parts), through HDF5's API: superblock 2, version-2 object headers, no symbol-table group,
    # compact and dense link and attribute storage by HDF5's defaults, v1 B-tree chunk indexes. Fails if a
    # later HDF5 writes another format (third_party/imariswriter/README.md). Windows: no single-file outputs.
    piw_add_test(fileFormat tests/formattest.cpp LIBS cppZarr_shared)
    set_tests_properties(fileFormat PROPERTIES TIMEOUT 900)

    # Every program and library above brings its own C++ runtime, LZ4 and zlib, none of them bound
    # to libcppTiff's or libcppZarr's, and the two export none of theirs (nm -D on Linux, nm -m on
    # macOS, objdump -p's import and export tables on Windows; tests/runtime_isolation.cmake). The
    # executable and the readers are checked as shipped: the release folder's stripped copies.
    if(CMAKE_NM AND CMAKE_OBJDUMP)
        set(PIW_CHECKED "${RELEASE_DIR}/$<TARGET_FILE_NAME:parallelimariswriter>|$<TARGET_FILE:monoCoreTest>")
        string(APPEND PIW_CHECKED "|$<JOIN:$<TARGET_GENEX_EVAL:piw_tests,$<TARGET_PROPERTY:piw_tests,PIW_TEST_FILES>>,|>")
        if(PIW_BUILD_PYTHON_LIB)
            string(APPEND PIW_CHECKED "|$<TARGET_FILE:parallelImarisWriter_shared>")
        endif()
        add_test(NAME runtimeIsolation COMMAND ${CMAKE_COMMAND}
            -DPLATFORM=${CMAKE_SYSTEM_NAME} -DNM=${CMAKE_NM} -DOBJDUMP=${CMAKE_OBJDUMP}
            "-DREADERS=${RELEASE_DIR}/$<TARGET_FILE_NAME:cppTiff_shared>|${RELEASE_DIR}/$<TARGET_FILE_NAME:cppZarr_shared>"
            "-DBINARIES=${PIW_CHECKED}"
            -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/runtime_isolation.cmake)
        set_tests_properties(runtimeIsolation PROPERTIES FIXTURES_REQUIRED piw_release)
    else()
        message(WARNING "nm or objdump not found: the runtimeIsolation test is not registered")
    endif()

    # The release folder as shipped: its files (the binaries and the license files, each the same as
    # the source folder's), no absolute path of this build in any of them (source, build and
    # dependency folders, the compilers), RPATH $ORIGIN / @loader_path alone, a binary libgomp,
    # stripped (cmake/check_release.cmake). Not for a PIW_SANITIZE build, which is not shipped (and
    # whose sanitizer records the source files' absolute paths).
    set(PIW_RELEASE_FILES "$<TARGET_FILE_NAME:parallelimariswriter>|$<TARGET_FILE_NAME:cppTiff_shared>|$<TARGET_FILE_NAME:cppZarr_shared>")
    if(BUNDLE_OPENMP)
        string(APPEND PIW_RELEASE_FILES "|${OPENMP_RUNTIME_SONAME}")
    endif()
    string(REPLACE ";" "|" PIW_RELEASE_DOCUMENTS "${PIW_DOCUMENTS}")
    set(PIW_STRIPPED OFF)
    if(RELEASE_STRIP)
        set(PIW_STRIPPED ON)
    endif()
    if(NOT PIW_SANITIZE)
        add_test(NAME releaseFolder COMMAND ${CMAKE_COMMAND}
            -DPLATFORM=${CMAKE_SYSTEM_NAME} -DRELEASE_DIR=${RELEASE_DIR} "-DEXPECTED=${PIW_RELEASE_FILES}"
            "-DDOCUMENTS=${PIW_RELEASE_DOCUMENTS}" -DDOCUMENTS_DIR=${CMAKE_CURRENT_SOURCE_DIR}
            "-DFORBIDDEN=${CMAKE_SOURCE_DIR}|${CMAKE_BINARY_DIR}|${FETCHCONTENT_BASE_DIR}|${CMAKE_C_COMPILER}|${CMAKE_CXX_COMPILER}"
            -DOPENMP_RUNTIME=${OPENMP_RUNTIME_SONAME} -DOBJDUMP=${CMAKE_OBJDUMP} -DSTRIPPED=${PIW_STRIPPED}
            -P ${CMAKE_CURRENT_SOURCE_DIR}/cmake/check_release.cmake)
        set_tests_properties(releaseFolder PROPERTIES FIXTURES_REQUIRED piw_release)
    endif()
endif()
