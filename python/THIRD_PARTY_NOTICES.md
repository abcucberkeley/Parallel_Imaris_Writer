# Third-party notices

Parallel_Imaris_Writer is Apache-2.0 (`LICENSE`). Its program, libraries, Python module, wheels and release folders
contain, or are shipped with, the works below. Each one's license is kept, as its authors distribute it, in the files
named under `licenses/`. Every release folder and every wheel carries `LICENSE`, this file and `licenses/` (the
wheels in their `.dist-info/licenses/` folder).

Where things end up:

- **the program**: `parallelimariswriter` (`.exe` on Windows), in every release folder (`linux/`, `macArm/`,
  `windows/`; the CMake build's `build/Parallel_Imaris_Writer/`);
- **the library**: `libparallelImarisWriter` (`.so`, `.dylib`, `.dll`), the same code as the program, in every wheel;
- **the readers**: `libcppTiff` and `libcppZarr` (`.so`, `.dylib`, `.dll`), next to the program in every release
  folder and in every wheel;
- **the module**: the Python extension module `parallel_imaris_writer/parallel_imaris_writer.*`, in every wheel;
- **the runtime libraries**: GCC's OpenMP runtime (libgomp) in every release folder and wheel, and on Windows the
  MinGW-w64 DLLs listed under the GCC runtime and winpthreads below.

In the wheels the libraries are in `parallel_imaris_writer.libs/` (Linux and Windows, renamed with a hash) or
`parallel_imaris_writer/.dylibs/` (macOS).

| Component | Version | License (SPDX) | In | License file(s) |
|---|---|---|---|---|
| ImarisWriter | commit `b128e6e` (with Parallel_Imaris_Writer's modified files) | Apache-2.0 | the program, the library | `licenses/ImarisWriter-b128e6e/LICENSE.txt`, `licenses/ImarisWriter-b128e6e/NOTICE` |
| HDF5 | 2.3.0 | BSD-3-Clause | the program, the library | `licenses/hdf5-2.3.0/LICENSE` |
| LZ4 | 1.10.0 | BSD-2-Clause (its `lib/`) | the program, the library, libcppZarr (in c-blosc2) | `licenses/lz4-1.10.0/LICENSE`, `licenses/lz4-1.10.0/lib/LICENSE` |
| zlib | 1.4 | Zlib | the program, the library, libcppTiff | `licenses/zlib-1.4/LICENSE` |
| cpp-tiff | 1.8.1 | BSD-3-Clause | libcppTiff | `licenses/cpp-tiff-1.8.1/LICENSE` |
| libtiff | 4.7.1 | libtiff | libcppTiff | `licenses/libtiff-4.7.1/LICENSE.md` |
| libdeflate | 1.25 | MIT | libcppTiff | `licenses/libdeflate-1.25/COPYING` |
| Zstandard (zstd) | 1.6.0 | BSD-3-Clause (of BSD-3-Clause OR GPL-2.0-only); its dictionary builder's divsufsort (in libcppZarr): MIT | libcppTiff, libcppZarr (one copy in each; see the Zstandard copies below) | `licenses/zstd-1.6.0/LICENSE`, `licenses/zstd-1.6.0/divsufsort.c-header.txt` |
| cpp-zarr | 1.8.4 | BSD-3-Clause | libcppZarr | `licenses/cpp-zarr-1.8.4/LICENSE` |
| c-blosc | 1.21.6 | BSD-3-Clause, with parts under MIT (bitshuffle and, on Windows, its threads emulation); its LZ4 and FastLZ-derived BloscLZ are built but not linked | libcppZarr | `licenses/c-blosc-1.21.6/LICENSE.txt`, `licenses/c-blosc-1.21.6/LICENSES/`, `licenses/c-blosc-1.21.6/win32-pthread.c-header.txt` |
| c-blosc2 | 2.23.1 | BSD-3-Clause, with parts under BSD-2-Clause (LZ4) and MIT (FastLZ, bitshuffle and, on Windows, its threads emulation) | libcppZarr | `licenses/c-blosc2-2.23.1/LICENSE.txt`, `licenses/c-blosc2-2.23.1/LICENSES/`, `licenses/c-blosc2-2.23.1/win32-threading.c-header.txt` |
| zlib-ng, from c-blosc2's sources | 2.0.7 | Zlib | libcppZarr | `licenses/zlib-ng-2.0.7/LICENSE.md` |
| zfp, in c-blosc2 | 0.5.5 | BSD-3-Clause | libcppZarr | `licenses/zfp-0.5.5/LICENSE` |
| xxHash, in c-blosc2 | 0.8.2 | BSD-2-Clause | libcppZarr | `licenses/xxHash-0.8.2/LICENSE` |
| nlohmann/json | 3.12.0 | MIT | libcppZarr | `licenses/nlohmann_json-3.12.0/LICENSE.MIT` |
| libuuid | 1.0.3 | BSD-3-Clause | libcppZarr (Linux, macOS) | `licenses/libuuid-1.0.3/COPYING`, `licenses/libuuid-1.0.3/gen_uuid.c-header.txt` |
| pybind11 | the latest at build time (`pybind11>=2.12`; 3.1.0 when this list was made) | BSD-3-Clause | the module | `licenses/pybind11/LICENSE` |
| GCC runtime libraries (libstdc++, libgcc, libgomp) | see below | GPL-3.0-or-later WITH GCC-exception-3.1 | every binary; libgomp shipped | `licenses/gcc-runtime/COPYING3`, `licenses/gcc-runtime/COPYING.RUNTIME` |
| mingw-w64 winpthreads | see below | MIT AND BSD-3-Clause | Windows: shipped as `libwinpthread-1.dll` | `licenses/mingw-w64-winpthreads/COPYING` |
| mingw-w64 runtime | see below | ZPL-2.1, with parts under other permissive licenses (see the files) | Windows: every binary | `licenses/mingw-w64-runtime-v10/COPYING.MinGW-w64-runtime.txt` (the release folder), `licenses/mingw-w64-runtime-v14/COPYING.MinGW-w64-runtime.txt` (the wheels) |

## ImarisWriter (commit b128e6e)

Source: https://github.com/imaris/ImarisWriter, commit `b128e6e7d1a147261e9d5caf24ebc6b5c9c63779` (fetched by
`CMakeLists.txt`).

Compiled statically into the program and the library (all platforms). A few of its files are replaced by modified
copies kept in this repository's `third_party/imariswriter/overrides/`, whose README lists the changes; `NOTICE` (a
copy of `third_party/imariswriter/NOTICE`) says so. `LICENSE.txt` is ImarisWriter's own.

## HDF5 2.3.0

Source: https://github.com/HDFGroup/hdf5/releases/download/2.3.0/hdf5-2.3.0.tar.gz

Its C library, compiled statically into the program and the library (all platforms). `LICENSE` holds its terms
and names the contributors.

## LZ4 1.10.0

Source: https://github.com/lz4/lz4/releases/download/v1.10.0/lz4-1.10.0.tar.gz

Its library (`lib/`, BSD-2-Clause, `lib/LICENSE`; the top-level `LICENSE` says which parts of the repository are
under which license) is compiled statically into the program and the library, where ImarisWriter compresses every
`.ims` chunk with it. c-blosc2 carries its own copy of LZ4 1.10.0 (`internal-complibs/`), compiled into libcppZarr,
under the same terms (c-blosc2's `LICENSES/LZ4.txt`).

## zlib 1.4

Source: https://github.com/madler/zlib/releases/download/v1.4/zlib-1.4.tar.gz (or the same tarball from its
mirrors, https://zlib.net/fossils/zlib-1.4.tar.gz and https://sources.voidlinux.org/zlib-1.4/zlib-1.4.tar.gz)

Compiled statically into the program, the library and libcppTiff (for libtiff) on all platforms. cpp-tiff 1.8.1
names zlib 1.3.1 itself; this build gives it zlib 1.4 instead. libcppZarr does not contain it: cpp-zarr 1.8.4 links
its own zlib-ng 2.0.7 (below), and neither reader exports a zlib name, so the program's and the library's own zlib
calls (and libtiff's) go to zlib 1.4.

## cpp-tiff 1.8.1, libtiff 4.7.1, libdeflate 1.25 and Zstandard 1.6.0

Sources: https://github.com/abcucberkeley/cpp-tiff (tag `v1.8.1`), which fetches
https://download.osgeo.org/libtiff/tiff-4.7.1.tar.gz (or the same tarball from its mirror,
https://ftp.osuosl.org/pub/blfs/conglomeration/tiff/tiff-4.7.1.tar.gz),
https://github.com/ebiggers/libdeflate/releases/download/v1.25/libdeflate-1.25.tar.gz (or the same tarball from its
mirrors, https://distfiles.macports.org/libdeflate/libdeflate-1.25.tar.gz and
https://sources.buildroot.net/libdeflate/libdeflate-1.25.tar.gz) and
https://github.com/meta/zstd/releases/download/v1.6.0/zstd-1.6.0.tar.gz (zstd's release tarball; or the same tarball
from its mirrors, https://distfiles.gentoo.org/distfiles/45/zstd-1.6.0.tar.gz and
https://sources.buildroot.net/zstd/zstd-1.6.0.tar.gz)

libcppTiff is cpp-tiff's library, built here with libtiff (with its zlib, libdeflate and Zstandard codecs; no JPEG,
JBIG, LERC, LZMA or WebP), libdeflate, Zstandard and zlib (1.4, above; cpp-tiff 1.8.1 names 1.3.1) compiled
statically into it (all platforms). libtiff's `tif_lzw.c` also carries the University of California's notice, in
the same file. Zstandard is offered under either BSD-3-Clause or GPL-2.0-only; it is used here under BSD-3-Clause,
whose text is its `LICENSE` (the file in zstd 1.6.0's release tarball, the same text as the copies cpp-tiff and
cpp-zarr carry).

## cpp-zarr 1.8.4 and what it bundles

Source: https://github.com/abcucberkeley/cpp-zarr (tag `v1.8.4`), which fetches
https://github.com/Blosc/c-blosc/archive/refs/tags/v1.21.6.tar.gz (or the same tarball from its mirrors,
https://distfiles.gentoo.org/distfiles/5f/c-blosc-1.21.6.gh.tar.gz and
https://distfiles.macports.org/blosc/c-blosc-1.21.6.tar.gz),
https://github.com/Blosc/c-blosc2/archive/refs/tags/v2.23.1.tar.gz (or the same tarball from its mirrors,
https://distfiles.gentoo.org/distfiles/19/c-blosc2-2.23.1.gh.tar.gz and
https://src.fedoraproject.org/repo/pkgs/blosc2/c-blosc2-2.23.1.tar.gz/sha512/c6dd74c6f31649d361395b4817a2ca2e0da5353c5cd3ef7ce5f3969251b3393aaf3c2941cc77dd41a9672efb8acc7f68a9e5e8acf86b978123eed13a1225f827/c-blosc2-2.23.1.tar.gz),
https://github.com/nlohmann/json/archive/refs/tags/v3.12.0.tar.gz (or the same tarball from its mirrors,
https://distfiles.gentoo.org/distfiles/14/nlohmann_json-3.12.0.tar.gz and
https://distfiles.macports.org/nlohmann-json/json-3.12.0.tar.gz) and zstd 1.6.0's release tarball (above; in this
build it is fetched twice, once for each reader), and carries libuuid in its `dependencies/libuuid-1.0.3.tar.gz`.

libcppZarr is cpp-zarr's library, with these compiled statically into it (all platforms, libuuid on Linux and macOS
only):

- **c-blosc 1.21.6**: its `blosc.c` and its shuffle and bitshuffle code. Its BloscLZ (derived from FastLZ) and, from
  its `internal-complibs/`, LZ4 1.9.4 are built into its static library too, but not linked into libcppZarr:
  c-blosc2's library comes first on the link line and defines the same names, so c-blosc's calls go to c-blosc2's
  BloscLZ and LZ4 1.10.0 (the linker's map and the version strings in the library). Its bundled Zstandard 1.5.6 is not
  built: c-blosc uses the Zstandard 1.6.0 below. Its bundled zlib 1.3.1 is not built either: c-blosc uses the
  zlib-ng 2.0.7 below. On Windows its `blosc.c` includes its threads emulation (`win32/pthread.c`, MIT, Copyright
  (C) 2009 Andrzej K. Haczewski), whose terms are in that file's header: `win32-pthread.c-header.txt` is its first
  29 lines, unchanged.
  Its `LICENSES/` folder is kept whole; the file that applies is `BITSHUFFLE.txt`; `LZ4.txt` and `FASTLZ.txt` are
  those of the copies built but not linked, `ZLIB.txt` is that of its bundled zlib, which is not built, and
  `ZLIB-NG.txt` is zlib-ng's, whose 2.0.7 it calls (below; Snappy is not built, and `STDINT.txt` is for MSVC builds).
- **c-blosc2 2.23.1**: its BloscLZ, shuffle and bitshuffle code, its filters and codecs (the Blosc team's), and from
  its `internal-complibs/` LZ4 1.10.0. Its bundled Zstandard 1.5.7 is not built: c-blosc2 uses the Zstandard 1.6.0
  below, and its bundled zlib-ng 2.0.7 is not built into its library: c-blosc2 uses cpp-zarr's library of it, below.
  Its plugins carry two other works: the zfp 0.5.5 codec and, in the ndlz codec, xxHash 0.8.2, whose license files
  (c-blosc2 carries their sources but not these files) are from
  https://github.com/LLNL/zfp/releases/download/0.5.5/zfp-0.5.5.tar.gz and
  https://github.com/Cyan4973/xxHash/archive/refs/tags/v0.8.2.tar.gz. On Windows it compiles its threads emulation
  (`win32/threading.c`, MIT, Copyright (C) 2009 Andrzej K. Haczewski) into libcppZarr, whose terms are in that file's
  header: `win32-threading.c-header.txt` is its first 29 lines, unchanged. Its `LICENSES/` folder is kept whole.
- **Zstandard 1.6.0**: cpp-zarr compiles it from zstd's release tarball into a static library of its own, which
  c-blosc, c-blosc2 and cpp-zarr itself (the Zarr `zstd` codec) all use. c-blosc2 calls its dictionary builder, so
  libcppZarr also contains that builder's `divsufsort.c` (libdivsufsort-lite, MIT, Copyright (c) 2003-2008 Yuta
  Mori), whose terms are in that file's header and not in zstd's `LICENSE`: `divsufsort.c-header.txt` is the first
  25 lines of zstd 1.6.0's `lib/dictBuilder/divsufsort.c`, unchanged. libcppTiff does not link the dictionary
  builder.
- **nlohmann/json 3.12.0**: header-only, compiled in. MIT; the parts of its headers by other authors are MIT too, by
  their SPDX tags.
- **libuuid 1.0.3** (the standalone libuuid of util-linux): "Modified BSD", Copyright (C) 1996-1999, 2007 Theodore
  Ts'o. `COPYING` names a license file the tarball does not include, and its sources carry the terms in their
  headers: `gen_uuid.c-header.txt` is the first 33 lines of its `gen_uuid.c`, unchanged.
- **zlib-ng 2.0.7**: c-blosc2 2.23.1's `internal-complibs/zlib-ng-2.0.7/` (zlib-ng, https://github.com/zlib-ng/zlib-ng,
  as c-blosc2 bundles it). cpp-zarr compiles the C sources of its top folder, zlib-ng's generic code (none of the
  processor-specific code under `arch/`), with zlib's function names (`ZLIB_COMPAT`) into a static library of its
  own (`zlibngstaticCPPZARR`; zlib-ng's own CMake project is not used), which c-blosc, c-blosc2 and cpp-zarr itself
  (the Zarr `gzip` and `zlib` codecs) all use. It is libcppZarr's only zlib, and libcppZarr exports none of its
  names. `LICENSE.md` is the file c-blosc2 carries with it, unchanged.

## The Zstandard copies in the readers

Each reader links one copy of Zstandard 1.6.0, both compiled from the same release tarball:

| Copy | Version | From | Linked into |
|---|---|---|---|
| cpp-tiff's (`libzstd.a`, built with zstd's own CMake) | 1.6.0 | https://github.com/meta/zstd/releases/download/v1.6.0/zstd-1.6.0.tar.gz | libcppTiff (libtiff's Zstandard codec) |
| cpp-zarr's (`zstdstaticCPPZARR`, built by cpp-zarr's CMake) | 1.6.0 | the same tarball | libcppZarr (the Zstandard codec of c-blosc2, of c-blosc and of cpp-zarr itself) |

The Zstandard 1.5.6 and 1.5.7 in the c-blosc 1.21.6 and c-blosc2 2.23.1 tarballs (`internal-complibs/`) are not
compiled (cpp-zarr's configure stops if either library would compile its own). Neither copy has Zstandard's decoders
of its pre-1.0 formats. Neither reader exports a Zstandard symbol (piw_reader_exports in `CMakeLists.txt`), so each
uses its own copy.

## pybind11

Source: https://pypi.org/project/pybind11/ (https://github.com/pybind/pybind11)

The build takes the latest pybind11 that `pybind11>=2.12` allows; its headers are compiled into the module, in every
wheel. `LICENSE` is pybind11 3.1.0's.

## GCC runtime libraries

libstdc++, libgcc and libgomp, under the GNU General Public License, version 3, with the GCC Runtime Library
Exception, version 3.1, which allows programs compiled with GCC and linked with these libraries to be distributed
under licenses of their own. GCC's sources are at https://gcc.gnu.org and https://ftp.gnu.org/gnu/gcc/. The two files
are GCC 13.2.0's; MinGW-builds' GCC 12.2.0 and MSYS2's GCC 16.2.0 packages ship the same two, and Homebrew's GCC
13.4.0 the same `COPYING.RUNTIME`.

Every binary (the program, the library, the readers and the module) links libstdc++ statically, and on macOS and
Windows libgcc too (on Linux they use the system's `libgcc_s`). libgomp is shipped:

- **Linux wheels**: built in the manylinux_2_28 image with its gcc-toolset-14 (GCC 14.2.1). They carry the image's
  own libgomp (AlmaLinux 8's GCC 8.5.0 package; its sources are AlmaLinux's `gcc` source package) as
  `parallel_imaris_writer.libs/libgomp-e985bcbb.so.1.0.0`.
- **Linux release folder** (`linux/`): `libgomp.so.1`, the libgomp the build was configured with (the releases: the
  same file as the Linux wheels').
- **macOS wheels and release folder**: Homebrew's gcc@13 (https://formulae.brew.sh/formula/gcc@13; the released wheels:
  its build for macOS 13, GCC 13.3.0). The wheels carry `parallel_imaris_writer/.dylibs/libgomp.1.dylib`, `macArm/`
  carries `libgomp.1.dylib`.
- **Windows wheels**: MSYS2's UCRT64 GCC (https://packages.msys2.org; GCC 16.2.0 when this list was made). They carry
  libgomp as `parallel_imaris_writer.libs/libgomp-1-<hash>.dll` (and libgcc's `libgcc_s_seh-1` where that libgomp
  needs it).
- **Windows release folder** (`windows/`): MinGW-builds GCC 12.2.0 (x86_64, posix threads, seh, UCRT, release
  12.2.0-rt_v10-rev2, https://github.com/niXman/mingw-builds-binaries). The folder carries `libgomp-1.dll`,
  `libgcc_s_seh-1.dll` and `libstdc++-6.dll`.

## mingw-w64 winpthreads

Source: https://www.mingw-w64.org (the toolchains named above: mingw-w64 v10 in MinGW-builds 12.2.0-rt_v10-rev2, and
MSYS2's `libwinpthread` package, mingw-w64 v14 when this list was made; both distribute the same `COPYING`)

The POSIX threads library of the Windows toolchains, which GCC's runtime libraries use. The Windows wheels carry it
as `parallel_imaris_writer.libs/libwinpthread-1-<hash>.dll`, `windows/` as `libwinpthread-1.dll`.

## mingw-w64 runtime

Source: https://www.mingw-w64.org (the same toolchains)

The C runtime startup code and import libraries of the Windows toolchain, linked statically into every Windows binary
(the program, the library, the readers and the module). Some of its parts require their notices in binary
distributions; the file lists them. `mingw-w64-runtime-v10/` is the file MinGW-builds 12.2.0-rt_v10-rev2 ships (as
`licenses/mingw-w64/COPYING.MinGW-w64-runtime.txt`), for `windows/`; `mingw-w64-runtime-v14/` is the file of MSYS2's
`crt` package (mingw-w64 v14), for the Windows wheels, and adds the notice of the musl functions newer runtimes carry.

## Updating this list

When a pin in `CMakeLists.txt` (or one of cpp-tiff's or cpp-zarr's) or a build image or toolchain changes, take the
new version's license files from its sources, as its authors distribute them, into `licenses/<name>-<version>/`,
update the table and the sections above, and copy `LICENSE`, this file and `licenses/` into `python/` again (the
Tests workflow checks that the copies match). What the builds really contain is in their build trees: the fetched
sources (`_deps/`), the link lines, and the archives' members (`ar t`).
