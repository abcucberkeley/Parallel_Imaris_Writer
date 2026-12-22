# Parallel_Imaris_Writer: instructions for coding agents

> **Keep this file current.** It describes the branch or tag you are reading it on. A change that alters
> anything stated here (an install step, a command or option, an environment variable, a supported system or
> version, a build, test or release step) updates this file in the same commit, and
> `python3 .github/scripts/check_agents_md.py` must pass. If something here is wrong, fix it; do not work around it.
>
> Checked against release `1.4.0`.

## What this is

Converts TIFF and Zarr image stacks, and NumPy arrays, into one multi-resolution Imaris 5 (`.ims`) file, with
OpenMP threads, on one machine or split into independent tasks that many machines run.

- Ships: the program `parallelimariswriter` (release folders with `libcppTiff` and `libcppZarr`); the PyPI
  package `parallel-imaris-writer` (import `parallel_imaris_writer`, the same program as its console script);
  the C++ library `libparallelImarisWriter` (`src/parallelimariswriter.h`), built from source only.
- Runs on: Linux x86-64 (glibc 2.28 or newer), macOS 13 or newer on Apple silicon, Windows 10 or newer x86-64;
  Python 3.9 to 3.15 (3.14 and 3.15 free-threaded on Linux and macOS). Needs: nothing else (Imaris only to view files).
- Status: maintained. License: Apache-2.0; third-party licenses in `THIRD_PARTY_NOTICES.md` and `licenses/`.
- Docs: `README.md`. Builds on the packages `cpp-tiff` and `cpp-zarr` (readers), ImarisWriter and HDF5; used by `petakit5d`.

## Use it

### Install and check

```sh
pip install parallel-imaris-writer          # wheels only: no compiler needed
parallelimariswriter -h                     # prints the options; exit status 0
python -c "import parallel_imaris_writer as piw; print(piw.__version__)"
```

Release folders (GitHub releases; `.tar.gz`, Windows `.zip`): unpack, run `parallelimariswriter` inside. From a
clone: "Build" below, or wheels ("Releases"); a plain `pip install` of `python/` does not bundle the library.

### Main entry points

#### Command line

```sh
parallelimariswriter -r zarr -F /path/to/data -P CamA,CamB -o /path/to/out -n run1 -v 0.108,0.108,0.25 -C 512,512,256
parallelimariswriter verify /path/to/out/run1.ims   # exit status 0: the file is complete
# the cluster steps: they call no scheduler; run each task as a job of your own job system
parallelimariswriter plan /path/to/workdir -r zarr -F /path/to/data -P CamA,CamB -o /path/to/out -n run1 -v 0.108,0.108,0.25
parallelimariswriter task /path/to/workdir convert <index> --threads 8   # each index the plan printed
parallelimariswriter finish /path/to/workdir --verify --threads 16       # exit status 3 while a task is missing
```

- Inputs: each `-P` pattern is a channel; the files of `-F` (`.tif`/`.tiff` files, or `.zarr` folders) whose
  names contain it are its time points, in name order. Output: `<-o>/<-n>.ims` (default: the first input folder,
  `output`); `timepoints.txt` in the output folder is appended to on every run.
- `plan` prints one indented line a stage (`  stage convert: 6 tasks: task <workdir> convert <0..5>`); a
  stage's tasks may run at once, each with its share of the CPUs (`--threads`). `finish` writes `<-o>/<-n>.ims`
  of the plan, else `<workdir>/output.ims`.
- `-h`, `plan -h`, `verify -h`; the other steps (`status`, `setup`, `worker`, `monoplace`, ...):
  [README, Usage](README.md#usage) and [Cluster conversion](README.md#cluster-distributed-conversion).

**Axes (silent errors).** The command line, `run_cli` and the cluster steps have no axis option: they take a
TIFF's rows, columns, pages, and a Zarr's dims 0, 1, 2 as the image's (y, x, z), whatever the Zarr's order or
version, and `-v`, `-b`, `-C` and `-B` (`Xmin,Ymin,Zmin,Xmax,Ymax,Zmax`, 0-based, the max excluded) are along
those dims: `-v 0.108,0.108,0.25` is (y, x, z), and Imaris X is the image's y. A Zarr of a (z, y, x) array comes
out rotated (its x on Imaris Z). For the command line, write a NumPy (z, y, x) array as (y, x, z):
`cppzarr.write_zarr(path, np.transpose(a, (1, 2, 0)))` (any order, Zarr v2 or v3).

#### Python

```python
import numpy as np
import parallel_imaris_writer as piw

im = np.random.randint(0, 4096, size=(64, 512, 512), dtype=np.uint16)  # (z, y, x)
piw.write_ims("volume.ims", im, voxel_size=(0.25, 0.108, 0.108))  # (dz, dy, dx), microns
back = piw.read_ims("volume.ims")  # (z, y, x); timepoint=, channel= (0-based, channels in -P order)
piw.convert_to_ims("run1.ims", folders="/path/to/data", channel_patterns=["CamA", "CamB"], reader="zarr")
```

- `convert_to_ims` is the command line's conversion (also `voxel_size=`, `process_block_size=`, `files=`).
  `convert_dataset` is PetaKit5D's dataset wrapper: one file per dataset folder, in
  `<folder>/<result_dir_name>/` (default `imaris`), named after the first input; `zarr_file=True` for Zarr.
- Others: `find_input_files`, `ims_info`, `run_cli` (the command line in this process), `cluster_plan`,
  `cluster_task`, `cluster_status`, `cluster_finish`. Reference: [README, Python](README.md#python), docstrings.
- `order='C'` (default): arrays, per-axis values and `input_bbox` (0-based, end excluded) are (z, y, x);
  `order='F'` is MATLAB's (y, x, z). `x_on_imaris_x=True` puts x on Imaris X.
- `input_axes` (default: from each Zarr's metadata): v2 order F, or v3 with a reversing transpose, is (y, x, z);
  else (z, y, x). `cppzarr.write_zarr` writes v2 in F order by default, so a (z, y, x) array saved so needs
  `input_axes='zyx'`; it writes v3 in C order, so a (y, x, z) array saved as v3 needs `input_axes='yxz'`.

#### C++

`src/parallelimariswriter.h` (`piw::convert`, `piw::writeVolumes`, `piw::readIms`, ...), `src/parallel.h` (the
cluster steps) and `src/mono.h`: all `noexcept`, all return a `piw::Status` but `piw::runCli`, `piw::version`,
`piw::defaultThreads`. "Build" with `-DPIW_BUILD_PYTHON_LIB=ON` installs the library and the readers in
`install/lib` (Windows: `install/bin`) and the headers in `install/include`. Link:
`g++ -std=c++17 <app>.cpp -Iinstall/include -Linstall/lib -lparallelImarisWriter -Wl,-rpath,$PWD/install/lib`.

### Environment variables and settings

| Name | Effect |
|---|---|
| `OMP_NUM_THREADS` | default thread count of every call and step (else every CPU the process may use) |
| `PIW_TIMING` | `1`: the command line's conversion, `finish --verify` and `monofinish --verify` print a timing line on stderr (Python's calls do not) |
| `PIW_CLAIM` | `fcntl`: cluster jobs claim with an `fcntl` lock instead of `link()` (only where locks work across machines) |
| `PIW_CHUNK_BYTES` | tile plans: output chunk size in bytes (default 1048576, the converter's) |
| `PIW_STORE` | `setup`'s default store, `mono` or `packs` (default `mono`; Windows `packs`) |
| `PIW_MONITOR_TIMEOUT` | seconds after which `monitor` gives up and names the missing tiles (unset: it waits without end) |
| `SLURM_MEM_PER_NODE`, `SLURM_MEM_PER_CPU`, `SLURM_CPUS_PER_TASK` | read by `task` to size its `/dev/shm` staging |
| `PIW_BUILD_JOBS` | parallel jobs of `python/setup.py`'s CMake build (default: the CPUs it may use) |

Tests only: `PIW_ENGINE` (`iw`: ImarisWriter for every type), `PIW_ENGINE_IO` (`buffered`, `direct`, `einval`), `PIW_ENGINETEST_LONG`, `PIW_VERIFY_READERS`, `PIW_VERIFY_QUEUE`, `PIW_VERIFY_STAGE`, `PIW_VERIFY_SEGMENT`, `PIW_VERIFY_READFAIL`, `PIW_FAILTEST_TIMEOUT`.

### Threads and memory

- A call uses `OMP_NUM_THREADS` threads, or every CPU; `num_threads` (Python), `--threads N` (`task`, `finish`,
  `monoplace`, `monofinish`, `monitor`) set it for one call. `worker` takes `OMP_NUM_THREADS` only.
- One conversion runs at a time in a process (calls from other threads wait); Python releases the GIL. Convert
  several files at once in separate processes, each with its share of the CPUs.
- Without `-C` (`process_block_size`) a whole time point is held in memory, plus what waits to be
  written: about 0.6 GB (uint8, uint16; Linux, macOS), else at least 2 GB. `task` stages each part in `/dev/shm`
  when it fits in the job's memory. `finish --verify` and `monofinish --verify` read the whole output file.

### Limits and pitfalls

- The command line writes `<name>.ims.partial`, then renames it; Python writes `<stem>_<8 hex>.ims` first. Do
  not run two to one output at once: only uint8 and uint16 runs refuse it, where file locks work.
- A TIFF's Z is its pages, or an ImageJ stack's `images=` count when it is one uncompressed, untiled page followed
  by its slices (through 1.3.1: its first slice only).
- float32: NaN, infinities and no-data values such as -3.4e38 stay in the voxels; the display limits (`HistogramMin`,
  `HistogramMax`, `ColorRange`) are finite. Through 1.4.0 these could be `nan` or `inf`, and +inf and a few other
  values hung the conversion.
- Files up to 1.4.0 can hold a chunk stored at its raw size: h5py and Imaris misread it, not `read_ims`.
- 3-D only; `uint8`, `uint16`, `uint32` and `float32`; no RGB TIFFs; `-C` splits a TIFF along Z only. The
  single-file cluster steps need a shared POSIX file system and are not on Windows, where paths are written with `/`.
- Exit status: 0 done; 1 any error (one `ERROR:` line on stderr); 2 a subcommand's usage error (a `usage:`
  line, no `ERROR:` line); 3 from `status`, `finish`, `monostatus`, `monofinish` while tasks are missing.
- Python raises `TypeError` and `ValueError` (arguments, inputs), `FileNotFoundError`, `RuntimeError` (a failed
  read or write), `OSError` (the final rename) and `KeyboardInterrupt` (Ctrl-C).

## Work on it

### Layout

```text
src/                       the converter, the command line (cli.cpp), the cluster steps, the API headers
python/                    the Python package, its bindings, setup.py, tests/ and tools/
src/engine.cpp             writes uint8 and uint16 files (Linux, macOS); ImarisWriter writes all others
tests/                     the C++ tests: each makes its own data; most run the release folder's program
third_party/imariswriter/  modified ImarisWriter files used in place of upstream's (its README lists the changes)
licenses/                  third-party license files; python/ holds copies of these and of LICENSE and THIRD_PARTY_NOTICES.md
```

The first configure fetches the dependencies into `build/_deps/`; the build makes `build/Parallel_Imaris_Writer/`.

### Build

GCC on Linux; Homebrew's `gcc@13` on macOS (`CC` and `CXX` set to it; Apple Clang has no OpenMP); MSYS2
UCRT64's gcc, libgomp, cmake and ninja on Windows. CMake 3.26 or newer. The first configure needs the network.

```sh
cmake -S . -B build -G "Unix Makefiles" -DCMAKE_BUILD_TYPE=Release -DPIW_BUILD_TESTS=ON -DPIW_BUILD_PYTHON_LIB=ON -DCMAKE_INSTALL_LIBDIR=lib   # 1 to 1.5 min: downloads
cmake --build build --parallel 4          # about 2.5 min (Linux); about 1.5 GB with the suite run
cmake --build build --target release
cmake --install build --prefix install --component python
```

On Windows use `-G Ninja` in the MSYS2 shell, or `-G "MinGW Makefiles"`; not Ninja on Linux or macOS (cpp-zarr's
libuuid step calls make). Without the two `PIW_` options it builds only the program.

### Test

```sh
ctest --test-dir build -N                                          # lists the tests; -R <name> runs one
ctest --test-dir build -R roundtrip --output-on-failure            # quick: seconds
ctest --test-dir build --output-on-failure                         # the suite: about 2 min on 8 cores
ctest --test-dir build -R runtimeIsolation -V --no-tests=error     # what each binary binds to the readers
```

- A pass: every test passes; on Windows 6 report "skipped" by design. Before a commit: the suite.
- Python (Linux, after the build; macOS and Windows flags: the "Python tests" step of `.github/workflows/tests.yml`),
  about 40 s; cases print `skip` unless cpp-zarr, cpp-tiff, scipy, h5py and hdf5plugin are installed:

```sh
python -m pip install numpy pybind11 && printf '{ global: PyInit_*; local: *; };\n' > build/module.map
g++ -O2 -std=c++17 -shared python/parallel_imaris_writer.cpp -o python/parallel_imaris_writer/parallel_imaris_writer$(python -c "import sysconfig; print(sysconfig.get_config_var('EXT_SUFFIX'))") \
  -Iinstall/include -Linstall/lib -lparallelImarisWriter -fPIC -fvisibility=hidden -fvisibility-inlines-hidden $(python -m pybind11 --includes) \
  -Wl,-rpath,$PWD/install/lib -static-libstdc++ -Wl,--exclude-libs,ALL -Wl,--version-script=build/module.map -Wl,--undefined=__cxa_pure_virtual
PYTHONPATH=python python python/tests/test_python.py
```

### Tests that CI does not run

| Tests | Need | Run |
|---|---|---|
| the engine's long matrix | 1 to 3 min | `PIW_ENGINETEST_LONG=1` and `ctest -R engine`: after changes to `src/engine.cpp` |
| sanitizers | a fresh build folder, `-DPIW_SANITIZE=address` or `thread`, `-DCMAKE_BUILD_TYPE=RelWithDebInfo` | the suite: after changes to threads, buffers or error paths |
| the finisher at scale | disk for a sparse file of the raw size | `monoScaleTest` with a size (`tests/monoscaletest.cpp`): after changes to `src/mono.cpp` |
| many machines | a shared POSIX file system, a job system | the README's cluster examples: after changes to claims, staging or the finish |
| Imaris | Imaris (a licence; a person) | open the outputs: after changes to the file's structure or metadata |

### CI

- `.github/workflows/tests.yml`: every push, pull requests, by hand. License copies match and this file's
  check (ubuntu-24.04); build, ctest, symbol report and Python tests on ubuntu-24.04, macos-15 and windows-2025
  (MSYS2, Ninja); a Windows build with MinGW Makefiles. About 10 minutes (8 to 15). No check is required.
- `.github/workflows/wheels.yml`: tags `v*`, by hand. cibuildwheel, CPython 3.9 to 3.15: Linux x86-64
  (manylinux_2_28), macOS arm64 (macos-15 runner: macosx_15_0), Windows AMD64; 3.14t and 3.15t on Linux and
  macOS. Tests and checks each wheel (`python/tools/check_wheel.py`), then tests it next to `cpp-tiff` and
  `cpp-zarr` from PyPI (Python 3.12, 3.14, 3.15). Keeps the wheels as artifacts; uploads nothing. About 15 minutes.

### Conventions

- With the same inputs and options the program, the library, Python and the cluster steps write the same file, but
  for the chunks' places in it, and so do `src/engine.cpp` and ImarisWriter
  (compare with `build/imscompare`); a file named `<name>.ims` is always complete.
- `LICENSE`, `THIRD_PARTY_NOTICES.md` and `licenses/` have copies in `python/` that must match (CI checks it):
  never change one side only.
- A dependency bump (`GIT_TAG` or URL in `CMakeLists.txt`) also changes both notices and both `licenses/`
  folders; a cpp-tiff or cpp-zarr bump also the floors in `wheels.yml`. The manylinux image in
  `python/pyproject.toml` is the one cpp-tiff's and cpp-zarr's wheels use, and changes with theirs.
- `README.md` is also the PyPI page (`python/setup.py` reads it): its links stay absolute URLs. Examples use
  placeholder paths (`/path/to/data`). A commit message is one past-tense sentence: what changed, and why.

### Releases

- The version is `project(... VERSION x.y.z)` in `CMakeLists.txt` alone: the program, `piw::version()`, the
  files' ImarisDataSet Version attribute and the Python package follow it, and the tests compare with it.
- A release: a tag `vX.Y.Z`; a GitHub release with the three systems' release folders, from the maintainers' own
  release builds; wheels on PyPI: Linux and Windows from a `wheels.yml` run of the release commit, which a
  maintainer uploads, and macOS from the maintainers' release builds, built for macOS 13 (they run on 13 or newer).
- Wheels from a clone: `cibuildwheel python --output-dir wheelhouse` (Linux: Docker or Podman; about 10 min for
  all Pythons on a 4-core CI runner; `CIBW_BUILD=cp312-*` for one).
- Agents prepare a release; tagging, uploading and publishing need a maintainer's go for that release.

## Never

- Never commit data files, credentials, or a site's host names, paths, user names or dataset names.
- Never loosen a test, comparison or timeout to make it pass: find the cause.
- Never tag, publish or upload without a maintainer's go for that release; never force-push.
- Never add a `.claude/CLAUDE.md`, `CLAUDE.local.md`, `AGENTS.override.md`, or a `CLAUDE.md` other than a root
  one whose first line is `@AGENTS.md`: tools would read it in place of this file.

<!-- agents-md: template 1; modules: compute -->
