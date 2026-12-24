# Parallel_Imaris_Writer: instructions for coding agents

> **Keep this file current.** It describes the branch or tag you are reading it on. A change that alters
> anything stated here (an install step, a command or option, an environment variable, a supported system or
> version, a build, test or release step) updates this file in the same commit, and
> `python3 .github/scripts/check_agents_md.py` must pass. If something here is wrong, fix it; do not work around it.
>
> Checked against release `1.5.0`.

## What this is

Converts TIFF and Zarr image stacks, and NumPy arrays, into one multi-resolution Imaris 5 (`.ims`) file, on one
machine (OpenMP) or split into independent tasks for many.

- Ships: the program `parallelimariswriter` (release folders with `libcppTiff` and `libcppZarr`); the PyPI
  package `parallel-imaris-writer` (import `parallel_imaris_writer`, the same program as its console script);
  the C++ library `libparallelImarisWriter`, built from source only.
- Runs on: Linux x86-64 (glibc 2.28 or newer), macOS 13 or newer on Apple silicon, Windows 10 or newer x86-64;
  Python 3.9 to 3.15 (3.14 and 3.15 free-threaded on Linux and macOS). Needs: nothing else (Imaris only to view files).
- Status: maintained. License: Apache-2.0; third-party: `THIRD_PARTY_NOTICES.md` and `licenses/`.
- Docs: `README.md`. Builds on `cpp-tiff` and `cpp-zarr` (readers), ImarisWriter and HDF5; used by `petakit5d`.

## Use it

### Install and check

```sh
pip install parallel-imaris-writer  # wheels only (no compiler); needs pip 20.3.4+
parallelimariswriter -h  # prints the options; exit status 0
python -c "import parallel_imaris_writer as piw; print(piw.__version__)"
```

Release folders (GitHub releases): unpack, run `parallelimariswriter` inside. From a clone: "Build", then for Python
the recipe under "Test", or wheels ("Releases"); a plain `pip install` of `python/` does not bundle the library.

### Main entry points

#### Command line

```sh
parallelimariswriter -r zarr -F /path/to/data -P CamA,CamB -o /path/to/out -n run1 -v 0.108,0.108,0.25 -C 512,512,256
parallelimariswriter verify /path/to/out/run1.ims  # exit status 0: the file is complete
# the cluster steps: they call no scheduler; run each task as a job of your own job system
parallelimariswriter plan /path/to/workdir -r zarr -F /path/to/data -P CamA,CamB -o /path/to/out -n run1 -v 0.108,0.108,0.25
parallelimariswriter task /path/to/workdir convert <index> --threads 8  # each index the plan printed
parallelimariswriter finish /path/to/workdir --verify --threads 16  # exit status 3 while a task is missing
```

- Inputs: each `-P` pattern is a channel; the files of `-F` (`.tif`/`.tiff`, or `.zarr` folders; not `._*`)
  whose names contain it are its time points, in name order. Output: `<-o>/<-n>.ims` (default: the first input folder,
  `output`); every run appends to `timepoints.txt` there.
- `plan` prints one indented line a stage (`  stage convert: 6 tasks: task <workdir> convert <0..5>`); a
  stage's tasks may run at once and share the CPUs. An input changed after `plan` needs a new workdir. `finish`
  writes `<-o>/<-n>.ims`, else `<workdir>/output.ims`; an older version's refuses a uint8/16 series once a task ran.
- Options: `-h`, `plan -h`, `verify -h`; other steps (`status`, `setup`, `worker`, `monoplace`, ...):
  [README, Usage](README.md#usage) and [Cluster conversion](README.md#cluster-distributed-conversion).

**Axes (silent errors).** The command line, `run_cli` and the cluster steps have no axis option: they take a
TIFF's rows, columns, pages, and any Zarr's dims 0, 1, 2 as the image's (y, x, z), and `-v`, `-b`, `-C` and `-B`
(`Xmin,Ymin,Zmin,Xmax,Ymax,Zmax`, 0-based, the max excluded) are along those dims: `-v 0.108,0.108,0.25` is
(y, x, z), and Imaris X is the image's y. A Zarr of a (z, y, x) array comes out rotated (its x on Imaris Z). Write
it as (y, x, z): `cppzarr.write_zarr(path, np.transpose(a, (1, 2, 0)))`; or, for x on Imaris X, as (x, y, z):
`np.transpose(a, (2, 1, 0))` with `-v dx,dy,dz`.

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

`src/parallelimariswriter.h` (`piw::convert`, `piw::writeVolumes`, `piw::readIms`, ...) and `src/parallel.h` (the
cluster steps; results in `src/mono.h`): every `PIW_API` function is `noexcept` and returns a `piw::Status`, but
`piw::runCli`, `piw::version`, `piw::defaultThreads`. "Build" (below) puts the library and the readers in
`install/lib` (Windows: `install/bin`), the headers in `install/include`. Link:
`g++ -std=c++17 <app>.cpp -Iinstall/include -Linstall/lib -lparallelImarisWriter -Wl,-rpath,$PWD/install/lib`.

### Environment variables and settings

| Name | Effect |
|---|---|
| `OMP_NUM_THREADS` | default threads of every call and step, and `worker`'s only setting (unset: every CPU it may use) |
| `PIW_TIMING` | `1`: the command line's conversion and `--verify` print a timing line on stderr (not Python's) |
| `PIW_CLAIM` | `fcntl`: cluster jobs claim with an `fcntl` lock instead of `link()` (where locks work across machines) |
| `PIW_CHUNK_BYTES` | tile plans: output chunk size in bytes (default 1048576) |
| `PIW_STORE` | `setup`'s default store, `mono` or `packs` (unset: `mono`; Windows `packs`); `--store` overrides it |
| `PIW_MONITOR_TIMEOUT` | seconds until `monitor` gives up and names missing tiles (else never) |
| `SLURM_MEM_PER_NODE`, `SLURM_MEM_PER_CPU`, `SLURM_CPUS_PER_TASK` | size `task`'s `/dev/shm` use (float32) |
| `HDF5_USE_FILE_LOCKING` | set: reads take HDF5's own locks (`FALSE`: none) |
| `PIW_BUILD_JOBS` | jobs of `python/setup.py`'s CMake build (default: the CPUs it may use) |

Tests only: `PIW_ENGINE` (`iw`: ImarisWriter for every type), `PIW_ENGINE_IO` (`buffered`, `direct`, `einval`),
`PIW_PLACE_*`, `PIW_VERIFY_*`, `PIW_FAILTEST_*`, `PIW_ENGINETEST_LONG`, `PIW_MEMORYTEST_LONG`.

### Threads and memory

- One call's threads: `num_threads` (Python), `--threads N` (`task`, `finish`, `monoplace`, `monofinish`, `monitor`).
- One conversion runs at a time in a process (other calls wait; never fork meanwhile; Python releases the GIL):
  run several in processes that share the CPUs.
- Without `-C` (`process_block_size`) memory holds a time point, plus what waits to be written: 0.6 GB (Linux,
  macOS) or 2 GB and more; `task`: 7 GB, float32 also `/dev/shm` if it fits. `--verify` reads all.

### Limits and pitfalls

- The command line writes `<name>.ims.partial`, then renames it; Python writes `<stem>_<8 hex>.ims` first. Do
  not run two to one output at once: only where file locks work, not on Windows, is the second refused.
- A TIFF's Z is its pages, or an ImageJ stack's `images=` count when it is one uncompressed, untiled page, then
  its slices (through 1.3.1: only the first).
- float32: NaN, infinities and no-data values such as -3.4e38 stay in the voxels; display limits (`HistogramMin`,
  `HistogramMax`, `ColorRange`) are finite, with 3+ decimals.
- Files of 1.4.0 and earlier can be wrong despite exit status 0; convert again (README, "older files"):
  - from Linux or a Mac to a full (or over quota) SMB mount: data missing, which `verify` can miss;
  - `-B` on TIFFs not of the first's width and height (1.2.0 on), inputs changed during a run: wrong voxels;
    Python's `files='~/...'` of a (z, y, x) Zarr (1.2.0 on): swapped axes;
  - cluster steps: inputs changed after `plan`, two `finish` at once, a done task rerun and killed, tiled Zarrs
    unlike the first, another command writing `output.ims`, tasks of two plans in two threads;
  - uint32 values from 4294967168 up: 0 in the reduced levels (x86-64); chunks stored at their raw size: h5py,
    Imaris and 1.4.0's `read_ims` misread them, 1.5.0's reads them right;
  - wrong `ColorRange`: float32 of 0 to 1 (0 to 0), with NaN or infinities; values above 2147483647.
- Channels that lack different time points, by their names: only a `WARNING:` line (Python: `UserWarning`), as
  for `t10` before `t2`; check the files it names. Never for `files=`. Through 1.5.0: silently mispaired.
- 3-D only; `uint8`, `uint16`, `uint32`, `float32`; no RGB TIFFs; `-C` splits a TIFF along Z only. The
  single-file cluster steps need a shared POSIX file system and are not on Windows, where paths are written with `/`.
- Exit status: 0 done; 1 any error (one `ERROR:` line on stderr); 2 a subcommand's usage error (`usage:`,
  no `ERROR:`); 3 from `status`, `finish`, `monostatus`, `monofinish` while tasks are missing.
- Python raises `TypeError` and `ValueError` (arguments, inputs), `FileNotFoundError`, `RuntimeError` (a failed read
  or write, a `files=` input that is missing, no memory, a file changed meanwhile: not on Windows), `OSError` (the
  final rename) and `KeyboardInterrupt` (Ctrl-C).

## Work on it

### Layout

```text
src/                       the converter, the command line (cli.cpp), the cluster steps, the API headers
python/                    the Python package, its bindings, setup.py, tests/ and tools/
src/engine.cpp             writes the files on Linux and macOS; ImarisWriter those on Windows
tests/                     the C++ tests: each makes its data; most run the release folder's program
third_party/imariswriter/  changed ImarisWriter files (see its README)
licenses/                  third-party license files (copies in python/)
```

The first configure downloads into `build/_deps/`; the build makes `build/Parallel_Imaris_Writer/`.

### Build

GCC on Linux; Homebrew's `gcc@13` on macOS (set `CC`, `CXX`; Apple Clang has no OpenMP); MSYS2 UCRT64's
gcc, libgomp, cmake and ninja on Windows. CMake 3.26+.

```sh
cmake -S . -B build -G "Unix Makefiles" -DCMAKE_BUILD_TYPE=Release -DPIW_BUILD_TESTS=ON -DPIW_BUILD_PYTHON_LIB=ON -DCMAKE_INSTALL_LIBDIR=lib  # 0.5 to 1.5 min
cmake --build build --parallel 4  # about 2.5 min (Linux); 2 GB with the suite run
cmake --build build --target release
cmake --install build --prefix install --component python
```

On Windows use `-G Ninja` in the MSYS2 shell, or `-G "MinGW Makefiles"`; not Ninja on Linux or macOS (cpp-zarr's
libuuid step calls make). Without the two `PIW_` options it builds only the program.

### Test

```sh
ctest --test-dir build -N  # lists the tests; -R <name> runs one
ctest --test-dir build -R roundtrip --output-on-failure  # seconds
ctest --test-dir build --output-on-failure  # the suite: 6 to 8 min on 8 cores (17 on network storage)
ctest --test-dir build -R runtimeIsolation -V --no-tests=error  # what each binary binds to the readers
```

- A pass: all pass; on Windows 13 report "skipped" by design. Before a commit: the suite.
- Python (Linux, after the build; macOS and Windows flags: the "Python tests" step of `tests.yml`),
  about 40 s; cases print `skip` without cpp-zarr, cpp-tiff, scipy, h5py and hdf5plugin:

```sh
python -m pip install numpy pybind11 && printf '{ global: PyInit_*; local: *; };\n' > build/module.map
g++ -O2 -std=c++17 -shared python/parallel_imaris_writer.cpp -o python/parallel_imaris_writer/parallel_imaris_writer$(python -c "import sysconfig; print(sysconfig.get_config_var('EXT_SUFFIX'))") \
  -Iinstall/include -Linstall/lib -lparallelImarisWriter -fPIC -fvisibility=hidden -fvisibility-inlines-hidden $(python -m pybind11 --includes) \
  -Wl,-rpath,$PWD/install/lib -static-libstdc++ -Wl,--exclude-libs,ALL -Wl,--version-script=build/module.map -Wl,--undefined=__cxa_pure_virtual
PYTHONPATH=python python python/tests/test_python.py
```

### Tests that CI does not run

| Tests | Need | Run, after changes to |
|---|---|---|
| the long matrices | 3 to 4 min each | `PIW_ENGINETEST_LONG=1`, `ctest -R engine`: `src/engine.cpp`; `PIW_MEMORYTEST_LONG=1`, `ctest -R memory`: error paths |
| sanitizers | a fresh build folder, `-DPIW_SANITIZE=address` or `thread`, `-DCMAKE_BUILD_TYPE=RelWithDebInfo` | the suite: threads, buffers or error paths |
| the finisher at scale | disk for a sparse file of the raw size | `monoScaleTest` with a size (`tests/monoscaletest.cpp`): `src/mono.cpp` |
| many machines | a shared POSIX file system, a job system | the README's cluster examples: claims, staging or the finish |
| Imaris | Imaris (a licence; a person) | open the outputs: the file's structure or metadata |

### CI

- `.github/workflows/tests.yml`: every push, pull requests, by hand. License copies, this file's check
  (ubuntu-24.04); build, ctest, symbol report, Python tests on ubuntu-24.04, macos-15, windows-2025 (MSYS2,
  Ninja); a Windows build with MinGW Makefiles. About 25 minutes.
- `.github/workflows/wheels.yml`: tags `v*`, by hand. cibuildwheel for every supported Python: Linux
  (manylinux_2_28), macOS (macos-15 runner: macosx_15_0), Windows. Tests and checks each wheel
  (`python/tools/check_wheel.py`), some also next to `cpp-tiff` and `cpp-zarr` from PyPI. Keeps the wheels as
  artifacts, uploads none. About 20 minutes.

### Conventions

- With the same inputs and options the program, library, Python and cluster steps write the same file, but for
  the chunks' places; so do `src/engine.cpp` and ImarisWriter (uint32, float32: but for the reduced
  levels' histograms; compare with `build/imscompare --all`); a file named `<name>.ims` is always complete.
- `LICENSE`, `THIRD_PARTY_NOTICES.md` and `licenses/` have copies in `python/` that must match (CI checks it):
  never change one side only.
- A dependency bump (`GIT_TAG` or URL in `CMakeLists.txt`) also changes both notices and both `licenses/`
  folders; of cpp-tiff or cpp-zarr also the floors in `wheels.yml`. The manylinux image in
  `python/pyproject.toml` is that of cpp-tiff's and cpp-zarr's wheels.
- `README.md` is also the PyPI page (`python/setup.py` reads it): its links stay absolute URLs, its
  paths placeholders (`/path/to/data`). A commit message is one past-tense sentence: what changed, and why.

### Releases

- The version is `project(... VERSION x.y.z)` in `CMakeLists.txt` alone: the program, `piw::version()`, the
  files' ImarisDataSet Version attribute and the Python package follow it, and the tests compare with it.
- A release: a tag `vX.Y.Z`; a GitHub release with the three systems' release folders, from the maintainers'
  builds; wheels on PyPI, which a maintainer uploads: Linux and Windows from a `wheels.yml` run of the release
  commit, macOS from the maintainers' builds (macOS 13 or newer).
- Wheels from a clone: `cibuildwheel python --output-dir wheelhouse` (Linux: Docker or Podman; about 10 min on 4
  cores; `CIBW_BUILD=cp312-*` for one Python).

## Never

- Never commit data files, credentials or a site's host, path, user or dataset names.
- Never loosen a test or timeout to make it pass: find the cause.
- Agents only prepare a release: never tag, publish or upload without a maintainer's go for it. Never force-push.
- Never add a `.claude/CLAUDE.md`, `CLAUDE.local.md`, `AGENTS.override.md`, or a `CLAUDE.md` but a root one whose
  first line is `@AGENTS.md`: they would hide this file.

<!-- agents-md: template 1; modules: compute -->
