# Modified ImarisWriter files

The converter is built on [ImarisWriter](https://github.com/imaris/ImarisWriter), which CMake
fetches at a pinned commit (`b128e6e7d1a147261e9d5caf24ebc6b5c9c63779`, see `CMakeLists.txt`).
`overrides/` holds modified copies of a few of its files, at the same relative paths as upstream.
They are Apache-2.0 like the rest of ImarisWriter, keep the original copyright and license header,
and say at the top that they were modified; `NOTICE` says the same for the directory.

The converter writes the images on Windows with it. On Linux and macOS `src/engine.cpp` writes them, which
must give the same chunks, histograms, metadata and thumbnail: the tests `engine` and `engineFloat` compare
the two (`PIW_ENGINE=iw` sends every image here; float32 and uint32: see `src/enginechains.h` for the
histograms, which copy the order in which `bpImsImage3D` counts, and for what may differ). It
takes the pyramid and the chunk sizes from `src/imscore.h`, and the thumbnail from ImarisWriter's builder,
so moving the pin or changing how the voxels are averaged, counted or compressed concerns both.

## How the build uses them

`cmake/imariswriter_overrides.cmake` copies the fetched `c/`, `interface/`, `interfaceC/` and
`writer/` into `<build>/imariswriter-patched/`, with each file of `overrides/` in place of the
upstream file, and ImarisWriter is compiled from that copy. A copy of the whole tree, not an
include-path order, is needed because a quoted `#include` looks in the including file's directory
first: an upstream file would otherwise still see the upstream version of an overridden header.

`upstream.sha256` holds the SHA-256 of every overridden upstream file at the pinned commit (line
endings normalized to LF). Configuring stops with an error if a fetched file differs, if a listed
file has no override, or if an override has no hash, so moving the pin can never mix an override
with an upstream version it was not made from.

To add an override: copy the upstream file at the pinned commit to `overrides/<same path>`, add its
`sha256sum` line to `upstream.sha256`, add the modification line below the license header, change
it, and list the change here. To move the pin: for each override, apply the changes listed here to
the new upstream file, and record the new upstream file's hash.

## Changes

### A failed write ends the conversion

A failed write used to hang the conversion forever: the error of `H5Dwrite_chunk` (disk full, quota,
file-size limit, I/O error) was re-thrown in a compute-thread task and dropped by the thread pool,
the resample closures of the blocks that were never submitted were never run, and
`FinishWriteDataBlocks` polled their count forever. Errors of the resampling, compression and
histogram threads were dropped the same way, and errors of the final close of the file were ignored.
Now the first error of any thread ends the conversion: `bpImageConverterC_CopyBlock*` (from its next
call) and `bpImageConverterC_Finish` report it through `bpImageConverterC_GetLastException`, and
`bpImageConverterC_Destroy` returns after all threads have stopped. The data written is unchanged.

- `writer/bpMultiresolutionImsImage.h`, `.cxx`
  - A shared pipeline state (`bpPipelineState`) keeps the first error raised in any thread, and
    counts the resample closures and the lower-resolution compute tasks they queue that are not
    finished yet; it replaces `mResampleCount`. Each is counted for as long as a copy of it exists, so
    one that throws, or is dropped because its block's write could not be started, still counts as
    done. (The full-resolution compute tasks, one per copied slice, are not counted, to keep the copy
    path as it was; `WaitAll` of the compute thread waits for them.)
  - Compute-thread tasks, resample closures and histogram tasks catch their exceptions and record
    them; once something has failed, compute tasks and resamples skip their work.
  - `CopyData` throws the recorded error. `FinishWriteDataBlocks` waits for the compute thread and
    then on the pending count (condition variable) instead of polling the resample count, which kept
    the calling thread busy, never ended after a lost resample, and could see 0 while the compute task
    queued by the last resample had not run yet; it returns as soon as an error is recorded and
    throws it.
  - `WriteMetadata` closes the file (`bpWriter::Close`) after the metadata and the thumbnail.
  - The destructor stops new work and waits until every thread is idle before the members are
    destroyed (tasks still queued after a failure used the image and its thread pools).
- `writer/bpWriterThreads.cxx`
  - The first failed write (or failed resample/compression in a compression thread) is kept; every
    later `StartWrite` and `FinishWrite`, and the wait for free buffer memory, throw it, and the
    writes still queued are skipped (when creating the file failed, there is no HDF5 writer to call).
  - A block whose resample or compression throws still returns its buffer memory (otherwise the
    wait for free memory spun forever).
  - The free-memory count is atomic: the histogram threads return memory concurrently.
- `writer/bpWriter.h`, `writer/bpWriterCompressor.h`, `.cxx`
  - New `Close()`, forwarded to the HDF5 writer.
  - `bpWriterCompressor` throws "the output file was not created" instead of calling a missing
    HDF5 writer; its destructor catches every exception.
- `writer/bpWriterHDF5.h`, `.cxx`
  - `Close()` closes the cached datasets and groups, then calls `H5Fflush` and `H5Fclose` and
    throws if either fails (before, the destructor closed the file and ignored the result, so an
    error reported at close, typical of NFS, gave exit code 0 and a damaged file).
  - The messages of a failed write, a failed dataset creation, a failed close and a file that
    cannot be created end with the reason from HDF5's error stack (for a failed system call only
    the system's message, such as "No space left on device").

### Nothing stays open when memory runs out

A failed allocation in the first two places left the file open for as long as the process ran, and in the
others it ended the process or was not reported.

- `c/bpImageConverterC.cxx`
  - `bpImageConverterC_Create` destroys the converter, which has the file open, when it ends with an
    exception (no memory to note the thread's error text).
- `writer/bpWriterHDF5.cxx`
  - `WriteHistogramImpl` copies the counts before it creates the dataset, not while that is open.
- `writer/bpMultiresolutionImsImage.cxx`
  - The destructor stops the threads without a message text (`bpPipelineState::Stop`): it made one, and an
    exception must not leave a destructor.
- `writer/bpMemoryManager.cxx`
  - `GetMemory` frees the block's memory when the clean-up that would return it cannot be made, and
    `ReturnMemory`, which destructors call, frees it when the list of free memory cannot grow.
- `writer/bpThreadPool.cxx`
  - A task's place in the pool's lists is made by `Run` and goes with the task until its callback has been
    called, and its error is kept as an `exception_ptr`: a worker that finished a task needed memory for both,
    and an exception there ended the process. A thread that cannot be started leaves its tasks to the others.
- `writer/bpWriterThreads.cxx`, `writer/bpMultiresolutionImsImage.cxx`
  - A failure whose message cannot be copied is kept as "out of memory"; the exception was lost in the pool.

### Destroy at any point

`bpImageConverterC_Destroy` may be called at any time: before the first block, part-way (the
converter stops so after a read error, a cancel, Python's Ctrl-C or a failed write), after the last
block without `bpImageConverterC_Finish`, or after it. It returns once every thread of the converter
has stopped. Without `Finish` it stops the conversion, and the file it leaves is not a usable .ims:

- the blocks that were already handed to the compression threads are compressed and written; the
  compute tasks and resamplings still queued are skipped, so lower resolution levels are partial;
- no histograms, no `/DataSetInfo` (metadata) and no `/Thumbnail` are written;
- the HDF5 file is closed: a well-formed HDF5 file with the root attributes and the data written so
  far. The converter (`src/converter.cpp`) deletes it.

Destroying a converter without `Finish` used to corrupt the heap now and then ("free(): corrupted
unsorted chunks"; in about half of the test-suite runs, which stop a few conversions early), which is
why the converter called `Finish` before `Destroy` even for a file it was about to delete. A worker
of `bpThreadPool` destroyed a finished task's function, and the memory blocks it had captured, only
after counting the task as finished and waking the waiting threads. The destructor of
`bpWriterThreads` had just waited for its writer thread that way, freed its memory manager, and the
writer thread then returned its last task's blocks to the freed manager (AddressSanitizer:
heap-use-after-free in `bpMemoryManager::ReturnMemory`, from `bpThreadPool::TreadLoop`).

- `writer/bpThreadPool.cxx`
  - A worker destroys a task's function, with everything it captured, before the task counts as
    finished: a thread that waits for the pool (`WaitAll`, `WaitSome`, `WaitOne`) may destroy what
    the captures refer to as soon as it returns.
  - A finished task wakes every waiting thread (`notify_all`, was `notify_one`): several threads can
    wait on one pool at a time (the histogram threads, for instance, wait for the writer thread's
    buffer memory while `Finish` writes the histograms), and a single notification could wake one
    whose condition did not hold and leave the others waiting.
- `writer/bpWriterThreads.cxx`, `writer/bpWriterCompressor.h`, `.cxx`
  - The thread pools are declared last, so that they are joined, and the tasks still queued are
    destroyed, before the members their tasks use: the memory manager and the compression algorithm
    of `bpWriterThreads`, the progress callback and counters of `bpWriterCompressor`. Threads that
    queue work for others are joined first: compression, then writer, then progress callback.

### The output file exists before the first write

- `writer/bpWriterCompressor.cxx`
  - The constructor creates the HDF5 writer, and with it the file, on the calling thread. It was
    created by a task queued through the compression threads to the writer thread, so when the first
    block's compression finished before that task's, the block's write came first and found no
    writer: the conversion failed with "the output file was not created" (seen for volumes of one
    block, about once in 40 runs of the test suite; upstream dereferences the missing writer). A file
    that cannot be created is now reported by `bpImageConverterC_Create`.

### A larger in-flight budget

- `writer/bpWriterCompressor.cxx`
  - The memory for the blocks that are compressed but not written yet (raw and compressed bytes,
    the budget `bpWriterThreads` waits on) is at least 2 GB (`kMinInFlightBufferMB`), upstream
    `threads*3 + 32` MB (56 MB at 8 threads). With the small budget every stall of the HDF5 writer
    thread stopped the compression threads at once; the converter's early writeback
    (`src/converter.cpp`) makes such stalls more frequent, since the writer thread then shares the
    file with the kernel's writes. Measured on one 43 GB volume at 8 cores, the compute thread's
    wait for the budget dropped from 19 s to 0.2 s. The budget bounds the memory: it is taken only
    while blocks wait for the writer (and kept for reuse until the converter is destroyed). The
    data written is unchanged.

### Faster histograms of float32 and uint32 data

The histogram of a float32 or uint32 block was filled one voxel a call, which was more than half of
the CPU time of converting an array. The bins are adaptive (their limits move when a value falls
outside them), so the values must be added in order; but while the bins cover the values, adding one
moves nothing. The histograms written are the same.

- `writer/bpHistogram.h`, `.cxx`
  - `bpHistogramBuilderAdaptive::AddValues`, for `bpFloat` and `bpUInt32` values: the same result as
    `AddValue` on each value in order. Values inside the bins are counted four at a time with the
    arithmetic of `GetBinId` (SSE2 where the compiler has it, as on every x86-64, else a plain
    loop), and NaN beside them in the first bin, as `AddValue` does; the values that move the bins,
    calls of a few values, and every value while the builder has no finite range (empty, a single
    value so far, infinite or NaN limits) go to `AddValue`. The `histogram` test compares both with
    upstream's `AddValue` (`tests/histogramtest.cpp`), and `histogramScalar` does with the plain
    loop on x86-64.
- `writer/bpMultiresolutionImsImage.cxx`
  - `AddHistogramValues` hands float32 and uint32 blocks to `AddValues`: a whole block in one call,
    the rows of a padded one gathered 4,096 values at a time. uint8 and uint16 blocks are counted as
    before.

### A histogram that never ended

For some float32 and uint32 values upstream's `AddValue` never returned, and the conversion hung. It
moves the bins in two loops until they cover the value, and three things could keep them from it:

- `ToInt` casts a float to an integer that cannot hold it, which C++ leaves undefined. On x86-64 the
  result is the smallest integer, and the bins never reach the value: +inf after a finite value, 1e19
  after 5. arm64 returns the nearest integer, and only two huge values (1e30, then 1.1e30) did it.
- With an infinite lower limit (-inf first, or after a constant), `ResetBins` doubled the bin size
  for ever (x86-64).
- The upper limit belongs to no bin, and just below a power of two it can round to the largest value:
  16777215 and 16777216, or 0.99999994 and 1.0 (a mask or a ratio that is 1.0 almost everywhere).

`writer/bpHistogram.cxx` now detects this and goes on with bins that always end. **Every other
histogram is upstream's, bit for bit,** unless its limits are not finite (next section).

- `MoveBins` holds the two loops. A loop that calls `ResetBins` a second time never ends: within a
  loop every such call has the same arguments and leaves the same bins, and between two calls each
  turn moves a limit outwards, to another float. A loop that ends calls it at most once, so none of
  those is stopped. `ResetBins` itself never ends if its bin size is infinite and still too small.
- From that value on the builder's bins are closed: the upper limit belongs to the last bin, the
  limits are finite, and they widen by doubling the range, which joins whole bins (`Widen`). Values
  beyond +-1e33, infinities and NaN are counted apart, and `GetHistogram` adds them to its first and
  last bin (NaN to the first), so the limits are about those of the finite values. A merge with a closed
  builder gives a closed one.
- `ToInt` gives what the cast gives on each processor, without the undefined cast, since histograms
  that end depend on it. For infinities and values above about 1e19 arm64 and x86-64 files can
  therefore still have other limits.

The `histogram` test compiles upstream's file too: it compares the two for data upstream ends on, and
checks the closed bins for data it does not.

### Histogram limits of `nan` and `inf`

Upstream's histogram could also end with limits that are not finite: `nan` for a -inf after ordinary
values, for NaN as the first value and (arm64) for any infinity, `nan` or `inf` for values of 3e35 or
more, such as the no-data values -3.4e38 and 3.4e38 among ordinary ones. `HistogramMin`,
`HistogramMax`, the `ColorRange` and the thumbnail were then useless.

- `writer/bpHistogram.cxx`
  - From the first value on that takes a limit beyond +-1e33, a builder fills a second set of bins
    (`mUsable`) beside its own: closed bins, as above, that start as its bins before that value. `Merge`
    merges both sets. `GetHistogram` returns the second set only if the limits of the first are not
    finite; if they are, the histogram is upstream's, bit for bit. A volume with a few NaN or -inf only
    in a later group of blocks has finite limits upstream, so its file does not change, although
    upstream counts all values of that group in the first bin.
  - Where upstream would not return and there is a second set, that set is what remains (`GiveUp`).
  - The limits are then about those of the values up to +-1e33. A merge joins whole bins, so an end can
    miss the outermost values by about 0.3% of the range, or by more where upstream's own bins had
    already lost a value. An image without any such value gets 0 and 0.

### Display ranges beyond int32

- `writer/bpImageConverterImpl.cxx`
  - `AdjustColorRange` cut the upper limit of the `ColorRange` to a whole number with a cast to int32,
    which is undefined from 2^31 on (`-2147483648.000` on x86-64, `2147483648.000` on arm64), so uint32
    and float32 images with larger values got a wrong range. `TruncateColorLimit` casts only what fits.
    `src/imscore.h` holds the same rule for the cluster steps.

### Display ranges of small float32 images

Upstream writes the upper limit of a `ColorRange` as a whole number and every limit with three decimals. A
float32 image of 0 to 1 therefore got the range 0 to 0 and a white thumbnail, and one below about 0.01
lost its histogram limits too. The voxels were right. uint8, uint16 and uint32 images are not affected.

- `writer/bpImageConverterImpl.cxx`
  - `AdjustColorRange` keeps the fraction of a float32 image's upper limit if the range before the cut is
    less than 10 (`bpIsSmallColorRange`, also for an image of one value). Larger ranges are upstream's.
- `writer/bpHistogram.h`, `writer/bpMultiresolutionImsImage.h`, `.cxx`
  - `GetBin` takes the limits as whole numbers, so that with two or more time points a range of 0 to 1 was
    squeezed into half of the bins, and a smaller one into fewer. For the small ranges above the bins now
    span just the range, and the limits are the ones the file states, which are all the cluster steps know.
- `writer/bpWriterHDF5.cxx`
  - `HistogramMin`, `HistogramMax` and `ColorRange` of float32 images get as many decimals as their range
    needs for 4 significant digits (`bpLimitDecimals`), and never fewer than three; no exponents.
- `src/imscore.h` (`layoutBin`, `channelColorHistMulti`) and `src/mono.cpp` (`adaptiveColorRange`)
  hold the same rules for the cluster steps.

### Time points with limits far apart

- `writer/bpHistogram.h`, `writer/bpMultiresolutionImsImage.cxx`
  - With two or more time points the `ColorRange` comes from their histograms joined in one layout.
    With limits more than about 5.2e33 apart (noise with one 3e35), `GetBin` cast an infinite position
    to an integer, which C++ leaves undefined: x86-64 gave bin 0, arm64 an index outside the array,
    which was then written to. Such a value now counts in bin 0 on every processor, as on x86-64.
  - Rounding could take a value just below the upper limit one past the last bin (time points of -2e7,
    1 and 0.5), and its count was added behind the array. It is now left out, so that files stay as
    they were on x86-64.
  - `layoutBin` in `src/imscore.h` holds the same rule for the cluster steps.

### No block is exactly as long as its data

In the format of HDF5's LZ4 filter (32004) a block whose stored size is its raw size is not compressed,
and readers copy it. ImarisWriter stores LZ4's output always, so a chunk that LZ4 happened to give
exactly its raw size (random bytes behind a run of zeros of about 1/255 of the chunk, for instance) was
read as wrong voxels by h5py with HDF5's own plugin, by Imaris's reader (checked with ImarisConvert) and,
up to 1.4.0, by `read_ims`.

- `writer/bpLZ4.cxx`
  - Such a block, and no other, is compressed again with `LZ4_compress_fast` and a growing
    acceleration until its size differs, and else stored as literals, which is always longer.
    `src/imscore.h` (`lz4Block`) does the same for the engine and the cluster steps, and the
    `chunkSize` test compares them.
  - The capacity passed to LZ4 leaves out the 16 bytes of the header, which are in the same buffer.

### The largest uint32 values in the reduced levels

- `writer/bpMultiresolutionImsImage.cxx`
  - A voxel of a reduced level is the average of its block as a float, cast to the sample type. For uint32
    an average of 4294967168 or more rounds to 2^32, which uint32 cannot hold, and the cast is undefined:
    x86-64 gave 0, arm64 4294967295, so a label image with 4294967295 for "no label" showed 0 there in
    every reduced level. `AverageToVoxel` gives 4294967295 on every processor; every other value is as it
    was. The direct engine has the same rule (`src/enginekernels.h`). The cluster steps, whose own averages
    (`boxDown` in `src/imscore.h`, `downChunk` in `src/parallel.cpp`) take uint8 and uint16 only, need none.

### Chunks that the next level can halve

The rule for the chunk sizes can give a chunk of 1 voxel along an axis that the next resolution level halves:
for thin, long images (one or a few voxels along X or Y), mostly with many time points, such as 94 x 1 x 5754
uint16 voxels and 49 time points. The next level then takes blocks of half a voxel, and `InitCopyBlocksLeft`
divided by 0: a conversion by one process ended with SIGFPE on x86-64. The cluster steps, which do not
use that code, wrote such images with chunks of 1 voxel, and with the right voxels.

- `writer/bpOptimalBlockLayout.cxx`
  - `GetOptimalBlockSizes` looks at the sizes of upstream's rule, and only if they have such a chunk it takes
    those of the same rule with at least 2 voxels along every axis up to its last halving. So the layout
    of every image that one process could convert before is unchanged. The cluster steps give the others
    the new chunks too, so that every way of converting an image writes the same file; a workdir that
    1.4.0 planned for one of them cannot be planned again. The rule may then pad to four times the
    image instead of twice, since a block of 2 x 2 pads an image of one voxel along X or Y to twice its size
    already; with upstream's limit it often found nothing and took blocks that pad 16 times and more. A
    minimum at the halved level alone is not enough: where the level above it has chunks as long as the
    whole budget, no layout would be left.
    `src/imscore.h` holds the same rule for the direct engine and the cluster steps; the `thin` test compares them.

### The file format does not depend on the HDF5 library's defaults

- `writer/bpWriterHDF5.cxx`
  - The file is created with the library-version bounds (V18, V18), closed and opened again, and
    every group, dataset and attribute is created after that reopen, which upstream does with the
    default file-access list. Its bounds decide the format of those objects, so the reopen now sets
    (V18, V18) too. With HDF5 1.14 this changes nothing: the library raised the default low bound to
    V18 on opening a file with a version-2 superblock, which every output has. HDF5 2.x no longer
    does, and its defaults allow newer formats than 1.14 wrote. The `fileFormat` test checks the
    structures that follow from the pin (`tests/formattest.cpp`). With HDF5 2.3.0 the pin is a
    safeguard: the default reopen, with the bounds (V18, V200), writes the same structures for every
    object PIW creates, so the test would not notice a lost pin; it would notice a later library
    whose defaults write other structures.
