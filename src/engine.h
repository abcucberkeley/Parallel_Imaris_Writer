// The direct engine: writes an .ims without ImarisWriter's pipeline. Internal to the converter
// (ImsWriter in converter.cpp chooses it); Linux and macOS.
//
// ImarisWriter copies every voxel twice on the feeding thread and hands every compressed chunk to one HDF5 thread,
// and those two threads, not the arithmetic, set the speed of a conversion with many threads. Here every thread
// takes whole chunks: it gathers a level-0 chunk from the source, counts its values, averages it into its parent
// chunk of the next level, compresses it, and goes on with the parent when it brought the parent's last voxels. The
// compressed chunks enter the file in one fixed order (engine.cpp), collected in segments of 4 MiB per level, which a
// few writer threads pwrite. HDF5 is called only at the end, to build the file's structure over the chunks already in
// place (monobuild.h, the single-file cluster steps' code). The file is laid out as: superblock, groups, attributes,
// histograms and thumbnail; the chunks; the chunk indexes.
//
// The chunks' bytes, the histograms, the attributes, the levels and the thumbnail are those ImarisWriter writes, for
// every block size and thread count. Only the chunks' places differ: ImarisWriter's change from run to run; the
// engine's depend on the image and the regions (-C) alone, not on the threads. And for float32 and uint32:
//   - the histograms of the levels above 0 depend on the order in which the chunks are counted. ImarisWriter's changes
//     with its threads; the engine's is fixed (enginechains.h). Now and then the two files' bins differ there, and with
//     them HistogramMin and HistogramMax. Level 0's, and with it the ColorRange, are ImarisWriter's for the same blocks;
//   - a NaN averaged from several NaN (or infinities) can have another sign or payload.
#ifndef PIW_ENGINE_H
#define PIW_ENGINE_H

#include "parallelimariswriter.h"
#include "imsmeta.h"
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

namespace piw {
namespace detail {

struct EngineImage {
    DataType type = DataType::UInt16;
    uint64_t size[3] = {0, 0, 0};                    // Imaris X, Y, Z
    // The blocks in which ImarisWriter would get the voxels: the order in which it counts float32 and uint32, and so
    // their level-0 histogram, follows from them (enginechains.h). Not used for uint8 and uint16.
    uint64_t block[3] = {64, 64, 64};
    int channels = 1, timepoints = 1;
    float voxelSize[3] = {1, 1, 1};
    imsmeta::Metadata metadata;
};

class Engine {
public:
    virtual ~Engine() {}   // without a successful finish: stops and joins every thread and closes the file

    // Takes the voxels [lo, hi) of (channel, timepoint). src: the voxel lo; stride: elements between neighbours along
    // X, Y, Z. src is not used after the call. The regions of a volume come one after the other and cover it once;
    // a volume is complete before the next one starts.
    // cancelled is asked polls times on the calling thread, spread over the work (true ends the call: Cancelled).
    virtual Status writeRegion(int channel, int timepoint, const uint64_t lo[3], const uint64_t hi[3], const void* src,
                               const int64_t stride[3], uint64_t polls, const std::function<bool()>& cancelled) = 0;

    // Writes what is left, then the HDF5 structure, and closes the file. check: also compares the closed file's
    // chunk indexes with the chunks written. Call with the library mutex held.
    virtual Status finish(bool check) = 0;

    // The file is written through the page cache (not O_DIRECT): the caller may start its writeback early.
    virtual bool buffered() const = 0;
};

// The file under its temporary name while a conversion writes it. It is new, never one that another conversion may
// have open, and stays this conversion's until the rename: a descriptor and a shared lock (flock) are held, and the
// lock tells the next conversion to the same output that this one runs. Where the file system has no locks (or, as SMB
// mounts of Linux, ones that refuse the holder's own writes), check finds out that another one took the name, unless
// that happens between the check and the rename. (A shared lock: HDF5 takes one too when it reads a file.) ImarisWriter
// knows nothing of all this: a conversion that it writes is not kept apart from another to the same output.
class OwnFile {
public:
    OwnFile() : mFd(-1), mAlone(false) {}
    ~OwnFile();   // gives up the lock and the descriptor; the file stays
    // Replaces what a killed conversion left under the name; fails when a running one has it.
    Status create(const std::string& file);
    // A file that is there and is completed in place (the single file of the cluster steps, which holds the placed chunks):
    // neither created nor removed. Fails when another program has it (NotFound: no such file). The lock is an exclusive
    // one until share, before the rename: from then on a reader may lock the file too.
    // renamed: asked with the lock, before anything is written, whether the open file has another name by now.
    Status adopt(const std::string& file, const std::function<bool(int)>& renamed = nullptr);
    Status share();            // fails when another program took the file while the lock was changed
    void unlock() noexcept;    // only the lock: from here on check alone tells
    int descriptor() const { return mFd; }
    Status check() const;      // whether the name still is this file
    void remove() noexcept;    // the file, if the name still is this file
private:
    OwnFile(const OwnFile&);
    OwnFile& operator=(const OwnFile&);
    bool ours(int& error) const noexcept;
    std::string mFile;
    int mFd;
    bool mAlone;               // adopt's exclusive lock is held
};

// For tests/enginetest.cpp alone, which sets it between conversions: 0 is the engine's own choice.
struct EngineProbe {
    uint64_t structureBytes = 0;            // the room in front of the chunks (a multiple of 4096)
    int workers = 0;                        // the threads that make chunks, whatever the call's threads and the CPUs
    bool noLocks = false;                   // as on a file system without locks
    bool lockRefusesWrites = false;         // as on an SMB mount of Linux
    std::atomic<size_t> waiting{0};         // compressed chunks that wait for their turn: now,
    std::atomic<size_t> mostWaiting{0};     // and at most since the file was opened
};
EngineProbe& engineProbe();

// Whether the engine writes this image: not on Windows, not with PIW_ENGINE=iw (tests), and not the rare image with a
// level whose chunks have an odd size along an axis that is halved (ImarisWriter then writes it).
bool engineTakes(const EngineImage& image);

// file: created, and open longer than the engine. name: its name. threads: the thread count of the call (OMP_NUM_THREADS). callbacks:
// its progress is called on the writer threads, one call at a time. NULL with status set on an error.
std::unique_ptr<Engine> openEngine(const EngineImage& image, const OwnFile& file, const std::string& name, int threads,
                                   const Callbacks& callbacks, Status& status);

}  // namespace detail
}  // namespace piw

#endif
