// The direct engine (engine.h). From the top down: DirectEngine takes regions, numbers the chunks they complete
// (plan) and turns them into chunk tasks for a WorkerPool; a worker finishes a chunk (process) and hands it in by its
// number (place), which appends it to its level's Segment; the SegmentWriter's threads write full segments to the
// file. finish() builds the HDF5 structure over them. A part of a shared file (PartPlaces) has PartRanges between the
// last two, which finds each segment its place there, and no structure.
//
// The order in the file. Within a region (all of a time point, or one -C block) the level-0 chunks are taken in row
// order: z, then y, then x, the order in which HDF5 reads the chunks of a selection; those of float32 and uint32
// parent by parent (depthFirst). Every chunk has the number it would get if one thread did all the work: a level-0
// chunk, then the parents it completes. Chunks enter the file by number, whichever thread was first; each level is cut
// into segments of its own; and so the file does not depend on the number of threads or their timing. About one XY layer
// of the region's parent chunks is open at a time, of float32 and uint32 a few chunks a level.
//
// A chunk that is ready too early waits, compressed; no thread starts a level-0 chunk while more than mMaxWaiting
// wait. This cannot stop the work: the lowest number still missing always belongs to a chunk that a running thread
// has in hand (level-0 chunks are taken in the order of their numbers, and a parent's number follows its children's).
#include "engine.h"

#ifdef _WIN32
namespace piw { namespace detail {
bool engineTakes(const EngineImage&){ return false; }
uint64_t engineChunkRows(const EngineImage&){ return 1; }
std::unique_ptr<Engine> openEngine(const EngineImage&, const OwnFile&, const std::string&, int, const Callbacks&, Status& status){
    status = Status(Code::Unsupported, "The direct engine is not supported on this platform.");
    return std::unique_ptr<Engine>();
}
std::unique_ptr<Engine> openPartEngine(const EngineImage&, PartPlaces&, const std::string&, int, const Callbacks&, Status& status){
    status = Status(Code::Unsupported, "The direct engine is not supported on this platform.");
    return std::unique_ptr<Engine>();
}
OwnFile::~OwnFile(){}
Status OwnFile::create(const std::string&){ return Status(Code::Unsupported, "The direct engine is not supported on this platform."); }
Status OwnFile::adopt(const std::string&, const std::function<bool(int)>&){ return Status(Code::Unsupported, "Adopting a file is not supported on this platform."); }
Status OwnFile::share(){ return Status(); }
void OwnFile::unlock() noexcept {}
Status OwnFile::check() const { return Status(); }
void OwnFile::remove() noexcept {}
bool OwnFile::ours(int&) const noexcept { return false; }
} }
#else

#include "blockcopy.h"
#include "enginechains.h"
#include "enginekernels.h"
#include "imscore.h"
#include "imsthumb.h"
#include "lz4.h"
#include "monobuild.h"
#include "piwfile.h"
#define XXH_NAMESPACE LZ4_   // as lz4_static is built
#include "xxhash.h"
#include <omp.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <exception>
#include <map>
#include <mutex>
#include <new>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>
#include <dirent.h>
#include <fcntl.h>
#include <pthread.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/vfs.h>
#endif

namespace piw {
namespace detail {
namespace {

const size_t kPage = 4096;                     // O_DIRECT wants addresses, lengths and offsets in multiples of it
const size_t kSegmentBytes = (size_t)4 << 20;  // a segment is written once it holds this much
const int kDirectWriters = 12;                 // threads writing past the page cache: more gain nothing
const int kBufferedWriters = 1;                // through the page cache: more only contend for it
// Full segments waiting for a writer. Network storage is the slowest step, and what waits is written while the next
// input is read, so many may wait (0.5 GB; twice that gained nothing); a page cache that cannot keep up gains nothing
// from a long queue.
const size_t kDirectBacklog = 128, kBufferedBacklog = 32;
// A part of a shared file goes out in calls that the mount sends as one request each: NFS then stores the bytes with the
// request, while a call of several asks the server afterwards to sync the file, which waits for all that other machines
// are writing to it. Requests this small need more threads.
const size_t kPartCall = (size_t)1 << 20;
const int kPartWriters = 48;

void nameThread(const char* name){
#if defined(__linux__)
    pthread_setname_np(pthread_self(), name);
#else
    pthread_setname_np(name);
#endif
}

// ---------------- worker threads ----------------

// Threads that live as long as the pool (a series has thousands of volumes) and sleep between rounds.
class WorkerPool {
public:
    WorkerPool() : mBody(NULL), mRound(0), mHelpers(0), mRunning(0), mStop(false) {}
    ~WorkerPool(){
        {
            std::lock_guard<std::mutex> lock(mMutex);
            mStop = true;
        }
        mWake.notify_all();
        for(std::thread& t : mThreads) t.join();
    }

    // Runs body(0) on the calling thread and body(1) ... body(workers - 1) on others, and returns when all have
    // returned. body must not throw and must not need every worker: a thread the system refuses is left out.
    void run(int workers, const std::function<void(int)>& body){
        start(workers - 1);
        {
            std::lock_guard<std::mutex> lock(mMutex);
            mBody = &body;
            mHelpers = mRunning = std::min(workers - 1, (int)mThreads.size());
            ++mRound;
        }
        mWake.notify_all();
        body(0);
        std::unique_lock<std::mutex> lock(mMutex);
        mDone.wait(lock, [this]{ return mRunning == 0; });
    }

private:
    void start(int helpers){
        if((int)mThreads.size() >= helpers) return;
        try{
            mThreads.reserve((size_t)helpers);
            while((int)mThreads.size() < helpers){
                const int id = (int)mThreads.size() + 1;
                const uint64_t seen = mRound;   // changed by this thread only
                mThreads.emplace_back([this, id, seen]{ loop(id, seen); });
            }
        }
        catch(const std::system_error&){}       // no more threads: those that started do the work
    }
    void loop(int id, uint64_t seen){
        nameThread("piw-engine");
        std::unique_lock<std::mutex> lock(mMutex);
        for(;;){
            mWake.wait(lock, [&]{ return mStop || mRound != seen; });
            if(mStop) return;
            seen = mRound;
            if(id > mHelpers) continue;
            const std::function<void(int)>& body = *mBody;
            lock.unlock();
            body(id);
            lock.lock();
            if(--mRunning == 0) mDone.notify_one();
        }
    }

    std::mutex mMutex;
    std::condition_variable mWake, mDone;
    const std::function<void(int)>* mBody;
    uint64_t mRound;
    int mHelpers, mRunning;   // of the current round
    bool mStop;
    std::vector<std::thread> mThreads;
};

// ---------------- the file ----------------

// A buffer of whole compressed chunks, written with one call.
struct Segment {
    uint8_t* data = NULL;
    size_t used = 0;
    uint64_t offset = 0;
    uint64_t chunks = 0;
};

// Whether to write past the page cache. On network storage that is what makes several writers faster than one. On a
// local disk or in memory Linux's page cache takes the data at once, as it does for ImarisWriter, and a conversion
// need not wait for the disk. macOS's now and then held the one writer up for seconds, and the last close of the
// file for tenths of a second: there every disk is written past it.
bool pastPageCache(int fd){
#if defined(__linux__)
    struct statfs fs;
    if(fstatfs(fd, &fs) != 0) return false;
    switch((uint32_t)fs.f_type){
        case 0x6969:       // NFS
        case 0x0bd00bd0:   // Lustre
        case 0x47504653:   // GPFS
        case 0x19830326:   // BeeGFS
        case 0x00c36400:   // Ceph
        case 0xff534d42:   // CIFS
        case 0xfe534d42:   // SMB2
            return true;
        default:
            return false;
    }
#else
    (void)fd;
    return true;
#endif
}

// Writes segments at the offsets given to them, from its own threads, and keeps their buffers.
class SegmentWriter {
public:
    explicit SegmentWriter(const Callbacks& callbacks)
        : mCallbacks(callbacks), mFd(-1), mDirect(false), mRefuse(false), mCapacity(0), mMaxBuffers(0), mMaxQueue(SIZE_MAX), mCall(SIZE_MAX), mWriters(0), mIdle(0),
          mStop(false), mFailed(false), mTotalChunks(0), mWrittenChunks(0), mWrittenBytes(0) {}
    ~SegmentWriter(){
        Status status;
        status.code = Code::Cancelled;   // no text, which could need memory that is not there
        fail(std::move(status));         // what still waits is dropped
        join();
        if(mFd >= 0) ::close(mFd);
        for(uint8_t* p : mBuffers) free(p);
    }

    // holders: segments that are open at once, one a level. largest: the largest chunk's bytes, compressed at worst.
    // part: the file is shared with other processes; held: segments that may wait for their place in it besides.
    // The file stays open after close: its owner holds it.
    Status open(int descriptor, const std::string& file, size_t holders, size_t largest, uint64_t totalChunks, bool part = false, size_t held = 0){
        mFile = file;
        mTotalChunks = totalChunks;
        mCapacity = (kSegmentBytes + largest + kPage - 1)/kPage*kPage;
        mFd = fcntl(descriptor, F_DUPFD_CLOEXEC, 0);
        if(mFd < 0) return Status(Code::WriteFailed, "Could not open " + file + ": " + strerror(errno));
        // Tests only: buffered = through the page cache; direct = past it; einval = that, with the first write refused
        // as some file systems do that accept the flag.
        const char* io = getenv("PIW_ENGINE_IO");
        const std::string mode = io ? io : "";
        if(mode == "direct" || mode == "einval" || (mode != "buffered" && pastPageCache(mFd))) mDirect = setDirect(true);
        mRefuse = mDirect && mode == "einval";
        mWriters = !mDirect ? kBufferedWriters : part ? kPartWriters : kDirectWriters;
        if(part && mDirect) mCall = kPartCall;
        // A part may need many buffers for what waits for its place (held). The queue of a slow storage must not take
        // them: the memory would grow with the image's planes.
        const size_t backlog = mDirect ? kDirectBacklog : kBufferedBacklog;
        mMaxQueue = part ? backlog : SIZE_MAX;
        mMaxBuffers = holders + held + (size_t)mWriters + backlog;
        return Status();
    }
    bool direct() const { return mDirect; }
    bool failed() const { return mFailed; }
    Status status(){
        std::lock_guard<std::mutex> lock(mMutex);
        return mStatus;
    }
    // The first failure stays: nothing more is written, and a thread waiting for a buffer goes on without one.
    void fail(Status status){
        {
            std::lock_guard<std::mutex> lock(mMutex);
            if(!mFailed) mStatus = std::move(status);
            mFailed = true;
        }
        mFree.notify_all();
    }
    // In a catch block: what was thrown ends the conversion (Internal, as converter.cpp reports it). Without memory
    // for the message it goes without one.
    void failWithException() noexcept {
        Status status;
        status.code = Code::Internal;
        try{
            try{ throw; }
            catch(const std::exception& e){ status.message = std::string("Internal error: ") + e.what(); }
            catch(...){ status.message = "Internal error: unknown exception"; }
        }
        catch(...){}
        fail(std::move(status));
    }

    // An empty buffer of segment size plus the largest chunk. When the writers are behind: waits for one, or returns
    // NULL at once (wait false). NULL after a failure too.
    uint8_t* buffer(bool wait){
        std::unique_lock<std::mutex> lock(mMutex);
        const auto ready = [this]{ return mFailed || (mQueue.size() <= mMaxQueue && (!mFreeBuffers.empty() || mBuffers.size() < mMaxBuffers)); };
        if(wait && !ready()){
            ++engineProbe().bufferWaits;
            mFree.wait(lock, ready);
        }
        if(mFailed || !ready()) return NULL;
        if(mFreeBuffers.empty()){
            mBuffers.reserve(mBuffers.size() + 1);
            mFreeBuffers.reserve(mBuffers.size() + 1);   // so that handing it back cannot fail
            void* p = NULL;
            if(posix_memalign(&p, kPage, mCapacity) != 0) throw std::bad_alloc();
            mBuffers.push_back((uint8_t*)p);
            return (uint8_t*)p;
        }
        uint8_t* p = mFreeBuffers.back();
        mFreeBuffers.pop_back();
        return p;
    }
    // Hands a segment (its offset set) to the writers; its buffer comes back by itself.
    void submit(const Segment& segment){
        {
            std::lock_guard<std::mutex> lock(mMutex);
            mQueue.push_back(segment);
            EngineProbe& probe = engineProbe();
            if(mStop) ++probe.lateSegments;
            if(mQueue.size() > probe.mostQueued) probe.mostQueued = mQueue.size();
            if((size_t)mIdle < mQueue.size() && (int)mThreads.size() < mWriters){
                try{
                    mThreads.emplace_back([this]{
                        nameThread("piw-write");
                        try{ work(false); }
                        catch(...){ failWithException(); }
                    });
                }
                catch(const std::system_error&){ mWriters = (int)mThreads.size(); }
            }
            if(!mThreads.empty()){
                mWork.notify_one();
                return;
            }
        }
        work(true);   // no thread to be had: written here
    }
    // Writes what is queued, joins the threads and closes its descriptor.
    Status close(){
        join();
        const int fd = mFd;
        mFd = -1;
        // a network file system may report a failed buffered write only here
        if(fd >= 0 && ::close(fd) != 0) fail(writeError(errno));
        return status();
    }

private:
    Status writeError(int error) const {
        return Status(Code::WriteFailed, "Could not write to " + mFile + ": " + strerror(error));
    }
    bool setDirect(bool on){
#if defined(__linux__)
        const int flags = fcntl(mFd, F_GETFL);
        return flags >= 0 && fcntl(mFd, F_SETFL, on ? flags | O_DIRECT : flags & ~O_DIRECT) == 0;
#else
        return fcntl(mFd, F_NOCACHE, on ? 1 : 0) == 0;
#endif
    }
    void join(){
        {
            std::lock_guard<std::mutex> lock(mMutex);
            mStop = true;
        }
        mWork.notify_all();
        for(std::thread& t : mThreads) t.join();
        mThreads.clear();
    }
    void work(bool untilEmpty){
        std::unique_lock<std::mutex> lock(mMutex);
        for(;;){
            if(mQueue.empty()){
                if(mStop || untilEmpty) return;
                ++mIdle;
                mWork.wait(lock);
                --mIdle;
                continue;
            }
            const Segment segment = mQueue.front();
            mQueue.pop_front();
            lock.unlock();
            while(!untilEmpty && engineProbe().writes == EngineProbe::Hold) std::this_thread::sleep_for(std::chrono::milliseconds(1));
            const int error = mFailed ? 0 : engineProbe().writes == EngineProbe::Fail ? ENOSPC : write(segment);
            if(error) fail(writeError(error));
            else if(!mFailed) reportProgress(segment);
            lock.lock();
            mFreeBuffers.push_back(segment.data);
            mFree.notify_one();
        }
    }
    int write(const Segment& segment){   // 0 or the errno
        const size_t bytes = (segment.used + kPage - 1)/kPage*kPage;
        memset(segment.data + segment.used, 0, bytes - segment.used);
        size_t done = 0;
        bool retried = false;
        while(done < bytes){
            ssize_t n;
            if(mRefuse.exchange(false)){ n = -1; errno = EINVAL; }
            else n = pwrite(mFd, segment.data + done, std::min(bytes - done, mCall), (off_t)(segment.offset + done));
            if(n > 0){ done += (size_t)n; continue; }
            if(n < 0 && errno == EINTR) continue;
            // O_DIRECT accepted by the open and refused by the write (some file systems; or what is left after a
            // short write is not aligned): on through the page cache
            if(n < 0 && errno == EINVAL && mDirect && !retried && setDirect(false)){ retried = true; continue; }
            return n < 0 ? errno : EIO;
        }
        return 0;
    }
    void reportProgress(const Segment& segment){
        if(!mCallbacks.progress) return;
        std::lock_guard<std::mutex> lock(mProgressMutex);   // one call at a time, the fraction never decreasing
        mWrittenChunks += segment.chunks;
        mWrittenBytes += segment.used;
        mCallbacks.progress((float)((double)mWrittenChunks/(double)mTotalChunks), mWrittenBytes, mCallbacks.user);
    }

    const Callbacks& mCallbacks;
    std::string mFile;
    int mFd;
    bool mDirect;                     // opened so; a refused write turns it off on the descriptor only
    std::atomic<bool> mRefuse;
    size_t mCapacity, mMaxBuffers, mMaxQueue, mCall;   // mCall: bytes of one call at most
    int mWriters, mIdle;
    std::mutex mMutex;                // everything below but the progress
    std::condition_variable mWork, mFree;
    bool mStop;
    std::atomic<bool> mFailed;        // written under mMutex
    Status mStatus;
    std::vector<uint8_t*> mBuffers, mFreeBuffers;   // all; those not in use
    std::deque<Segment> mQueue;
    std::vector<std::thread> mThreads;
    std::mutex mProgressMutex;
    uint64_t mTotalChunks, mWrittenChunks, mWrittenBytes;
};

// ---------------- the layout ----------------

size_t sampleBytes(DataType type){ return type == DataType::UInt8 ? 1 : type == DataType::UInt16 ? 2 : 4; }

// ImarisWriter's pyramid and chunks for the image (imscore.h).
std::vector<Level> layout(const EngineImage& image){
    const imscore::bpSize tile[3] = {1, 1, 1};   // the cluster steps' tiles: not used here
    const std::vector<imscore::Lev> found = imscore::makeLevels(image.size[0], image.size[1], image.size[2], sampleBytes(image.type), tile,
                                                                (imscore::bpSize)1 << 20, (imscore::bpSize)image.timepoints);
    std::vector<Level> levels(found.size());
    uint64_t first = 0;
    for(size_t r = 0; r < found.size(); ++r){
        Level& level = levels[r];
        level.chunks = level.voxels = 1;
        level.first = first;
        for(int a = 0; a < 3; ++a){
            level.size[a] = found[r].size[a];
            level.block[a] = found[r].block[a];
            level.grid[a] = found[r].nch[a];
            level.stride[a] = r + 1 < found.size() && found[r + 1].size[a] < found[r].size[a] ? 2 : 1;
            level.chunks *= level.grid[a];
            level.voxels *= level.block[a];
        }
        first += level.chunks;
    }
    return levels;
}

// Room for the file's structure but its chunk indexes (MonoVfd::packFront): the thumbnail and what every file has
// (at most 290 kB), and for each level of each volume two histograms (up to 10 kB) and the groups' entries (4 to
// 5 kB). What does not fit goes behind the chunks.
uint64_t structureBytes(const EngineImage& image){
    if(engineProbe().structureBytes) return engineProbe().structureBytes;
    const uint64_t volumes = (uint64_t)image.channels*(uint64_t)image.timepoints*layout(image).size();
    return ((uint64_t)320*1024 + volumes*16384 + kPage - 1)/kPage*kPage;
}

// ---------------- a part of a shared file ----------------

uint64_t mixSums(uint64_t a, uint64_t b){
    const uint64_t both[2] = {a, b};
    return XXH64(both, sizeof both, 0);
}

// What the layers of a part may hold together: enough for blocks of up to 1024 planes of images of up to about
// 10000 x 10000 voxels a plane (larger ones have chunks of fewer planes, and so more layers).
const uint64_t kHeldBytes = (uint64_t)5 << 30;

// The ranges of a part (PartPlaces). The chunks come as one thread would make them, -C block after -C block. A plane's
// would so lie apart, a bit for each block, and each jump costs a reader of the file a round trip. So every layer of
// chunks (one z of a level) has segments of its own, which are held until they are 64 MB together, or the layer's last:
// then they go into the level's open range, next to each other. (64 MB on level 0 and a quarter of the level below's on
// the others, as their layers are a quarter in size.) A block adds to every layer it reaches, so that all of these can
// hold as much at once: where that would be more than kHeldBytes, each holds less. A range that is complete gets its
// place in the file from a thread of its own, since on network storage that takes many round trips.
class PartRanges {
public:
    PartRanges(PartPlaces& places, SegmentWriter& writer, const std::vector<Level>& levels, size_t sampleBytes)
        : mPlaces(places), mWriter(writer), mLevels(levels), mSampleBytes(sampleBytes), mPlanes(0), mHold(levels.size()), mHolding(0), mOpen(levels.size(), SIZE_MAX),
          mFlushed(0), mClaiming(0), mStop(false) {
        for(size_t r = 0; r < levels.size(); ++r) mHold[r] = fullHold(r);
        for(size_t r = 0; r < levels.size(); ++r){
            mFirst.push_back(mLayers.size());
            Layer layer;
            layer.level = r;
            layer.left = levels[r].grid[0]*levels[r].grid[1];
            mLayers.insert(mLayers.end(), (size_t)levels[r].grid[2], layer);
        }
        mThreads.reserve((size_t)std::max(1, places.claimers()));
    }
    ~PartRanges(){ stop(); }
    // No claim is under way after this. The writer must not be closed before: a claim that ends hands it segments, also
    // after another one's write has failed, when finish does not wait for it.
    void stop(){
        {
            std::lock_guard<std::mutex> lock(mMutex);
            mStop = true;
        }
        ++engineProbe().stops;
        mWork.notify_all();
        for(std::thread& thread : mThreads) thread.join();
        mThreads.clear();
    }

    size_t layers() const { return mLayers.size(); }
    // chunk: its number in the volume
    size_t layerOf(size_t r, uint64_t chunk) const { return mFirst[r] + (size_t)((chunk - mLevels[r].first)/(mLevels[r].grid[0]*mLevels[r].grid[1])); }
    // The segments that can wait for their place, those of an open range and of a layer's hold included. The engine
    // needs as many buffers besides those that are filled or written: with fewer it would wait for a buffer that only
    // the next chunk can free. (A layer's last segment can be small, but then the layer fills none.)
    size_t mostHeld() const {
        size_t most = (size_t)(1 + mPlaces.claimers())*segmentsOf(rangeBytes(0));
        for(size_t r = 1; r < mLevels.size(); ++r) most += segmentsOf(rangeBytes(r));
        for(size_t r = 0; r < mLevels.size(); ++r) most += (size_t)mLevels[r].grid[2]*segmentsOf(fullHold(r));
        return most;
    }

    // Before a region of so many planes, with no chunk under way. What a layer holds follows from the deepest one so far.
    void startRegion(uint64_t planes){
        std::lock_guard<std::mutex> lock(mMutex);
        if(planes <= mPlanes) return;
        mPlanes = planes;
        const uint64_t most = engineProbe().heldBytes ? engineProbe().heldBytes : kHeldBytes;
        double held = 0;
        for(size_t r = 0; r < mLevels.size(); ++r){
            const Level& level = mLevels[r];
            const uint64_t reached = (planes*level.size[2] + mLevels[0].size[2] - 1)/mLevels[0].size[2];   // of the level's planes
            const uint64_t layers = std::min((reached + level.block[2] - 1)/level.block[2], level.grid[2]);
            held += (double)layers*(double)std::min(fullHold(r), level.grid[0]*level.grid[1]*level.voxels*mSampleBytes);
        }
        for(size_t r = 0; r < mLevels.size(); ++r) mHold[r] = held > (double)most ? (uint64_t)((double)fullHold(r)*((double)most/held)) : fullHold(r);
    }
    // These two are called under the engine's lock, in the chunks' order.
    bool lastOfLayer(size_t layer){ return --mLayers[layer].left == 0; }   // for every chunk
    // The next segment of a layer: bytes at start of the part, where none before began later.
    void add(size_t which, uint64_t start, uint64_t bytes, uint64_t sum){
        std::unique_lock<std::mutex> lock(mMutex);
        Layer& layer = mLayers[which];
        Piece piece;
        piece.start = start;
        piece.bytes = bytes;
        piece.sum = sum;
        layer.held.push_back(mPieces.size());
        mPieces.push_back(piece);
        layer.bytes += bytes;
        mHolding += bytes;
        EngineProbe& probe = engineProbe();
        if(mHolding > probe.mostHeld) probe.mostHeld = mHolding;
        if(layer.left != 0 && layer.bytes < mHold[layer.level]) return;
        size_t& open = mOpen[layer.level];
        if(open == SIZE_MAX){
            mPlaced.push_back(0);
            mRanges.push_back(MonoRange());
            open = mRanges.size() - 1;
        }
        const size_t range = open;
        MonoRange& to = mRanges[range];
        for(const size_t i : layer.held){
            mPieces[i].range = range;
            mPieces[i].at = to.size;
            to.size += mPieces[i].bytes;
            to.sum = mixSums(to.sum, mPieces[i].sum);
        }
        std::vector<size_t>().swap(layer.held);
        mHolding -= layer.bytes;
        layer.bytes = 0;
        if(to.size < rangeBytes(layer.level)) return;
        open = SIZE_MAX;
        complete(range, lock);
    }
    // A segment that was added, once its bytes are there.
    void submit(Segment segment){
        {
            std::lock_guard<std::mutex> lock(mMutex);
            const Piece* piece = pieceAt(segment.offset);
            if(!piece || piece->range == SIZE_MAX || !mPlaced[piece->range]){
                mHeld.push_back(segment);
                return;
            }
            segment.offset = mRanges[piece->range].offset + piece->at;
        }
        mWriter.submit(segment);
    }
    // After the last chunk: the open ranges too get their places, and every segment goes to the writer.
    void finish(){
        std::unique_lock<std::mutex> lock(mMutex);
        for(size_t& open : mOpen){
            if(open == SIZE_MAX) continue;
            const size_t range = open;
            open = SIZE_MAX;
            complete(range, lock);
        }
        while(mFlushed < mRanges.size() && !mWriter.failed()) mDone.wait_for(lock, std::chrono::milliseconds(50));   // a failure does not notify
    }
    // After finish: where byte at of the part is in the file.
    uint64_t fileOffset(uint64_t at) const {
        const Piece* piece = pieceAt(at);
        return mRanges[piece->range].offset + piece->at + (at - piece->start);
    }
    const std::vector<MonoRange>& ranges() const { return mRanges; }

private:
    struct Piece { uint64_t start = 0, bytes = 0, sum = 0, at = 0; size_t range = SIZE_MAX; };   // a segment; at: in its range, once it has one
    struct Layer { size_t level = 0; uint64_t left = 0, bytes = 0; std::vector<size_t> held; };   // chunks still to come; its pieces without a range

    uint64_t rangeBytes(size_t r) const { return r ? mPlaces.rangeBytes()/2 : mPlaces.rangeBytes(); }
    uint64_t fullHold(size_t r) const { return mPlaces.rangeBytes()/4 >> std::min<size_t>(2*r, 63); }
    static size_t segmentsOf(uint64_t bytes){ return (size_t)(bytes/kSegmentBytes) + 1; }
    const Piece* pieceAt(uint64_t at) const {   // NULL: none has it
        const auto after = std::upper_bound(mPieces.begin(), mPieces.end(), at, [](uint64_t x, const Piece& piece){ return x < piece.start; });
        return after == mPieces.begin() || at - (after - 1)->start >= (after - 1)->bytes ? NULL : &*(after - 1);
    }
    void complete(size_t range, std::unique_lock<std::mutex>& lock){
        // On a storage where a claim takes long the chunks wait here, for a claim to end: the segments of the ranges
        // that nobody has asked for yet would fill the memory.
        const size_t most = (size_t)std::max(1, mPlaces.claimers());
        EngineProbe& probe = engineProbe();
        if(mReady.size() >= most) ++probe.rangeWaits;
        while(mReady.size() >= most && !mWriter.failed()) mDone.wait_for(lock, std::chrono::milliseconds(50));   // a failure does not notify
        mReady.push_back(range);
        if(!mWriter.failed() && mReady.size() > probe.mostReady) probe.mostReady = mReady.size();   // after a failure nothing waits any more
        // One more thread when the range would wait for those at work.
        if(mThreads.size() < (size_t)mPlaces.claimers() && mReady.size() + mClaiming > mThreads.size()){
            const int claimer = (int)mThreads.size();
            try{
                mThreads.emplace_back([this, claimer]{
                    nameThread("piw-claim");
                    try{ work(claimer); }
                    catch(...){ mWriter.failWithException(); }
                });
            }
            catch(const std::system_error&){}
        }
        if(mThreads.empty()) while(!mReady.empty() && !mWriter.failed()) claimNext(0, lock);   // no thread to be had
        else mWork.notify_one();
    }
    void work(int claimer){
        std::unique_lock<std::mutex> lock(mMutex);
        for(;;){
            mWork.wait(lock, [this]{ return mStop || !mReady.empty(); });
            if(mStop || mWriter.failed()) return;
            claimNext(claimer, lock);
        }
    }
    void claimNext(int claimer, std::unique_lock<std::mutex>& lock){
        const size_t range = mReady.front();
        mReady.pop_front();
        ++mClaiming;
        const MonoRange wanted = mRanges[range];
        lock.unlock();
        uint64_t offset = 0;
        const Status status = mPlaces.claim(claimer, range, wanted.size, wanted.sum, offset);
        if(!status.ok()) mWriter.fail(status);
        std::vector<Segment> ready;
        lock.lock();
        if(status.ok()){
            mRanges[range].offset = offset;
            mPlaced[range] = 1;
            size_t kept = 0;
            for(size_t i = 0; i < mHeld.size(); ++i){
                const Piece* piece = pieceAt(mHeld[i].offset);
                if(piece && piece->range == range){
                    ready.push_back(mHeld[i]);
                    ready.back().offset = offset + piece->at;
                }
                else mHeld[kept++] = mHeld[i];
            }
            mHeld.resize(kept);
        }
        lock.unlock();
        std::sort(ready.begin(), ready.end(), [](const Segment& a, const Segment& b){ return a.offset < b.offset; });
        for(const Segment& segment : ready) mWriter.submit(segment);
        lock.lock();
        --mClaiming;
        ++mFlushed;
        mDone.notify_all();
    }

    PartPlaces& mPlaces;
    SegmentWriter& mWriter;
    const std::vector<Level>& mLevels;
    const size_t mSampleBytes;
    std::vector<size_t> mFirst;         // each level's first layer
    std::mutex mMutex;                  // everything below, but the layers' left
    std::condition_variable mWork, mDone;
    std::vector<Layer> mLayers;
    uint64_t mPlanes;                   // of the deepest region so far
    std::vector<uint64_t> mHold;        // a layer of each level goes into a range once it holds so many bytes
    uint64_t mHolding;                  // what the layers hold together
    std::vector<size_t> mOpen;          // each level's range that is being filled; SIZE_MAX: none
    std::vector<MonoRange> mRanges;     // in the order they were begun
    std::vector<char> mPlaced;          // those that have their place
    std::vector<Piece> mPieces;         // by start
    std::deque<size_t> mReady;          // complete ranges that nobody has asked for yet
    std::vector<Segment> mHeld;         // submitted, without a place yet
    size_t mFlushed, mClaiming;         // ranges whose segments the writer has; that threads are at
    bool mStop;
    std::vector<std::thread> mThreads;
};

// ---------------- the engine ----------------

// The file's sample types.
inline unsigned storedType(const uint8_t*){ return MONO_U8; }
inline unsigned storedType(const uint16_t*){ return MONO_U16; }
inline unsigned storedType(const uint32_t*){ return MONO_U32; }
inline unsigned storedType(const float*){ return MONO_F32; }

template<class T>
class DirectEngine : public Engine {
public:
    // own or part, the other NULL
    DirectEngine(const EngineImage& image, const OwnFile* own, PartPlaces* part, const std::string& file, int threads, const Callbacks& callbacks);
    ~DirectEngine();
    Status open();
    Status writeRegion(int channel, int timepoint, const uint64_t lo[3], const uint64_t hi[3], const void* src,
                       const int64_t stride[3], uint64_t polls, const std::function<bool()>& cancelled) override;
    Status finish(bool check) override;
    Status finishPart(PartChunks& part) override;
    bool buffered() const override { return !mWriter.direct(); }

private:
    // The histograms: of uint8 and uint16 every thread counts every value, and the counts are added up at the end; those
    // of float32 and uint32 depend on the order of the chunks, which mChains keeps.
    static const bool kChained = sizeof(T) == 4;
    typedef typename std::conditional<kChained, NoCounts<T>, ValueCounts<T> >::type Counter;
    typedef typename std::conditional<kChained, HistogramChains<T>, NoChains<T> >::type Chains;

    // What a finished volume leaves for finish(): where its chunks are, and each level's counts from the first value
    // that occurs to the last, or its histogram.
    struct Counts { size_t first = 0; std::vector<uint64_t> bins; };
    struct Written {
        bool complete = false;
        std::vector<uint64_t> offset;   // per chunk, level after level (Level::first)
        std::vector<uint32_t> size;
        std::vector<uint64_t> sum;      // of a part's
        std::vector<Counts> counts;     // per level
        std::vector<imscore::ColorHist> hists;   // per level, of float32 and uint32 in place of counts
    };
    // The volume being written. A chunk that more than one thread or region fills has a shared buffer from the first
    // voxels to the last; left counts what is still to come: voxels for level 0, chunks of the level below for the others.
    struct Open {
        int channel, timepoint;
        Written* written;
        std::vector<T*> shared;
        std::unique_ptr<std::atomic<uint32_t>[]> left;
        std::vector<uint32_t> planned;   // left, as it will be after the regions numbered so far
        std::vector<uint64_t> number;    // of each chunk, from the region that completes it
        std::vector<std::vector<uint64_t> > totals;   // the counts of full tables, else added at the end
        std::atomic<uint64_t> chunksDone;
    };
    struct Placed { Written* volume; uint64_t chunk; size_t at; uint32_t size; uint64_t sum; };
    // A level's segment (a part's: a layer's) while chunks are added to it. users: the level, until the segment is full, and the threads
    // still copying into it; the last one submits and deletes it.
    struct Filling {
        Segment segment;
        std::vector<Placed> placed;   // its chunks: their offsets are known when it is full
        std::atomic<int> users;
        Filling() : users(1) {}
    };
    struct Packed { Written* volume = NULL; size_t level = 0; uint64_t chunk = 0; uint8_t* data = NULL; size_t bytes = 0; uint64_t sum = 0; };   // data NULL: the zero chunk
    struct Copy { Filling* to; size_t at; Packed chunk; };
    struct Worker {
        uint8_t* packed = NULL;       // where the next chunk is compressed to
        std::vector<Copy> copies;
        std::vector<T> chunk;
        std::vector<T> dense;         // for mChains
        std::vector<uint8_t> shuffled, decoded;
        std::vector<std::unique_ptr<Counter> > counts;   // per level, made when first needed
    };

    void beginVolume(int channel, int timepoint);
    Status endVolume();
    std::vector<uint32_t> plan(const uint64_t lo[3], const uint64_t hi[3]);
    void depthFirst(std::vector<uint32_t>& chunks) const;
    void numberChunk(size_t r, uint64_t index);
    bool parentsOf(size_t r, const Xyz& chunk, Xyz& first, Xyz& last) const;
    bool waitForRoom(const std::atomic<bool>& stop);
    template<class F> void guarded(const F& body) noexcept;
    void gather(Worker& worker, uint64_t index, const uint64_t lo[3], const uint64_t hi[3], const T* src, const int64_t stride[3]);
    void process(Worker& worker, size_t r, uint64_t index, T* data, bool isShared);
    void count(Worker& worker, size_t r, const Xyz& chunk, const T* data, bool zero);
    bool reduce(size_t r, const Xyz& chunk, const T* data, bool zero, uint64_t parent);
    bool store(Worker& worker, size_t r, uint64_t index, const T* data, bool zero);
    bool place(Worker& worker, const Packed& chunk, uint64_t number);
    void closeSegment(size_t which);
    void submitSegment(Filling* filling);
    uint8_t* takePacked();
    void returnPacked(uint8_t* buffer);
    T* sharedBuffer(size_t r, uint64_t index);
    T* takeBuffer();
    void returnBuffer(T* buffer);

    std::vector<MonoIdxLevel> geometry() const;

    const EngineImage mImage;
    const uint64_t mRawBegin;            // where the chunks begin: before them the file's structure
    const OwnFile* const mOwn;           // or
    PartPlaces* const mPart;             // the shared file, of which this is a part: offsets are the part's own until mRanges has their place
    const std::string mFile;
    const int mThreads;                  // of the call
    int mWorkers;
    std::vector<Level> mLevels;
    uint64_t mVolumeChunks, mLargest;    // chunks of a volume; voxels of the largest chunk
    std::vector<std::array<std::vector<uint32_t>, 3> > mFeeds;   // [r][axis][c]: the level r-1 chunks that reach chunk c
    std::vector<std::vector<uint8_t> > mZeroChunk;           // an all-zero chunk of each level, compressed
    std::vector<uint64_t> mZeroSum;
    size_t mThumbLevel;
    std::vector<std::vector<uint8_t> > mThumb;               // time point 0 of that level, per channel
    std::vector<Written> mWritten;       // [t*channels + c]
    std::unique_ptr<Open> mOpen;
    std::vector<Worker> mState;
    std::mutex mPlaceMutex;              // everything down to mRoom
    uint64_t mEnd;                       // of the segments given an offset so far
    uint64_t mNumbers, mNextNumber;      // numbers given (calling thread only); the next one to enter the file
    size_t mMaxWaiting, mCopying;        // waiting or being copied: at most, about; being copied
    std::map<uint64_t, Packed> mWaiting;
    std::vector<Filling*> mFilling;      // per level (a part's: per layer), NULL: none begun
    std::condition_variable mRoom;
    size_t mPackedBytes;                 // of a buffer for a compressed chunk
    std::mutex mPackedMutex;
    std::vector<std::unique_ptr<uint8_t[]> > mPackedBuffers;
    std::vector<uint8_t*> mFreePacked;
    std::mutex mSharedMutex[64];         // the creation of shared buffers, by chunk
    std::mutex mTotalsMutex, mBufferMutex;
    std::vector<std::unique_ptr<T[]> > mBuffers;   // all shared buffers made
    std::vector<T*> mFreeBuffers;
    Chains mChains;
    SegmentWriter mWriter;
    std::unique_ptr<PartRanges> mRanges; // of a part
    WorkerPool mPool;                    // last: its threads use everything above
};

template<class T>
DirectEngine<T>::DirectEngine(const EngineImage& image, const OwnFile* own, PartPlaces* part, const std::string& file, int threads, const Callbacks& callbacks)
    : mImage(image), mRawBegin(part ? 0 : structureBytes(image)), mOwn(own), mPart(part), mFile(file), mThreads(std::max(1, threads)), mLevels(layout(image)), mVolumeChunks(0), mLargest(0),
      mEnd(mRawBegin), mNumbers(0), mNextNumber(0), mMaxWaiting(0), mCopying(0), mPackedBytes(0),
      mChains(mLevels, image.block, [this](T* buffer){ returnBuffer(buffer); }), mWriter(callbacks) {
    // ImarisWriter, told to use N threads, runs N that compress, up to N that read ahead, and three that feed, copy and
    // write: about 2N busy ones when N is small. The same number here, but never more than there are CPUs.
    mWorkers = std::max(1, std::min(2*mThreads, omp_get_num_procs()));
    if(engineProbe().workers) mWorkers = engineProbe().workers;
    engineProbe().waiting = engineProbe().mostWaiting = 0;
    std::vector<imscore::Vec3> sizes;
    for(const Level& level : mLevels){
        mVolumeChunks += level.chunks;
        mLargest = std::max(mLargest, level.voxels);
        const imscore::Vec3 size = {{level.size[0], level.size[1], level.size[2]}};
        sizes.push_back(size);
        const std::vector<uint8_t> zeros((size_t)level.voxels*sizeof(T), 0);
        std::vector<uint8_t> packed;
        if(!imscore::encodeChunk(zeros.data(), zeros.size(), packed, (size_t)mono_dtype_shuffle(storedType((const T*)NULL)))) throw std::runtime_error("LZ4 could not compress a chunk");
        mZeroChunk.push_back(packed);
        mZeroSum.push_back(XXH64(packed.data(), packed.size(), 0));
    }
    mThumbLevel = part ? mLevels.size() : imsthumb::thumbnailLevel(sizes);   // a part has none: the finish makes the file's
    mThumb.resize((size_t)image.channels);
    mWritten.resize((size_t)image.channels*(size_t)image.timepoints);
    mWorkers = (int)std::min<uint64_t>((uint64_t)mWorkers, mLevels[0].chunks);
    mState.resize((size_t)mWorkers);
    for(Worker& worker : mState) worker.counts.resize(mLevels.size());
    mMaxWaiting = std::max((size_t)16, 4*(size_t)mWorkers);
    if(part) mRanges.reset(new PartRanges(*part, mWriter, mLevels, sizeof(T)));
    mFilling.assign(part ? mRanges->layers() : mLevels.size(), NULL);
    mPackedBytes = imscore::CHUNK_HEADER + (size_t)LZ4_compressBound((int)(mLargest*sizeof(T)));
    mFeeds.resize(mLevels.size());
    for(size_t r = 0; r + 1 < mLevels.size(); ++r){
        const Level &from = mLevels[r], &to = mLevels[r + 1];
        for(int a = 0; a < 3; ++a){
            std::vector<uint32_t>& feeds = mFeeds[r + 1][a];
            feeds.assign((size_t)to.grid[a], 0);
            for(uint64_t c = 0; c < from.grid[a]; ++c){
                const uint64_t lo = c*from.block[a]/from.stride[a];
                const uint64_t hi = std::min((c + 1)*from.block[a]/from.stride[a], to.size[a]);
                if(lo >= hi) continue;   // the voxel left over when an odd size is halved
                for(uint64_t p = lo/to.block[a]; p <= (hi - 1)/to.block[a]; ++p) ++feeds[(size_t)p];
            }
        }
    }
}

template<class T>
DirectEngine<T>::~DirectEngine(){
    for(Filling* filling : mFilling) delete filling;   // its buffer is mWriter's
}

template<class T>
Status DirectEngine<T>::open(){
    if(!mPart) return mWriter.open(mOwn->descriptor(), mFile, mFilling.size(), mPackedBytes, mVolumeChunks*mWritten.size());
    const Status status = mPart->begin(geometry());
    if(!status.ok()) return status;
    return mWriter.open(mPart->descriptor(), mFile, mFilling.size(), mPackedBytes, mVolumeChunks, true, mRanges->mostHeld());
}

// The chunks of level r + 1 that chunk c of level r reaches: one, but for the small levels whose blocks ImarisWriter
// shapes differently. False: none (the voxel left over when an odd size is halved).
template<class T>
bool DirectEngine<T>::parentsOf(size_t r, const Xyz& c, Xyz& first, Xyz& last) const {
    const Level &level = mLevels[r], &next = mLevels[r + 1];
    for(int a = 0; a < 3; ++a){
        const uint64_t lo = level.begin(c, a)/level.stride[a];
        const uint64_t hi = std::min((c[a] + 1)*level.block[a]/level.stride[a], next.size[a]);
        if(lo >= hi) return false;
        first[a] = lo/next.block[a];
        last[a] = (hi - 1)/next.block[a];
    }
    return true;
}

// Gives chunk index of level r the next number, then the parents it completes theirs, as process will.
template<class T>
void DirectEngine<T>::numberChunk(size_t r, uint64_t index){
    mOpen->number[(size_t)(mLevels[r].first + index)] = mNumbers++;
    mChains.add(r, index);
    Xyz first, last, p;
    if(r + 1 == mLevels.size() || !parentsOf(r, mLevels[r].chunkAt(index), first, last)) return;
    const Level& next = mLevels[r + 1];
    for(p[2] = first[2]; p[2] <= last[2]; ++p[2])
        for(p[1] = first[1]; p[1] <= last[1]; ++p[1])
            for(p[0] = first[0]; p[0] <= last[0]; ++p[0]){
                const uint64_t parent = next.indexOf(p);
                if(--mOpen->planned[(size_t)(next.first + parent)] == 0) numberChunk(r + 1, parent);
            }
}

// Level 0's chunks that the region reaches, in the order they are taken; every chunk the region completes gets its
// number.
template<class T>
std::vector<uint32_t> DirectEngine<T>::plan(const uint64_t lo[3], const uint64_t hi[3]){
    const Level& level = mLevels[0];
    Xyz first, last, c;
    uint64_t n = 1;
    for(int a = 0; a < 3; ++a){
        first[a] = lo[a]/level.block[a];
        last[a] = (hi[a] - 1)/level.block[a];
        n *= last[a] - first[a] + 1;
    }
    std::vector<uint32_t> chunks;
    chunks.reserve((size_t)n);
    for(c[2] = first[2]; c[2] <= last[2]; ++c[2])
        for(c[1] = first[1]; c[1] <= last[1]; ++c[1])
            for(c[0] = first[0]; c[0] <= last[0]; ++c[0]) chunks.push_back((uint32_t)level.indexOf(c));
    if(kChained) depthFirst(chunks);
    for(const uint32_t index : chunks){
        c = level.chunkAt(index);
        uint32_t voxels = 1;
        for(int a = 0; a < 3; ++a) voxels *= (uint32_t)(std::min(level.end(c, a), hi[a]) - std::max(level.begin(c, a), lo[a]));
        if((mOpen->planned[(size_t)index] -= voxels) == 0) numberChunk(0, index);
    }
    mChains.order();
    return chunks;
}

// float32's and uint32's chunks of level 0 are thin (often 4 slices, where level 1's have 16), so in row order a whole
// plane of parents is open at a time: 1.2 GB of buffers for 5120 x 11008 x 256 voxels, and four times that for a plane
// four times as large. So they go parent by parent, those too in the order of their parents, and so on: then only a few
// are open. (uint8's and uint16's stay in row order: theirs are deeper, and their order in the file is as it was.)
template<class T>
void DirectEngine<T>::depthFirst(std::vector<uint32_t>& chunks) const {
    typedef std::pair<uint64_t, uint32_t> Under;   // the chunk above it in the level at hand; the chunk
    std::vector<Under> order;
    order.reserve(chunks.size());
    for(const uint32_t index : chunks) order.push_back(Under(index, index));
    for(size_t r = 0; r + 1 < mLevels.size(); ++r){   // the highest level's order is the last sort's, so it comes first
        for(Under& u : order){
            Xyz first, last;
            if(parentsOf(r, mLevels[r].chunkAt(u.first), first, last)) u.first = mLevels[r + 1].indexOf(first);
            else u.first = mLevels[r + 1].chunks - 1;   // the image's last odd row or column: averaged into nothing
        }
        std::stable_sort(order.begin(), order.end(), [](const Under& a, const Under& b){ return a.first < b.first; });
    }
    for(size_t i = 0; i < chunks.size(); ++i) chunks[i] = order[i].second;
}

// Runs a worker's step; whatever it throws ends the conversion.
template<class T>
template<class F>
void DirectEngine<T>::guarded(const F& body) noexcept {
    try{ body(); }
    catch(...){ mWriter.failWithException(); }
}

template<class T>
void DirectEngine<T>::beginVolume(int channel, int timepoint){
    std::unique_ptr<Open> open(new Open());
    open->channel = channel;
    open->timepoint = timepoint;
    open->written = &mWritten[(size_t)timepoint*(size_t)mImage.channels + (size_t)channel];
    open->written->offset.assign((size_t)mVolumeChunks, 0);
    open->written->size.assign((size_t)mVolumeChunks, 0);
    if(mPart) open->written->sum.assign((size_t)mVolumeChunks, 0);
    open->written->counts.assign(mLevels.size(), Counts());
    open->shared.assign((size_t)mVolumeChunks, NULL);
    open->left.reset(new std::atomic<uint32_t>[(size_t)mVolumeChunks]);
    open->planned.resize((size_t)mVolumeChunks);
    open->number.resize((size_t)mVolumeChunks);
    open->totals.assign(mLevels.size(), std::vector<uint64_t>(Counter::kValues, 0));
    mChains.beginVolume();
    open->chunksDone = 0;
    for(size_t r = 0; r < mLevels.size(); ++r){
        const Level& level = mLevels[r];
        for(uint64_t i = 0; i < level.chunks; ++i){
            const Xyz c = level.chunkAt(i);
            uint64_t left = 1;
            for(int a = 0; a < 3; ++a) left *= r ? mFeeds[r][a][(size_t)c[a]] : level.end(c, a) - level.begin(c, a);
            open->left[(size_t)(level.first + i)] = open->planned[(size_t)(level.first + i)] = (uint32_t)left;
        }
    }
    if(timepoint == 0 && !mPart){
        const Level& level = mLevels[mThumbLevel];
        mThumb[(size_t)channel].assign((size_t)(level.size[0]*level.size[1]*level.size[2])*sizeof(T), 0);
    }
    mOpen.swap(open);
}

// Every chunk is in a segment: the counts of all threads, or the chains, become the levels' histograms.
template<class T>
Status DirectEngine<T>::endVolume(){
    if(kChained){
        std::vector<imscore::ColorHist>& hists = mOpen->written->hists;
        hists.resize(mLevels.size());
        for(size_t r = 0; r < mLevels.size(); ++r)
            if(!mChains.histogram(r, hists[r]))
                return Status(Code::Internal, "Internal error: the histogram does not count every voxel of level " + std::to_string(r) + ".");
        mOpen->written->complete = true;
        mOpen.reset();
        return Status();
    }
    const size_t values = Counter::kValues, parts = values > 256 ? 16 : 1, levels = mLevels.size();
    std::atomic<size_t> next(0);
    const std::function<void(int)> merge = [&](int){
        for(;;){
            const size_t i = next.fetch_add(1);
            if(i >= levels*parts) return;
            const size_t r = i/parts, part = i % parts;
            for(Worker& worker : mState)
                if(worker.counts[r]) worker.counts[r]->moveTo(mOpen->totals[r].data(), part*values/parts, (part + 1)*values/parts);
        }
    };
    mPool.run(parts > 1 ? mWorkers : 1, merge);
    for(Worker& worker : mState) for(std::unique_ptr<Counter>& counts : worker.counts) if(counts) counts->restart();
    for(size_t r = 0; r < levels; ++r){
        const std::vector<uint64_t>& all = mOpen->totals[r];
        size_t first = 0, last = values;
        while(last > 0 && all[last - 1] == 0) --last;
        while(first < last && all[first] == 0) ++first;
        Counts& counts = mOpen->written->counts[r];
        counts.first = first;
        counts.bins.assign(all.begin() + (std::ptrdiff_t)first, all.begin() + (std::ptrdiff_t)last);
    }
    mOpen->written->complete = true;
    mOpen.reset();
    return Status();
}

template<class T>
Status DirectEngine<T>::writeRegion(int channel, int timepoint, const uint64_t lo[3], const uint64_t hi[3], const void* src,
                                    const int64_t stride[3], uint64_t polls, const std::function<bool()>& cancelled){
    if(mWriter.failed()) return mWriter.status();
    if(mOpen && (mOpen->channel != channel || mOpen->timepoint != timepoint))
        return Status(Code::Internal, "Internal error: a volume was started before the last one was complete.");
    if(!mOpen) beginVolume(channel, timepoint);
    if(mPart) mRanges->startRegion(hi[2] - lo[2]);

    mChains.beginRegion(lo, hi, (const T*)src, stride);
    const std::vector<uint32_t> chunks = plan(lo, hi);
    const uint64_t steps = chunks.size() + mChains.planned();   // to make a chunk and to count one: one step each
    std::atomic<size_t> next(0), nextChain(0);
    std::atomic<uint64_t> counted(0);
    std::atomic<bool> stop(false);
    uint64_t polled = 0, made = 0;            // on the calling thread only
    auto pollUpTo = [&](uint64_t due){
        while(polled < due && !stop && !mWriter.failed()){
            ++polled;
            if(cancelled()) stop = true;
        }
    };
    auto poll = [&]{ pollUpTo((uint64_t)((double)polls*(double)(made + counted)/(double)steps)); };
    const std::function<void(int)> body = [&](int id){
        guarded([&]{
            Worker& worker = mState[(size_t)id];
            // Level 0's chains (none for uint8 and uint16) read the region a second time: every other thread begins with
            // them, and the rest follow when no chunk is left.
            const auto runChains = [&]{
                const auto stopped = [&]{ ++counted; if(id == 0) poll(); return stop || mWriter.failed(); };
                for(size_t b; (b = nextChain.fetch_add(1)) < mChains.chains();) mChains.run(b, worker.dense, stopped);
            };
            if(id % 2 == 1) runChains();
            while(waitForRoom(stop)){
                const size_t i = next.fetch_add(1);
                if(i >= chunks.size()) break;
                gather(worker, chunks[i], lo, hi, (const T*)src, stride);
                if(id == 0){ made = i; poll(); }
            }
            runChains();
        });
    };
    mPool.run((int)std::min<size_t>((size_t)mWorkers, chunks.size()), body);
    pollUpTo(polls);
    if(mWriter.failed()) return mWriter.status();
    if(stop) return Status(Code::Cancelled, "The conversion was cancelled.");
    if(!mChains.finished()) return Status(Code::Internal, "Internal error: not every chunk was counted.");
    return mOpen->chunksDone == mVolumeChunks ? endVolume() : Status();
}

// Copies the region's part of a level-0 chunk. A chunk that lies in the region is done in the worker's own buffer;
// one cut by the region's edge collects its parts in a shared buffer.
template<class T>
void DirectEngine<T>::gather(Worker& worker, uint64_t index, const uint64_t lo[3], const uint64_t hi[3], const T* src, const int64_t stride[3]){
    const Level& level = mLevels[0];
    const Xyz c = level.chunkAt(index);
    uint64_t count[3], voxels = 1, inImage = 1, at = 0;
    const uint64_t to[3] = {1, level.block[0], level.block[0]*level.block[1]};
    const T* from = src;
    for(int a = 0; a < 3; ++a){
        const uint64_t begin = std::max(level.begin(c, a), lo[a]), end = std::min(level.end(c, a), hi[a]);
        count[a] = end - begin;
        voxels *= count[a];
        inImage *= level.end(c, a) - level.begin(c, a);
        at += (begin - level.begin(c, a))*to[a];
        from += (int64_t)(begin - lo[a])*stride[a];
    }
    const bool whole = voxels == inImage;
    T* data;
    if(whole){
        if(worker.chunk.empty()) worker.chunk.resize((size_t)mLargest);
        data = worker.chunk.data();
        if(inImage != level.voxels) memset(data, 0, (size_t)level.voxels*sizeof(T));   // the padding
    } else {
        data = sharedBuffer(0, index);
    }
    if(stride[0] == 1){
        for(uint64_t z = 0; z < count[2]; ++z)
            for(uint64_t y = 0; y < count[1]; ++y)
                memcpy(data + at + y*to[1] + z*to[2], from + (int64_t)y*stride[1] + (int64_t)z*stride[2], (size_t)count[0]*sizeof(T));
    } else {
        copyStrided(data + at, to, from, stride, count, 0);   // 0: on this thread alone
    }
    if(whole) process(worker, 0, index, data, false);
    else if((mOpen->left[(size_t)index] -= (uint32_t)voxels) == 0) process(worker, 0, index, data, true);
}

// A chunk with all its voxels: counted, averaged into the next level, compressed. The thread that brings a parent's
// last voxels goes on with the parent (the recursion is as deep as there are levels).
template<class T>
void DirectEngine<T>::process(Worker& worker, size_t r, uint64_t index, T* data, bool isShared){
    const Level& level = mLevels[r];
    const Xyz c = level.chunkAt(index);
    const bool zero = allZero(data, (size_t)level.voxels*sizeof(T));   // common: the empty corners of a deskewed volume
    if(!kChained) count(worker, r, c, data, zero);
    if(r == mThumbLevel && mOpen->timepoint == 0){
        const imscore::bpSize block[3] = {level.block[0], level.block[1], level.block[2]}, size[3] = {level.size[0], level.size[1], level.size[2]};
        imscore::chunkToVolume(data, block, c[0], c[1], c[2], size, (T*)mThumb[(size_t)mOpen->channel].data());
    }
    std::vector<uint64_t> ready;   // parents this chunk completed
    Xyz first, last, p;
    if(r + 1 < mLevels.size() && parentsOf(r, c, first, last)){
        const Level& next = mLevels[r + 1];
        for(p[2] = first[2]; p[2] <= last[2]; ++p[2])
            for(p[1] = first[1]; p[1] <= last[1]; ++p[1])
                for(p[0] = first[0]; p[0] <= last[0]; ++p[0])
                    if(reduce(r, c, data, zero, next.indexOf(p))) ready.push_back(next.indexOf(p));
    }
    const bool stored = store(worker, r, index, data, zero);
    if(isShared){
        mOpen->shared[(size_t)(level.first + index)] = NULL;
        if(!kChained) returnBuffer(data);
    }
    if(!stored) return;
    ++mOpen->chunksDone;
    if(isShared) mChains.hand(r, index, data, worker.dense, [this]{ return mWriter.failed(); });   // returns the buffer
    for(const uint64_t parent : ready) process(worker, r + 1, parent, mOpen->shared[(size_t)(mLevels[r + 1].first + parent)], true);
}

template<class T>
void DirectEngine<T>::count(Worker& worker, size_t r, const Xyz& c, const T* data, bool zero){
    const Level& level = mLevels[r];
    std::unique_ptr<Counter>& counts = worker.counts[r];
    if(!counts) counts.reset(new Counter());
    uint64_t n[3], voxels = 1;   // inside the image: the padding is not counted
    for(int a = 0; a < 3; ++a) voxels *= n[a] = level.end(c, a) - level.begin(c, a);
    if(zero){ counts->addZeros(voxels); return; }
    if(counts->full(voxels)){
        std::lock_guard<std::mutex> lock(mTotalsMutex);
        counts->moveTo(mOpen->totals[r].data(), 0, Counter::kValues);
        counts->restart();
    }
    if(voxels == level.voxels){ counts->add(data, (size_t)voxels); return; }
    for(uint64_t z = 0; z < n[2]; ++z)
        for(uint64_t y = 0; y < n[1]; ++y) counts->add(data + level.block[0]*(y + level.block[1]*z), (size_t)n[0]);
}

// Averages the chunk's voxels that belong to the parent (a chunk of level r + 1) into it. True when they were its last.
template<class T>
bool DirectEngine<T>::reduce(size_t r, const Xyz& c, const T* data, bool zero, uint64_t parent){
    const Level &from = mLevels[r], &to = mLevels[r + 1];
    const Xyz p = to.chunkAt(parent);
    const uint64_t fromStep[3] = {1, from.block[0], from.block[0]*from.block[1]}, toStep[3] = {1, to.block[0], to.block[0]*to.block[1]};
    uint64_t n[3];
    const T* in = data;
    T* out = sharedBuffer(r + 1, parent);
    for(int a = 0; a < 3; ++a){   // [lo, hi): in the parent level's voxels
        const uint64_t start = from.begin(c, a)/from.stride[a];
        const uint64_t lo = std::max(start, to.begin(p, a)), hi = std::min((c[a] + 1)*from.block[a]/from.stride[a], to.end(p, a));
        n[a] = (hi - lo)*from.stride[a];
        in += (lo - start)*from.stride[a]*fromStep[a];
        out += (lo - to.begin(p, a))*toStep[a];
    }
    if(zero){
        for(uint64_t z = 0; z < n[2]/from.stride[2]; ++z)
            for(uint64_t y = 0; y < n[1]/from.stride[1]; ++y) memset(out + y*toStep[1] + z*toStep[2], 0, (size_t)(n[0]/from.stride[0])*sizeof(T));
    } else {
        averageBlock(from.stride, in, (size_t)fromStep[1], (size_t)fromStep[2], n, out, (size_t)toStep[1], (size_t)toStep[2]);
    }
    return --mOpen->left[(size_t)(to.first + parent)] == 0;
}

inline const uint8_t* codecInput(const uint8_t* data, size_t, std::vector<uint8_t>&){ return data; }   // uint8 is not shuffled
inline const uint8_t* codecInput(const uint16_t* data, size_t voxels, std::vector<uint8_t>& shuffled){
    if(shuffled.size() < 2*voxels) shuffled.resize(2*voxels);
    shuffleBytes(data, voxels, shuffled.data());
    return shuffled.data();
}
inline const uint8_t* codecInput(const float* data, size_t, std::vector<uint8_t>&){ return (const uint8_t*)data; }   // nor is float32
inline const uint8_t* codecInput(const uint32_t* data, size_t voxels, std::vector<uint8_t>& shuffled){
    if(shuffled.size() < 4*voxels) shuffled.resize(4*voxels);
    shuffleBytes(data, voxels, shuffled.data());
    return shuffled.data();
}

// Compresses the chunk (imscore::encodeChunk's bytes) and hands it in. False after a failure.
template<class T>
bool DirectEngine<T>::store(Worker& worker, size_t r, uint64_t index, const T* data, bool zero){
    const size_t voxels = (size_t)mLevels[r].voxels, raw = voxels*sizeof(T);
    const size_t at = (size_t)(mLevels[r].first + index);
    Packed chunk;
    chunk.volume = mOpen->written;
    chunk.level = r;
    chunk.chunk = at;
    if(zero){
        chunk.bytes = mZeroChunk[r].size();
        chunk.sum = mZeroSum[r];
    } else {
        if(!worker.packed) worker.packed = takePacked();
        const uint8_t* in = codecInput(data, voxels, worker.shuffled);
        chunk.bytes = imscore::encodeChunkTo(in, raw, worker.packed, mPackedBytes);
        if(chunk.bytes == 0) throw std::runtime_error("LZ4 could not compress a chunk");
        if(mPart){
            // One task of thousands with a bad memory module would go unnoticed in the file.
            if(engineProbe().damage == (long)at) worker.packed[chunk.bytes - 1] ^= 1;   // of an incompressible chunk a voxel's
            worker.decoded.resize(raw);
            if(!imscore::decodeChunkShuffled(worker.packed, chunk.bytes, worker.decoded.data(), raw).ok() || memcmp(worker.decoded.data(), in, raw) != 0)
                throw std::runtime_error("a compressed chunk does not decompress to its voxels (a memory fault?)");
            chunk.sum = XXH64(worker.packed, chunk.bytes, 0);
        }
        chunk.data = worker.packed;
        worker.packed = NULL;
    }
    return place(worker, chunk, mOpen->number[at]);
}

// Before a level-0 chunk is taken: waits while too many chunks wait for their turn. False: stop working.
template<class T>
bool DirectEngine<T>::waitForRoom(const std::atomic<bool>& stop){
    std::unique_lock<std::mutex> lock(mPlaceMutex);
    while(!stop && !mWriter.failed()){
        if(mWaiting.size() + mCopying <= mMaxWaiting) return true;
        mRoom.wait_for(lock, std::chrono::milliseconds(50));   // a failure or a cancel does not notify
    }
    return false;
}

// Takes chunk number, and gives it and those that waited for it their places in their levels' segments. The bytes are
// copied outside the lock. False after a failure.
//
// A thread that has places but has not copied yet never waits for a segment's buffer: with many chunks waiting it
// could hold every buffer itself, full but not submitted, and wait for ever. It copies first and then goes on. One
// that waits, waits with the lock (then so does everyone who hands in a chunk), but only for buffers that the writers
// have or that other threads submit without the lock; the levels' open segments are fewer than there are buffers.
template<class T>
bool DirectEngine<T>::place(Worker& worker, const Packed& chunk, uint64_t number){
    std::vector<Copy>& copies = worker.copies;
    bool handed = false, more = true;
    std::exception_ptr error;   // what is thrown between a place and its copy would lose the segment: it waits
    while(more && !error){
        more = false;
        copies.clear();
        {
            std::lock_guard<std::mutex> lock(mPlaceMutex);
            try{
                if(!handed) mWaiting[number] = chunk;
                handed = true;
                copies.reserve(mWaiting.size());
                while(!mWaiting.empty() && mWaiting.begin()->first == mNextNumber){
                    const Packed next = mWaiting.begin()->second;
                    const size_t which = mPart ? mRanges->layerOf(next.level, next.chunk) : next.level;
                    Filling*& filling = mFilling[which];
                    if(!filling){
                        std::unique_ptr<Filling> made(new Filling());
                        made->segment.data = mWriter.buffer(copies.empty());
                        if(!made->segment.data){ more = !copies.empty(); break; }   // none now, or a failure
                        filling = made.release();
                    }
                    Segment& segment = filling->segment;
                    const Copy copy = {filling, segment.used, next};
                    const Placed placed = {next.volume, next.chunk, segment.used, (uint32_t)next.bytes, next.sum};
                    filling->placed.push_back(placed);
                    copies.push_back(copy);   // reserved: does not throw
                    ++filling->users;
                    segment.used += next.bytes;
                    const bool last = mPart && mRanges->lastOfLayer(which);
                    if(last || segment.used >= kSegmentBytes) closeSegment(which);
                    mWaiting.erase(mWaiting.begin());
                    ++mNextNumber;
                }
            }
            catch(...){ error = std::current_exception(); }
            mCopying += copies.size();
            EngineProbe& probe = engineProbe();
            probe.waiting = mWaiting.size();
            if(mWaiting.size() + mCopying > probe.mostWaiting) probe.mostWaiting = mWaiting.size() + mCopying;
        }
        for(const Copy& copy : copies){
            const uint8_t* from = copy.chunk.data ? copy.chunk.data : mZeroChunk[copy.chunk.level].data();
            memcpy(copy.to->segment.data + copy.at, from, copy.chunk.bytes);
            if(copy.chunk.data) returnPacked(copy.chunk.data);
            try{ submitSegment(copy.to); }
            catch(...){ error = std::current_exception(); }
        }
        if(!copies.empty()){
            std::lock_guard<std::mutex> lock(mPlaceMutex);
            mCopying -= copies.size();
        }
        mRoom.notify_all();
    }
    if(error) std::rethrow_exception(error);
    return !mWriter.failed();
}

// The level's segment is full (or the last): it gets its place in the file, or in the part. Under mPlaceMutex, whose
// holders come in the chunks' order, so the places do not depend on the threads.
template<class T>
void DirectEngine<T>::closeSegment(size_t which){
    Filling* filling = mFilling[which];
    mFilling[which] = NULL;
    Segment& segment = filling->segment;
    segment.offset = mEnd;
    mEnd += (segment.used + kPage - 1)/kPage*kPage;
    segment.chunks = filling->placed.size();
    uint64_t sum = segment.used;
    for(const Placed& chunk : filling->placed){
        chunk.volume->offset[(size_t)chunk.chunk] = segment.offset + chunk.at;
        chunk.volume->size[(size_t)chunk.chunk] = chunk.size;
        if(!mPart) continue;
        chunk.volume->sum[(size_t)chunk.chunk] = chunk.sum;
        sum = mixSums(sum, chunk.sum);
    }
    if(mPart){
        try{ mRanges->add(which, segment.offset, mEnd - segment.offset, sum); }
        catch(...){ mWriter.failWithException(); }   // the threads still copying into it need the segment
    }
    submitSegment(filling);
}

// One user less; the last one hands the segment to the writers.
template<class T>
void DirectEngine<T>::submitSegment(Filling* filling){
    if(--filling->users != 0) return;
    const std::unique_ptr<Filling> last(filling);
    if(mPart) mRanges->submit(last->segment);
    else mWriter.submit(last->segment);
}

template<class T>
uint8_t* DirectEngine<T>::takePacked(){
    std::lock_guard<std::mutex> lock(mPackedMutex);
    if(mFreePacked.empty()){
        mFreePacked.reserve(mPackedBuffers.size() + 1);
        mPackedBuffers.push_back(std::unique_ptr<uint8_t[]>(new uint8_t[mPackedBytes]));
        return mPackedBuffers.back().get();
    }
    uint8_t* buffer = mFreePacked.back();
    mFreePacked.pop_back();
    return buffer;
}
template<class T>
void DirectEngine<T>::returnPacked(uint8_t* buffer){
    std::lock_guard<std::mutex> lock(mPackedMutex);
    mFreePacked.push_back(buffer);
}

template<class T>
T* DirectEngine<T>::sharedBuffer(size_t r, uint64_t index){
    const Level& level = mLevels[r];
    const size_t i = (size_t)(level.first + index);
    std::lock_guard<std::mutex> lock(mSharedMutex[i % 64]);
    T*& buffer = mOpen->shared[i];
    if(!buffer){
        buffer = takeBuffer();
        const Xyz c = level.chunkAt(index);
        for(int a = 0; a < 3; ++a)
            if(level.end(c, a) != (c[a] + 1)*level.block[a]){   // its padding; the rest is filled in time
                memset(buffer, 0, (size_t)level.voxels*sizeof(T));
                break;
            }
    }
    return buffer;
}
template<class T>
T* DirectEngine<T>::takeBuffer(){
    std::lock_guard<std::mutex> lock(mBufferMutex);
    if(mFreeBuffers.empty()){
        mFreeBuffers.reserve(mBuffers.size() + 1);
        mBuffers.push_back(std::unique_ptr<T[]>(new T[(size_t)mLargest]));
        return mBuffers.back().get();
    }
    T* buffer = mFreeBuffers.back();
    mFreeBuffers.pop_back();
    return buffer;
}
template<class T>
void DirectEngine<T>::returnBuffer(T* buffer){
    std::lock_guard<std::mutex> lock(mBufferMutex);
    mFreeBuffers.push_back(buffer);
}

template<class T>
std::vector<MonoIdxLevel> DirectEngine<T>::geometry() const {
    std::vector<MonoIdxLevel> levels;
    for(size_t r = 0; r < mLevels.size(); ++r){
        MonoIdxLevel level;
        level.level = (uint32_t)r;
        level.dtype = storedType((const T*)NULL);
        level.nChunks = mLevels[r].chunks;
        for(int a = 0; a < 3; ++a){
            level.size[a] = mLevels[r].size[a];
            level.chunk[a] = (uint32_t)mLevels[r].block[a];
            level.grid[a] = (uint32_t)mLevels[r].grid[a];
        }
        levels.push_back(level);
    }
    return levels;
}

template<class T>
Status DirectEngine<T>::finishPart(PartChunks& part){
    if(!mPart || mWritten.size() != 1) return Status(Code::Internal, "Internal error: not one part of a file.");
    if(mWriter.failed()) return mWriter.status();
    const Written& volume = mWritten[0];
    if(!volume.complete || std::count(volume.size.begin(), volume.size.end(), 0u) != 0)
        return Status(Code::Internal, "Internal error: not every chunk of the part was written.");
    mRanges->finish();
    mRanges->stop();
    Status status = mWriter.close();
    if(!status.ok()) return status;
    const int fd = mPart->descriptor();
#if defined(__APPLE__)
    int error = fsync(fd) != 0 ? errno : 0;
#else
    int error = fdatasync(fd) != 0 ? errno : 0;
#endif
    if(!error) error = lostWrite(fd);   // the sync can miss the last error (piwfile.h)
    if(error) return Status(Code::WriteFailed, "Could not write to " + mFile + ": " + strerror(error));

    part = PartChunks();
    part.levels = geometry();
    part.sums = volume.sum;
    part.ranges = mRanges->ranges();
    part.direct = mWriter.direct();
    part.chunks.reserve((size_t)mVolumeChunks);
    for(size_t r = 0; r < mLevels.size(); ++r){
        for(uint64_t i = 0; i < mLevels[r].chunks; ++i){
            const Xyz c = mLevels[r].chunkAt(i);
            const size_t at = (size_t)(mLevels[r].first + i);
            MonoChunk chunk = MonoChunk();
            chunk.offset = mRanges->fileOffset(volume.offset[at]);
            chunk.size = volume.size[at];
            chunk.level = (uint16_t)r;
            chunk.cx = (uint32_t)c[0];
            chunk.cy = (uint32_t)c[1];
            chunk.cz = (uint32_t)c[2];
            part.chunks.push_back(chunk);
        }
        const Counts& counts = volume.counts[r];
        part.counts.push_back(std::vector<uint64_t>(65536, 0));
        std::copy(counts.bins.begin(), counts.bins.end(), part.counts.back().begin() + (std::ptrdiff_t)counts.first);
    }
    return status;
}

template<class T>
Status DirectEngine<T>::finish(bool check){
    if(mPart) return Status(Code::Internal, "Internal error: a part has no structure of its own.");
    if(mWriter.failed()) return mWriter.status();
    for(size_t r = 0; r < mLevels.size(); ++r) if(mFilling[r]) closeSegment(r);
    Status status = mWriter.close();
    if(!status.ok()) return status;
    // Never a file with a hole: every chunk of every volume has its place.
    for(const Written& volume : mWritten)
        if(!volume.complete || std::count(volume.size.begin(), volume.size.end(), 0u) != 0)
            return Status(Code::Internal, "Internal error: not every chunk of the image was written.");

    FileSpec spec;
    spec.partial = mFile;
    spec.nT = mImage.timepoints;
    spec.nC = mImage.channels;
    spec.threads = mThreads;
    spec.geo = geometry();
    spec.im.nC = mImage.channels;
    spec.im.nT = mImage.timepoints;
    spec.im.X = mImage.size[0];
    spec.im.Y = mImage.size[1];
    spec.im.Z = mImage.size[2];
    spec.im.elem = sizeof(T);
    spec.im.dtype = mImage.type == DataType::UInt32 ? "uint32" : imscore::dtypeOfElem(sizeof(T));
    for(int a = 0; a < 3; ++a) spec.im.vox[a] = mImage.voxelSize[a];
    spec.im.meta = mImage.metadata;
    spec.armedWant = mVolumeChunks*mWritten.size();
    spec.chunks = [this](int k, size_t r, size_t& n, MonoChunkAt& at){
        const Level* level = &mLevels[r];
        const Written* volume = &mWritten[(size_t)k];
        n = (size_t)level->chunks;
        at = [level, volume](size_t i, MonoChunk& chunk){
            const Xyz c = level->chunkAt(i);
            chunk = MonoChunk();
            chunk.offset = volume->offset[(size_t)level->first + i];
            chunk.size = volume->size[(size_t)level->first + i];
            chunk.cx = (uint32_t)c[0];
            chunk.cy = (uint32_t)c[1];
            chunk.cz = (uint32_t)c[2];
        };
    };
    spec.hist = [this](int r, int t, int c, std::vector<uint64_t>& bins){
        const Counts& counts = mWritten[(size_t)t*(size_t)mImage.channels + (size_t)c].counts[(size_t)r];
        bins.assign(65536, 0);
        std::copy(counts.bins.begin(), counts.bins.end(), bins.begin() + (std::ptrdiff_t)counts.first);
        return Status();
    };
    if(kChained){
        const bool isFloat = mImage.type == DataType::Float32;
        const auto histOf = [this](int r, int t, int c) -> const imscore::ColorHist& {
            return mWritten[(size_t)t*(size_t)mImage.channels + (size_t)c].hists[(size_t)r];
        };
        spec.writeHist = [=](int r, int t, int c, hid_t group){
            return writeAdaptiveHist(group, histOf(r, t, c), isFloat) ? Status() : Status(Code::WriteFailed, "cannot write the histograms (HDF5 error above)");
        };
        spec.colorRange = [=](int c, const std::vector<int>& timepoints, imscore::ChannelDisplay& display, std::string& text){
            std::vector<imscore::ColorHist> exact, written;
            for(const int t : timepoints){
                exact.push_back(histOf(0, t, c));
                written.push_back(withWrittenLimits(exact.back(), isFloat));
            }
            adaptiveColorRange(exact, exact.size() == 1 ? exact : written, isFloat, display, text);   // as GetChannelHistogram
            return imscore::Status();
        };
    }
    spec.data = [&spec](int k, size_t r, hid_t group, MonoVfd& vfd){
        size_t n;
        MonoChunkAt at;
        spec.chunks(k, r, n, at);
        std::string why;
        return mono_index_dataset(vfd, group, "Data", mono_idx_geom(spec.geo[r]), n, at, &why) ? Status() : Status(Code::WriteFailed, why);
    };
    MonoVfd vfd(mEnd);
    vfd.rawBegin = mRawBegin;
    vfd.owned = mOwn->descriptor();
    vfd.packFront = true;
    vfd.sync = false;   // ImarisWriter leaves the file to the page cache too
    MonoFinishResult result;
    {
        imscore::H5Quiet quiet;   // an error is told by the Status, not by HDF5 on stderr
        status = buildFile(spec, vfd, mThumb, result, Library::Held);
        if(status.ok() && check) status = checkFile(spec, vfd, result, Library::Held);
    }
    if(!status.ok()){
        const Status own = mOwn->check();
        if(!own.ok()) return own;
    }
    std::string why;
    if(!status.ok() && !mono_vfd_ok(vfd, &why)) return Status(Code::WriteFailed, "Could not write to " + mFile + ": " + why);
    const std::string printed = " (HDF5 error above)";   // the cluster steps leave HDF5's message on
    const size_t at = status.message.find(printed);
    if(at != std::string::npos) status.message.erase(at, printed.size());
    return status;
}

template<class T>
std::unique_ptr<Engine> make(const EngineImage& image, const OwnFile* own, PartPlaces* part, const std::string& file, int threads, const Callbacks& callbacks, Status& status){
    std::unique_ptr<DirectEngine<T> > engine(new DirectEngine<T>(image, own, part, file, threads, callbacks));
    status = engine->open();
    if(!status.ok()) engine.reset();
    return std::unique_ptr<Engine>(engine.release());
}

}  // namespace

OwnFile::~OwnFile(){
    if(mFd < 0) return;
    flock(mFd, LOCK_UN);   // a child of fork may still have the descriptor
    ::close(mFd);
}

namespace {
// Whether another program has the file locked against kind (LOCK_SH, LOCK_EX); if not, it is locked now, where the
// file system can (else the conversion goes on without: ENOLCK, ENOSYS, EOPNOTSUPP ...). EACCES: another SMB client.
// held: whether this program has the lock now.
bool lockedByOther(int fd, int kind, bool* held = nullptr){
    if(held) *held = false;
    if(engineProbe().noLocks) return false;
    int result;
    do result = flock(fd, kind | LOCK_NB); while(result != 0 && errno == EINTR);
    if(held) *held = result == 0;
    return result != 0 && (errno == EWOULDBLOCK || errno == EACCES);
}
// On an SMB mount of Linux a shared lock is one on the bytes, which refuses this program's own writes too: at once, or
// (cache=none, cache=loose) only when another client opens the file or the data reaches the server. Elsewhere the first
// byte is written again as it is.
bool lockRefusesWrites(int fd){
    if(engineProbe().lockRefusesWrites) return true;
#if defined(__linux__)
    struct statfs fs;
    if(fstatfs(fd, &fs) == 0 && ((uint32_t)fs.f_type == 0xff534d42 || (uint32_t)fs.f_type == 0xfe534d42)) return true;
#endif
    char first = 0;
    if(pread(fd, &first, 1, 0) < 0) return errno == EACCES;
    return pwrite(fd, &first, 1, 0) != 1 && errno == EACCES;
}
// Another machine may have renamed or replaced a file a moment ago, and a network file system goes on finding it under
// its old name for some seconds. A change of its folder makes the next open ask the server again.
// name: a new file's, beside it (made by the caller: nothing may throw while a descriptor is open).
void lookAgain(const std::string& name) noexcept {
    const int fd = ::open(name.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0666);
    if(fd >= 0){ ::close(fd); unlink(name.c_str()); }
}
// On NFS 3 the change alone is not enough: now and then a file that another machine had renamed was still opened under
// its old name. So the folder is listed too: after a change of the folder by this machine the listing comes from the
// server, whatever is cached of the names. Whether name is in it (true also when it cannot be read).
bool listed(const char* folder, const char* name) noexcept {
    DIR* const list = opendir(folder);
    if(!list) return true;
    bool there = false;
    errno = 0;
    while(const dirent* entry = readdir(list)) if(strcmp(entry->d_name, name) == 0) there = true;   // to the end: what is cached of each name is replaced
    if(errno) there = true;
    closedir(list);
    return there;
}
// Opens the file that has the name of a new one, or -1 (errno ENOENT: there is none, any more).
// NFS 3 makes a new file (O_EXCL) without permissions and sets them in a second request: a conversion that was killed
// between the two leaves an empty file that not even its owner can open, which is removed here. One that runs sets them
// within the time waited; the file's permissions are not touched, since they may be a running one's already.
int openLeft(const std::string& file){
    int fd = ::open(file.c_str(), O_RDWR | O_CLOEXEC | O_NONBLOCK);
    struct stat left;
    bool again = false;
    for(int tries = 0; fd < 0 && errno == EACCES && lstat(file.c_str(), &left) == 0 && S_ISREG(left.st_mode); ++tries){
        const bool unset = (left.st_mode & 0777) == 0 && left.st_size == 0;
        if(unset && tries == 20){
            if(unlink(file.c_str()) == 0) errno = ENOENT;
            break;
        }
        if(unset) std::this_thread::sleep_for(std::chrono::milliseconds(50));
        else if(again){ errno = EACCES; break; }
        else again = true;   // once more even so: they may have been set between the two calls
        fd = ::open(file.c_str(), O_RDWR | O_CLOEXEC | O_NONBLOCK);
    }
    return fd;
}
bool sameFile(int a, int b){
    struct stat x, y;
    return fstat(a, &x) == 0 && fstat(b, &y) == 0 && x.st_dev == y.st_dev && x.st_ino == y.st_ino;
}
}  // namespace

Status OwnFile::create(const std::string& file){
    const auto failed = [&file](const std::string& why){ return Status(Code::WriteFailed, "Could not create " + file + ": " + why); };
    const std::string running = "another conversion is writing it (if none is running, delete it).";
    mFile = file;
    const std::string beside = file + "." + mono_unique_tag();
    const int old = openLeft(file);
    if(old < 0 && errno != ENOENT) return failed(strerror(errno));
    struct stat link;   // not removed: there is no file to lock meanwhile, and another conversion's may take its place
    if(old < 0 && lstat(file.c_str(), &link) == 0 && S_ISLNK(link.st_mode)) return failed("it is a link to a file that does not exist; delete it.");
    if(old >= 0){
        // locked while it is removed: its owner would hold a lock, and of several that find it one goes on
        const bool busy = lockedByOther(old, LOCK_EX);
        int error = 0;
        if(!busy){
            lookAgain(beside);
            const int now = ::open(file.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
            if(now >= 0){
                if(sameFile(old, now) && unlink(file.c_str()) != 0 && errno != ENOENT) error = errno;
                ::close(now);   // another file: O_EXCL finds it
            }
            flock(old, LOCK_UN);
        }
        ::close(old);
        if(busy) return failed(running);
        if(error) return failed(strerror(error));
    }
    mFd = ::open(file.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0666);
    if(mFd < 0) return failed(errno == EEXIST ? running : strerror(errno));
    // Another one may have found the new file before this lock, and be removing it.
    int error = 0;
    if(!lockedByOther(mFd, LOCK_SH) && ours(error)){
        if(lockRefusesWrites(mFd)) flock(mFd, LOCK_UN);
        return Status();
    }
    ::close(mFd);
    mFd = -1;
    return failed(error && error != ENOENT ? strerror(error) : running);
}

Status OwnFile::adopt(const std::string& file, const std::function<bool(int)>& renamed){
    const std::string beside = file + "." + mono_unique_tag();
    const size_t end = file.find_last_of('/');
    const std::string folder = end == std::string::npos ? "." : file.substr(0, end + 1), name = end == std::string::npos ? file : file.substr(end + 1);
    mFile = file;
    mFd = ::open(file.c_str(), O_RDWR | O_CLOEXEC | O_NONBLOCK);
    int error = mFd < 0 ? errno : 0;
    bool busy = false;
    // Looked at twice: first without the lock, so that a finished file that a network file system still shows under this
    // name is not locked against its readers, and again with it, since the one before may have renamed it meanwhile.
    const auto still = [&]{
        lookAgain(beside);
        if(!listed(folder.c_str(), name.c_str())){ error = ENOENT; return false; }
        return ours(error);
    };
    if(!error && still()){
        busy = lockedByOther(mFd, LOCK_EX, &mAlone);
        if(!busy && still()){
            if(renamed && renamed(mFd)) error = ENOENT;
            else {
                if(mAlone && lockRefusesWrites(mFd)) unlock();
                return Status();
            }
        }
    }
    if(mFd >= 0){ unlock(); ::close(mFd); }
    mFd = -1;
    if(error == ENOENT) return Status(Code::NotFound, "Could not open " + file + ": it is not there (any more).");
    return Status(Code::WriteFailed, "Could not take " + file + ": " + (error ? strerror(error) : "another program is completing it") + ".");
}

// A change of a lock gives up the old one before it takes the new one. Another adopt that comes between the two has the
// file alone from then on, so the new lock fails here.
Status OwnFile::share(){
    if(!mAlone) return Status();
    mAlone = false;
    if(!lockedByOther(mFd, LOCK_SH)) return Status();
    return Status(Code::WriteFailed, "Could not finish " + mFile + ": another program has taken it.");
}

void OwnFile::unlock() noexcept {
    if(mFd >= 0) flock(mFd, LOCK_UN);
    mAlone = false;
}

bool OwnFile::ours(int& error) const noexcept {
    // opened, not only asked for: a network file system answers a stat from its cache
    const int fd = ::open(mFile.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    error = fd < 0 ? errno : 0;
    if(fd < 0) return false;
    const bool same = sameFile(mFd, fd);
    ::close(fd);
    return same;
}

Status OwnFile::check() const {
    int error = 0;
    if(ours(error)) return Status();
    return Status(Code::WriteFailed, "Could not finish " + mFile + ": " +
                  (error ? std::string("it cannot be opened any more: ") + strerror(error) : std::string("another program has replaced it")) + ".");
}

void OwnFile::remove() noexcept {
    int error = 0;
    if(mFd >= 0 && ours(error)) unlink(mFile.c_str());
}

EngineProbe& engineProbe(){
    static EngineProbe probe;
    return probe;
}

bool engineTakes(const EngineImage& image){
    const char* engine = getenv("PIW_ENGINE");   // tests only
    if(engine && strcmp(engine, "iw") == 0) return false;
    // A chunk is averaged on its own, so no box may reach into the next one.
    for(const Level& level : layout(image))
        for(int a = 0; a < 3; ++a) if(level.grid[a] > 1 && level.block[a] % (uint64_t)level.stride[a] != 0) return false;
    return true;
}

std::unique_ptr<Engine> openEngine(const EngineImage& image, const OwnFile& own, const std::string& file, int threads, const Callbacks& callbacks, Status& status){
    if(image.type == DataType::UInt8) return make<uint8_t>(image, &own, NULL, file, threads, callbacks, status);
    if(image.type == DataType::UInt32) return make<uint32_t>(image, &own, NULL, file, threads, callbacks, status);
    if(image.type == DataType::Float32) return make<float>(image, &own, NULL, file, threads, callbacks, status);
    return make<uint16_t>(image, &own, NULL, file, threads, callbacks, status);
}

uint64_t engineChunkRows(const EngineImage& image){ return layout(image)[0].block[1]; }

std::unique_ptr<Engine> openPartEngine(const EngineImage& image, PartPlaces& places, const std::string& name, int threads, const Callbacks& callbacks, Status& status){
    if(image.type == DataType::UInt8) return make<uint8_t>(image, NULL, &places, name, threads, callbacks, status);
    if(image.type == DataType::UInt16) return make<uint16_t>(image, NULL, &places, name, threads, callbacks, status);
    status = Status(Code::Unsupported, "A part of a shared file must be uint8 or uint16.");
    return std::unique_ptr<Engine>();
}

}  // namespace detail
}  // namespace piw
#endif
