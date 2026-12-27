// The direct engine (src/engine.h) against ImarisWriter, whose file it must write but for the chunks' places:
//   - the arithmetic (src/enginekernels.h): the box average equal to ImarisWriter's float sum for every stride and
//     sample type and the values 0 and the maximum, for uint32 and float32 also averages that round to 2^32, NaN and
//     infinities, the SSE2 forms equal to the scalar ones, the byte shuffles, the value counts of uint8 and uint16, also
//     when their 32-bit tables fill up (a small limit stands in for 2^32);
//   - whole files, engine and ImarisWriter (PIW_ENGINE=iw) in one process, equal by imsCompare: every chunk's bytes,
//     histogram, attribute and the thumbnail. Sizes of 1 to 3 chunks and one voxel less or more along each axis, thin
//     and small images, 1 to 3 channels and time points, blocks that do and do not fit the chunks, 1 to 24 threads,
//     random, constant, all-zero and mostly-zero voxels, X-fastest and Z-fastest sources, and Zarr inputs in -C slabs
//     that cut the chunks. The cancel polls are ImarisWriter's in number; the progress never decreases and ends at 1;
//   - the same bytes (with a fixed clock: HDF5 stores times) for 1, 3 and 24 threads (long: 7 and 16 too);
//   - the places: every group, attribute, histogram and the thumbnail in front of the chunks and nothing but the chunk
//     indexes behind them, for up to 100 time points and 9 channels; and equal files when the room in front is too small;
//   - the chunks' hand-over in order, with a thread that is held up in one chunk (a source page that faults) while the
//     others go on: no more chunks wait than may, the file is the same, and a failed write, a cancel and a failed
//     allocation while chunks wait end the call; and every allocation of the engine's threads failing once;
//   - the partial file: of two conversions to one output at the same time (the second in a process of its own) the
//     first goes on and the second is refused; where there are no locks the one that lost its file says so and leaves
//     the other's alone; a partial file that is deleted or replaced during the run is an error too, never a file under
//     the final name; one that a killed conversion left is replaced. A file that is adopted (the cluster steps' single
//     file) has one owner at a time, also while its lock is changed;
//   - the ways of writing (PIW_ENGINE_IO: through the page cache, past it, and with the first direct write refused)
//     give equal files; a cancel at any poll and a failed write in each end at once, with no file and no thread left.
//   - a part of a shared file (openPartEngine): its places do not depend on the threads or on how long the ranges' places
//     take; every chunk is there, with its checksum; a layer of chunks lies in the file in runs of a quarter of a range
//     or more, over all of its regions; with a claim that fails, a cancel, or no thread for the claims it ends as it should.
//     And the blocks in which such a part is read (wideBlock).
// The whole files are uint8 and uint16; enginefloattest.cpp has those of float32 and uint32.
// CTest runs the parts in several entries (tests/testparts.h); without an argument the program runs them all.
// PIW_ENGINETEST_LONG=1 runs the long matrix (several times the time): uint8 through every image too, larger Zarr
// inputs, more thread counts, more chunks held up, more failed allocations, 10^8 averages of each kind of box.
// Reports "skipped" (exit status 77) on Windows, where the engine is not built.
//   usage: engineTest <path-to-parallelimariswriter (not used)> [workdir] [<entry or part>]   (of the list in main; parts: the parts of a shared file)
//          engineTest --write <file> <seed> [<poll to be killed at>]   (the tests' second process)
#include <cstdio>
#ifdef _WIN32
int main(){ std::printf("the direct engine is not built on Windows: skipped\n"); return 77; }
#else
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <new>
#include <random>
#include <string>
#include <thread>
#include <vector>
#include <fcntl.h>
#include <signal.h>
#include <unistd.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/wait.h>

#include "engine.h"
#include "enginekernels.h"
#include "imscore.h"
#include "parallelimariswriter.h"
#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"
#include "filesizelimit.h"
#include "imsutil.h"
#include "testparts.h"
#define XXH_NAMESPACE LZ4_   // as lz4_static is built
#include "xxhash.h"

namespace fs = std::filesystem;
using namespace piw::detail;

static int gFailures = 0, gChecks = 0;
static bool gLong = false;     // PIW_ENGINETEST_LONG=1
static int gEngineFiles = 0;   // written while the engine's threads were seen
static void check(bool ok, const std::string& what){
    ++gChecks;
    if(!ok){ std::printf("  FAIL: %s\n", what.c_str()); ++gFailures; }
}

template<class T> static const char* typeName(){ return sizeof(T) == 1 ? "uint8" : "uint16"; }
template<class T> static piw::DataType typeOf(){ return sizeof(T) == 1 ? piw::DataType::UInt8 : piw::DataType::UInt16; }
template<> const char* typeName<float>(){ return "float32"; }
template<> piw::DataType typeOf<float>(){ return piw::DataType::Float32; }

// ---------------- a clock that stands still, allocations that fail ----------------
// These replace the C library's and the C++ library's in this program (HDF5 and the converter are linked into it).

// (by their names for the linker: the declarations of gettimeofday differ between C libraries)
#if defined(__APPLE__)
#define C_NAME(name) __asm__("_" name)
#else
#define C_NAME(name) __asm__(name)
#endif
static std::atomic<bool> gClockStands{false};
extern "C" time_t testTime(time_t* t) C_NAME("time");
extern "C" int testTimeOfDay(struct timeval* t, void*) C_NAME("gettimeofday");
extern "C" time_t testTime(time_t* t){
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    const time_t s = gClockStands ? (time_t)1800000000 : now.tv_sec;
    if(t) *t = s;
    return s;
}
extern "C" int testTimeOfDay(struct timeval* t, void*){
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    if(t){
        t->tv_sec = gClockStands ? (time_t)1800000000 : now.tv_sec;
        t->tv_usec = gClockStands ? 0 : (suseconds_t)(now.tv_nsec/1000);
    }
    return 0;
}

static std::atomic<long> gFailAllocation{0};     // n: the nth from now throws bad_alloc; 0: none
static thread_local bool tMayFail = true;        // the main thread clears it but for writeRegion (allocationTests)
// Not inlined: GCC would warn about a free of what operator new returned.
#define REPLACED __attribute__((noinline))
REPLACED void* operator new(std::size_t n){
    if(gFailAllocation.load(std::memory_order_relaxed) > 0 && tMayFail && gFailAllocation.fetch_sub(1) == 1) throw std::bad_alloc();
    void* p = std::malloc(n ? n : 1);
    if(!p) throw std::bad_alloc();
    return p;
}
REPLACED void* operator new[](std::size_t n){ return operator new(n); }
REPLACED void* operator new(std::size_t n, const std::nothrow_t&) noexcept {
    try{ return operator new(n); }
    catch(...){ return NULL; }
}
REPLACED void* operator new[](std::size_t n, const std::nothrow_t&) noexcept { return operator new(n, std::nothrow); }
REPLACED void operator delete(void* p) noexcept { std::free(p); }
REPLACED void operator delete[](void* p) noexcept { std::free(p); }
REPLACED void operator delete(void* p, std::size_t) noexcept { std::free(p); }
REPLACED void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

// ---------------- the arithmetic ----------------

enum class Fill { Random, Extremes, Zero, Maximum };
template<class T> static std::vector<T> values(size_t n, Fill fill, std::mt19937& rng){
    std::vector<T> v(n);
    const T top = (T)~(T)0;
    for(T& x : v) x = fill == Fill::Zero ? (T)0 : fill == Fill::Maximum ? top : fill == Fill::Extremes ? (rng() & 1 ? top : (T)0) : (T)rng();
    return v;
}

// ImarisWriter's ResampleBlockT: the box summed as float, divided by its volume, truncated.
template<class T> static T floatAverage(const T* in, size_t row, size_t plane, const int s[3]){
    float sum = 0;
    for(int z = 0; z < s[2]; ++z) for(int y = 0; y < s[1]; ++y) for(int x = 0; x < s[0]; ++x) sum += (float)in[x + y*row + z*plane];
    return (T)(sum/(float)(s[0]*s[1]*s[2]));
}

template<class T, int SX, int SY, int SZ> static bool scalarEqual(const T* in, size_t row, size_t plane, size_t n){
    std::vector<T> a(n), b(n);
    averageRow<T, SX, SY, SZ>(in, row, plane, a.data(), n);
    averageRowScalar<T, SX, SY, SZ>(in, row, plane, b.data(), n);
    return a == b;
}

template<class T> static void kernelTests(){
    std::printf("[arithmetic, %s]\n", typeName<T>());
    std::mt19937 rng(5);
    for(const Fill fill : {Fill::Random, Fill::Extremes, Fill::Zero, Fill::Maximum}){
        bool average = true, scalar = true;
        for(int k = 0; k < 8; ++k) for(size_t nx = 1; nx <= 67; nx += nx < 35 ? 1 : 16){
            const int s[3] = {1 + (k & 1), 1 + (k >> 1 & 1), 1 + (k >> 2 & 1)};
            const uint64_t out[3] = {nx, 3, 2}, count[3] = {out[0]*s[0], out[1]*s[1], out[2]*s[2]};
            const size_t row = count[0] + nx % 5, plane = row*(count[1] + 1);   // rows and planes with gaps
            const std::vector<T> in = values<T>(plane*count[2], fill, rng);
            const size_t outRow = nx + 3, outPlane = outRow*4;
            std::vector<T> got(outPlane*out[2], (T)7), want(got);
            averageBlock(s, in.data(), row, plane, count, got.data(), outRow, outPlane);
            for(uint64_t z = 0; z < out[2]; ++z) for(uint64_t y = 0; y < out[1]; ++y) for(uint64_t x = 0; x < out[0]; ++x)
                want[x + y*outRow + z*outPlane] = floatAverage(&in[x*s[0] + y*s[1]*row + z*s[2]*plane], row, plane, s);
            average = average && got == want;
            if(k == 3) scalar = scalar && scalarEqual<T, 2, 2, 1>(in.data(), row, plane, nx);
            if(k == 7) scalar = scalar && scalarEqual<T, 2, 2, 2>(in.data(), row, plane, nx);
        }
        check(average, std::string(typeName<T>()) + " box average, data " + std::to_string((int)fill) + ": not ImarisWriter's");
        check(scalar, std::string(typeName<T>()) + " box average, data " + std::to_string((int)fill) + ": SSE2 and scalar differ");
    }
    // the counts, with tables that hold 1000 voxels: moved out in between, whole and in two ranges
    ValueCounts<T> counts(1000);
    const size_t n = ValueCounts<T>::kValues;
    std::vector<uint64_t> total(n, 0), want(n, 0);
    int moved = 0;
    for(int i = 0; i < 50; ++i){
        const std::vector<T> v = values<T>(1 + rng() % 400, i % 3 ? Fill::Random : Fill::Extremes, rng);
        if(counts.full(v.size())){
            if(++moved % 2) counts.moveTo(total.data(), 0, n);
            else { counts.moveTo(total.data(), n/2, n); counts.moveTo(total.data(), 0, n/2); }
            counts.restart();
        }
        counts.add(v.data(), v.size());
        for(const T x : v) ++want[x];
        counts.addZeros(5000000000ull);
        want[0] += 5000000000ull;
    }
    counts.moveTo(total.data(), 0, n);
    check(moved > 5 && total == want, std::string(typeName<T>()) + " value counts across " + std::to_string(moved) + " full tables");
    check(!ValueCounts<T>().full(UINT32_MAX) && ValueCounts<T>().full((uint64_t)UINT32_MAX + 1), "the tables' limit is what 32 bits count");
    std::vector<T> z(100, (T)0);
    bool zeros = allZero(z.data(), 1) && allZero(z.data(), z.size()*sizeof(T));
    for(const size_t at : {(size_t)0, (size_t)1, z.size() - 1}){ z[at] = 1; zeros = zeros && !allZero(z.data(), z.size()*sizeof(T)); z[at] = 0; }
    check(zeros, "the all-zero test");
}

// ---- uint32 and float32 ----

static uint32_t castAverage(float v, uint32_t){ return v < 4294967296.0f ? (uint32_t)v : 4294967295u; }   // as AverageToVoxel
static float castAverage(float v, float){ return v; }
static bool sameVoxel(uint32_t a, uint32_t b){ return a == b; }
static bool sameVoxel(float a, float b){ return memcmp(&a, &b, 4) == 0 || (a != a && b != b); }   // a NaN's bits are the compiler's choice
static void fillWide(std::vector<uint32_t>& v, int kind, std::mt19937& rng){
    for(uint32_t& u : v){
        const uint32_t r = rng();
        u = kind == 0 ? r : kind == 1 ? 4294967295u - r % 400 : kind == 2 ? (r % 5 ? 4294967295u : r) : kind == 3 ? 2147483648u + r % 512 - 256 :
            kind == 4 ? 16777216u + r % 64 - 32 : r % 1000;
    }
}
static void fillWide(std::vector<float>& v, int kind, std::mt19937& rng){
    for(float& f : v){
        const uint32_t r = rng();
        if(kind == 0) memcpy(&f, &r, 4);                                                                  // any float
        else if(kind == 1) f = (float)(r % 100000)*0.37f - 9000;
        else if(kind == 2) f = std::ldexp((float)(r % 4096), (int)(r >> 12)%60 - 30)*(r >> 31 ? 1.0f : -1.0f);
        else if(kind == 3) f = r % 50 == 0 ? INFINITY : r % 50 == 1 ? -INFINITY : r % 50 == 2 ? NAN : (float)(r % 977);
        else if(kind == 4) f = std::ldexp((float)(r % 1000), -149);                                      // denormals
        else f = r % 3 ? -0.0f : 3.4028235e38f*(r % 2 ? 1.0f : -1.0f);
    }
}
template<class T, int SX, int SY, int SZ> static bool wideScalarEqual(const T* in, size_t row, size_t plane, const T* want, size_t n){
    std::vector<T> b(n);
    averageRowFloatScalar<T, SX, SY, SZ>(in, row, plane, b.data(), n);
    for(size_t i = 0; i < n; ++i) if(!sameVoxel(b[i], want[i])) return false;
    return true;
}
template<class T> static void wideKernelTests(const char* name){
    std::printf("[arithmetic, %s]\n", name);
    std::mt19937 rng(7);
    const uint64_t most = gLong ? 100000000 : 300000;   // output voxels of each kind of box
    for(int k = 0; k < 8; ++k){
        const int s[3] = {1 + (k & 1), 1 + (k >> 1 & 1), 1 + (k >> 2 & 1)};
        uint64_t done = 0, wrong = 0, wrongScalar = 0;
        for(int i = 0; done < most; ++i){
            const uint64_t out[3] = {1 + rng() % (i % 2 ? 40 : 300), 1 + rng() % 8, 1 + rng() % 4}, count[3] = {out[0]*s[0], out[1]*s[1], out[2]*s[2]};
            const size_t row = count[0] + rng() % 5, plane = row*(count[1] + rng() % 2);
            std::vector<T> in(plane*count[2]);
            fillWide(in, i % 6, rng);
            const size_t outRow = out[0] + rng() % 4, outPlane = outRow*(out[1] + 1);
            std::vector<T> got(outPlane*out[2], (T)7), want(got);
            averageBlock(s, in.data(), row, plane, count, got.data(), outRow, outPlane);
            for(uint64_t z = 0; z < out[2]; ++z) for(uint64_t y = 0; y < out[1]; ++y){
                const T* const from = &in[y*s[1]*row + z*s[2]*plane];
                T* const to = &want[y*outRow + z*outPlane];
                for(uint64_t x = 0; x < out[0]; ++x){
                    float sum = 0;
                    for(int c = 0; c < s[2]; ++c) for(int b = 0; b < s[1]; ++b) for(int a = 0; a < s[0]; ++a) sum += (float)from[x*s[0] + a + b*row + c*plane];
                    to[x] = castAverage(sum/(float)(s[0]*s[1]*s[2]), T());
                }
                const bool scalar = k == 1 ? wideScalarEqual<T, 2, 1, 1>(from, row, plane, to, (size_t)out[0]) :
                                    k == 3 ? wideScalarEqual<T, 2, 2, 1>(from, row, plane, to, (size_t)out[0]) :
                                    k == 5 ? wideScalarEqual<T, 2, 1, 2>(from, row, plane, to, (size_t)out[0]) :
                                    k == 7 ? wideScalarEqual<T, 2, 2, 2>(from, row, plane, to, (size_t)out[0]) : true;
                wrongScalar += !scalar;
            }
            for(size_t j = 0; j < got.size(); ++j) wrong += !sameVoxel(got[j], want[j]);
            done += out[0]*out[1]*out[2];
        }
        const std::string box = std::string(name) + " average of " + std::to_string(s[0]) + "x" + std::to_string(s[1]) + "x" + std::to_string(s[2]);
        check(wrong == 0, box + ": " + std::to_string(wrong) + " of " + std::to_string(done) + " are not ImarisWriter's");
        check(wrongScalar == 0, box + ": the scalar form differs in " + std::to_string(wrongScalar) + " rows");
    }
}
static void uint32MaximumTest(){
    const uint64_t count[3] = {32, 2, 2};
    const int s[3] = {2, 2, 2};
    for(const uint32_t v : {4294967295u, 4294967168u, 4294967167u}){   // the last rounds down, to 4294967040
        const std::vector<uint32_t> in(32*2*2, v);
        std::vector<uint32_t> out(16);
        averageBlock(s, in.data(), 32, 64, count, out.data(), 16, 16);
        const uint32_t want = v == 4294967167u ? 4294967040u : 4294967295u;
        check(std::count(out.begin(), out.end(), want) == 16, "the average of voxels of " + std::to_string(v) + " is " + std::to_string(out[0]));
    }
}

static void shuffleTest(){
    std::mt19937 rng(6);
    bool same = true;
    for(size_t n = 1; n < 100; ++n){
        const std::vector<uint32_t> v = values<uint32_t>(n, Fill::Random, rng);
        std::vector<uint8_t> a(4*n), b(4*n), c(4*n);
        shuffleBytes(v.data(), n, a.data());
        shuffleBytesScalar(v.data(), n, b.data());
        imscore::shuffleN((const uint8_t*)v.data(), 4*n, 4, c.data());
        same = same && a == b && a == c;
    }
    for(size_t n = 1; n < 100; ++n){
        const std::vector<uint16_t> v = values<uint16_t>(n, Fill::Random, rng);
        std::vector<uint8_t> a(2*n), b(2*n), c(2*n);
        shuffleBytes(v.data(), n, a.data());
        shuffleBytesScalar(v.data(), n, b.data());
        imscore::shuffle2((const uint8_t*)v.data(), 2*n, c.data());
        same = same && a == b && a == c;
    }
    check(same, "the byte shuffle: SSE2, scalar and the cluster steps' differ");
}

// ---------------- whole files ----------------

struct Watch {
    int cancelAt = 0;              // 0: never
    std::atomic<int> polls{0}, inCall{0};
    std::vector<float> progress;   // written by one thread at a time: that is checked
    bool overlapped = false;
    int engineThreads = 0;         // the most seen at a poll: 0 when ImarisWriter writes the file
    std::string partial;           // set: whether that file's descriptor is O_DIRECT is noted at each poll
    bool direct = false;
};
static int engineThreads();
static bool openedDirect(const std::string& file);
static int onCancel(void* user){
    Watch* w = (Watch*)user;
    const int n = ++w->polls;
    if(n < 200) w->engineThreads = std::max(w->engineThreads, engineThreads());
    if(!w->partial.empty() && openedDirect(w->partial)) w->direct = true;
    return w->cancelAt > 0 && n >= w->cancelAt;
}
static void onProgress(float fraction, unsigned long long, void* user){
    Watch* w = (Watch*)user;
    if(++w->inCall != 1) w->overlapped = true;
    w->progress.push_back(fraction);
    --w->inCall;
}
static piw::Callbacks callbacksFor(Watch& w){
    piw::Callbacks cb;
    cb.cancel = onCancel; cb.progress = onProgress; cb.user = &w;
    return cb;
}
static bool progressOk(const Watch& w){
    return !w.overlapped && !w.progress.empty() && std::is_sorted(w.progress.begin(), w.progress.end()) && w.progress.back() == 1.0f;
}

static int engineThreads(){   // Linux; 0 elsewhere
    int n = 0;
#if defined(__linux__)
    std::error_code ec;
    for(const auto& e : fs::directory_iterator("/proc/self/task", ec)){
        char name[64] = {0};
        if(FILE* f = std::fopen((e.path()/"comm").string().c_str(), "r")){ if(!std::fgets(name, sizeof name, f)) name[0] = 0; std::fclose(f); }
        name[std::strcspn(name, "\n")] = 0;
        if(std::strcmp(name, "piw-engine") && std::strcmp(name, "piw-write")) continue;   // not the helper "piw-writeback"
        // One that is ending does not count: on a busy machine it can stay in the list for more than a second after its join().
        char line[256] = {0};
        if(FILE* f = std::fopen((e.path()/"stat").string().c_str(), "r")){ if(!std::fgets(line, sizeof line, f)) line[0] = 0; std::fclose(f); }
        const char* const rest = std::strrchr(line, ')');   // "<id> (<name>) <state> <5 numbers> <flags> ..."
        unsigned long flags = 0;
        if(!rest || std::sscanf(rest + 1, " %*c %*d %*d %*d %*d %*d %lu", &flags) != 1) continue;   // gone
        n += !(flags & 4);   // PF_EXITING
    }
#endif
    return n;
}
// Whether this process has the file open with O_DIRECT (Linux; false elsewhere).
static bool openedDirect(const std::string& file){
#if defined(__linux__)
    std::error_code ec;
    const std::string name = fs::path(file).filename().string();
    for(const auto& e : fs::directory_iterator("/proc/self/fd", ec)){
        std::error_code ec2;
        const fs::path target = fs::read_symlink(e.path(), ec2);
        if(ec2 || target.filename().string() != name) continue;
        const int flags = fcntl(std::atoi(e.path().filename().string().c_str()), F_GETFL);
        if(flags >= 0 && (flags & O_DIRECT)) return true;
    }
#else
    (void)file;
#endif
    return false;
}
// Whether the file system takes O_DIRECT on an open file, as the engine sets it.
static bool takesDirect(const fs::path& folder){
    bool ok = false;
#if defined(__linux__)
    const std::string file = (folder/"direct.tmp").string();
    const int fd = open(file.c_str(), O_RDWR | O_CREAT, 0666);
    if(fd >= 0){ ok = fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_DIRECT) == 0; close(fd); }
    fs::remove(file);
#else
    (void)folder;
#endif
    return ok;
}
static bool noThreadLeft(){   // join() returns a moment before the thread leaves /proc/self/task
    for(int i = 0; i < 100 && engineThreads(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    return engineThreads() == 0;
}

static void compareFiles(const fs::path& iw, const fs::path& engine, const std::string& what){
    ImsCompareReport report;
    ImsCompareOptions options;
    options.threads = 4;
    const bool same = imsCompare(iw, engine, report, options);
    check(same, what + ": not ImarisWriter's file");
    if(!same) imsPrintReport(report, stdout, 10);
}

typedef std::array<uint64_t, 3> Dims;
static std::string text(const Dims& d){ return std::to_string(d[0]) + "x" + std::to_string(d[1]) + "x" + std::to_string(d[2]); }

enum class Data { Camera, Noise, Zero, Constant, Corner };
static const char* const kDataNames[] = {"camera-like", "noise", "zero", "constant", "mostly zero"};
template<class T> static std::vector<T> makeVolume(const Dims& d, Data kind, unsigned seed){
    std::vector<T> v((size_t)(d[0]*d[1]*d[2]), (T)0);
    std::mt19937 rng(seed);
    if(kind == Data::Constant) std::fill(v.begin(), v.end(), std::numeric_limits<T>::max());
    else if(kind == Data::Noise) for(T& x : v) x = (T)rng();
    else if(kind != Data::Zero){
        size_t i = 0;
        for(uint64_t z = 0; z < d[2]; ++z) for(uint64_t y = 0; y < d[1]; ++y) for(uint64_t x = 0; x < d[0]; ++x, ++i){
            if(kind == Data::Corner && x + y + z > (d[0] + d[1] + d[2])/4) continue;
            v[i] = (T)(100 + (x*3 + y*5 + z*7) % 97 + rng() % 13);
        }
    }
    return v;
}

struct Case { Dims dims; unsigned channels, timepoints; Dims block; int threads; Data data; bool zFastest; };

template<class T> static void fileTest(const fs::path& work, const Case& c){
    const std::string what = std::string(typeName<T>()) + " " + text(c.dims) + ", " + std::to_string(c.channels) + " channel(s), " +
        std::to_string(c.timepoints) + " time point(s), blocks " + text(c.block) + ", " + std::to_string(c.threads) + " thread(s), " +
        kDataNames[(int)c.data] + (c.zFastest ? ", Z fastest" : "");
    std::vector<std::vector<T>> voxels;
    std::vector<piw::Volume> volumes;
    for(unsigned k = 0; k < c.channels*c.timepoints; ++k){
        const Dims order = c.zFastest ? Dims{c.dims[2], c.dims[1], c.dims[0]} : c.dims;   // any data will do
        voxels.push_back(makeVolume<T>(order, k == 1 ? Data::Camera : c.data, 100 + k));
        piw::Volume v;
        v.data = voxels.back().data();
        const int64_t step = (int64_t)order[0], plane = (int64_t)(order[0]*order[1]);
        v.stride[0] = c.zFastest ? plane : 1; v.stride[1] = step; v.stride[2] = c.zFastest ? 1 : plane;
        volumes.push_back(v);
    }
    piw::WriteOptions o;
    o.startTime = "2021-03-04 05:06:07";
    o.dataType = typeOf<T>();
    for(int a = 0; a < 3; ++a){ o.size[a] = c.dims[a]; o.blockSize[a] = c.block[a]; o.voxelSize[a] = 0.25f*(float)(a + 1); }
    o.hasBlockSize = true;
    o.channels = c.channels; o.timepoints = c.timepoints; o.numThreads = c.threads;
    const fs::path iw = work/"iw.ims", engine = work/"engine.ims";
    Watch wi, we;
    noThreadLeft();   // of the conversion before, which the count of the engine's threads would take for this one's
    setenv("PIW_ENGINE", "iw", 1);
    o.outputFile = iw.string();
    piw::Status s = piw::writeVolumes(o, volumes, callbacksFor(wi));
    unsetenv("PIW_ENGINE");
    check(s.ok(), what + ", ImarisWriter: " + s.message);
    if(!s.ok()) return;
    o.outputFile = engine.string();
    s = piw::writeVolumes(o, volumes, callbacksFor(we));
    check(s.ok(), what + ": " + s.message);
    if(!s.ok()) return;
    compareFiles(iw, engine, what);
    check(we.polls == wi.polls, what + ": " + std::to_string(we.polls) + " cancel polls, ImarisWriter's " + std::to_string(wi.polls));
    check(progressOk(we), what + ": the progress");
    check(wi.engineThreads == 0, what + ": engine threads with PIW_ENGINE=iw");
    gEngineFiles += we.engineThreads > 0;
    fs::remove(iw); fs::remove(engine);
}

// 1 to 3 chunks of level 0 along each axis, less one voxel, exact, and plus one.
template<class T> static void sizeTests(const fs::path& work){
    std::printf("[engine and ImarisWriter, %s]\n", typeName<T>());
    const imscore::bpSize tile[3] = {1, 1, 1};
    const imscore::Lev level = imscore::makeLevels(400, 400, 100, sizeof(T), tile, 1u << 20)[0];
    const int threads[] = {1, 2, 3, 8, 24};
    const unsigned series[][2] = {{1, 1}, {2, 1}, {1, 3}, {3, 2}};
    const Dims blocks[] = {{{64, 64, 64}}, {{256, 256, 256}}, {{100, 90, 7}}};
    for(int i = 0; i < 9; ++i){
        const int along[3] = {i, (2*i + 1) % 9, (4*i + 2) % 9};   // every count and offset on every axis
        Case c;
        for(int a = 0; a < 3; ++a) c.dims[a] = level.block[a]*(uint64_t)(along[a]/3 + 1) + (uint64_t)(along[a] % 3) - 1;
        c.channels = series[i % 4][0]; c.timepoints = series[i % 4][1];
        c.block = blocks[i % 3];
        c.threads = threads[i % 5];
        c.data = (Data)(i % 5);
        c.zFastest = i % 2 == 1;
        fileTest<T>(work, c);
    }
    // thin, tiny and long images; many time points, for which ImarisWriter shapes the small levels' chunks differently
    const Case special[] = {
        {{{2048, 2048, 1}}, 1, 1, {{64, 64, 64}}, 8, Data::Camera, false},
        {{{1, 1, 1}}, 1, 1, {{64, 64, 64}}, 8, Data::Noise, false},
        {{{3, 2, 1}}, 2, 2, {{64, 64, 64}}, 24, Data::Camera, true},
        {{{5, 3000, 2}}, 1, 2, {{64, 64, 64}}, 3, Data::Noise, false},
        {{{1, 700, 500}}, 1, 1, {{64, 64, 64}}, 2, Data::Camera, true},
        {{{200, 300, 500}}, 2, 1, {{128, 128, 128}}, 8, Data::Corner, false},
        {{{65, 63, 1500}}, 1, 1, {{64, 64, 64}}, 24, Data::Camera, false},
        {{{40, 30, 20}}, 1, 7, {{64, 64, 64}}, 8, Data::Camera, false},
        {{{300, 200, 40}}, 2, 12, {{64, 64, 64}}, 8, Data::Camera, true},
        {{{700, 500, 33}}, 1, 25, {{256, 256, 256}}, 24, Data::Noise, false},
        {{{513, 257, 129}}, 1, 5, {{128, 128, 128}}, 1, Data::Constant, false},
    };
    if(sizeof(T) == 2 || gLong) for(const Case& c : special) fileTest<T>(work, c);
}

static bool equalBytes(const fs::path& a, const fs::path& b){
    std::error_code ec;
    if(fs::file_size(a, ec) != fs::file_size(b, ec) || ec) return false;
    std::ifstream fa(a, std::ios::binary), fb(b, std::ios::binary);
    std::vector<char> x((size_t)1 << 20), y((size_t)1 << 20);
    while(fa && fb){
        fa.read(x.data(), (std::streamsize)x.size());
        fb.read(y.data(), (std::streamsize)y.size());
        if(fa.gcount() != fb.gcount() || memcmp(x.data(), y.data(), (size_t)fa.gcount()) != 0) return false;
    }
    return fa.eof() && fb.eof();
}
// Writes the file with 1, 3 and 24 (long: also 7 and 16) of the engine's threads, whatever the CPUs: always the same bytes.
template<class F> static void sameBytes(const fs::path& work, const std::string& what, const F& write){
    gClockStands = true;
    const fs::path first = work/"threads1.ims", other = work/"threads.ims";
    for(const int threads : {1, 3, 7, 16, 24}){
        if(!gLong && (threads == 7 || threads == 16)) continue;
        piw::detail::engineProbe().workers = threads;
        const piw::Status s = write((threads == 1 ? first : other).string());
        check(s.ok(), what + ", " + std::to_string(threads) + " of the engine's threads: " + s.message);
        if(threads > 1 && s.ok()) check(equalBytes(first, other), what + ": other bytes with " + std::to_string(threads) + " threads than with 1");
    }
    piw::detail::engineProbe().workers = 0;
    gClockStands = false;
    fs::remove(first); fs::remove(other);
}
// Every volume of the file has the same voxels.
template<class T> static piw::Status writeSame(const std::string& file, const Dims& d, unsigned channels, unsigned timepoints, const Dims& block,
                                               const T* data, const piw::Callbacks& callbacks = piw::Callbacks()){
    piw::WriteOptions o;
    o.outputFile = file;
    o.startTime = "2021-03-04 05:06:07";
    o.dataType = typeOf<T>();
    for(int a = 0; a < 3; ++a){ o.size[a] = d[a]; o.blockSize[a] = block[a]; }
    o.hasBlockSize = true;
    o.channels = channels; o.timepoints = timepoints; o.numThreads = 8;
    piw::Volume v;
    v.data = data;
    v.stride[0] = 1; v.stride[1] = (int64_t)d[0]; v.stride[2] = (int64_t)(d[0]*d[1]);
    return piw::writeVolumes(o, std::vector<piw::Volume>(channels*timepoints, v), callbacks);
}
template<class T> static void sameBytesTests(const fs::path& work){
    std::printf("[the same bytes for every number of threads, %s]\n", typeName<T>());
    struct { Dims dims; unsigned channels, timepoints; Data data; } const cases[] = {
        {{{1023, 701, 97}}, 1, 1, Data::Camera}, {{{700, 500, 130}}, 2, 3, Data::Corner}, {{{300, 200, 40}}, 2, 12, Data::Noise},
        {{{1000, 1000, 1}}, 3, 1, Data::Camera}, {{{20, 30, 10}}, 1, 2, Data::Zero}};
    for(const auto& c : cases){
        const std::vector<T> v = makeVolume<T>(c.dims, c.data, 9);
        sameBytes(work, std::string(typeName<T>()) + " " + text(c.dims) + ", " + std::to_string(c.channels) + " x " + std::to_string(c.timepoints),
                  [&](const std::string& file){ return writeSame<T>(file, c.dims, c.channels, c.timepoints, {{64, 64, 64}}, v.data()); });
    }
}

static void slabTests(const fs::path& work){
    std::printf("[Zarr inputs in slabs]\n");
    const Dims d = gLong ? Dims{{410, 333, 150}} : Dims{{210, 173, 70}};
    std::vector<std::vector<std::string>> files(2);
    for(int c = 0; c < 2; ++c) for(int t = 0; t < 2; ++t){
        const std::vector<uint16_t> v = makeVolume<uint16_t>(d, t ? Data::Corner : Data::Camera, (unsigned)(10*c + t));
        const std::vector<uint64_t> shape = {d[0], d[1], d[2]}, chunks = {50, 60, 20};
        const std::string name = (work/("C" + std::to_string(c) + "_t" + std::to_string(t) + ".zarr")).string();
        zarr z;
        z.set_fileName(name); z.set_cname("none"); z.set_order("F"); z.set_chunks(chunks);
        z.set_dimension_separator("."); z.set_dtype("<u2"); z.set_shape(shape);
        z.write_zarray();
        z.set_chunkInfo({0, 0, 0}, shape);
        if(parallelWriteZarr(z, (void*)v.data(), {0, 0, 0}, shape, shape, 16, false, false, false)){ check(false, "writing " + name); return; }
        files[(size_t)c].push_back(name);
    }
    piw::ConvertOptions o;
    o.reader = "zarr";
    o.files = files;
    o.startTime = "2021-03-04 05:06:07";
    auto convert = [&](const char* engine, const fs::path& out, Watch& w){
        if(engine) setenv("PIW_ENGINE", engine, 1);
        o.outputFile = out.string();
        const piw::Status s = piw::convert(o, callbacksFor(w));
        unsetenv("PIW_ENGINE");
        check(s.ok(), "converting to " + out.filename().string() + ": " + s.message);
        return s.ok();
    };
    struct Slab { Dims block, process; int threads; bool box; };
    const Slab slabs[] = {
        {{{64, 64, 64}}, {{0, 0, 0}}, 8, false},          // no -C: the reference for the rest
        {{{64, 64, 64}}, {{128, 64, 64}}, 8, false},
        {{{50, 60, 20}}, {{100, 120, 20}}, 24, false},    // slabs across the chunks along every axis
        {{{50, 60, 20}}, {{50, 60, 20}}, 1, true},
        {{{33, 47, 11}}, {{70, 50, 25}}, 3, true},
    };
    for(size_t i = 0; i < sizeof(slabs)/sizeof(slabs[0]); ++i){
        const Slab& s = slabs[i];
        o.hasBlockSize = true;
        o.hasProcessBlock = s.process[0] > 0;
        o.hasBoundingBox = s.box;
        const uint64_t box[6] = {13, 20, 5, d[0] - 10, d[1] - 2, d[2] - 10};
        for(int a = 0; a < 3; ++a){ o.blockSize[a] = s.block[a]; o.processBlock[a] = s.process[a]; }
        for(int a = 0; a < 6; ++a) o.boundingBox[a] = box[a];
        o.numThreads = s.threads;
        const std::string what = "blocks " + text(s.block) + ", -C " + text(s.process) + ", " + std::to_string(s.threads) + " thread(s)" + (s.box ? ", a region" : "");
        Watch wi, we;
        if(!convert("iw", work/"iw.ims", wi) || !convert(NULL, work/"engine.ims", we)) continue;
        compareFiles(work/"iw.ims", work/"engine.ims", what);
        check(we.polls == wi.polls, what + ": " + std::to_string(we.polls) + " cancel polls, ImarisWriter's " + std::to_string(wi.polls));
        check(progressOk(we), what + ": the progress");
        sameBytes(work, what, [&](const std::string& file){
            o.outputFile = file;
            return piw::convert(o);
        });
    }
}

// The three ways of writing, and a failed write in each. On a file system that refuses O_DIRECT at the open (tmpfs)
// direct and einval write through the page cache too.
static void writeTests(const fs::path& work){
    std::printf("[ways of writing]\n");
    const Dims d = {{500, 400, 90}};
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Noise, 3);
    piw::Volume volume;
    volume.data = v.data();
    volume.stride[0] = 1; volume.stride[1] = (int64_t)d[0]; volume.stride[2] = (int64_t)(d[0]*d[1]);
    piw::WriteOptions o;
    o.startTime = "2021-03-04 05:06:07";
    o.dataType = piw::DataType::UInt16;
    for(int a = 0; a < 3; ++a) o.size[a] = d[a];
    o.numThreads = 8;
    Watch w;
    noThreadLeft();
    setenv("PIW_ENGINE", "iw", 1);
    o.outputFile = (work/"iw.ims").string();
    piw::Status s = piw::writeVolumes(o, {volume}, callbacksFor(w));
    unsetenv("PIW_ENGINE");
    check(s.ok(), "ImarisWriter: " + s.message);
    const bool canDirect = takesDirect(work);
    std::printf("  O_DIRECT is %s here\n", canDirect ? "taken" : "refused");
    for(const std::string mode : {"buffered", "direct", "einval"}){
        setenv("PIW_ENGINE_IO", mode.c_str(), 1);
        const fs::path out = work/"mode.ims", partial = work/"mode.ims.partial";
        o.outputFile = out.string();
        Watch written;
        written.partial = partial.string();
        s = piw::writeVolumes(o, {volume}, callbacksFor(written));
        check(s.ok() && !fs::exists(partial) && noThreadLeft(), "PIW_ENGINE_IO=" + mode + ": " + s.message);
        if(s.ok()) compareFiles(work/"iw.ims", out, "PIW_ENGINE_IO=" + mode);
        check(progressOk(written), "PIW_ENGINE_IO=" + mode + ": the progress");
#if defined(__linux__)
        check(w.engineThreads == 0 && written.engineThreads > 0, "PIW_ENGINE_IO=" + mode + ": the engine's threads, none with PIW_ENGINE=iw (" +
              std::to_string(written.engineThreads) + " and " + std::to_string(w.engineThreads) + " seen)");
#endif
        // einval too: the flag is on until the first write is refused
        check(written.direct == (canDirect && mode != "buffered"), "PIW_ENGINE_IO=" + mode + ": O_DIRECT " + (written.direct ? "on" : "off"));
        const uint64_t size = s.ok() ? fs::file_size(out) : 0;
        fs::remove(out);
        for(const int poll : {1, 2, 40, 113}){   // one before the volume, then one a block of 64^3: 8 x 7 x 2
            Watch cancelled;
            cancelled.cancelAt = poll;
            const piw::Status c = piw::writeVolumes(o, {volume}, callbacksFor(cancelled));
            check(c.code == piw::Code::Cancelled && cancelled.polls == poll && !fs::exists(out) && !fs::exists(partial) && noThreadLeft(),
                  "PIW_ENGINE_IO=" + mode + ", cancelled at poll " + std::to_string(poll) + " (" + std::to_string(cancelled.polls) + " made): " + c.message);
        }
        // file-size limits (SIGXFSZ ignored, so a write fails with EFBIG) in the first segment, among the chunks, and
        // in the chunk indexes behind them
        if(canLimitFileSize(work, "PIW_ENGINE_IO=" + mode + ", a write that fails")) for(const uint64_t limit : {(uint64_t)2 << 20, size/2 + 1234, size - 1}){
            struct rlimit before;
            getrlimit(RLIMIT_FSIZE, &before);
            void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
            std::fflush(stdout);
            struct rlimit set = before;
            set.rlim_cur = (rlim_t)limit;
            setrlimit(RLIMIT_FSIZE, &set);
            Watch failed;
            const piw::Status f = piw::writeVolumes(o, {volume}, callbacksFor(failed));
            setrlimit(RLIMIT_FSIZE, &before);
            signal(SIGXFSZ, handler);
            check(f.code == piw::Code::WriteFailed && f.message.find("Could not write to ") == 0 && f.message.find(std::strerror(EFBIG)) != std::string::npos &&
                  !fs::exists(out) && !fs::exists(partial) && noThreadLeft(),
                  "PIW_ENGINE_IO=" + mode + ", a file-size limit of " + std::to_string(limit) + " of " + std::to_string(size) + ": " + f.message);
        }
        unsetenv("PIW_ENGINE_IO");
    }
}

// ---------------- the places ----------------

struct Places {
    uint64_t firstChunk = UINT64_MAX, chunksEnd = 0;
    uint64_t lastOther = 0;       // the highest address of an object header or a contiguous dataset (a histogram, the thumbnail)
    uint64_t indexBytes = 0;      // of the datasets' chunk indexes
    int objects = 0, others = 0, chunked = 0;
    bool ok = true;
};
static int onChunk(const hsize_t*, unsigned, haddr_t at, hsize_t size, void* user){
    Places* p = (Places*)user;
    p->firstChunk = std::min<uint64_t>(p->firstChunk, at);
    p->chunksEnd = std::max<uint64_t>(p->chunksEnd, at + size);
    return 0;
}
static herr_t onObject(hid_t root, const char* name, const H5O_info2_t* info, void* user){
    Places* p = (Places*)user;
    haddr_t header = 0;
    if(H5VLnative_token_to_addr(root, info->token, &header) < 0) p->ok = false;
    ++p->objects;
    p->lastOther = std::max<uint64_t>(p->lastOther, header);
    if(info->type != H5O_TYPE_DATASET) return 0;
    const hid_t set = H5Dopen2(root, name, H5P_DEFAULT), made = H5Dget_create_plist(set);
    if(H5Pget_layout(made) == H5D_CHUNKED){
        H5O_native_info_t native;
        if(H5Dchunk_iter(set, H5P_DEFAULT, onChunk, p) < 0 || H5Oget_native_info(set, &native, H5O_NATIVE_INFO_META_SIZE) < 0) p->ok = false;
        else p->indexBytes += native.meta_size.obj.index_size;
        ++p->chunked;
    } else {
        const haddr_t at = H5Dget_offset(set);
        if(at == HADDR_UNDEF) p->ok = false;
        else p->lastOther = std::max<uint64_t>(p->lastOther, at);
        ++p->others;
    }
    H5Pclose(made);
    H5Dclose(set);
    return 0;
}
static Places placesOf(const fs::path& file){
    Places p;
    const hid_t f = H5Fopen(file.string().c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    if(f < 0 || H5Ovisit3(f, H5_INDEX_NAME, H5_ITER_NATIVE, onObject, &p, H5O_INFO_BASIC) < 0) p.ok = false;
    if(f >= 0) H5Fclose(f);
    return p;
}

static void placesTest(const fs::path& work){
    std::printf("[the places in the file]\n");
    const fs::path file = work/"places.ims", iw = work/"iw.ims";
    const Dims sizes[] = {{{70, 50, 20}}, {{600, 500, 40}}};
    for(const Dims& d : sizes) for(const unsigned channels : {1u, 2u, 9u}) for(const unsigned timepoints : {1u, 100u}){
        if(d[0] > 100 && channels*timepoints > 100) continue;
        const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Camera, 4);
        const std::string what = text(d) + ", " + std::to_string(channels) + " channel(s), " + std::to_string(timepoints) + " time point(s)";
        const piw::Status s = writeSame<uint16_t>(file.string(), d, channels, timepoints, {{64, 64, 64}}, v.data());
        check(s.ok(), what + ": " + s.message);
        if(!s.ok()) continue;
        const Places p = placesOf(file);
        check(p.ok && p.chunked > 0 && p.others > 0 && p.lastOther < p.firstChunk, what + ": an object header, a histogram or the thumbnail behind the first chunk");
        // the chunks end with a whole segment; what follows is as long as the chunk indexes, so nothing else is there
        const uint64_t end = (p.chunksEnd + 4095)/4096*4096, size = fs::file_size(file);
        check(size - end == p.indexBytes, what + ": " + std::to_string(size - end) + " bytes behind the chunks, " + std::to_string(p.indexBytes) + " of chunk indexes");
        if(channels == 9 && timepoints == 1) std::printf("  %s: %llu bytes in front of the chunks, %llu behind\n", what.c_str(),
                                                         (unsigned long long)p.firstChunk, (unsigned long long)(size - end));
    }
    // a room in front that is far too small: the rest goes behind the chunks, and the file is as good
    const Dims d = {{600, 500, 40}};
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Camera, 4);
    setenv("PIW_ENGINE", "iw", 1);
    piw::Status s = writeSame<uint16_t>(iw.string(), d, 2, 3, {{64, 64, 64}}, v.data());
    unsetenv("PIW_ENGINE");
    check(s.ok(), "ImarisWriter: " + s.message);
    for(const uint64_t room : {(uint64_t)4096, (uint64_t)8192, (uint64_t)65536}){
        piw::detail::engineProbe().structureBytes = room;
        s = writeSame<uint16_t>(file.string(), d, 2, 3, {{64, 64, 64}}, v.data());
        piw::detail::engineProbe().structureBytes = 0;
        const std::string what = "only " + std::to_string(room) + " bytes in front of the chunks";
        check(s.ok(), what + ": " + s.message);
        if(!s.ok()) continue;
        const Places p = placesOf(file);
        check(p.ok && p.firstChunk == room && p.lastOther > p.chunksEnd, what + ": nothing had to go behind the chunks");
        compareFiles(iw, file, what);
    }
    fs::remove(file); fs::remove(iw);
}

// ---------------- the hand-over in order ----------------

// A page of the source that holds up the thread that reads it: it faults, and the handler lets it go on once no more
// chunks begin to wait (then every other thread has come to a stop), or after a minute.
static char* gPage = NULL;
static size_t gPageBytes = 0;
static std::atomic<int> gHeldUp{0};
static std::atomic<size_t> gWaitedMeanwhile{0};
static std::atomic<long> gFailAfter{0};     // set: this allocation after the page fails
static int gQuietMs = 300;
static void onFault(int signalNumber, siginfo_t* info, void*){
    char* at = (char*)info->si_addr;
    if(!gPage || at < gPage || at >= gPage + gPageBytes){ signal(signalNumber, SIG_DFL); return; }   // a real fault
    ++gHeldUp;
    const struct timespec step = {0, 10*1000*1000};
    size_t before = 0;
    int quiet = 0;
    for(int i = 0; i < 6000 && quiet < gQuietMs/10; ++i){
        nanosleep(&step, NULL);
        const size_t now = piw::detail::engineProbe().waiting;
        quiet = now == before && now > 0 ? quiet + 1 : 0;
        before = now;
    }
    gWaitedMeanwhile = before;
    const long after = gFailAfter.exchange(0);   // one failure, also where the page lies in two chunks (16 KB pages)
    if(after > 0) gFailAllocation = after;
    mprotect(gPage, gPageBytes, PROT_READ | PROT_WRITE);
}

static int cancelWhenWaiting(void* user){
    Watch* w = (Watch*)user;
    ++w->polls;
    return piw::detail::engineProbe().waiting >= (size_t)w->cancelAt;
}

static void handOverTests(const fs::path& work){
    std::printf("[the hand-over in order]\n");
    // one chunk along X, so that a page of the source lies in one chunk; incompressible, so that segments fill
    const Dims d = {{64, 4096, 736}};
    const imscore::bpSize tile[3] = {1, 1, 1};
    const std::vector<imscore::Lev> levels = imscore::makeLevels(d[0], d[1], d[2], 2, tile, 1u << 20);
    const imscore::Lev& level = levels[0];
    const size_t chunks = (size_t)(level.nch[0]*level.nch[1]*level.nch[2]), bytes = (size_t)(d[0]*d[1]*d[2])*2;
    check(level.nch[0] == 1 && chunks >= 330, "the image has " + std::to_string(chunks) + " chunks of level 0, " + std::to_string(level.nch[0]) + " along X");
    uint16_t* v = (uint16_t*)mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
    if(v == (uint16_t*)MAP_FAILED){ check(false, "no memory for the image"); return; }
    {
        const std::vector<uint16_t> noise = makeVolume<uint16_t>({{1000003, 1, 1}}, Data::Noise, 8);
        for(size_t i = 0; i < bytes/2; ++i) v[i] = (uint16_t)(noise[i % noise.size()] + i/noise.size());
    }
    struct sigaction set, segv, bus;
    memset(&set, 0, sizeof set);
    set.sa_sigaction = onFault;
    set.sa_flags = SA_SIGINFO;
    sigemptyset(&set.sa_mask);
    sigaction(SIGSEGV, &set, &segv);
    sigaction(SIGBUS, &set, &bus);
    gPageBytes = (size_t)sysconf(_SC_PAGESIZE);
    auto holdUp = [&](size_t chunk){   // chunk: in the order they are taken, z then y
        // a conversion that failed or was cancelled may have ended before it read the last page
        if(gPage) mprotect(gPage, gPageBytes, PROT_READ | PROT_WRITE);
        const size_t y = chunk % (size_t)level.nch[1]*(size_t)level.block[1], z = chunk/(size_t)level.nch[1]*(size_t)level.block[2];
        gPage = (char*)v + (((z*(size_t)d[1] + y)*(size_t)d[0]*2 + gPageBytes - 1)/gPageBytes)*gPageBytes;
        gHeldUp = 0;
        gWaitedMeanwhile = 0;
        mprotect(gPage, gPageBytes, PROT_NONE);
    };
    const fs::path out = work/"held.ims", plain = work/"plain.ims", partial = work/"held.ims.partial";
    const Dims block = {{64, 64, 64}};
    piw::detail::EngineProbe& probe = piw::detail::engineProbe();
    auto gone = [&]{ return !fs::exists(out) && !fs::exists(partial) && noThreadLeft(); };

    setenv("PIW_ENGINE_IO", "buffered", 1);   // one writer and few buffers for segments
    gClockStands = true;
    piw::Status s = writeSame<uint16_t>(plain.string(), d, 1, 1, block, v);
    check(s.ok(), "not held up: " + s.message);
    for(const int workers : {8, 64}) for(const size_t chunk : {(size_t)0, (size_t)1, (size_t)9}){
        if(!gLong && chunk == 1) continue;
        probe.workers = workers;
        holdUp(chunk);
        s = writeSame<uint16_t>(out.string(), d, 1, 1, block, v);
        const std::string what = std::to_string(workers) + " threads, held up in chunk " + std::to_string(chunk);
        const size_t may = std::max((size_t)16, 4*(size_t)workers), most = probe.mostWaiting;
        std::printf("  %s: %zu chunks waited for it, at most %zu waited or were being copied\n", what.c_str(), gWaitedMeanwhile.load(), most);
        check(s.ok() && gHeldUp > 0 && noThreadLeft(), what + ": " + s.message);
        check(gWaitedMeanwhile > may/2 && most <= may + (size_t)workers*levels.size(), what + ": " + std::to_string(most) + " chunks waited");
        if(s.ok()) check(equalBytes(plain, out), what + ": other bytes than without");
        fs::remove(out);
    }
    gClockStands = false;
    fs::remove(plain);

    probe.workers = 16;
    for(const std::string mode : {"buffered", "direct"}){
        setenv("PIW_ENGINE_IO", mode.c_str(), 1);
        const bool limits = canLimitFileSize(work, mode + ", a write that fails with a thread held up");
        bool held = !limits;   // the write may fail before a thread reads the page: then again
        for(int attempt = 0; attempt < 20 && !held; ++attempt){   // the chunks before the one held up fill segments, whose write fails
            holdUp(9);
            struct rlimit before;
            getrlimit(RLIMIT_FSIZE, &before);
            void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
            std::fflush(stdout);
            struct rlimit limit = before;
            limit.rlim_cur = (rlim_t)2 << 20;
            setrlimit(RLIMIT_FSIZE, &limit);
            s = writeSame<uint16_t>(out.string(), d, 1, 1, block, v);
            setrlimit(RLIMIT_FSIZE, &before);
            signal(SIGXFSZ, handler);
            held = gHeldUp > 0;
            check(s.code == piw::Code::WriteFailed && s.message.find(std::strerror(EFBIG)) != std::string::npos && gone(),
                  mode + ", a failed write with a thread held up (" + std::to_string(gHeldUp) + "): " + s.message);
        }
        check(held, mode + ": no thread was ever held up while a write failed");
        bool cancelled = false;   // the thread held up may be the one that asks: then there is no cancel
        for(int attempt = 0; attempt < 20 && !cancelled; ++attempt){
            holdUp(5 + (size_t)attempt);
            Watch w;
            w.cancelAt = 20;
            piw::Callbacks cb = callbacksFor(w);
            cb.cancel = cancelWhenWaiting;
            s = writeSame<uint16_t>(out.string(), d, 1, 1, block, v, cb);
            if(s.ok()){ fs::remove(out); continue; }
            cancelled = true;
            check(s.code == piw::Code::Cancelled && gone(), mode + ", cancelled while chunks wait: " + s.message);
        }
        check(cancelled, mode + ": never cancelled while 20 chunks waited");
        gQuietMs = 100;
        int failed = 0;
        const int step = gLong ? 1 : 2;
        for(long n = 1; n <= 12; n += step){   // the thread that goes on hands its chunk in: the map, the copies, the segments ...
            holdUp(5);
            gFailAfter = n;
            tMayFail = true;
            s = writeSame<uint16_t>(out.string(), d, 1, 1, block, v);
            gFailAfter = 0;
            const bool threw = gFailAllocation <= 0;
            gFailAllocation = 0;
            failed += !s.ok();
            check(s.ok() ? !threw : s.code == piw::Code::Internal && s.message.find("bad_alloc") != std::string::npos && gone(),
                  mode + ", allocation " + std::to_string(n) + " after the hold-up fails: " + s.message);
            fs::remove(out);
        }
        gQuietMs = 300;
        check(failed >= 6/step, mode + ": only " + std::to_string(failed) + " failed allocations while chunks waited");
    }
    unsetenv("PIW_ENGINE_IO");
    probe.workers = 0;
    sigaction(SIGSEGV, &segv, NULL);
    sigaction(SIGBUS, &bus, NULL);
    gPage = NULL;
    munmap(v, bytes);
}

// Every allocation of the engine's, the writers' and the calling thread, from the volume's first block to the end,
// fails once: an error, no file, no thread left; under AddressSanitizer, no leak.
static int volumeBegins(void* user){   // from here on the calling thread's allocations fail too, to the end of the call
    Watch* w = (Watch*)user;
    if(++w->polls > 1) tMayFail = true;
    return 0;
}
static int volumeEnds(void* user){   // the last poll follows all the volume's chunks: w->cancelAt polls in all
    Watch* w = (Watch*)user;
    if(++w->polls == w->cancelAt){ tMayFail = true; gFailAllocation = gFailAfter.load(); }
    return 0;
}
static ssize_t openHandles(){ return H5Fget_obj_count((hid_t)H5F_OBJ_ALL, H5F_OBJ_ALL); }
static int openDescriptors(){
    int n = 0;
    for(int fd = 0; fd < 1024; ++fd) n += fcntl(fd, F_GETFD) != -1;
    return n;
}
// bad_alloc by name, also where it came in a callback of HDF5, which must not throw: never a file that is not complete.
static bool outOfMemory(const piw::Status& s){
    return s.code == piw::Code::Internal && s.message.find("bad_alloc") != std::string::npos;
}
// The file of a conversion that did without the memory (a thread's, or read-ahead) must be the one of a conversion that had it.
static void sameFile(const fs::path& whole, const fs::path& file, const std::string& what){
    ImsCompareReport report;
    ImsCompareOptions options;
    options.threads = 4;
    check(imsCompare(whole, file, report, options), what + ": done without the memory, but another file");
}
// Each allocation of the engine's threads, one a conversion. float32 has the histograms' chains (enginechains.h) too.
template<class T> static void threadAllocationTests(const fs::path& work){
    const Dims d = {{500, 400, 90}};
    const std::vector<T> v = makeVolume<T>(d, Data::Noise, 3);
    const fs::path out = work/"alloc.ims", partial = work/"alloc.ims.partial", whole = work/"whole.ims";
    Watch none;
    const piw::Status reference = writeSame<T>(whole.string(), d, 1, 1, {{64, 64, 64}}, v.data(), callbacksFor(none));
    check(reference.ok(), "the file to compare with: " + reference.message);
    for(const std::string mode : {"buffered", "direct"}){
        setenv("PIW_ENGINE_IO", mode.c_str(), 1);
        piw::detail::engineProbe().workers = 6;
        const int descriptors = openDescriptors();
        int failed = 0, survived = 0;
        for(long n = 1; survived < 3 && n < 5000; n += 1 + n/(gLong ? 40 : 10)){
            Watch w;
            piw::Callbacks cb = callbacksFor(w);
            cb.cancel = volumeBegins;
            tMayFail = false;
            gFailAllocation = n;
            const piw::Status s = writeSame<T>(out.string(), d, 1, 1, {{64, 64, 64}}, v.data(), cb);
            const bool threw = gFailAllocation <= 0;
            gFailAllocation = 0;
            tMayFail = true;
            if(s.ok()) ++survived; else { ++failed; survived = 0; }
            if(s.ok() && threw) sameFile(whole, out, mode + ", allocation " + std::to_string(n));
            check(s.ok() || (threw && outOfMemory(s) && !fs::exists(out) &&
                             !fs::exists(partial) && noThreadLeft()), mode + ", allocation " + std::to_string(n) + ": " + s.message);
            check(openDescriptors() == descriptors, mode + ", allocation " + std::to_string(n) + ": " + std::to_string(openDescriptors() - descriptors) + " files left open");
            fs::remove(out);
        }
        std::printf("  %s, %s: %d conversions ended by a failed allocation\n", typeName<T>(), mode.c_str(), failed);
        check(failed > 20, mode + ": too few failed allocations");
    }
    unsetenv("PIW_ENGINE_IO");
    fs::remove(whole);
}
static void allocationTests(const fs::path& work){
    std::printf("[failed allocations]\n");
    threadAllocationTests<uint16_t>(work);
    threadAllocationTests<float>(work);
    const fs::path out = work/"alloc.ims", partial = work/"alloc.ims.partial", first = work/"whole.ims";
    // the end by itself: the structure, the check, the rename. Nothing stays open in HDF5, which would write to the
    // file again at the exit.
    // Enough chunks for an index of two levels, which the check reads ahead with threads of its own.
    const Dims empty = {{1024, 1024, 40}};
    const std::vector<uint16_t> zeros((size_t)(empty[0]*empty[1]*empty[2]));
    Watch dry;   // how many polls the volume has: gFailAfter is 0, so that nothing fails
    piw::Callbacks count = callbacksFor(dry);
    count.cancel = volumeEnds;
    const piw::Status whole = writeSame<uint16_t>(out.string(), empty, 1, 1, {{1024, 1024, 40}}, zeros.data(), count);
    check(whole.ok() && dry.polls > 1, "the empty image: " + whole.message);
    if(whole.ok()) fs::rename(out, first);
    const ssize_t before = openHandles();
    int descriptors = openDescriptors();
    int failed = 0, survived = 0;
    bool closed = true;
    for(long n = 1; survived < 3 && n < 20000; n += gLong ? 1 : 1 + n/50){
        Watch w;
        w.cancelAt = dry.polls;
        piw::Callbacks cb = callbacksFor(w);
        cb.cancel = volumeEnds;
        tMayFail = false;
        gFailAfter = n;
        const piw::Status s = writeSame<uint16_t>(out.string(), empty, 1, 1, {{1024, 1024, 40}}, zeros.data(), cb);
        const bool threw = gFailAllocation <= 0;
        gFailAllocation = 0;
        gFailAfter = 0;
        tMayFail = true;
        if(s.ok()) ++survived; else { ++failed; survived = 0; }
        closed = closed && openHandles() == before;
        check(s.ok() ? fs::exists(out) : threw && outOfMemory(s) && !fs::exists(out) && !fs::exists(partial) && noThreadLeft(), "allocation " + std::to_string(n) + " of the end: " + s.message);
        if(s.ok() && threw) sameFile(first, out, "allocation " + std::to_string(n) + " of the end");
        const int left = openDescriptors() - descriptors;
        check(left == 0, "allocation " + std::to_string(n) + " of the end: " + std::to_string(left) + " files left open");
        descriptors += left;
        fs::remove(out);
    }
    std::printf("  the end: %d conversions ended by a failed allocation\n", failed);
    fs::remove(first);
    check(failed > 50 && closed, "failed allocations of the end: " + std::to_string(failed) + (closed ? "" : ", HDF5 handles left open"));
    piw::detail::engineProbe().workers = 0;
}

// ---------------- the partial file ----------------

static std::string gSelf;
static const Dims kShared = {{500, 400, 90}};

// What the second process does: writes the image of seed; killed at a poll when killAt is set.
static int killedAt(void* user){
    Watch* w = (Watch*)user;
    if(++w->polls == w->cancelAt) raise(SIGKILL);
    return 0;
}
static int writeAlone(const std::string& file, unsigned seed, int killAt){
    const std::vector<uint16_t> v = makeVolume<uint16_t>(kShared, Data::Noise, seed);
    Watch w;
    w.cancelAt = killAt;
    piw::Callbacks cb;
    cb.cancel = killedAt; cb.user = &w;
    const piw::Status s = writeSame<uint16_t>(file, kShared, 1, 1, {{64, 64, 64}}, v.data(), cb);
    if(!s.ok()) std::printf("  the second process: %s\n", s.message.c_str());
    return s.ok() ? 0 : s.message.find("another conversion is writing it") != std::string::npos ? 3 : 1;
}
// The exit status of a process that writes file (128: killed).
static int second(const fs::path& file, unsigned seed, int killAt = 0){
    std::fflush(stdout);
    const int r = std::system(("'" + gSelf + "' --write '" + file.string() + "' " + std::to_string(seed) + " " + std::to_string(killAt)).c_str());
    return r != -1 && WIFEXITED(r) ? std::min(WEXITSTATUS(r), 128) : 128;
}
// Half-way through the volume something happens to the partial file.
struct Meanwhile { int polls = 0; std::function<void()> what; };
static int halfWay(void* user){
    Meanwhile* m = (Meanwhile*)user;
    if(++m->polls == 60) m->what();
    return 0;
}

static void partialFileTests(const fs::path& work){
    std::printf("[the partial file]\n");
    const fs::path out = work/"one.ims", partial = work/"one.ims.partial", first = work/"first.ims", other = work/"other.ims";
    const std::vector<uint16_t> v = makeVolume<uint16_t>(kShared, Data::Noise, 3);
    const auto write = [&](const fs::path& file, const std::function<void()>& what){
        Meanwhile m;
        m.what = what;
        piw::Callbacks cb;
        cb.cancel = halfWay; cb.user = &m;
        const piw::Status s = writeSame<uint16_t>(file.string(), kShared, 1, 1, {{64, 64, 64}}, v.data(), cb);
        check(m.polls >= 60, "the image has " + std::to_string(m.polls) + " polls");
        return s;
    };
    piw::Status s = write(first, []{});
    check(s.ok() && second(other, 4) == 0, "the two files to compare with: " + s.message);

    int status = -1;
    s = write(out, [&]{ status = second(out, 4); });
    check(s.ok() && status == 3 && !fs::exists(partial), "a second conversion to the same output while one runs: " + s.message + " (" + std::to_string(status) + ")");
    if(s.ok()) compareFiles(first, out, "the output with a second conversion meanwhile");
    fs::remove(out);

    for(const bool refuses : {false, true}){   // no locks, or one that is given back since it refuses the writes
        const std::string what = refuses ? "with a lock that refuses writes" : "without locks";
        bool& probe = refuses ? piw::detail::engineProbe().lockRefusesWrites : piw::detail::engineProbe().noLocks;
        probe = true;
        s = write(out, []{});
        check(s.ok() && !fs::exists(partial), "a conversion " + what + ": " + s.message);
        if(s.ok()) compareFiles(first, out, "a conversion " + what);
        fs::remove(out);
        s = write(out, [&]{ status = second(out, 4); });
        check(s.code == piw::Code::WriteFailed && status == 0 && fs::exists(out) && !fs::exists(partial), "a second one meanwhile, " + what + ": " + s.message + " (" + std::to_string(status) + ")");
        if(fs::exists(out)) compareFiles(other, out, what + ", the output of the second conversion");
        probe = false;
        fs::remove(out);
    }

    // two that start together: one may still end before the other begins, and then both are done
    int done = 0;
    for(int round = 0; round < (gLong ? 20 : 4); ++round){
        int a = -1, b = -1;
        std::thread ta([&]{ a = second(out, 3); }), tb([&]{ b = second(out, 4); });
        ta.join(); tb.join();
        done += (a == 0) + (b == 0);
        check((a == 0 || b == 0 || (a == 3 && b == 3)) && (a == 0 || a == 3) && (b == 0 || b == 3) && !fs::exists(partial) && fs::exists(out) == (a == 0 || b == 0),
              "two conversions at once: " + std::to_string(a) + " and " + std::to_string(b));
        if(fs::exists(out)){
            ImsCompareReport ra, rb;
            check((a == 0 && imsCompare(first, out, ra)) || (b == 0 && imsCompare(other, out, rb)), "two conversions at once: the output is neither's");
        }
        fs::remove(out);
    }
    check(done > 0, "two conversions at once: none was ever done");

    for(const std::string mode : {"buffered", "direct"}){
        setenv("PIW_ENGINE_IO", mode.c_str(), 1);
        s = write(out, [&]{ fs::remove(partial); });
        check(s.code == piw::Code::WriteFailed && !fs::exists(out) && !fs::exists(partial) && noThreadLeft(), mode + ", the partial file deleted: " + s.message);
        s = write(out, [&]{ fs::remove(partial); std::ofstream(partial.string()) << "another program's"; });
        check(s.code == piw::Code::WriteFailed && s.message.find("replaced") != std::string::npos && !fs::exists(out) && noThreadLeft() &&
              fs::exists(partial) && fs::file_size(partial) == 17, mode + ", the partial file replaced: " + s.message);
        fs::remove(partial);
    }
    unsetenv("PIW_ENGINE_IO");

    fs::create_symlink(work/"nowhere", partial);
    s = writeSame<uint16_t>(out.string(), kShared, 1, 1, {{64, 64, 64}}, v.data());
    check(s.code == piw::Code::WriteFailed && s.message.find("a link to a file that does not exist") != std::string::npos && !fs::exists(out) &&
          fs::is_symlink(partial) && !fs::exists(work/"nowhere"), "over a link to nowhere: " + s.message);
    fs::remove(partial);

    check(second(out, 4, 60) == 128 && fs::exists(partial) && !fs::exists(out), "a killed conversion leaves its partial file only");
    s = write(out, []{});
    check(s.ok() && !fs::exists(partial), "over what a killed conversion left: " + s.message);
    if(s.ok()) compareFiles(first, out, "over what a killed conversion left");
    fs::remove(out);
    // killed while the file was made, on NFS 3: it is there, empty and without permissions
    std::ofstream(partial.string()).close(); fs::permissions(partial, fs::perms::none);
    s = write(out, []{});
    check(s.ok() && !fs::exists(partial), "over an empty file without permissions: " + s.message);
    if(s.ok()) compareFiles(first, out, "over an empty file without permissions");
    fs::remove(out);
    std::ofstream(partial.string()) << "another program's"; fs::permissions(partial, fs::perms::none);
    s = writeSame<uint16_t>(out.string(), kShared, 1, 1, {{64, 64, 64}}, v.data());
    check((s.code == piw::Code::WriteFailed && !fs::exists(out) && fs::file_size(partial) == 17) || geteuid() == 0, "over another file without permissions: " + s.message);
    fs::remove(partial); fs::remove(out);
    if(geteuid() != 0){   // the same file, but its conversion runs, and sets the permissions a moment later
        std::atomic<bool> made{false}, over{false};
        struct stat mine{}, after{};
        std::thread creator([&]{
            const int fd = open(partial.string().c_str(), O_RDWR | O_CREAT | O_EXCL, 0);
            const bool locked = fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0;
            made = true;
            std::this_thread::sleep_for(std::chrono::milliseconds(300));
            const bool set = locked && fchmod(fd, 0640) == 0;
            while(!over) std::this_thread::sleep_for(std::chrono::milliseconds(5));
            check(set && fstat(fd, &mine) == 0, "the running conversion's file");
            if(fd >= 0) close(fd); });
        while(!made) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        s = writeSame<uint16_t>(out.string(), kShared, 1, 1, {{64, 64, 64}}, v.data());
        const bool there = stat(partial.string().c_str(), &after) == 0;
        over = true;
        creator.join();
        check(s.code == piw::Code::WriteFailed && s.message.find("another conversion is writing it") != std::string::npos && !fs::exists(out),
              "over the empty file of a conversion that runs: " + s.message);
        check(there && after.st_ino == mine.st_ino && (after.st_mode & 0777) == 0640, "the empty file of a conversion that runs was replaced or its permissions changed");
        fs::remove(partial); fs::remove(out);
    }
    fs::remove(first); fs::remove(other);
}

// The lock of a file that is completed in place (the cluster steps' single file): one at a time has it.
static void adoptTests(const fs::path& work){
    std::printf("[a file that is adopted]\n");
    const fs::path file = work/"adopted.ims.partial";
    const std::string name = file.string();
    piw::detail::OwnFile none;
    check(none.adopt(name).code == piw::Code::NotFound && !fs::exists(file), "a file that is not there is not made");
    std::ofstream(name) << "\x89HDF";
    {
        piw::detail::OwnFile a, b, c;
        piw::Status s = a.adopt(name);
        check(s.ok(), "adopt: " + s.message);
        s = b.adopt(name);
        check(!s.ok() && s.message.find("another program") != std::string::npos, "a second adopt before share: " + s.message);
        s = a.share();
        check(s.ok() && a.check().ok(), "share: " + s.message);
        s = b.adopt(name);
        check(!s.ok(), "a second adopt after share");
        const int reader = open(name.c_str(), O_RDONLY);
        check(flock(reader, LOCK_SH | LOCK_NB) == 0, "a reader's lock after share");
        close(reader);
        a.unlock();
        s = c.adopt(name);
        check(s.ok(), "adopt after the first one gave the file up: " + s.message);
        // the change of the lock gives up the old one first; what comes between the two has the file, and only that
        flock(c.descriptor(), LOCK_UN);
        s = b.adopt(name);
        check(s.ok(), "adopt between a lock and the next: " + s.message);
        s = c.share();
        check(!s.ok() && s.message.find("another program has taken it") != std::string::npos, "share after another one took the file: " + s.message);
        s = b.share();
        check(s.ok() && b.check().ok(), "share of the one that took it: " + s.message);
    }
    std::string text;
    std::ifstream(name) >> text;
    check(text == "\x89HDF", "an adopted file keeps its first byte");
    piw::detail::OwnFile a;
    check(a.adopt(name).ok(), "adopt after the others ended");
    fs::rename(file, work/"adopted.ims");
    check(!a.check().ok(), "a file that was renamed is not under its name");
    fs::remove(work/"adopted.ims");
}

// A shared file whose ranges get their places in the order they are asked for, each after a page that stays empty.
class TestPlaces : public piw::detail::PartPlaces {
public:
    TestPlaces(const fs::path& file, uint64_t range, int threads) : mRange(range), mThreads(threads){
        mFd = ::open(file.string().c_str(), O_RDWR | O_CREAT | O_TRUNC, 0666); }
    ~TestPlaces(){ ::close(mFd); }
    int descriptor() const override { return mFd; }
    uint64_t rangeBytes() const override { return mRange; }
    int claimers() const override { return mThreads; }
    piw::Status begin(const std::vector<MonoIdxLevel>&) override { return piw::Status(); }
    piw::Status claim(int claimer, size_t range, uint64_t bytes, uint64_t sum, uint64_t& offset) override {
        if(delayMs) std::this_thread::sleep_for(std::chrono::milliseconds(delayMs));
        while(hold) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if(outlast >= 0){   // that range's claim lasts until the engine stops its claims; no other ends before it has begun
            if((long)range == outlast) begun = true;
            while(range == 0 ? !begun : (long)range == outlast && piw::detail::engineProbe().stops == 0) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        std::lock_guard<std::mutex> lock(mMutex);
        if(claimer < 0 || claimer >= std::max(1, mThreads) || claimed.count(range)) wrong = true;
        if((long)range == failAt) return piw::Status(piw::Code::WriteFailed, "no place");
        offset = mEnd; mEnd += (bytes + 4095)/4096*4096 + 4096;
        claimed[range] = std::make_pair(bytes, sum);
        return piw::Status(); }
    int delayMs = 0; long failAt = -1; bool wrong = false; std::atomic<bool> hold{false}, begun{false}; long outlast = -1;
    std::map<size_t, std::pair<uint64_t, uint64_t> > claimed;
private:
    const uint64_t mRange; const int mThreads; int mFd; std::mutex mMutex; uint64_t mEnd = 1u << 20;
};
// A volume in regions of block voxels, x first, as a -C conversion gives them.
template<class T> static piw::Status writePart(const std::vector<T>& v, const Dims& d, const Dims& block, TestPlaces& places, int threads,
                                               piw::detail::PartChunks& part, const piw::Callbacks& callbacks = piw::Callbacks(), int cancelAt = -1,
                                               const std::atomic<bool>* cancel = NULL, std::atomic<bool>* given = NULL){   // given: all regions were
    piw::detail::EngineImage image; image.type = typeOf<T>();
    for(int a = 0; a < 3; ++a) image.size[a] = d[a];
    piw::Status s;
    std::unique_ptr<piw::detail::Engine> engine = piw::detail::openPartEngine(image, places, "the shared file", threads, callbacks, s);
    if(!s.ok()) return s;
    const int64_t stride[3] = {1, (int64_t)d[0], (int64_t)(d[0]*d[1])};
    int regions = 0;
    Dims lo;
    for(lo[2] = 0; lo[2] < d[2]; lo[2] += block[2]) for(lo[1] = 0; lo[1] < d[1]; lo[1] += block[1]) for(lo[0] = 0; lo[0] < d[0]; lo[0] += block[0]){
        uint64_t hi[3]; for(int a = 0; a < 3; ++a) hi[a] = std::min(d[a], lo[a] + block[a]);
        const int now = regions++;
        s = engine->writeRegion(0, 0, lo.data(), hi, v.data() + lo[0] + d[0]*(lo[1] + d[1]*lo[2]), stride, 3, [&]{ return now == cancelAt || (cancel && *cancel); });
        if(!s.ok()) return s;
    }
    if(given) *given = true;
    return engine->finishPart(part);
}
template<class T> static void partTest(const fs::path& work, const Dims& d, const Dims& block, Data kind, uint64_t range){
    const std::string what = std::string(typeName<T>()) + " " + text(d) + ", regions " + text(block) + ", " + kDataNames[(int)kind] + ", ranges of " + std::to_string(range);
    const std::vector<T> v = makeVolume<T>(d, kind, 5);
    piw::detail::PartChunks first;
    std::map<size_t, std::pair<uint64_t, uint64_t> > claimed;
    for(int run = 0; run < 5; ++run){
        const int threads[] = {1, 8, 3, 24, 8}, claimers[] = {1, 3, 0, 3, 2}, delays[] = {0, 0, 0, 15, 3};
        const fs::path file = work/"part.bin";
        TestPlaces places(file, range, claimers[run]); places.delayMs = delays[run];
        piw::detail::PartChunks part;
        const piw::Status s = writePart(v, d, block, places, threads[run], part);
        check(s.ok() && !places.wrong, what + ", run " + std::to_string(run) + ": " + s.message);
        if(!s.ok()) return;
        if(run == 0){ first = part; claimed = places.claimed; }
        check(places.claimed == claimed && part.sums == first.sums && part.counts == first.counts, what + ": other ranges with " + std::to_string(threads[run]) + " threads");
        // every chunk is in its range, and the file has its bytes there
        const int fd = ::open(file.string().c_str(), O_RDONLY);
        uint64_t chunks = 0, wrong = 0;
        for(const MonoIdxLevel& level : part.levels) chunks += level.nChunks;
        for(size_t i = 0; i < part.chunks.size(); ++i){
            const MonoChunk &c = part.chunks[i], &f = first.chunks[i];
            std::vector<uint8_t> bytes(c.size);
            bool in = false, same = false;
            for(size_t k = 0; k < part.ranges.size(); ++k){
                const MonoRange &r = part.ranges[k], &q = first.ranges[k];
                in = in || (c.offset >= r.offset && c.offset + c.size <= r.offset + r.size);
                same = same || (c.offset >= r.offset && c.offset < r.offset + r.size && c.offset - r.offset == f.offset - q.offset && c.size == f.size);
            }
            wrong += !in || !same || pread(fd, bytes.data(), c.size, (off_t)c.offset) != (ssize_t)c.size || XXH64(bytes.data(), c.size, 0) != part.sums[i];
        }
        ::close(fd);
        check(part.chunks.size() == chunks && wrong == 0, what + ": " + std::to_string(wrong) + " of " + std::to_string(part.chunks.size()) + " chunks are not where they should be");
        for(size_t k = 0; k < part.ranges.size(); ++k)
            check(part.ranges[k].size == places.claimed[k].first && part.ranges[k].sum == places.claimed[k].second, what + ": range " + std::to_string(k));
        fs::remove(file);
    }
    // the layers: runs of neighbours
    size_t at = 0;
    for(size_t r = 0; r < first.levels.size(); ++r){
        const MonoIdxLevel& level = first.levels[r];
        const uint64_t hold = std::max<uint64_t>(range/4 >> 2*r, 1);
        for(uint32_t z = 0; z < level.grid[2]; ++z){
            std::vector<std::pair<uint64_t, uint64_t> > places;
            uint64_t bytes = 0;
            for(uint64_t i = 0; i < (uint64_t)level.grid[0]*level.grid[1]; ++i, ++at){ places.push_back(std::make_pair(first.chunks[at].offset, (uint64_t)first.chunks[at].size)); bytes += first.chunks[at].size; }
            std::sort(places.begin(), places.end());
            uint64_t runs = 1;
            for(size_t i = 1; i < places.size(); ++i){
                const uint64_t end = places[i - 1].first + places[i - 1].second;
                runs += places[i].first != end && places[i].first != (end + 4095)/4096*4096;   // a segment begins on a page
            }
            check(runs <= bytes/hold + 1, what + ": layer " + std::to_string(z) + " of level " + std::to_string(r) + ", " + std::to_string(bytes) + " bytes, lies in " + std::to_string(runs) + " runs");
        }
    }
    std::printf("  %s: %zu ranges\n", what.c_str(), first.ranges.size());
}
// A storage that is slow for as long as the test likes: its writes, or its claims, stand still until the engine waits for
// them (or has taken the whole part, which is what this looks for). What waits then must not depend on the image's size.
static void slowStorageTests(const fs::path& work){
    piw::detail::EngineProbe& probe = piw::detail::engineProbe();
    const Dims d = {{1024, 1024, 128}}, block = {{1024, 1024, 32}};   // more than 70 segments
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Noise, 7);
    setenv("PIW_ENGINE_IO", "buffered", 1);   // one writer, 32 segments; the same on every file system
    enum End { Goes, Fails, Cancelled };
    const char* const ends[] = {"it goes on", "it fails", "a cancel"};
    for(const bool claims : {false, true}) for(const int threads : {1, 8}) for(const End end : {Goes, Fails, Cancelled}){
        const std::string what = std::string(claims ? "claims" : "writes") + " that stand still, " + std::to_string(threads) + " threads, then " + ends[end] + ": ";
        TestPlaces places(work/"part.bin", claims ? 4u << 20 : 8u << 20, claims ? 3 : 0);
        std::atomic<bool> cancel(false), given(false), ended(false);
        probe.mostQueued = probe.bufferWaits = probe.mostReady = probe.rangeWaits = 0;
        if(claims) places.hold = true;
        else probe.writes = piw::detail::EngineProbe::Hold;
        piw::detail::PartChunks part;
        piw::Status s;
        std::thread engine([&]{ s = writePart(v, d, block, places, threads, part, piw::Callbacks(), -1, &cancel, &given); ended = true; });
        std::atomic<size_t>& waits = claims ? probe.rangeWaits : probe.bufferWaits;
        while(waits == 0 && !given && !ended) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const bool waited = waits != 0;
        if(end == Cancelled) cancel = true;
        if(end == Fails && claims) places.failAt = 5;
        probe.writes = end == Fails && !claims ? piw::detail::EngineProbe::Fail : piw::detail::EngineProbe::Go;
        places.hold = false;
        engine.join();
        probe.writes = piw::detail::EngineProbe::Go;
        const size_t most = claims ? probe.mostReady : probe.mostQueued;
        std::printf("  %s%zu waited at most\n", what.c_str(), most);
        check(waited, what + "the engine took the whole part meanwhile");
        // claims: one for each claiming thread. writes: the queue's 32, the one more that is let in, and what the threads were copying then (40 chunks of 1 MB at most)
        check(claims ? most == 3 : most <= 33 + 10, what + std::to_string(most) + " waited");
        check(s.code == (end == Goes ? piw::Code::Ok : end == Fails ? piw::Code::WriteFailed : piw::Code::Cancelled), what + s.message);
    }
    unsetenv("PIW_ENGINE_IO");
}
// A write fails while another range's claim is under way: the claim, which then succeeds, must have ended before the
// writer is closed. All claims come from finishPart here (no range is complete before), so that no region fails first.
static void lateClaimTest(const fs::path& work){
    piw::detail::EngineProbe& probe = piw::detail::engineProbe();
    const Dims d = {{768, 1000, 40}};
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Noise, 8);
    for(const char* io : {"buffered", "direct"}){
        setenv("PIW_ENGINE_IO", io, 1);
        TestPlaces places(work/"part.bin", 256u << 20, 3); places.outlast = 1;
        probe.stops = probe.lateSegments = 0;
        probe.writes = piw::detail::EngineProbe::Fail;
        piw::detail::PartChunks part;
        const piw::Status s = writePart(v, d, d, places, 8, part);
        probe.writes = piw::detail::EngineProbe::Go;
        check(s.code == piw::Code::WriteFailed && places.begun && places.claimed.count(1), std::string(io) + ": a write that fails during a claim: " + s.message);
        check(probe.lateSegments == 0, std::string(io) + ": a claim gave the closed writer " + std::to_string(probe.lateSegments) + " segments");
    }
    unsetenv("PIW_ENGINE_IO");
}
// Many segments wait for their places, in ranges that no claim ends for and in layers: there must be a buffer for the
// next chunk all the same, since only that may free one.
static void heldBuffersTest(const fs::path& work){
    piw::detail::EngineProbe& probe = piw::detail::engineProbe();
    const Dims d = {{1024, 1024, 160}};
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Noise, 9);
    setenv("PIW_ENGINE_IO", "buffered", 1);   // one writer, 32 segments
    for(const int threads : {1, 8}){
        TestPlaces places(work/"part.bin", 32u << 20, 3); places.hold = true;
        std::atomic<bool> given(false), ended(false);
        probe.bufferWaits = probe.rangeWaits = 0;
        piw::detail::PartChunks part;
        piw::Status s;
        std::thread engine([&]{ s = writePart(v, d, d, places, threads, part, piw::Callbacks(), -1, NULL, &given); ended = true; });
        while(probe.rangeWaits == 0 && probe.bufferWaits == 0 && !given && !ended) std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const bool waited = probe.rangeWaits != 0;
        const size_t buffers = probe.bufferWaits;
        places.hold = false;
        engine.join();
        check(waited && buffers == 0 && s.ok(), "claims that stand still with ranges of 32 MB, " + std::to_string(threads) + " threads: " +
              (buffers ? "a chunk waited for a buffer" : waited ? s.message : "the engine took the whole part meanwhile"));
    }
    unsetenv("PIW_ENGINE_IO");
}
// What the layers of a deep block hold together is limited; those of a shallower one hold as much as ever.
static void heldLayersTest(const fs::path& work){
    piw::detail::EngineProbe& probe = piw::detail::engineProbe();
    const Dims d = {{512, 512, 512}};
    const std::vector<uint8_t> v = makeVolume<uint8_t>(d, Data::Noise, 10);
    const uint64_t depths[] = {512, 128};
    uint64_t full[2] = {0, 0};
    for(const uint64_t budget : {(uint64_t)0, (uint64_t)40 << 20}) for(int i = 0; i < 2; ++i){
        const Dims block = {{64, 64, depths[i]}};
        TestPlaces places(work/"part.bin", 64u << 20, 3);
        probe.heldBytes = budget;
        probe.mostHeld = 0;
        piw::detail::PartChunks part;
        const piw::Status s = writePart(v, d, block, places, 8, part);
        probe.heldBytes = 0;
        uint64_t layers = 0; for(const MonoIdxLevel& level : part.levels) layers += level.grid[2];
        const std::string what = "regions " + text(block) + (budget ? ", 40 MB for the layers" : "") + ": they held " + std::to_string(probe.mostHeld) + " bytes in " + std::to_string(layers) + " layers";
        std::printf("  %s\n", what.c_str());
        check(s.ok(), what + ": " + s.message);
        if(!budget) full[i] = probe.mostHeld;
        else if(i) check(probe.mostHeld == full[1], what + ", without a limit " + std::to_string(full[1]));
        else check(full[0] > 2*budget && probe.mostHeld <= budget + (10u << 20), what + ", without a limit " + std::to_string(full[0]));
    }
}
// A bit that changes between a chunk's compression and its writing: the part must fail, and not hold another voxel.
static void damageTest(const fs::path& work){
    const Dims d = {{768, 1000, 40}}, block = {{256, 256, 40}};
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Noise, 6);
    for(const long chunk : {0L, 17L}){
        TestPlaces places(work/"part.bin", 8u << 20, 3);
        piw::detail::engineProbe().damage = chunk;
        piw::detail::PartChunks part;
        const piw::Status s = writePart(v, d, block, places, 8, part);
        piw::detail::engineProbe().damage = -1;
        check(s.code == piw::Code::Internal && s.message.find("does not decompress to its voxels") != std::string::npos, "a changed bit in chunk " + std::to_string(chunk) + ": " + s.message);
    }
}
static void partTests(const fs::path& work){
    std::printf("[a part of a shared file]\n");
    partTest<uint16_t>(work, {{768, 1000, 40}}, {{256, 256, 40}}, Data::Noise, 24u << 20);
    partTest<uint16_t>(work, {{768, 1000, 40}}, {{300, 130, 13}}, Data::Camera, 1u << 20);
    partTest<uint8_t>(work, {{768, 1000, 60}}, {{768, 256, 30}}, Data::Noise, 16u << 20);
    partTest<uint8_t>(work, {{500, 300, 60}}, {{64, 64, 64}}, Data::Corner, 256u << 20);
    partTest<uint16_t>(work, {{500, 300, 60}}, {{500, 300, 60}}, Data::Zero, 4096);
    partTest<uint16_t>(work, {{1, 1, 1}}, {{1, 1, 1}}, Data::Noise, 256u << 20);
    const Dims d = {{768, 1000, 40}}, block = {{256, 256, 40}};
    const std::vector<uint16_t> v = makeVolume<uint16_t>(d, Data::Noise, 6);
    for(const char* io : {"buffered", "direct", "einval"}){
        setenv("PIW_ENGINE_IO", io, 1);
        for(const long failAt : {0L, 2L}) for(const int claimers : {0, 1, 3}){
            TestPlaces places(work/"part.bin", 8u << 20, claimers); places.failAt = failAt;
            piw::detail::PartChunks part;
            const piw::Status s = writePart(v, d, block, places, 8, part);
            check(s.code == piw::Code::WriteFailed && s.message == "no place", std::string(io) + ": claim " + std::to_string(failAt) + " fails: " + s.message);
        }
        for(const int cancelAt : {0, 5}){
            TestPlaces places(work/"part.bin", 8u << 20, 3); places.delayMs = 5;
            piw::detail::PartChunks part;
            check(writePart(v, d, block, places, 8, part, piw::Callbacks(), cancelAt).code == piw::Code::Cancelled, std::string(io) + ": a cancel");
        }
        TestPlaces places(work/"part.bin", 8u << 20, 3);
        piw::detail::PartChunks part;
        const piw::Status s = writePart(v, d, block, places, 8, part);
        check(s.ok(), std::string(io) + ": " + s.message);
    }
    unsetenv("PIW_ENGINE_IO");
    slowStorageTests(work);
    lateClaimTest(work);
    heldBuffersTest(work);
    heldLayersTest(work);
    damageTest(work);
#if defined(__linux__)
    check(noThreadLeft(), "a thread of a part is left");
#endif
    fs::remove(work/"part.bin");
    // input chunks along X and Y, their rows, the output chunks' rows; the block; the wide one
    struct Wide { uint64_t nX, nY, rows, chunkRows, x, y, toX, toY; };
    const Wide wides[] = {
        {20, 40, 256, 256, 8, 8, 20, 3}, {20, 40, 128, 256, 8, 8, 20, 2}, {20, 40, 128, 256, 8, 16, 20, 6}, {20, 40, 64, 256, 8, 16, 20, 4},
        {20, 40, 128, 256, 4, 5, 20, 1}, {20, 40, 100, 256, 8, 8, 20, 3},   // less than a chunk's rows; rows that do not divide them
        {20, 5, 256, 256, 8, 8, 20, 2},                                    // the block is longer than the image
        {8, 40, 256, 256, 8, 8, 8, 8}, {3, 40, 256, 256, 8, 8, 8, 8},      // as wide as the image already
        {100, 40, 256, 256, 8, 8, 64, 1}, {100, 40, 256, 256, 1, 1, 1, 1}};   // too small to span it
    for(const Wide& w : wides){
        uint64_t x = w.x, y = w.y;
        piw::detail::wideBlock(w.nX, w.nY, w.rows, w.chunkRows, x, y);
        check(x == w.toX && y == w.toY && std::min(x, w.nX)*y <= w.x*w.y, "a block of " + std::to_string(w.x) + "x" + std::to_string(w.y) + " of " + std::to_string(w.nX) + "x" + std::to_string(w.nY) +
              " became " + std::to_string(x) + "x" + std::to_string(y));
    }
}

static void arithmeticTests(){
    kernelTests<uint8_t>();
    kernelTests<uint16_t>();
    wideKernelTests<uint32_t>("uint32");
    wideKernelTests<float>("float32");
    uint32MaximumTest();
    shuffleTest();
}
static void allSizeTests(const fs::path& work){
    sizeTests<uint16_t>(work);
    sizeTests<uint8_t>(work);
#if defined(__linux__)
    // not every one: a small image's threads may start after its only polls
    std::printf("  the engine's threads were seen in %d files\n", gEngineFiles);
    check(gEngineFiles >= (gLong ? 16 : 11), "the files compared were not written by the engine");
#endif
}

int main(int argc, char** argv){
    if(argc > 3 && !std::strcmp(argv[1], "--write")) return writeAlone(argv[2], (unsigned)std::atoi(argv[3]), argc > 4 ? std::atoi(argv[4]) : 0);
    gSelf = fs::absolute(argv[0]).string();
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_enginetest";
    fs::remove_all(work); fs::create_directories(work);
    unsetenv("PIW_ENGINE"); unsetenv("PIW_ENGINE_IO");
    const char* const longRun = std::getenv("PIW_ENGINETEST_LONG");
    gLong = longRun && std::strcmp(longRun, "1") == 0;
    const std::string asked = argc > 3 ? argv[3] : "";
    const std::vector<TestPart> parts = {
        {"files", "arithmetic", [](const fs::path&){ arithmeticTests(); }},
        {"files", "sizes", allSizeTests},
        {"files", "slabs", slabTests},
        {"files", "ways of writing", writeTests},
        {"order", "same bytes uint16", sameBytesTests<uint16_t>},
        {"order", "same bytes uint8", sameBytesTests<uint8_t>},
        {"files", "places", placesTest},
        {"order", "hand-over", handOverTests},
        {"shared", "allocations", allocationTests},
        {"order", "partial file", partialFileTests},
        {"order", "adopted file", adoptTests},
        {"shared", "parts", partTests},   // the parts of a shared file
    };
    checkTestParts(parts, asked);
    for(const TestPart& p : parts){
        if(!p.asked(asked)) continue;
        const int before = gChecks;
        const auto start = std::chrono::steady_clock::now();
        p.run(work);
        std::printf("%s, %s: %d checks, %.1f s\n", p.entry, p.name, gChecks - before, std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
        std::fflush(stdout);
    }
    if(gFailures == 0){
        std::printf("enginetest PASSED (%d checks)\n", gChecks);
        fs::remove_all(work);
        return 0;
    }
    std::printf("enginetest FAILED (%d of %d checks)\n", gFailures, gChecks);
    return 1;
}
#endif
