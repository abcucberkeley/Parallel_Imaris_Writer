// A call that runs out of memory: readIms and imsInfo, writeVolumes and convert (with the direct engine and with ImarisWriter), clusterPlan, clusterTask, monoPlace,
// clusterStatus, monoStatus, clusterFinish, the commands setup, combineone, link and linkparts, the single file's claims and
// writer, and ImarisWriter's memory manager and thread pool, with one memory allocation after the other failing (the
// first, the second, ... of the call, on whichever thread it is, until the call gets by without it), and then with every
// large one failing from the first, the second, ... of them on, as when the memory stays short. Each time the call must
//   - return, with an error that doesn't blame a file, or without one, where the library can do without that memory (a
//     thread that cannot start leaves its work to the others): then with the result and the file of a run in which
//     nothing failed; and not end the program or hang;
//   - leave no file descriptor, no HDF5 object, no thread, no large piece of memory, no mapped file, no staged part and no incomplete
//     file behind;
//   - do its work when it is called again, in the same work folder, and write the same file as a run in which nothing
//     failed. (ImarisWriter's histograms of float32 above level 0 may differ; the direct engine's may not.)
// The cluster steps go through a uint16 series whose tasks write straight into the single file and one whose tasks
// stage their parts, a float32 series, and tiles in both stores.
// The files that are written with HDF5 alone also with a disk that is full from some write on and then a failed allocation.
// Every part runs in a process of its own (not on Windows, where only the parts that take one run, in this one): one
// that ends or hangs is a failure of that part alone.
// CTest runs the parts in several entries (tests/testparts.h); without an argument the program runs them all.
// PIW_MEMORYTEST_LONG=1 fails every allocation (over a minute); otherwise of the conversions and of the tiles'
// calls, which repeat themselves, the first ones and a selection of the others.
//   usage: memoryTest <path-to-parallelimariswriter (not used)> [workdir] [<entry or part> [<call>]]
//          (of the list in main; a call: the first letters of its name)
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <new>
#include <random>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>
#ifndef _WIN32
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif
#ifdef __linux__
#include <dlfcn.h>
#include <malloc.h>
#endif

#include <omp.h>

#include "h5handle.h"
#include "mono.h"
#include "monoclaim.h"
#include "monovfd.h"
#include "bpMemoryManager.h"        // ImarisWriter's
#include "bpThreadPool.h"
#include "parallel.h"
#include "parallelimariswriter.h"
#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"
#include "imsutil.h"
#include "testparts.h"
#ifdef __linux__
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include "readwatch.h"
#endif

namespace fs = std::filesystem;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    if(ok) return;
    if(++gFailures <= 20) std::printf("  FAIL: %s\n", what.c_str());
    std::fflush(stdout);
}

// ---------------- allocations that fail ----------------
// These replace the C++ library's in this program (the core and HDF5 are linked into it).
static std::atomic<long> gFailAllocation{0};   // n: the nth from now throws bad_alloc; 0 or less: none
enum Fail { ONE, NODES, LASTING };             // the nth; the nth of 400 to 1023 bytes (the nodes of the lists of a
static Fail gFail = ONE;                       // thread pool or a memory manager); the nth large one and every one after it
static std::atomic<long> gLargeOnes{0};        // those there were (LASTING)
static std::atomic<long> gLargeHeld{0};        // large ones that aren't freed (Linux)
static const std::size_t LARGE = 1024;         // bytes
static long gFailing = 0;                      // the n of the run, and its call (for the message of one that ends the
static std::string gCall;                      // program)
static std::string gOnly;                      // the calls to run (the argument): the first letters of their names
#if defined(__GNUC__)
#define REPLACED __attribute__((noinline))     // GCC would warn about a free of what operator new returned
#else
#define REPLACED
#endif
// The readers' libraries keep a C++ runtime of their own, so their allocations never come here (runtimeIsolation checks
// it). Not in a sanitizer build, whose libraries share the sanitizer's: there, those from outside this program are
// left alone, so that the test covers the same code (nlohmann's destructor, see src/imscore.h, is in cpp-zarr too).
#if defined(__linux__) && (defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__))
extern "C" char __executable_start, etext;
static bool counted(const void* caller){ return caller >= (const void*)&__executable_start && caller < (const void*)&etext; }
#define CALLER __builtin_return_address(0)
#else
static bool counted(const void*){ return true; }
#define CALLER NULL
#endif
static void* allocate(std::size_t n, const void* caller){
    if(gFailAllocation.load(std::memory_order_relaxed) > 0 && counted(caller)){
        if(gFail == LASTING){ if(n >= LARGE && ++gLargeOnes >= gFailAllocation) return NULL; }
        else if((gFail == ONE || (n >= 400 && n < LARGE)) && gFailAllocation.fetch_sub(1) == 1) return NULL;
    }
    void* p = std::malloc(n ? n : 1);
#ifdef __linux__
    if(p && malloc_usable_size(p) >= LARGE) gLargeHeld.fetch_add(1, std::memory_order_relaxed);
#endif
    return p;
}
#ifndef _WIN32
// The direct engine's buffers for its writes past the page cache come from here, whole pages. Others (OpenMP's, for
// instance) ask for less and always get it.
extern "C" REPLACED int posix_memalign(void** p, std::size_t alignment, std::size_t n) noexcept {
    if(alignment == 4096 && gFailAllocation.load(std::memory_order_relaxed) > 0 && counted(CALLER)){
        if(gFail == LASTING){ if(++gLargeOnes >= gFailAllocation) return ENOMEM; }
        else if(gFail == ONE && gFailAllocation.fetch_sub(1) == 1) return ENOMEM;
    }
    void* got = aligned_alloc(alignment, (n + alignment - 1)/alignment*alignment);
    if(!got) return ENOMEM;
    *p = got;
    return 0;
}
#endif
static void release(void* p){
#ifdef __linux__
    if(p && malloc_usable_size(p) >= LARGE) gLargeHeld.fetch_sub(1, std::memory_order_relaxed);
#endif
    std::free(p);
}
static void* allocateOrThrow(std::size_t n, const void* caller){
    void* p = allocate(n, caller);
    if(!p) throw std::bad_alloc();
    return p;
}
REPLACED void* operator new(std::size_t n){ return allocateOrThrow(n, CALLER); }
REPLACED void* operator new[](std::size_t n){ return allocateOrThrow(n, CALLER); }
REPLACED void* operator new(std::size_t n, const std::nothrow_t&) noexcept { return allocate(n, CALLER); }
REPLACED void* operator new[](std::size_t n, const std::nothrow_t&) noexcept { return allocate(n, CALLER); }
REPLACED void operator delete(void* p) noexcept { release(p); }
REPLACED void operator delete[](void* p) noexcept { release(p); }
REPLACED void operator delete(void* p, std::size_t) noexcept { release(p); }
REPLACED void operator delete[](void* p, std::size_t) noexcept { release(p); }

// ---------------- writes that fail ----------------
static std::atomic<long> gFailWrite{0};        // n: the nth pwrite from now and every one after it fails; 0: none
static std::atomic<long> gWrites{0};
#ifdef __linux__
extern "C" {
ssize_t failingPwrite(int fd, const void* data, size_t bytes, off_t at) __asm__("pwrite");
ssize_t failingPwrite(int fd, const void* data, size_t bytes, off_t at){
    static const auto real = (ssize_t (*)(int, const void*, size_t, off_t))dlsym(RTLD_NEXT, "pwrite");
    if(gFailWrite > 0 && ++gWrites >= gFailWrite){ errno = ENOSPC; return -1; }
    return real(fd, data, bytes, at);
}
ssize_t failingPwrite64(int fd, const void* data, size_t bytes, off_t at) __asm__("pwrite64");
ssize_t failingPwrite64(int fd, const void* data, size_t bytes, off_t at){ return failingPwrite(fd, data, bytes, at); }
}
#endif

static void terminated(){
    gFailAllocation = 0;
    std::string what = "no exception";
    if(const std::exception_ptr e = std::current_exception()){
        try{ std::rethrow_exception(e); }
        catch(const std::exception& x){ what = x.what(); }
        catch(...){ what = "unknown exception"; }
    }
    std::printf("  FAIL: %s, allocation %ld: the program ended (%s)\n", gCall.c_str(), gFailing, what.c_str());
    std::fflush(stdout);
    std::abort();
}

// ---------------- what a call may leave behind ----------------
static ssize_t openHandles(){ return H5Fget_obj_count((hid_t)H5F_OBJ_ALL, H5F_OBJ_ALL); }
static int openDescriptors(){
    int n = 0;
#ifndef _WIN32
    for(int fd = 0; fd < 1024; ++fd) n += fcntl(fd, F_GETFD) != -1;
#endif
    return n;
}
static int threads(){   // 0 where the system doesn't list them
    int n = 0;
#ifdef __linux__
    if(DIR* d = opendir("/proc/self/task")){ while(dirent* e = readdir(d)) n += e->d_name[0] != '.'; closedir(d); }
#endif
    return n;
}
static int mappings(){   // of .ims files (0 where the system doesn't list them)
    int n = 0;
#ifdef __linux__
    char line[4096];
    if(FILE* f = std::fopen("/proc/self/maps", "r")){ while(std::fgets(line, sizeof line, f)) n += std::strstr(line, ".ims") != nullptr; std::fclose(f); }
#endif
    return n;
}
// join() returns a moment before the thread leaves /proc/self/task.
static bool threadsGone(int before){
    for(int i = 0; i < 500 && threads() > before; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(2));
    return threads() <= before;
}

static void mustBeOk(const piw::Status& s, const char* what){
    if(s.ok()) return;
    std::printf("  FAIL: %s: %s\n", what, s.message.c_str()); std::fflush(stdout); std::exit(1);
}

typedef std::function<piw::Status()> Call;
static bool gLong = false;   // PIW_MEMORYTEST_LONG=1
static const long EACH = 1000000000;
struct Sweep {
    std::string name;
    Call call;                                       // the call whose allocations fail
    std::function<void()> begin = []{};              // before every run
    std::function<std::string()> after = []{ return std::string(); };   // after every run: what is wrong ("" = nothing)
    long every = EACH;                               // n steps by 1 + n/every
    long last = 0;                                   // but by 1 for the last ones of the call (every one that --verify makes)
    int least = 1;                                   // failed calls there must be
    int leastLarge = 1;                              // and with the large ones failing
    int leastGotBy = 0;                              // calls that must do without the memory, when one allocation fails
    bool nodes = false;                              // also with the nodes of lists failing
};
static bool gGotBy = false;   // the call of this run did its work though an allocation failed
static long gAllGotBy = 0;    // such calls of the whole part
// A first run in which nothing fails has begun and ended before (threads that stay, such as OpenMP's, are there then).
static void sweep(const Sweep& s, Fail kind){
    const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
    int failed = 0, runs = 0, calm = 0, gotBy = 0;
    gCall = s.name + (kind == LASTING ? ", every large one from there on" : kind == NODES ? ", nodes of lists" : "");
    long dense = EACH;
    if(kind == ONE && s.last > 0){
        s.begin();
        gFail = ONE; gFailAllocation = EACH;
        mustBeOk(s.call(), s.name.c_str());
        dense = EACH - gFailAllocation - s.last;
        gFailAllocation = 0;
    }
    for(long n = 1; calm < 2; n += n >= dense ? 1 : 1 + n/s.every){   // the number of allocations can differ by some from run to run
        s.begin();
        const int descriptors = openDescriptors(), before = threads();
        const ssize_t handles = openHandles();
        const long held = gLargeHeld;
        gFailing = n; gFail = kind; gLargeOnes = 0; gFailAllocation = n;
        const piw::Status r = s.call();
        const bool threw = kind == LASTING ? gLargeOnes >= n : gFailAllocation <= 0;
        gFailAllocation = 0;
        ++runs; failed += !r.ok(); calm = threw ? 0 : calm + 1; gGotBy = threw && r.ok(); gotBy += gGotBy; gAllGotBy += gGotBy;
        const std::string what = gCall + ", allocation " + std::to_string(n) + ": ";
        check(r.ok() || threw, what + "an error though none failed: " + r.message);
        check(r.ok() || !r.message.empty(), what + "an error without a message");
        for(const char* blame : {"invalid ", "changed", "another", "replaced", "cannot be found", "does not have", "differ", "was not placed", "is not complete"})
            check(r.message.find(blame) == std::string::npos, what + "the error blames a file or another program: " + r.message);
        const int left = openDescriptors() - descriptors;
        check(left == 0, what + std::to_string(left) + " descriptors left open (" + r.message + ")");
        check(openHandles() == handles, what + "HDF5 objects left open (" + r.message + ")");
        check(mappings() == 0, what + "a file left mapped (" + r.message + ")");
        check(threadsGone(before), what + "threads left (" + r.message + ")");
        check(gLargeHeld <= held, what + std::to_string(gLargeHeld - held) + " large pieces of memory left (" + r.message + ")");
        const std::string wrong = s.after();
        check(wrong.empty(), what + wrong + " (" + r.message + ")");
        if(gFailures > 20){ std::printf("  %s: stopped at allocation %ld\n", gCall.c_str(), n); break; }
    }
    std::printf("  %s: %d of %d calls ended by a failed allocation, %d got by one, %.1f s\n", gCall.c_str(), failed, runs, gotBy,
                std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
    std::fflush(stdout);
    if(kind == NODES) return;   // where the C++ library's nodes have another size there are none
    check(failed >= (kind == LASTING ? s.leastLarge : s.least), gCall + ": too few failed allocations");
    check(kind == LASTING || gotBy >= s.leastGotBy, gCall + ": only " + std::to_string(gotBy) + " calls did without the memory");
}
static bool gDisk = false;    // the part of the full disk: failedWrites with HDF5's own files, and nothing else
static void sweep(const Sweep& s){
    if(gDisk || s.name.compare(0, gOnly.size(), gOnly) != 0) return;
    sweep(s, ONE);
    if(s.nodes) sweep(s, NODES);
    sweep(s, LASTING);
}

static bool byImarisWriter(){
#ifdef _WIN32
    return true;
#else
    const char* set = std::getenv("PIW_ENGINE");
    return set && std::strcmp(set, "iw") == 0;
#endif
}
// Both at once: the disk is full from some write of the call on, and then one allocation fails, each of the last ones (of
// the error's own way out) and some before. The call must fail and leave nothing. hdf5: HDF5 writes the file itself. It keeps
// the id of a file whose close failed, and with it can't end in an orderly way, so these run in a part of their own.
[[maybe_unused]] static void failedWrites(const std::string& name, const std::function<void()>& begin, const Call& call, const std::function<std::string()>& after, bool hdf5){
#ifdef __linux__
    if(hdf5 != gDisk || ("full disk, " + name).compare(0, gOnly.size(), gOnly) != 0) return;
    const long NONE = 1000000000;
    int runs = 0;
    ssize_t kept = 0;   // by the failed write alone
    gFail = ONE;
    const auto run = [&](long write, long n){
        begin();
        const int descriptors = openDescriptors(), before = threads();
        const ssize_t handles = openHandles();
        gCall = "full disk, " + name; gFailing = n; gWrites = 0; gFailWrite = write; gFailAllocation = n;
        const piw::Status r = call();
        const long left = gFailAllocation, writes = gWrites;
        gFailAllocation = 0; gFailWrite = 0;
        const std::string what = gCall + ", write " + std::to_string(write) + ", allocation " + std::to_string(n) + ": ", wrong = after();
        if(writes >= write) check(!r.ok(), what + "no error");
        check(openDescriptors() == descriptors, what + std::to_string(openDescriptors() - descriptors) + " descriptors left (" + r.message + ")");
        // the id of a file whose close failed (H5I__dec_ref): that one, and no more
        const ssize_t ids = openHandles() - handles;
        if(n == NONE) kept = ids;
        check(ids <= (kept > 0 ? 1 : 0), what + std::to_string(ids) + " HDF5 objects left (" + r.message + ")");
        check(threadsGone(before), what + "threads left (" + r.message + ")");
        check(wrong.empty(), what + wrong + " (" + r.message + ")");
        ++runs;
        return n - left; };   // the allocations there were
    for(const long write : {1L, 6L, 30L}){
        const long all = run(write, NONE);
        for(long n = 1; n <= all + 1 && gFailures <= 20; n += n < all - 40 ? 1 + all/40 : 1) run(write, n);
    }
    std::printf("  full disk, %s: %d calls\n", name.c_str(), runs);
#else
    (void)name; (void)begin; (void)call; (void)after; (void)hdf5;
#endif
}

// Whether files lie in a folder besides one ("" = none). On NFS a file that is removed while it is open, as the unfinished one is
// (so that no other program's file is removed), is renamed to .nfs... by the client, which removes it once it is closed, a
// moment after close() returned: such a one may stay for that moment, and no longer.
static std::string leftIn(const fs::path& folder, const fs::path& besides = fs::path()){
    std::string name;
    for(int i = 0; i < 1000; ++i){
        name.clear();
        std::error_code ec;
        for(fs::directory_iterator e(folder, ec), end; !ec && e != end; e.increment(ec)) if(e->path() != besides){
            name = e->path().filename().string();
            if(name.compare(0, 4, ".nfs") != 0) return "left " + name;
        }
        if(name.empty()) return "";
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return "left " + name + " for 10 s";
}

// Whether out is the reference ("" = yes). For float32, ImarisWriter's histograms of the levels above 0 depend on the
// order in which its threads finish: they, and nothing else, may differ, and only in files that it wrote.
static std::string otherFile(const fs::path& reference, const fs::path& out, bool isFloat){
    ImsCompareReport report;
    ImsCompareOptions compare;
    compare.threads = 2;
    if(imsCompare(reference, out, report, compare)) return "";
    if(!report.error.empty() || report.datasets == 0) return "not compared with the reference: " + report.error;
    for(const std::string& d : report.differences){
        const size_t level = d.find("ResolutionLevel ");
        const bool allowed = isFloat && byImarisWriter() && d.find("Histogram") != std::string::npos && level != std::string::npos && std::atoi(d.c_str() + level + 16) >= 1;
        if(!allowed) return "not the file of a run without failures: " + d;
    }
    return report.thumbnail.empty() ? "" : "not the file of a run without failures: " + report.thumbnail[0];
}

// ---------------- data ----------------
static const uint64_t X = 160, Y = 140, Z = 36;   // two levels of tiles
template<class T> static std::vector<T> volume(int t){
    std::vector<T> v((size_t)(X*Y*Z));
    std::mt19937 r((unsigned)t + 1);
    for(T& x : v) x = (T)(r() & 1023);
    return v;
}
template<class T> static void writeZarr(const fs::path& path, const std::vector<T>& v, const char* dtype){
    const std::vector<uint64_t> shape = {X, Y, Z}, chunks = {64, 64, 64};
    zarr z;
    z.set_fileName(path.string()); z.set_cname("zstd"); z.set_clevel(1); z.set_order("F");
    z.set_chunks(chunks); z.set_dimension_separator("."); z.set_dtype(dtype); z.set_shape(shape);
    z.write_zarray();
    z.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(z, (void*)v.data(), {0, 0, 0}, shape, shape, sizeof(T)*8, false, false, false)){
        std::printf("  Zarr write failed: %s\n", z.get_errString().c_str()); std::exit(1); }
}

// An .ims file as another program may write it, as far as readIms looks at it: 512 chunks of big-endian samples without
// filters, every second one not written, and a fill value of 7.
static const uint64_t CUBE = 64, CHUNK = 8;
static uint16_t otherVoxel(uint64_t x, uint64_t y, uint64_t z){
    return (x/CHUNK + y/CHUNK + z/CHUNK)%2 ? 7 : (uint16_t)(1000 + x + 3*y + 5*z);
}
static void writeOther(const std::string& path){
    const H5Handle access(H5Pcreate(H5P_FILE_ACCESS), H5Pclose), links(H5Pcreate(H5P_LINK_CREATE), H5Pclose), create(H5Pcreate(H5P_DATASET_CREATE), H5Pclose);
    H5Pset_libver_bounds(access, H5F_LIBVER_V18, H5F_LIBVER_V18);
    H5Pset_create_intermediate_group(links, 1);
    const hsize_t size[3] = {CUBE, CUBE, CUBE}, chunk[3] = {CHUNK, CHUNK, CHUNK}, two = 2;
    const uint16_t fill = 7;
    H5Pset_chunk(create, 3, chunk);
    H5Pset_fill_value(create, H5T_NATIVE_UINT16, &fill);
    const H5Handle file(H5Fcreate(path.c_str(), H5F_ACC_TRUNC, H5P_DEFAULT, access), H5Fclose);
    const std::string group = "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0";
    const H5Handle space(H5Screate_simple(3, size, NULL), H5Sclose), memory(H5Screate_simple(3, chunk, NULL), H5Sclose), text(H5Screate_simple(1, &two, NULL), H5Sclose);
    const H5Handle data(H5Dcreate2(file, (group + "/Data").c_str(), H5T_STD_U16BE, space, links, create, H5P_DEFAULT), H5Dclose);
    bool ok = data >= 0;
    std::vector<uint16_t> v(CHUNK*CHUNK*CHUNK);
    for(uint64_t z = 0; ok && z < CUBE; z += CHUNK) for(uint64_t y = 0; ok && y < CUBE; y += CHUNK) for(uint64_t x = 0; ok && x < CUBE; x += CHUNK){
        if((x + y + z)/CHUNK%2) continue;
        for(size_t i = 0; i < v.size(); ++i) v[i] = otherVoxel(x + i%CHUNK, y + i/CHUNK%CHUNK, z + i/CHUNK/CHUNK);
        const hsize_t start[3] = {z, y, x};
        ok = H5Sselect_hyperslab(space, H5S_SELECT_SET, start, NULL, chunk, NULL) >= 0 && H5Dwrite(data, H5T_NATIVE_UINT16, memory, space, H5P_DEFAULT, v.data()) >= 0;
    }
    const H5Handle g(H5Gopen2(file, group.c_str(), H5P_DEFAULT), H5Gclose);
    for(const char* name : {"ImageSizeX", "ImageSizeY", "ImageSizeZ"}){
        const H5Handle a(H5Acreate2(g, name, H5T_C_S1, text, H5P_DEFAULT, H5P_DEFAULT), H5Aclose);
        ok = ok && a >= 0 && H5Awrite(a, H5T_C_S1, "64") >= 0;
    }
    if(!ok){ std::printf("  FAIL: %s was not written\n", path.c_str()); std::fflush(stdout); std::exit(1); }
}
// How the reads open their files: as what they are, or, on Linux, as on NFS: a file that was read before and not
// changed in the last seconds without a lock, another one with it.
enum Opened { PLAIN, WATCHED_OLD, WATCHED_NEW };
static void openAs(Opened how){
#ifdef __linux__
    piw::detail::ReadWatchTest& t = piw::detail::gReadWatchTest;
    t.everyFile = how != PLAIN;
    t.settled = how == WATCHED_NEW ? 3600 : -1;   // not 0: a file's times may be in the next second already (chunkreadtest.cpp's kNow)
    t.asked = t.taken = 0;
#else
    (void)how;
#endif
}
static bool locked(const std::string& file){
#ifdef __linux__
    const int fd = open(file.c_str(), O_RDWR | O_CLOEXEC);
    const bool free = fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0;
    if(fd >= 0) close(fd);
    return !free;
#else
    (void)file;
    return false;
#endif
}
// What is wrong with the result of a read, "" if nothing: other voxels, or an error that blames the file.
static std::string wrongRead(const std::string& file, const piw::Status& r, bool same){
    if(locked(file)) return "the file is still locked";
    if(r.ok()) return same ? "" : "other voxels than the file's";
    return r.message.find("bad_alloc") == std::string::npos ? "the error blames the file" : "";
}
// readIms of [start, end) of that file: whole, by a walk through the chunk index; a chunk, looked up by itself.
static void readOther(const std::string& file, const std::string& name, const uint64_t start[3], const uint64_t end[3]){
    const uint64_t n[3] = {end[0] - start[0], end[1] - start[1], end[2] - start[2]};
    const int64_t stride[3] = {1, (int64_t)n[0], (int64_t)(n[0]*n[1])};
    std::vector<uint16_t> v((size_t)(n[0]*n[1]*n[2])), out(v.size());
    for(size_t i = 0; i < v.size(); ++i) v[i] = otherVoxel(start[0] + i%n[0], start[1] + i/n[0]%n[1], start[2] + i/n[0]/n[1]);
    piw::Status r;
    Sweep s;
    s.name = name; s.least = 5;
    s.begin = [&]{ std::fill(out.begin(), out.end(), (uint16_t)0xffff); };
    s.call = [&]{ return r = piw::readIms(file, 0, 0, 0, start, end, piw::DataType::UInt16, out.data(), stride, 2); };
    s.after = [&]{ return wrongRead(file, r, out == v); };
    s.begin(); mustBeOk(s.call(), name.c_str());
    check(out == v, name + ": other voxels than the file's");
    sweep(s);
    s.begin(); mustBeOk(s.call(), (name + " after the failures").c_str());
    check(out == v, name + " after the failures: other voxels than the file's");
}

// ---------------- the parts ----------------
static void readPart(const fs::path& work){
    const std::vector<uint16_t> v = volume<uint16_t>(0);
    std::vector<uint16_t> out(v.size());
    const std::string file = (work/"read.ims").string();
    piw::WriteOptions o;
    o.outputFile = file; o.dataType = piw::DataType::UInt16; o.numThreads = 2; o.hasBlockSize = true;
    o.size[0] = X; o.size[1] = Y; o.size[2] = Z;
    for(int a = 0; a < 3; ++a) o.blockSize[a] = 32;
    piw::Volume x;
    x.data = v.data(); x.stride[0] = 1; x.stride[1] = X; x.stride[2] = X*Y;
    mustBeOk(piw::writeVolumes(o, {x}), "the file to read");
    const uint64_t start[3] = {0, 0, 0}, end[3] = {X, Y, Z};
    const int64_t stride[3] = {1, (int64_t)X, (int64_t)(X*Y)};
    const std::string other = (work/"other.ims").string();
    writeOther(other);
#ifdef __linux__
    const std::vector<Opened> ways = {PLAIN, WATCHED_OLD, WATCHED_NEW};
#else
    const std::vector<Opened> ways = {PLAIN};
#endif
#ifdef __linux__
    struct statfs on;
    const bool nfs = statfs(file.c_str(), &on) == 0 && on.f_type == 0x6969;
#endif
    for(const Opened how : ways){
        const std::string as = how == PLAIN ? "" : how == WATCHED_OLD ? " (as on network storage)" : " (as on network storage, a new file)";
        openAs(how);
        const auto read = [&]{ return piw::readIms(file, 0, 0, 0, start, end, piw::DataType::UInt16, out.data(), stride, 2); };
        mustBeOk(read(), "readIms");
        const long gotBy = gAllGotBy;
#ifdef __linux__
        const long before = piw::detail::gReadWatchTest.asked;
        mustBeOk(read(), "readIms again");
        const bool asks = piw::detail::gReadWatchTest.asked > before;   // of files on NFS: whether this mount lets a read do so
#endif
        piw::Status r;
        Sweep s;
        s.name = "readIms" + as; s.least = 10; s.leastGotBy = 1;   // a thread that cannot start
        s.begin = [&]{ std::fill(out.begin(), out.end(), (uint16_t)0xffff); };
        s.call = [&]{ return r = read(); };
        s.after = [&]{ return wrongRead(file, r, out == v); };
        sweep(s);
        mustBeOk(read(), "readIms after the failures");
        check(out == v, "readIms after the failures: other voxels than the file's");

        piw::ImsInfo info0;
        mustBeOk(piw::imsInfo(file, info0, true), "imsInfo");
        bool same = false, left = false;            // the call's result: that of a run in which nothing failed; something beside an error
        const auto info = [&]{                      // (compared without an allocation, and gone at the end of the call)
            piw::ImsInfo i;
            const piw::Status st = piw::imsInfo(file, i, true);
            left = !st.ok() && !(i.datasets.empty() && i.attributes.empty());
            same = i.thumbnailCrc == info0.thumbnailCrc && i.attributes == info0.attributes && i.datasets.size() == info0.datasets.size();
            for(size_t k = 0; same && k < i.datasets.size(); ++k){
                const piw::ImsDataset& a = i.datasets[k];
                const piw::ImsDataset& b = info0.datasets[k];
                same = a.chunks == b.chunks && a.crc == b.crc && a.histogramCrc == b.histogramCrc;
            }
            return st;
        };
        Sweep c;
        c.name = "imsInfo with checksums" + as; c.least = 10; c.leastGotBy = 1;
        c.begin = [&]{ same = left = false; };
        c.call = [&]{ return r = info(); };
        c.after = [&]{ return left ? std::string("a part of the result beside an error") : wrongRead(file, r, same); };
        sweep(c);
        mustBeOk(info(), "imsInfo after the failures");
        check(same, "imsInfo after the failures: other checksums or attributes");

        const uint64_t cube[3] = {CUBE, CUBE, CUBE}, first[3] = {8, 24, 32}, one[3] = {16, 32, 40}, two[3] = {24, 32, 40};
        readOther(other, "readIms, another program's file" + as, start, cube);
        readOther(other, "readIms, one chunk" + as, first, one);
        readOther(other, "readIms, one chunk and one not written" + as, first, two);
#ifdef __linux__
        const long asked = piw::detail::gReadWatchTest.asked, taken = piw::detail::gReadWatchTest.taken;
        const std::string locks = std::to_string(asked) + " locks asked for, " + std::to_string(taken) + " taken" + as;
        // On NFS a read asks as soon as the file was read once with the lock; one that has no memory to look at the mount's
        // options takes the lock too, and does its work.
        if(gOnly.empty() && how == PLAIN && nfs && asks) check(asked > 100 && taken >= 2 && taken <= 2 + gAllGotBy - gotBy, locks + ", " + std::to_string(gAllGotBy - gotBy) + " calls did without the memory");
        else if(gOnly.empty()) check(how == PLAIN ? !asked && taken > 100 : how == WATCHED_OLD ? asked > 100 && taken <= 2 : !asked && taken > 100, locks);
        std::printf("  %s\n", locks.c_str());
#endif
    }
    openAs(PLAIN);
}

// A function of the library that throws or gives an error text.
static piw::Status asStatus(const std::function<bool(std::string*)>& f){
    std::string e;
    try{ return f(&e) ? piw::Status() : piw::Status(piw::Code::Internal, e); }
    catch(const std::exception& x){ return piw::Status(piw::Code::Internal, x.what()); }
}
// ImarisWriter's thread pool in steps that do not depend on the threads' speed: its first task holds the only thread
// that runs until the others are queued.
static void poolPart(){
    std::atomic<bool> running{false}, go{false};
    const auto first = [&]{ running = true; while(!go) std::this_thread::sleep_for(std::chrono::milliseconds(1)); };
    const auto wait = [&]{ while(!running) std::this_thread::sleep_for(std::chrono::milliseconds(1)); };

    // the second thread cannot start: the first one does its task
    int without = 0;
    for(long n = 1; n <= 6; ++n){
        std::atomic<int> tasks{0};
        int callbacks = 0;
        running = go = false;
        bpThreadPool pool(2);
        pool.Run(first, [&callbacks]{ ++callbacks; });
        wait();
        const int before = threads();
        gFail = ONE; gFailAllocation = n;
        bool queued = true;
        try{ pool.Run([&tasks]{ ++tasks; }, [&callbacks]{ ++callbacks; }); }
        catch(const std::exception&){ queued = false; }
        const bool failed = gFailAllocation <= 0;
        gFailAllocation = 0;
        if(queued && failed){ ++without; check(threads() == before, "thread pool: a second thread runs although it could not start"); }
        go = true;
        pool.WaitAll();
        pool.CallFinishedCallbacks();
        check(tasks == (queued ? 1 : 0) && callbacks == 1 + tasks, "thread pool, allocation " + std::to_string(n) + " of the second task: the task or its callback left out");
    }
    check(without > 0, "thread pool: a second thread that cannot start is an error");

    // one thread: tasks of high priority first, else in order; the callbacks in the order in which the tasks finished, all
    // of them, each once, and then the first error
    std::string order, calls, error;
    running = go = false;
    bpThreadPool pool(1);
    pool.Run(first, [&calls]{ calls += '0'; });
    wait();
    for(int i = 1; i < 9; ++i)
        pool.Run([&order, i]{ order += (char)('0' + i); if(i == 2 || i == 5) throw bpError(std::to_string(i)); }, [&calls, i]{ calls += (char)('0' + i); }, i >= 7);
    go = true;
    pool.WaitAll();
    try{ pool.CallFinishedCallbacks(); }catch(const bpError& x){ error = x.what(); }
    check(order == "87123456", "thread pool: tasks in the order " + order);
    check(calls == "0" + order, "thread pool: callbacks in the order " + calls + ", tasks 0" + order);
    check(error == "2", "thread pool: the first error is that of task 2, not \"" + error + "\"");
    pool.CallFinishedCallbacks();
    check(calls.size() == 9, "thread pool: callbacks called twice");
}
// ImarisWriter's memory manager: 100 blocks are taken, and returned to its list by their destructors, which must do
// without memory for the list. And its thread pool: 100 tasks, whose callbacks are called when all have finished, and
// one of which throws; a thread that finished a task has nobody to give an exception to.
static void partsOfImarisWriter(){
    Sweep s;
    s.name = "memory manager"; s.least = 50; s.leastGotBy = 2;
    s.call = [&]{ return asStatus([&](std::string*){
        bpMemoryManager<bpUInt8> manager;
        std::vector<bpMemoryBlock<bpUInt8> > blocks;
        blocks.reserve(100);
        for(int i = 0; i < 100; ++i) blocks.push_back(manager.GetMemory(2000));
        return true; }); };
    sweep(s);

    std::atomic<int> tasks{0};
    int callbacks = 0;
    bool ok = false;
    s = Sweep();
    s.name = "thread pool"; s.least = 50; s.leastLarge = 0;
    s.begin = [&]{ tasks = callbacks = 0; };
    s.call = [&]{
        const piw::Status r = asStatus([&](std::string* e){
            bpThreadPool pool(2);
            for(int i = 0; i < 100; ++i) pool.Run([&tasks]{ if(++tasks == 50) throw bpError("50"); }, [&callbacks]{ ++callbacks; });
            pool.WaitAll();
            try{ pool.CallFinishedCallbacks(); }
            catch(const bpError& x){ return std::strcmp(x.what(), "50") == 0; }
            *e = "no error";
            return false; });
        ok = r.ok();
        return r; };
    s.after = [&]{ return ok && (tasks != 100 || callbacks != 100) ? std::string("tasks or callbacks left out") : std::string(); };
    sweep(s);
    if(std::string("thread pool").compare(0, gOnly.size(), gOnly) == 0) poolPart();
}

// float32 and uint32 images, with the direct engine or ImarisWriter (PIW_ENGINE). small: one chunk a level, so that
// every allocation is soon through, and two time points of small values, whose ColorRange comes from both; else some
// chunks a level, handed over in many pieces: many tasks for ImarisWriter's thread pools.
template<class T> static void writePart(const fs::path& work, bool small){
    const uint64_t size[3] = {small ? 40u : 128u, small ? 36u : 128u, small ? 20u : 36u};
    const bool isFloat = std::is_same<T, float>::value;
    std::vector<T> v = volume<T>(0);
    if(small && isFloat) for(T& e : v) e = (T)(e/(T)1024);
    const fs::path out = work/"write.ims", reference = work/"reference.ims";
    piw::WriteOptions o;
    o.outputFile = out.string(); o.dataType = isFloat ? piw::DataType::Float32 : piw::DataType::UInt32; o.numThreads = 2;
    if(small) o.timepoints = 2;
    o.startTime = "2026-01-01 00:00:00";   // else the clock's
    piw::Volume x;
    x.data = v.data(); x.stride[0] = 1; x.stride[1] = X; x.stride[2] = X*Y;
    for(int a = 0; a < 3; ++a) o.size[a] = size[a];
    if(!small){ o.hasBlockSize = true; for(int a = 0; a < 3; ++a) o.blockSize[a] = 16; }
    std::vector<piw::Volume> volumes(o.timepoints, x);
    if(small) volumes[1].data = v.data() + 1000;
    mustBeOk(piw::writeVolumes(o, volumes), "writeVolumes");
    fs::rename(out, reference);
    bool ok = false;
    Sweep s;
    s.name = "writeVolumes"; s.least = 50; s.nodes = !small && byImarisWriter();
    if(!small && !gLong) s.every = 100;
    s.call = [&]{ const piw::Status r = piw::writeVolumes(o, volumes); ok = r.ok(); return r; };
    s.after = [&]{
        if(!ok) return leftIn(work, reference);
        const std::string wrong = gGotBy ? otherFile(reference, out, true) : "";
        fs::remove(out);
        return wrong; };
    sweep(s);
    mustBeOk(piw::writeVolumes(o, volumes), "writeVolumes after the failures");
    const std::string wrong = otherFile(reference, out, true);
    check(wrong.empty(), "writeVolumes after the failures: " + wrong);
}
#ifndef _WIN32
// The direct engine with a float32 Zarr in processing blocks that cut the chunks: these have buffers that wait for the
// next block, and are counted from them.
static void blocksPart(const fs::path& work){
    const fs::path out = work/"blocks.ims", reference = work/"reference.ims", in = work/"in.zarr";
    writeZarr(in, volume<float>(0), "<f4");
    piw::ConvertOptions o;
    o.reader = "zarr"; o.files = {{in.string()}}; o.outputFile = out.string(); o.numThreads = 2; o.startTime = "2026-01-01 00:00:00";
    o.hasBlockSize = o.hasProcessBlock = true;
    for(int a = 0; a < 3; ++a){ o.voxelSize[a] = 1; o.blockSize[a] = 10; o.processBlock[a] = 50; }
    mustBeOk(piw::convert(o), "convert");
    fs::rename(out, reference);
    bool ok = false;
    Sweep s;
    s.name = "convert"; s.least = 50; s.every = gLong ? EACH : 100;
    s.call = [&]{ const piw::Status r = piw::convert(o); ok = r.ok(); return r; };
    s.after = [&]{
        if(!ok) return std::string(fs::exists(out) || fs::exists(out.string() + ".partial") ? "a file left" : "");
        const std::string wrong = gGotBy ? otherFile(reference, out, true) : "";
        fs::remove(out);
        return wrong; };
    sweep(s);
    mustBeOk(piw::convert(o), "convert after the failures");
    const std::string wrong = otherFile(reference, out, true);
    check(wrong.empty(), "convert after the failures: " + wrong);
}
#endif

#ifndef _WIN32
// C stdio, not iostreams or std::filesystem copies (macOS: see tests/monotest.cpp)
static bool copyFile(const fs::path& from, const fs::path& to){
    FILE* a = std::fopen(from.string().c_str(), "rb"); if(!a) return false;
    FILE* b = std::fopen(to.string().c_str(), "wb"); if(!b){ std::fclose(a); return false; }
    char buf[1 << 16]; size_t n; bool ok = true;
    while((n = std::fread(buf, 1, sizeof buf, a)) > 0) ok = std::fwrite(buf, 1, n, b) == n && ok;
    ok = !std::ferror(a) && ok;
    std::fclose(a);
    return std::fclose(b) == 0 && ok;
}
static void copyFolder(const fs::path& from, const fs::path& to){
    fs::remove_all(to);
    fs::create_directories(to);
    for(const fs::directory_entry& e : fs::recursive_directory_iterator(from)){
        const fs::path p = to/fs::relative(e.path(), from);
        if(e.is_directory()) fs::create_directories(p);
        else if(!copyFile(e.path(), p)){ std::printf("  FAIL: copying %s\n", e.path().string().c_str()); std::exit(1); }
    }
}

// A command of the program, in this process, without what it prints on stdout; what it says on stderr is in gSaid.
static char gSaid[2000];
static piw::Status command(const std::vector<std::string>& args){
    std::fflush(stdout);
    static FILE* const said = std::tmpfile();
    if(!said || ftruncate(fileno(said), 0) != 0){ std::printf("  FAIL: no temporary file\n"); std::exit(1); }
    const int null = open("/dev/null", O_WRONLY), out = dup(1), err = dup(2);
    lseek(fileno(said), 0, SEEK_SET);
    dup2(null, 1); dup2(fileno(said), 2);
    char* argv[16];   // no vector: only the command's own allocations are to fail
    int argc = 0;
    for(const std::string& a : args) argv[argc++] = const_cast<char*>(a.c_str());
    const int rc = piw::runCli(argc, argv);
    std::fflush(stdout);
    dup2(out, 1); dup2(err, 2);
    close(null); close(out); close(err);
    const ssize_t length = pread(fileno(said), gSaid, sizeof gSaid - 1, 0);
    gSaid[length > 0 ? length : 0] = 0;
    return rc ? piw::Status(piw::Code::Internal, "exit status") : piw::Status();
}
// The packs store's other outputs: a file a part (combineone), and the links to them.
// What a killed run left under the name of an unfinished file: a call that fails leaves this, or nothing.
static const char* const LEFTOVER = "left";
static void leave(const fs::path& partial){
    FILE* f = std::fopen(partial.string().c_str(), "wb");
    if(!f || std::fputs(LEFTOVER, f) < 0 || std::fclose(f) != 0){ std::printf("  FAIL: writing %s\n", partial.string().c_str()); std::exit(1); }
}
static std::string leftBy(const fs::path& out, const fs::path& partial, bool ok){
    std::error_code ec;
    if(!ok && fs::exists(out)) return "a file left";
    const uintmax_t size = fs::file_size(partial, ec);
    return !ec && (ok || size != std::strlen(LEFTOVER)) ? "an unfinished file left" : "";
}
static void linksPart(const fs::path& work, const std::string& folder){
    const fs::path parts = work/"parts", out = work/"links.ims", partial = work/"links.ims.partial", reference = work/"links_reference.ims";
    fs::create_directories(parts);
    for(int c = 0; c < 2; ++c)
        mustBeOk(command({"parallelimariswriter", "combineone", folder, "0", std::to_string(c), (parts/("part_t0_c" + std::to_string(c) + ".ims")).string()}), "combineone");
    const std::vector<std::vector<std::string> > commands = {
        {"parallelimariswriter", "combineone", folder, "0", "1", out.string()},
        {"parallelimariswriter", "link", folder, out.string(), "parts"},
        {"parallelimariswriter", "linkparts", folder, out.string(), "parts"}};
    for(const std::vector<std::string>& args : commands){
        mustBeOk(command(args), args[1].c_str());
        fs::rename(out, reference);
        bool ok = false;
        Sweep s;
        s.name = args[1]; s.least = 50;
        s.begin = [&]{ fs::remove(out); leave(partial); };
        s.call = [&]{ const piw::Status r = command(args); ok = r.ok(); return r; };
        s.after = [&]{
            const std::string left = leftBy(out, partial, ok);
            return !left.empty() || !gGotBy ? left : otherFile(reference, out, false); };
        sweep(s);
        failedWrites(s.name, s.begin, s.call, [&]{ return leftBy(out, partial, ok); }, true);
        fs::remove(out);
        mustBeOk(command(args), (args[1] + " after the failures").c_str());
        const std::string wrong = otherFile(reference, out, false);
        check(wrong.empty(), args[1] + " after the failures: " + wrong);
    }
}
// setup, new and once more in the workdir whose tiles are done: the second one compares the manifests and the inputs.
static void setupPart(const std::string& in, const std::string& folder, const std::string& store){
    const std::vector<std::string> args = {"parallelimariswriter", "setup", in, "c0", folder, "64,64,64", "1,1,1", "--store", store, "--start-time", "2026-01-01 00:00:00"};
    const fs::path manifest = fs::path(folder)/"manifest.json";
    const auto text = [&]{
        std::string b(1 << 16, 0);
        FILE* f = std::fopen(manifest.string().c_str(), "rb");
        b.resize(f ? std::fread(&b[0], 1, b.size(), f) : 0);
        if(f) std::fclose(f);
        return b; };
    mustBeOk(command(args), "setup");
    const std::string text0 = text();
    bool ok = false;
    for(const bool used : {false, true}){
        if(used) mustBeOk(command({"parallelimariswriter", "worker", folder, "0", "0", "1"}), "worker");
        Sweep s;
        s.name = used ? "setup again" : "setup"; s.least = 50;
        s.leastLarge = 0;
        s.begin = [&, used]{ if(!used) fs::remove_all(folder); };
        s.call = [&]{ const piw::Status r = command(args); ok = r.ok(); return r; };
        s.after = [&, used]{
            for(const char* blame : {"holds tiles", "another plan", "changed", "invalid"}) if(!ok && std::strstr(gSaid, blame)) return std::string("the error blames the workdir: ") + gSaid;
            if((ok || used) && text() != text0) return std::string("another manifest");
            return std::string(); };
        sweep(s);
        mustBeOk(command(args), "setup after the failures");
        check(text() == text0, "setup after the failures: another manifest");
    }
}
// The list of the single file's claims, and a blob written by 4 threads: a thread that cannot start leaves its writes
// to the others.
static void claimsPart(const std::string& claims, const fs::path& blob){
    std::vector<MonoClaim> list, list0;
    const auto read = [&](std::vector<MonoClaim>& v){
        return asStatus([&](std::string* e){ MonoClaims c; bool sealed; return c.open(claims, "", e) && c.list(v, &sealed, e); }); };
    mustBeOk(read(list0), "the claims");
    Sweep s;
    s.name = "claims"; s.least = 5; s.leastLarge = 0;
    s.begin = [&]{ list.clear(); };
    bool blamed = false;
    s.call = [&]{ const piw::Status r = read(list); blamed = !r.ok() && r.message.find("bad_alloc") == std::string::npos; return r; };
    s.after = [&]{
        if(blamed) return std::string("the error blames the claims");
        bool same = list.size() == list0.size();
        for(size_t i = 0; same && i < list.size(); ++i) same = list[i].owner == list0[i].owner && list[i].offset == list0[i].offset && list[i].size == list0[i].size;
        return gGotBy && !same ? std::string("other claims") : std::string(); };
    sweep(s);

    // fcntl claims: the same object works after a call that ran out of memory while it had the journal's lock
    MonoClaims journal;
    MonoClaim one;
    mustBeOk(asStatus([&](std::string* e){ return journal.open(blob.string() + "_claims", "fcntl", e) && journal.claim("a", 4096, one, e) && journal.claim("b", 8192, one, e); }), "the journal's claims");
    s = Sweep();
    s.name = "journal"; s.least = 1; s.leastLarge = 0;
    s.begin = [&]{ list.clear(); };
    s.call = [&]{ return asStatus([&](std::string* e){ bool sealed; return journal.list(list, &sealed, e); }); };
    s.after = [&]{ return std::string(gGotBy && (list.size() != 2 || list[1].owner != "b") ? "other claims" : ""); };
    sweep(s);

    std::vector<uint8_t> data(200000);
    for(size_t i = 0; i < data.size(); ++i) data[i] = (uint8_t)(i*7 + i/251);
    s = Sweep();
    s.name = "blob"; s.least = 5; s.leastLarge = 0; s.leastGotBy = 3;
    s.begin = [&]{ fs::remove(blob); };
    s.call = [&]{ return asStatus([&](std::string* e){ MonoBlobWriter w;
        return w.open(blob.string(), MONO_RAW_BEGIN, mono_round_up(data.size()), 4, e, 16384) && w.append(data.data(), data.size(), e) && w.finish(e); }); };
    s.after = [&]{
        if(!gGotBy) return std::string();
        std::vector<uint8_t> got(data.size());
        FILE* f = std::fopen(blob.string().c_str(), "rb");
        const bool same = f && std::fseek(f, (long)MONO_RAW_BEGIN, SEEK_SET) == 0 && std::fread(got.data(), 1, got.size(), f) == got.size() && got == data;
        if(f) std::fclose(f);
        return std::string(same ? "" : "other bytes than were written"); };
    sweep(s);
}

// kind: series or tiles; store: the tiles' store; straight: the tasks have no stage folder, so that uint16 goes straight into the single file
static void clusterPart(const fs::path& work, const std::string& kind, const std::string& store, bool isFloat, bool straight = false){
    const bool tiles = kind == "tiles";
    const int nT = tiles || isFloat ? 1 : 2, nC = store == "packs" ? 2 : 1;
    piw::ClusterPlanOptions o;
    const fs::path wd = work/"wd", saved = work/"saved", stage = work/"stage", in = work/"in", reference = work/"reference.ims", out = wd/"output.ims";
    const std::string folder = wd.string();   // made here: in the calls whose allocations fail it would be one of them
    fs::create_directories(in);
    o.workdir = folder; o.kind = kind; o.convert.reader = "zarr"; o.convert.numThreads = 2; o.convert.files.resize((size_t)nC);
    for(int c = 0; c < nC; ++c) for(int t = 0; t < nT; ++t){
        const fs::path z = in/("c" + std::to_string(c) + "t" + std::to_string(t) + ".zarr");
        if(isFloat) writeZarr(z, volume<float>(t), "<f4"); else writeZarr(z, volume<uint16_t>(nT*c + t), "<u2");
        o.convert.files[(size_t)c].push_back(z.string());
    }
    for(int a = 0; a < 3; ++a){ o.convert.voxelSize[a] = 1; o.convert.blockSize[a] = 32; o.tileSize[a] = 64; }
    if(tiles){ o.store = store; o.chunkBytes = 32768; o.tilesPerTask = 2; }
    else o.convert.hasBlockSize = true;
    piw::ClusterTaskOptions to;
    to.numThreads = 2; if(!straight) to.stageDir = stage.string();
    piw::ClusterFinishOptions fo;
    fo.verify = true; fo.numThreads = 2;
    piw::ClusterPlan plan;
    const auto finish = [&]{ return piw::clusterFinish(folder, "", fo); };
    const auto missing = [&](const std::string& name){   // the tasks of a stage that aren't done
        piw::ClusterStatus st; mustBeOk(piw::clusterStatus(folder, st), "clusterStatus");
        for(const piw::ClusterStageStatus& g : st.stages) if(g.name == name) return g.missing;
        return std::vector<long>();
    };
    const auto staged = [&]{ return leftIn(stage); };

    // without failures: the reference, and the threads that stay
    mustBeOk(piw::clusterPlan(o, &plan), "clusterPlan");
    for(const piw::ClusterStage& g : plan.stages) for(long i = 0; i < g.tasks; ++i) mustBeOk(piw::clusterTask(folder, g.name, i, to), "clusterTask");
    mustBeOk(finish(), "clusterFinish");
    fs::rename(out, reference);
    fs::remove_all(wd);

    Sweep s;
    s.name = "clusterPlan"; s.least = 50;
    s.begin = [&]{ fs::remove_all(wd); };
    s.call = [&]{ return piw::clusterPlan(o); };
    sweep(s);
    mustBeOk(piw::clusterPlan(o), "clusterPlan after the failures");
    s.name = "clusterPlan again"; s.begin = []{};   // it compares the manifests, field by field when the texts differ, and the inputs
    if(FILE* f = std::fopen((wd/"manifest.json").string().c_str(), "ab")){ std::fputs("\n", f); std::fclose(f); }
    sweep(s);
    if(tiles) setupPart(in.string(), (work/"wd_setup").string(), store);

    for(const piw::ClusterStage& g : plan.stages){
        // the first task of the stage; the failed calls leave their traces in the folder, a finished task is undone
        copyFolder(wd, saved);
        s = Sweep();
        s.name = "clusterTask " + g.name; s.least = 50;
        s.every = gLong ? EACH : tiles ? 100 : isFloat ? 12 : 25;
        s.begin = [&]{ const std::vector<long> m = missing(g.name); if(std::find(m.begin(), m.end(), 0L) == m.end()) copyFolder(saved, wd); };
        s.call = [&]{ return piw::clusterTask(folder, g.name, 0, to); };
        s.after = [&, g]{   // a task that got by: the file made with it is the reference
            const std::string left = staged();
            if(!left.empty() || !gGotBy) return left;
            bool from = false;
            for(const piw::ClusterStage& h : plan.stages){
                const bool same = h.name == g.name;
                from = from || same;
                if(from) for(long i = same ? 1 : 0; i < h.tasks; ++i) mustBeOk(piw::clusterTask(folder, h.name, i, to), "the other tasks");
            }
            const piw::Status f = finish();
            return f.ok() ? otherFile(reference, out, isFloat) : "a finish that fails: " + f.message; };
        sweep(s);
        if(!tiles && !straight){   // the placing alone, every allocation
            piw::ConvertOptions c = o.convert;
            const std::string part = (work/"part.ims").string();
            c.files[0].resize(1); c.outputFile = part;
            mustBeOk(piw::convert(c), "convert");
            piw::MonoPlaceOptions p;
            p.workdir = folder; p.timepoint = 0; p.channel = 0; p.partFile = part; p.numThreads = 2;
            s.name = "monoPlace"; s.every = EACH;
            setenv("PIW_PLACE_BATCH", "200000", 1);   // several batches: one is written, by a thread, beside the next one's decoding
            s.call = [&]{ return piw::monoPlace(p); };
            sweep(s);
            unsetenv("PIW_PLACE_BATCH");
        }
        for(long i = 0; i < g.tasks; ++i) mustBeOk(piw::clusterTask(folder, g.name, i, to), "clusterTask after the failures");
        check(missing(g.name).empty(), g.name + ": tasks missing after the failures");
    }

    copyFolder(wd, saved);
    if(!tiles || store == "mono") claimsPart(folder + "/mono", work/"blob");
    const auto counts = [](const piw::ClusterStatus& st){
        std::string k;
        for(const piw::ClusterStageStatus& g : st.stages){ k += g.name + ":"; for(long i : g.missing) k += std::to_string(i) + ","; }
        return k; };
    for(int gone = 0; gone < 2; ++gone){   // every task done, and all but one
        if(gone) for(const fs::directory_entry& e : fs::recursive_directory_iterator(wd))
            if(e.path().extension() == ".idx" || e.path().extension() == ".pack"){ fs::remove(e.path()); break; }
        piw::ClusterStatus st, st0;
        mustBeOk(piw::clusterStatus(folder, st0), "clusterStatus");
        s = Sweep();
        s.name = "clusterStatus"; s.least = 50; s.leastLarge = 0;   // a float32 series: it has no large ones
        s.call = [&]{ st = piw::ClusterStatus(); return piw::clusterStatus(folder, st); };
        s.after = [&]{ return gGotBy && counts(st) != counts(st0) ? "another status: " + counts(st) : std::string(); };
        sweep(s);
        if(store == "packs") continue;
        piw::MonoProgress p, p0;
        mustBeOk(piw::monoStatus(folder, p0), "monoStatus");
        check(p0.missing.size() == (size_t)gone, "monoStatus: other tasks done than there are");
        s = Sweep();
        s.name = "monoStatus"; s.least = 5; s.leastLarge = 0;
        // the tiles: 15 threads whose start fails, more or less, since the threads that run allocate between the starts
        s.leastGotBy = tiles ? 1 : 0;
        s.call = [&]{ p = piw::MonoProgress(); return piw::monoStatus(folder, p); };
        s.after = [&]{ return !gGotBy || (p.placed == p0.placed && p.missing == p0.missing && p.sealed == p0.sealed && p.finished == p0.finished
                              && p.claimedBytes == p0.claimedBytes) ? std::string() : std::string("another progress"); };
        sweep(s);
    }
    copyFolder(saved, wd);
    if(store == "packs") linksPart(work, folder);

    for(const bool verify : {true, false}){
        fo.verify = verify;
        const fs::path partial = out.string() + ".partial";
        bool ok = false;
        s = Sweep();
        s.name = verify ? "clusterFinish --verify" : "clusterFinish"; s.least = 50;
        if(tiles && !gLong){ s.every = 100; s.last = 150; }
        s.begin = [&]{ if(fs::exists(out)) copyFolder(saved, wd); if(store == "packs") leave(partial); };
        s.call = [&]{ const piw::Status r = finish(); ok = r.ok(); return r; };
        s.after = [&]{
            // (the single file keeps its partial one, which holds the placed parts)
            const std::string left = store == "packs" ? leftBy(out, partial, ok) : !ok && fs::exists(out) ? "a file left" : "";
            return !left.empty() || !gGotBy ? left : otherFile(reference, out, isFloat); };
        sweep(s);
        failedWrites(s.name, s.begin, s.call, [&]{ return store == "packs" ? leftBy(out, partial, ok) : ok || !fs::exists(out) ? std::string() : std::string("a file left"); }, store == "packs");
        if(!verify) break;
        if(fs::exists(out)) copyFolder(saved, wd);
    }
#ifndef _WIN32
    if(store != "packs"){   // called by itself, with a result that has no memory yet: when the file has its name, nothing may fail any more
        piw::MonoFinishOptions mo; mo.workdir = folder; mo.numThreads = fo.numThreads; bool ok = false;
        s = Sweep();
        s.name = "monoFinish"; s.least = 10; s.leastLarge = 0; s.every = 5; s.last = 20;
        s.begin = [&]{ if(fs::exists(out)) copyFolder(saved, wd); };
        s.call = [&]{ piw::MonoFinishResult r; const piw::Status f = piw::monoFinish(mo, &r); ok = f.ok(); return f; };
        s.after = [&]{ return !ok && fs::exists(out) ? std::string("a file left") : std::string(); };
        sweep(s);
    }
#endif
    if(fs::exists(out)) copyFolder(saved, wd);
    mustBeOk(finish(), "clusterFinish after the failures");
    const std::string wrong = otherFile(reference, out, isFloat);
    check(wrong.empty(), "after the failures: " + wrong);
    if(store == "packs") return;
    piw::MonoFinishResult r;   // a finished workdir
    s = Sweep();
    s.name = "clusterFinish again"; s.least = 5; s.leastLarge = 0;
    s.call = [&]{ r = piw::MonoFinishResult(); return piw::clusterFinish(folder, "", fo, &r); };
    s.after = [&]{ return gGotBy && !r.alreadyFinished ? std::string("it does not say that the workdir is finished") : std::string(); };
    sweep(s);
}
#endif

int main(int argc, char** argv){
    const fs::path work = fs::absolute(argc > 2 ? argv[2] : "memory_work");
    const std::string only = argc > 3 ? argv[3] : "";
    if(argc > 4) gOnly = argv[4];
    if(const char* e = std::getenv("PIW_MEMORYTEST_LONG")) gLong = std::strcmp(e, "1") == 0;
    const std::vector<TestPart> parts = {
        {"calls", "read", readPart},
        {"calls", "write", [](const fs::path& w){ writePart<float>(w, true); }},
        {"calls", "write many", [](const fs::path& w){ writePart<float>(w, false); }},
        {"calls", "write uint32", [](const fs::path& w){ writePart<uint32_t>(w, true); }},
        {"calls", "parts of ImarisWriter", [](const fs::path&){ partsOfImarisWriter(); }},
#ifndef _WIN32
        {"calls", "write, ImarisWriter", [](const fs::path& w){ writePart<float>(w, true); }, true},
        {"calls", "write many, ImarisWriter", [](const fs::path& w){ writePart<float>(w, false); }, true},
        {"calls", "write blocks", blocksPart},
        {"series", "series uint16", [](const fs::path& w){ clusterPart(w, "series", "", false); }},
        {"series", "series uint16, straight", [](const fs::path& w){ clusterPart(w, "series", "", false, true); }},
        {"series", "series float32", [](const fs::path& w){ clusterPart(w, "series", "", true); }},
        {"tiles", "tiles mono", [](const fs::path& w){ clusterPart(w, "tiles", "mono", false); }},
        {"packs", "tiles packs", [](const fs::path& w){ clusterPart(w, "tiles", "packs", false); }},
#ifdef __linux__
        {"tiles", "full disk", [](const fs::path& w){ gDisk = true; clusterPart(w, "tiles", "packs", false); }},
#endif
#endif
    };
    checkTestParts(parts, only);
    int bad = 0;
    std::error_code ec;
    for(const TestPart& p : parts){
        if(!p.asked(only)) continue;
        std::printf("[%s]\n", p.name); std::fflush(stdout);
        fs::remove_all(work, ec);
        fs::create_directories(work);
        const auto start = std::chrono::steady_clock::now();
#ifdef _WIN32
        std::set_terminate(terminated);
        p.run(work);
        bad += gFailures > 0;
#else
        const pid_t child = fork();   // this process has no threads yet
        if(child == 0){
            alarm(240);               // a call that hangs
            if(p.imarisWriter) setenv("PIW_ENGINE", "iw", 1);
            std::set_terminate(terminated);
            omp_set_num_threads(2);   // the same everywhere, so that OpenMP keeps as many threads after every call
            p.run(work);
            std::fflush(stdout);
            if(gDisk) _exit(gFailures ? 1 : 0);   // no search for leaks: HDF5 frees nothing at the end after a failed close
            std::exit(gFailures ? 1 : 0);
        }
        int status = 1;
        while(waitpid(child, &status, 0) < 0 && errno == EINTR){}
        if(WIFSIGNALED(status)) std::printf("  FAIL: the part ended by signal %d%s\n", WTERMSIG(status), WTERMSIG(status) == SIGALRM ? " (it took too long: a call hangs)" : "");
        bad += status != 0;
#endif
        std::printf("%s, %s: %.1f s\n", p.entry, p.name, std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
    }
    fs::remove_all(work, ec);
    std::printf(bad ? "%d PARTS FAILED\n" : "all parts passed\n", bad);
    return bad ? 1 : 0;
}
