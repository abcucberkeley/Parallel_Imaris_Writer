// A call that runs out of memory: readIms, writeVolumes (with ImarisWriter), clusterPlan, clusterTask, monoPlace,
// clusterStatus and clusterFinish with one memory allocation after the other failing (the first, the second, ... of
// the call, on whichever thread it is, until the call gets by without it), and then with every large one failing from
// the first, the second, ... of them on, as when the memory stays short. Each time the call must
//   - return, with an error (or without one, where the library can do without that memory), and not end the program or
//     hang;
//   - leave no file descriptor, no HDF5 object, no thread and no staged part behind;
//   - do its work when it is called again, in the same work folder, and write the same file as a run in which nothing
//     failed.
// The cluster steps go through a uint16 and a float32 series and through tiles in both stores.
// Every part runs in a process of its own (not on Windows, where only the parts that take one run, in this one): one
// that ends or hangs is a failure of that part alone.
// PIW_MEMORYTEST_LONG=1 fails every allocation (over a minute); otherwise of the conversions and of the tiles'
// calls, which repeat themselves, the first ones and a selection of the others.
//   usage: memoryTest <path-to-parallelimariswriter (not used)> [workdir] [<part> [<call>]]   (a call: the first letters of its name)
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
#include <vector>
#ifndef _WIN32
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include <omp.h>

#include "mono.h"
#include "parallel.h"
#include "parallelimariswriter.h"
#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"
#include "imsutil.h"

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
static bool gLasting = false;                  // the nth large one from now and every large one after it
static std::atomic<long> gLargeOnes{0};        // those there were (gLasting)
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
        if(gLasting){ if(n >= LARGE && ++gLargeOnes >= gFailAllocation) return NULL; }
        else if(gFailAllocation.fetch_sub(1) == 1) return NULL;
    }
    return std::malloc(n ? n : 1);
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
REPLACED void operator delete(void* p) noexcept { std::free(p); }
REPLACED void operator delete[](void* p) noexcept { std::free(p); }
REPLACED void operator delete(void* p, std::size_t) noexcept { std::free(p); }
REPLACED void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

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
// join() returns a moment before the thread leaves /proc/self/task.
static bool threadsGone(int before){
    for(int i = 0; i < 500 && threads() > before; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(2));
    return threads() <= before;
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
    int least = 1;                                   // failed calls there must be
    int leastLarge = 1;                              // and with the large ones failing
};
// A first run in which nothing fails has begun and ended before (threads that stay, such as OpenMP's, are there then).
static void sweep(const Sweep& s, bool lasting){
    const std::chrono::steady_clock::time_point t0 = std::chrono::steady_clock::now();
    int failed = 0, runs = 0, calm = 0;
    gCall = s.name + (lasting ? ", every large one from there on" : "");
    for(long n = 1; calm < 2; n += 1 + n/s.every){   // the number of allocations can differ by some from run to run
        s.begin();
        const int descriptors = openDescriptors(), before = threads();
        const ssize_t handles = openHandles();
        gFailing = n; gLasting = lasting; gLargeOnes = 0; gFailAllocation = n;
        const piw::Status r = s.call();
        const bool threw = lasting ? gLargeOnes >= n : gFailAllocation <= 0;
        gFailAllocation = 0;
        ++runs; failed += !r.ok(); calm = threw ? 0 : calm + 1;
        const std::string what = gCall + ", allocation " + std::to_string(n) + ": ";
        check(r.ok() || threw, what + "an error though none failed: " + r.message);
        check(r.ok() || !r.message.empty(), what + "an error without a message");
        const int left = openDescriptors() - descriptors;
        check(left == 0, what + std::to_string(left) + " descriptors left open (" + r.message + ")");
        check(openHandles() == handles, what + "HDF5 objects left open (" + r.message + ")");
        check(threadsGone(before), what + "threads left (" + r.message + ")");
        const std::string wrong = s.after();
        check(wrong.empty(), what + wrong + " (" + r.message + ")");
        if(gFailures > 20){ std::printf("  %s: stopped at allocation %ld\n", gCall.c_str(), n); break; }
    }
    std::printf("  %s: %d of %d calls ended by a failed allocation, %.1f s\n", gCall.c_str(), failed, runs,
                std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
    std::fflush(stdout);
    check(failed >= (lasting ? s.leastLarge : s.least), gCall + ": too few failed allocations");
}
static void sweep(const Sweep& s){
    if(s.name.compare(0, gOnly.size(), gOnly) != 0) return;
    sweep(s, false);
    sweep(s, true);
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
static void mustBeOk(const piw::Status& s, const char* what){
    if(s.ok()) return;
    std::printf("  FAIL: %s: %s\n", what, s.message.c_str()); std::fflush(stdout); std::exit(1);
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
    const auto read = [&]{ return piw::readIms(file, 0, 0, 0, start, end, piw::DataType::UInt16, out.data(), stride, 2); };
    mustBeOk(read(), "readIms");
    bool ok = false;
    Sweep s;
    s.name = "readIms"; s.least = 10;
    s.begin = [&]{ std::fill(out.begin(), out.end(), (uint16_t)0xffff); };
    s.call = [&]{ const piw::Status r = read(); ok = r.ok(); return r; };
    s.after = [&]{ return ok && out != v ? std::string("other voxels than the file's") : std::string(); };
    sweep(s);
    mustBeOk(read(), "readIms after the failures");
    check(out == v, "readIms after the failures: other voxels than the file's");
}

// A small float32 image, which ImarisWriter writes: one chunk a level, so that every allocation is soon through.
static void writePart(const fs::path& work){
    std::vector<float> v = volume<float>(0);
    const fs::path out = work/"write.ims";
    piw::WriteOptions o;
    o.outputFile = out.string(); o.dataType = piw::DataType::Float32; o.numThreads = 2;
    o.size[0] = 40; o.size[1] = 36; o.size[2] = 20;
    piw::Volume x;
    x.data = v.data(); x.stride[0] = 1; x.stride[1] = 40; x.stride[2] = 40*36;
    const std::vector<piw::Volume> volumes(1, x);
    mustBeOk(piw::writeVolumes(o, volumes), "writeVolumes");
    fs::remove(out);
    bool ok = false;
    Sweep s;
    s.name = "writeVolumes"; s.least = 50;
    s.call = [&]{ const piw::Status r = piw::writeVolumes(o, volumes); ok = r.ok(); return r; };
    s.after = [&]{
        if(!ok) return std::string(fs::is_empty(work) ? "" : "a file left");
        const piw::Status r = piw::verifyIms(out.string());
        fs::remove(out);
        return r.ok() ? std::string() : "a file that is not whole: " + r.message; };
    sweep(s);
    mustBeOk(piw::writeVolumes(o, volumes), "writeVolumes after the failures");
}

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

// kind: series or tiles; store: the tiles' store
static void clusterPart(const fs::path& work, const std::string& kind, const std::string& store, bool isFloat){
    const bool tiles = kind == "tiles";
    const int nT = tiles || isFloat ? 1 : 2;
    piw::ClusterPlanOptions o;
    const fs::path wd = work/"wd", saved = work/"saved", stage = work/"stage", in = work/"in", reference = work/"reference.ims", out = wd/"output.ims";
    const std::string folder = wd.string();   // made here: in the calls whose allocations fail it would be one of them
    fs::create_directories(in);
    o.workdir = folder; o.kind = kind; o.convert.reader = "zarr"; o.convert.numThreads = 2; o.convert.files.resize(1);
    for(int t = 0; t < nT; ++t){
        const fs::path z = in/("t" + std::to_string(t) + ".zarr");
        if(isFloat) writeZarr(z, volume<float>(t), "<f4"); else writeZarr(z, volume<uint16_t>(t), "<u2");
        o.convert.files[0].push_back(z.string());
    }
    for(int a = 0; a < 3; ++a){ o.convert.voxelSize[a] = 1; o.convert.blockSize[a] = 32; o.tileSize[a] = 64; }
    if(tiles){ o.store = store; o.chunkBytes = 32768; o.tilesPerTask = 2; }
    else o.convert.hasBlockSize = true;
    piw::ClusterTaskOptions to;
    to.numThreads = 2; to.stageDir = stage.string();
    piw::ClusterFinishOptions fo;
    fo.verify = !tiles || store == "mono"; fo.numThreads = 2;
    piw::ClusterPlan plan;
    const auto finish = [&]{ return piw::clusterFinish(folder, "", fo); };
    const auto missing = [&](const std::string& name){   // the tasks of a stage that aren't done
        piw::ClusterStatus st; mustBeOk(piw::clusterStatus(folder, st), "clusterStatus");
        for(const piw::ClusterStageStatus& g : st.stages) if(g.name == name) return g.missing;
        return std::vector<long>();
    };
    const auto staged = [&]{
        std::error_code ec;
        for(const fs::directory_entry& e : fs::directory_iterator(stage, ec)) return "left " + e.path().filename().string();
        return std::string(); };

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

    for(const piw::ClusterStage& g : plan.stages){
        // the first task of the stage; the failed calls leave their traces in the folder, a finished task is undone
        copyFolder(wd, saved);
        s = Sweep();
        s.name = "clusterTask " + g.name; s.least = 50;
        s.every = gLong ? EACH : tiles ? 100 : isFloat ? 12 : 25;
        s.begin = [&]{ const std::vector<long> m = missing(g.name); if(std::find(m.begin(), m.end(), 0L) == m.end()) copyFolder(saved, wd); };
        s.call = [&]{ return piw::clusterTask(folder, g.name, 0, to); };
        s.after = staged;
        sweep(s);
        if(!tiles){   // the placing alone, every allocation
            piw::ConvertOptions c = o.convert;
            const std::string part = (work/"part.ims").string();
            c.files[0].resize(1); c.outputFile = part;
            mustBeOk(piw::convert(c), "convert");
            piw::MonoPlaceOptions p;
            p.workdir = folder; p.timepoint = 0; p.channel = 0; p.partFile = part; p.numThreads = 2;
            s.name = "monoPlace"; s.every = EACH;
            s.call = [&]{ return piw::monoPlace(p); };
            sweep(s);
        }
        for(long i = 0; i < g.tasks; ++i) mustBeOk(piw::clusterTask(folder, g.name, i, to), "clusterTask after the failures");
        check(missing(g.name).empty(), g.name + ": tasks missing after the failures");
    }

    s = Sweep();
    piw::ClusterStatus st;
    s.name = "clusterStatus"; s.least = 50; s.leastLarge = 0;   // a float32 series: it has no large ones
    s.call = [&]{ st = piw::ClusterStatus(); return piw::clusterStatus(folder, st); };
    sweep(s);

    copyFolder(wd, saved);
    s = Sweep();
    s.name = "clusterFinish"; s.least = 50;
    if(tiles && !gLong) s.every = 100;
    s.begin = [&]{ if(fs::exists(out)) copyFolder(saved, wd); };
    s.call = finish;
    sweep(s);
    if(fs::exists(out)) copyFolder(saved, wd);
    mustBeOk(finish(), "clusterFinish after the failures");
    ImsCompareReport report;
    ImsCompareOptions compare;
    compare.threads = 2;
    const bool same = imsCompare(reference, out, report, compare);
    check(same, "after the failures: not the file of a run without them");
    if(!same) imsPrintReport(report, stdout, 10);
}
#endif

struct Part { const char* name; std::function<void(const fs::path&)> run; };

int main(int argc, char** argv){
    const fs::path work = fs::absolute(argc > 2 ? argv[2] : "memory_work");
    const std::string only = argc > 3 ? argv[3] : "";
    if(argc > 4) gOnly = argv[4];
    if(const char* e = std::getenv("PIW_MEMORYTEST_LONG")) gLong = std::strcmp(e, "1") == 0;
    const std::vector<Part> parts = {
        {"read", readPart},
        {"write", writePart},
#ifndef _WIN32
        {"series uint16", [](const fs::path& w){ clusterPart(w, "series", "", false); }},
        {"series float32", [](const fs::path& w){ clusterPart(w, "series", "", true); }},
        {"tiles mono", [](const fs::path& w){ clusterPart(w, "tiles", "mono", false); }},
        {"tiles packs", [](const fs::path& w){ clusterPart(w, "tiles", "packs", false); }},
#endif
    };
    int bad = 0;
    std::error_code ec;
    for(const Part& p : parts){
        if(!only.empty() && only != p.name) continue;
        std::printf("[%s]\n", p.name); std::fflush(stdout);
        fs::remove_all(work, ec);
        fs::create_directories(work);
#ifdef _WIN32
        std::set_terminate(terminated);
        p.run(work);
        bad += gFailures > 0;
#else
        const pid_t child = fork();   // this process has no threads yet
        if(child == 0){
            alarm(240);               // a call that hangs
            std::set_terminate(terminated);
            omp_set_num_threads(2);   // the same everywhere, so that OpenMP keeps as many threads after every call
            p.run(work);
            std::fflush(stdout);
            std::exit(gFailures ? 1 : 0);
        }
        int status = 1;
        while(waitpid(child, &status, 0) < 0 && errno == EINTR){}
        if(WIFSIGNALED(status)) std::printf("  FAIL: the part ended by signal %d%s\n", WTERMSIG(status), WTERMSIG(status) == SIGALRM ? " (it took too long: a call hangs)" : "");
        bad += status != 0;
#endif
    }
    fs::remove_all(work, ec);
    std::printf(bad ? "%d PARTS FAILED\n" : "all parts passed\n", bad);
    return bad ? 1 : 0;
}
