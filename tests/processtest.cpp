// Calls of the library that share one process: what one does must not reach into another. Links the core objects like
// apitest, and makes its own data.
//   two plans   : tasks of two series plans of the same shape run at the same time in two threads, straight into their
//                 files, staged in memory (/dev/shm, where the machine has room) and in one shared folder, many times: each finished file holds
//                 its own dataset's voxels; and the same tile of a packs plan twice at once: both calls succeed (Linux
//                 and macOS)
//   command     : runCli in 4 threads at once, each with its own options: every plan and file is its own command line's
//   fork        : a child forked while another thread converts gets errors, in place of waiting for ever; one forked
//                 while nothing runs converts; the commands that use no HDF5 run in both and in a callback (Linux and
//                 macOS)
//   signals     : a time-series task through runCli stops at SIGTERM and SIGINT, and puts the process's own handlers
//                 back when it ends, fails or is stopped, and after two at once, but not over one that was set
//                 meanwhile; a signal stops no task that starts after it; monoplace and finish leave them alone;
//                 a stopped task runs when it is started again (Linux and macOS)
//   locale      : with a comma as the decimal point (LC_NUMERIC) the files, read_ims's numbers and the command line's
//                 are the C locale's: a conversion with wavelengths, a float32 series plan, setup's and monoinit's
//                 voxel sizes, linkparts' thumbnail; a plan's numbers with a decimal point of two bytes, and a thread
//                 whose own locale has another point than the process's, too (Linux and macOS). Skipped when no such
//                 locale is installed
//   voxel sizes : 0, inf and NaN are refused by convert, writeVolumes and plans
//   stale parts : a task removes from /dev/shm the parts of killed processes, under the names of 1.4.0 too, and
//                 leaves those of running ones and of another container's processes (Linux, when it stages there)
//   setup       : no thread can be started: the calling thread reads the inputs; an allocation fails, one after the
//                 other: an error, or it goes on (Linux and macOS)
//   forkomp     : in a child of a process that has used OpenMP (a region of its own, a conversion, setup, a worker) setup,
//                 a conversion, worker, monitor and the tasks and the finish of a tile plan and of a time series end, with the right file and
//                 the caller's number of threads, or an error that names the thread that cannot be started (Linux and macOS)
//   forkread    : so do readIms and imsInfo, also after readIms
//   closed      : standard output, standard error, or all three standard descriptors are closed, and something is printed
//                 all the time: the program (not on Windows) and the library's calls write the file of a normal run
//   usage: processTest <parallelimariswriter> [workdir [setup|forkomp|forkread|closed|plans|stale|fork|command|signals|locale|voxels]]
#include <atomic>
#include <clocale>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <fstream>
#include <limits>
#include <new>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
#ifdef _WIN32
#include <io.h>
#else
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#ifdef __linux__
#include <sys/syscall.h>
#endif
#include <sys/wait.h>
#include <unistd.h>
#include <utime.h>
#include <omp.h>
#endif
#include "parallelimariswriter.h"
#include "parallel.h"
#include "imscore.h"
#include "imsutil.h"
#include "numbertext.h"
#include "zarr.h"
#include "parallelwritezarr.h"

namespace fs = std::filesystem;

#ifndef _WIN32
// The allocation after gNewLeft more ones fails, once (< 0: none).
static std::atomic<long> gNewLeft(-1);
// In a sanitizer build the readers' libraries share the C++ runtime: their allocations are left alone (as in memorytest.cpp).
#if defined(__linux__) && (defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__))
extern "C" char __executable_start, etext;
static bool counted(const void* caller){ return caller >= (const void*)&__executable_start && caller < (const void*)&etext; }
#else
static bool counted(const void*){ return true; }
#endif
static void* allocate(std::size_t n, const void* caller){
    return gNewLeft >= 0 && counted(caller) && gNewLeft-- == 0 ? nullptr : std::malloc(n ? n : 1);
}
__attribute__((noinline)) void* operator new(std::size_t n){
    if(void* p = allocate(n, __builtin_return_address(0))) return p;
    throw std::bad_alloc();
}
__attribute__((noinline)) void* operator new(std::size_t n, const std::nothrow_t&) noexcept { return allocate(n, __builtin_return_address(0)); }
__attribute__((noinline)) void operator delete(void* p) noexcept { std::free(p); }
__attribute__((noinline)) void operator delete(void* p, std::size_t) noexcept { std::free(p); }
#endif

static int gFailures = 0;
static bool check(bool ok, const std::string& what){
    if(!ok) ++gFailures;
    std::printf("  %s %s\n", ok ? "ok  " : "FAIL", what.c_str());
    std::fflush(stdout);
    return ok;
}
static std::string native(const fs::path& p){ return fs::path(p).make_preferred().string(); }

static const uint64_t X = 60, Y = 50, Z = 40;
static std::vector<uint16_t> volume(int seed, uint64_t nx = X, uint64_t ny = Y, uint64_t nz = Z){
    std::vector<uint16_t> v(nx*ny*nz);
    for(size_t i = 0; i < v.size(); ++i) v[i] = (uint16_t)((i*(7 + 2*(size_t)seed) + i/97) % 3989 + 1 + (size_t)seed);
    return v;
}
static void writeZarr(const fs::path& path, const std::vector<uint16_t>& buf, uint64_t nx = X, uint64_t ny = Y, uint64_t nz = Z){
    const std::vector<uint64_t> shape = {nx, ny, nz};
    zarr Zw;
    Zw.set_fileName(path.string()); Zw.set_cname("zstd"); Zw.set_clevel(1); Zw.set_order("F");
    Zw.set_chunks({32, 32, 32}); Zw.set_dimension_separator("."); Zw.set_dtype("<u2"); Zw.set_shape(shape);
    Zw.write_zarray();
    Zw.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(Zw, (void*)buf.data(), {0, 0, 0}, shape, shape, 16, false, false, false)){
        std::fprintf(stderr, "Zarr write failed: %s\n", Zw.get_errString().c_str()); std::exit(1); }
}
static bool holds(const fs::path& ims, const std::vector<uint16_t>& v){
    ImsVolumeInfo info;
    const std::vector<uint8_t> b = imsReadVolume(ims, 0, 0, 0, info);
    return b.size() == v.size()*2 && !std::memcmp(b.data(), v.data(), b.size());
}
// Calls aFirst and aSecond in two threads that start together.
template<class A, class B> static void together(A aFirst, B aSecond){
    std::atomic<int> ready(0);
    auto start = [&]{ ++ready; while(ready < 2) std::this_thread::yield(); };
    std::thread t([&]{ start(); aFirst(); });
    start(); aSecond();
    t.join();
}

// The command line in this process
static int run(std::vector<std::string> args){
    args.insert(args.begin(), "parallelimariswriter");
    std::vector<char*> argv;
    for(std::string& a : args) argv.push_back(&a[0]);
    argv.push_back(nullptr);
    return piw::runCli((int)args.size(), argv.data());
}

#ifndef _WIN32
// A child's exit code; -1 when it did not end within aSeconds (it is killed).
static int waitChild(pid_t aChild, double aSeconds){
    int status = 0;
    for(int i = 0; i < (int)(aSeconds*100); ++i){
        if(waitpid(aChild, &status, WNOHANG) == aChild) return WIFEXITED(status) ? WEXITSTATUS(status) : 256 + WTERMSIG(status);
        usleep(10000);
    }
    kill(aChild, SIGKILL); waitpid(aChild, &status, 0);
    return -1;
}

// A child that runs aChild and ends with its code. Forked from a thread of its own, which has no OpenMP team.
template<class F> static pid_t forkFresh(F aChild){
    std::fflush(stdout);
    pid_t child = -1;
    std::thread([&]{ child = fork(); if(child == 0) _exit(aChild()); }).join();
    return child;
}

// The commands that use no HDF5, on the folder of two Zarrs aIn: 0, or which one failed.
static int hdf5FreeSteps(const fs::path& aIn, const fs::path& aWorkdir){
    const std::string wd = aWorkdir.string();
    setenv("PIW_MONITOR_TIMEOUT", "1", 1);
    int failed = 0;
    if(run({"layout", "640", "640", "64"}) != 0) failed = 2;
    else if(run({"setup", aIn.string(), "CamA", wd, "64,64,64", "1,1,1", "--store", "packs"}) != 0) failed = 3;
    else if(run({"monitor", wd}) != 1) failed = 4;      // it gives up after 1 s: no tile is there
    else if(run({"worker", wd, "0", "0", "2"}) != 0) failed = 5;
    unsetenv("PIW_MONITOR_TIMEOUT");
    return failed;
}

// setup reads its inputs in threads of its own: when none can be started, the calling thread reads them all.
static void setupThreadTests(const fs::path& work){
    std::printf("[setup where no thread can be started]\n");
    const fs::path in = work/"setupthreads";
    fs::create_directories(in);
    for(int t = 0; t < 4; ++t) writeZarr(in/("CamA_t" + std::to_string(t) + ".zarr"), volume(t));
    const int code = waitChild(forkFresh([&]{
        omp_set_num_threads(4);
        const struct rlimit none = {0, 0};
        setrlimit(RLIMIT_NPROC, &none);     // Linux counts threads; root has no limit, and there the test checks nothing
        return run({"setup", in.string(), "CamA", (work/"setupthreads_wd").string(), "64,64,64", "1,1,1", "--store", "packs"});
    }), 60);
    check(code == 0 && fs::exists(work/"setupthreads_wd"/"manifest.json"), "it reads alone (" + std::to_string(code) + ")");

    std::printf("[setup that runs out of memory]\n");
    int without = 0, errors = 0, bad = 0;
    for(int k = 0; k < 5000 && without < 5; ++k){     // until 5 runs in a row had no allocation number k
        const std::vector<std::string> args = {"setup", in.string(), "CamA", (work/"setupmemory_wd").string(), "64,64,64", "1,1,1", "--store", "packs"};
        const int end = waitChild(forkFresh([&]{
            if(!std::freopen("/dev/null", "w", stdout) || !std::freopen("/dev/null", "w", stderr)) return 9;
            omp_set_num_threads(4);
            std::vector<std::string> all = args;
            all.insert(all.begin(), "parallelimariswriter");
            std::vector<char*> argv;
            for(std::string& a : all) argv.push_back(&a[0]);
            argv.push_back(nullptr);
            gNewLeft = k;
            const int rc = piw::runCli((int)all.size(), argv.data());
            return gNewLeft >= 0 ? 10 + rc : rc;
        }), 60);
        without = end == 10 ? without + 1 : 0;
        errors += end == 1;
        if(end != 0 && end != 1 && end != 10 && bad++ < 5) std::printf("  allocation %d: %d\n", k, end);
    }
    check(without == 5 && errors > 0 && !bad, "each allocation that fails: " + std::to_string(errors) + " errors, " + std::to_string(bad) + " other ends");
}

static piw::ClusterPlanOptions planOptions(const fs::path& wd, const fs::path& zarrFile){
    piw::ClusterPlanOptions o;
    o.workdir = wd.string();
    o.convert.reader = "zarr"; o.convert.files = {{zarrFile.string()}};
    o.convert.startTime = "2021-03-04 05:06:07";
    return o;
}

// libgomp keeps a thread's team for its next parallel region, and a child has the team's memory without its threads: a
// region that the forking thread starts there waits for them without end.
static void forkOmpTests(const fs::path& work){
    std::printf("[the cluster steps in a child of a process that used OpenMP]\n");
    const fs::path in = work/"forkomp";
    fs::create_directories(in);
    for(int t = 0; t < 2; ++t) writeZarr(in/("CamA_t" + std::to_string(t) + ".zarr"), volume(t));
    auto setup = [&](const std::string& name){
        return run({"setup", in.string(), "CamA", (work/name).string(), "64,64,64", "1,1,1", "--store", "packs"}); };
    check(waitChild(forkFresh([&]{ return setup("forkomp_tiles"); }), 60) == 0, "a plan for the worker");
    // setup, every worker and the merge; then the same steps as tasks of a plan. 0, or the step that failed
    auto steps = [&](const std::string& name){
        const std::string wd = (work/name).string(), out = (work/(name + ".ims")).string();
        if(setup(name)) return 1;
        if(run({"-r", "zarr", "-F", in.string(), "-P", "CamA", "-o", work.string(), "-n", name + "_one", "-v", "1,1,1"})) return 12;
        piw::ClusterPlan plan;
        if(!piw::clusterReadPlan(wd, plan).ok() || plan.stages.empty()) return 2;
        for(size_t r = 0; r < plan.stages.size(); ++r)
            if(run({"worker", wd, std::to_string(r), "0", std::to_string(plan.stages[r].tasks)})) return 3;
        if(run({"monitor", wd, out}) || !holds(out, volume(0))) return 4;
        piw::ClusterPlanOptions o = planOptions(wd + "_plan", in/"CamA_t0.zarr");
        o.kind = "tiles"; o.store = "packs"; for(uint64_t& n : o.tileSize) n = 64;
        if(!piw::clusterPlan(o, &plan).ok()) return 5;
        // each tile with the caller's number of threads; or, where no thread can be started, an error that says which (root
        // and macOS start one all the same)
        size_t lines = 0;
        auto counted3 = [&](const piw::ClusterTaskResult& done){
            for(const std::string& l : done.lines){ ++lines; if(l.find(", 3 threads") == std::string::npos) return false; }
            return true;
        };
        omp_set_num_threads(3);
        piw::ClusterTaskResult first;
        struct rlimit before, none;
        getrlimit(RLIMIT_NPROC, &before);
        none = before; none.rlim_cur = 0;
        setrlimit(RLIMIT_NPROC, &none);
        const piw::Status alone = piw::clusterTask(o.workdir, plan.stages[0].name, 0, piw::ClusterTaskOptions(), &first);
        setrlimit(RLIMIT_NPROC, &before);
        if(!alone.ok() && alone.message.find("made by fork(), and the thread") == std::string::npos) return 9;
        if(!counted3(first)) return 10;
        for(const piw::ClusterStage& s : plan.stages) for(long i = 0; i < s.tasks; ++i){
            piw::ClusterTaskResult done;
            if(!piw::clusterTask(o.workdir, s.name, i, piw::ClusterTaskOptions(), &done).ok()) return 6;
            if(!counted3(done)) return 10;
        }
        if(!lines) return 11;
        omp_set_num_threads(4);
        if(!piw::clusterFinish(o.workdir, "").ok() || !holds(fs::path(o.workdir)/"output.ims", volume(0))) return 7;
        // a time series: its task writes straight into the single file (not with PIW_ENGINE=iw)
        unsetenv("PIW_ENGINE");
        const piw::ClusterPlanOptions series = planOptions(wd + "_series", in/"CamA_t0.zarr");
        piw::ClusterTaskResult straight; piw::ClusterFinishOptions verified; verified.verify = true;
        if(!piw::clusterPlan(series).ok()) return 13;
        if(!piw::clusterTask(series.workdir, "convert", 0, piw::ClusterTaskOptions(), &straight).ok() || !straight.place.ranges || !straight.part.empty()) return 14;
        if(!piw::clusterFinish(series.workdir, "", verified).ok() || !holds(fs::path(series.workdir)/"output.ims", volume(0))) return 15;
        return omp_get_max_threads() == 4 ? 0 : 8;
    };
    const char* const before[] = {"a parallel region of its own", "a conversion", "setup", "a worker"};
    for(int k = 0; k < 4; ++k){
        const std::string wd = "forkomp_wd" + std::to_string(k);
        auto parent = [&]{
            omp_set_num_threads(4);
            int threads = 0, rc = 0;
            if(k == 0){
                #pragma omp parallel num_threads(4) reduction(+:threads)
                threads += 1;
                rc = threads != 4;
            }
            else if(k == 1) rc = run({"-r", "zarr", "-F", in.string(), "-P", "CamA", "-o", work.string(), "-n", "forkomp", "-v", "1,1,1"});
            else if(k == 2) rc = setup("forkomp_host");
            else rc = run({"worker", (work/"forkomp_tiles").string(), "0", "0", "2"});
            if(rc) return 50;
            std::fflush(stdout);
            const pid_t child = fork();
            if(child == 0) _exit(steps(wd));
            const int inner = waitChild(child, 20);
            return inner == -1 ? 99 : inner;
        };
        // in a thread that the child starts: on the thread a fork left, cpp-zarr runs its regions in another thread
        const int code = waitChild(forkFresh([&]{ int rc = 50; std::thread([&]{ rc = parent(); }).join(); return rc; }), 60);
        check(code == 0, std::string("after ") + before[k] + (code == 99 ? ": it hung" : "") + " (" + std::to_string(code) + ")");
    }
}

// The same for reading: after a region of the process's own, a conversion, and a read. The image has several chunks: one
// alone is read without a team.
static void forkReadTests(const fs::path& work){
    std::printf("[reading in a child of a process that used OpenMP]\n");
    const std::string file = (work/"forkread.ims").string();
    fs::create_directories(work/"forkread");
    const uint64_t nx = 300, ny = 280, nz = 80;
    const std::vector<uint16_t> v = volume(3, nx, ny, nz);
    writeZarr(work/"forkread"/"CamA_t0.zarr", v, nx, ny, nz);
    auto convert = [&](const std::string& name){
        return run({"-r", "zarr", "-F", (work/"forkread").string(), "-P", "CamA", "-o", work.string(), "-n", name, "-v", "1,1,1", "-C", "32,32,32"}); };
    check(waitChild(forkFresh([&]{ return convert("forkread"); }), 60) == 0, "the file to read");
    auto readBack = [&]{                        // with 4 threads; 0, or what went wrong
        std::vector<uint16_t> out(v.size());
        const uint64_t start[3] = {0, 0, 0}, end[3] = {nx, ny, nz};
        const int64_t stride[3] = {1, (int64_t)nx, (int64_t)(nx*ny)};
        if(!piw::readIms(file, 0, 0, 0, start, end, piw::DataType::UInt16, out.data(), stride, 4).ok()) return 60;
        if(out != v) return 61;
        piw::ImsInfo info;
        return !piw::imsInfo(file, info, true).ok() ? 62 : info.datasets.empty() || info.datasets[0].chunks < 4 ? 63 : 0;
    };
    const int alone = waitChild(forkFresh([&]{
        const struct rlimit none = {0, 0};
        setrlimit(RLIMIT_NPROC, &none);         // (root has no limit)
        return readBack();
    }), 60);
    check(alone == 0, "it reads where no thread can be started (" + std::to_string(alone) + ")");
    const char* const before[] = {"a parallel region of its own", "a conversion", "a read"};
    for(int k = 0; k < 3; ++k){
        auto parent = [&]{
            omp_set_num_threads(4);
            int threads = 0, rc = 0;
            if(k == 0){
                #pragma omp parallel num_threads(4) reduction(+:threads)
                threads += 1;
                rc = threads != 4;
            }
            else rc = k == 1 ? convert("forkread_host") : readBack();
            if(rc) return 50;
            std::fflush(stdout);
            const pid_t child = fork();
            if(child == 0) _exit(readBack());
            const int inner = waitChild(child, 20);
            return inner == -1 ? 99 : inner;
        };
        const int code = waitChild(forkFresh([&]{ int rc = 50; std::thread([&]{ rc = parent(); }).join(); return rc; }), 60);
        check(code == 0, std::string("after ") + before[k] + (code == 99 ? ": it hung" : "") + " (" + std::to_string(code) + ")");
    }
}

// The manifest as an older version's plan writes it: its tasks stage their parts.
static void asOlderPlan(const fs::path& wd){
    std::stringstream text; text << std::ifstream(wd/"manifest.json").rdbuf();
    std::string b = text.str(); const std::string key = ",\n  \"sidecar\": 2"; const size_t at = b.find(key);
    if(at == std::string::npos){ check(false, "no \"sidecar\" in the manifest"); return; }
    b.erase(at, key.size()); std::ofstream(wd/"manifest.json") << b;
}
static void twoPlansTests(const fs::path& work){
    std::printf("[tasks of two plans in two threads]\n");
    const std::vector<uint16_t> data[2] = {volume(0), volume(1)};
    fs::path in[2];
    for(int s = 0; s < 2; ++s){ in[s] = work/("set" + std::to_string(s) + ".zarr"); writeZarr(in[s], data[s]); }
    const int rounds = 40;
    for(const std::string& way : {std::string("straight into the file"), std::string("staged where the task decides"), std::string("staged in one folder")}){
        const bool older = way == "staged where the task decides";
        const std::string stage = way == "staged in one folder" ? (work/"stage").string() : std::string();
        int right = 0, failed = 0, memory = 0, sameName = 0;
        for(int r = 0; r < rounds; ++r){
            fs::path wd[2]; piw::Status s[2]; piw::ClusterTaskResult res[2];
            for(int i = 0; i < 2; ++i){
                wd[i] = work/("plan" + std::to_string(i));
                fs::remove_all(wd[i]);
                s[i] = piw::clusterPlan(planOptions(wd[i], in[i]));
                if(older && s[i].ok()) asOlderPlan(wd[i]);
            }
            auto task = [&](int i){
                piw::ClusterTaskOptions o; o.numThreads = 1; o.stageDir = stage;
                if(s[i].ok()) s[i] = piw::clusterTask(wd[i].string(), "convert", 0, o, &res[i]); };
            together([&]{ task(0); }, [&]{ task(1); });
            for(int i = 0; i < 2; ++i){
                memory += res[i].memoryStage;
                if(i && s[0].ok() && s[1].ok() && !res[0].part.empty()) sameName += res[0].part == res[1].part;
                if(s[i].ok()) s[i] = piw::clusterFinish(wd[i].string(), "");
                if(!s[i].ok()){ if(!failed++) std::printf("  %s\n", s[i].message.c_str()); continue; }
                right += holds(wd[i]/"output.ims", data[i]);
            }
        }
        check(right == 2*rounds, way + (older ? " (" + std::to_string(memory) + " in memory): " : ": ") + std::to_string(right) + " of " + std::to_string(2*rounds) +
              " files hold their own dataset, " + std::to_string(failed) + " failed");
        check(!sameName, "the two tasks' parts have names of their own (" + std::to_string(sameName) + " times the same)");
    }
    check(fs::is_empty(work/"stage"), "no staged part is left");

    // the same tile twice at once
    int bad = 0;
    for(int r = 0; r < 3*rounds; ++r){
        const fs::path wd = work/"tiles";
        fs::remove_all(wd);
        piw::ClusterPlanOptions o = planOptions(wd, in[0]);
        o.kind = "tiles"; o.store = "packs"; for(uint64_t& n : o.tileSize) n = 64;
        piw::Status s = piw::clusterPlan(o), s1, s2;
        piw::ClusterTaskOptions to; to.numThreads = 1;
        together([&]{ s1 = piw::clusterTask(wd.string(), "level0", 0, to); }, [&]{ s2 = piw::clusterTask(wd.string(), "level0", 0, to); });
        for(const piw::Status& x : {s, s1, s2}) if(!x.ok()){ if(!bad++) std::printf("  %s\n", x.message.c_str()); }
        if(s.ok() && s1.ok() && s2.ok() && r%20 == 0) bad += !piw::clusterFinish(wd.string(), "").ok() || !holds(wd/"output.ims", data[0]);
    }
    check(!bad, "the same tile of a packs plan twice at once: " + std::to_string(bad) + " failures");
}

static void forkTests(const fs::path& work){
    std::printf("[fork]\n");
    const std::vector<uint16_t> data = volume(5);
    writeZarr(work/"fork.zarr", data);
    piw::ConvertOptions o;
    o.reader = "zarr"; o.files = {{(work/"fork.zarr").string()}}; o.numThreads = 2;
    auto options = [&](const char* name){ piw::ConvertOptions c = o; c.outputFile = (work/name).string(); return c; };
    check(piw::convert(options("fork_parent.ims")).ok(), "a conversion before the fork");
    std::fflush(stdout);
    pid_t child = fork();
    if(child == 0) _exit(piw::convert(options("fork_child.ims")).ok() ? 0 : 1);
    int code = waitChild(child, 60);
    check(code == 0 && holds(work/"fork_child.ims", data), "a child forked while nothing runs converts (" + std::to_string(code) + ")");

    const fs::path two = work/"fork_two";
    fs::create_directories(two);
    for(int t = 0; t < 2; ++t) writeZarr(two/("CamA_t" + std::to_string(t) + ".zarr"), volume(t));
    child = forkFresh([&]{          // in a child: a call that locks itself is ended there
        struct Steps { const fs::path &in, wd; int code; } steps = {two, work/"fork_wd_callback", -1};
        piw::Callbacks inCall;
        inCall.user = &steps;
        inCall.progress = [](float, unsigned long long, void* user){ Steps& c = *(Steps*)user; if(c.code < 0) c.code = hdf5FreeSteps(c.in, c.wd); };
        return piw::convert(options("fork_callback.ims"), inCall).ok() ? steps.code : 1;
    });
    code = waitChild(child, 60);
    check(code == 0, "layout, setup, monitor's wait and worker in a conversion's callback" + std::string(code == -1 ? ": locked" : "") + " (" + std::to_string(code) + ")");

    std::atomic<bool> in(false), forked(false);
    piw::Callbacks cb;
    struct Hold { std::atomic<bool>&in, &forked; } hold = {in, forked};
    cb.user = &hold;
    cb.progress = [](float, unsigned long long, void* user){ Hold& h = *(Hold*)user; h.in = true; while(!h.forked) usleep(1000); };
    piw::Status s;
    std::thread t([&]{ s = piw::convert(options("fork_busy.ims"), cb); in = true; });
    while(!in) usleep(1000);
    child = forkFresh([&]{
        piw::ImsInfo info;
        const piw::Status a = piw::convert(options("fork_lost.ims")), b = piw::imsInfo((work/"fork_parent.ims").string(), info);
        if(a.ok() || b.ok()) return 6;
        for(const std::string& m : {a.message, b.message}) if(m.compare(0, 23, "this process was forked")) return 7;
        return hdf5FreeSteps(two, work/"fork_wd_busy");
    });
    code = waitChild(child, 60);
    forked = true; t.join();
    check(code == 0, "a child forked during another thread's conversion: errors that say so, and layout, setup, monitor's wait and worker run" + std::string(code == -1 ? ", but it hung" : "") + " (" + std::to_string(code) + ")");
    check(s.ok() && holds(work/"fork_busy.ims", data), "that conversion ends right");
}

#ifdef __linux__
static bool zombie(pid_t aPid){
    std::ifstream f("/proc/" + std::to_string((long)aPid) + "/stat");
    std::string text; std::getline(f, text);
    const size_t end = text.rfind(')');
    return end != std::string::npos && text.compare(end, 3, ") Z") == 0;
}
#endif
static void stalePartTests(const fs::path& work){
#ifdef __linux__
    std::printf("[parts of other processes in /dev/shm]\n");
    struct stat ns;
    if(stat("/proc/self/ns/pid", &ns) != 0){ std::printf("  skip: no /proc/self/ns/pid\n"); return; }
    const pid_t child = fork();
    if(child == 0) _exit(0);
    int status = 0; waitpid(child, &status, 0);          // a process id that no longer runs
    const pid_t killed = fork();                         // one that was killed and not waited for: a zombie
    if(killed == 0) for(;;) pause();
    kill(killed, SIGKILL);
    siginfo_t info; waitid(P_PID, (id_t)killed, &info, WEXITED | WNOWAIT);
    const pid_t halfGone = fork();                       // one whose first thread has ended (state Z too) and another runs
    if(halfGone == 0){
        std::thread([]{ for(;;) pause(); }).detach();
        syscall(SYS_exit, 0);
    }
    for(int i = 0; i < 1000 && !zombie(halfGone); ++i) usleep(10000);
    check(zombie(killed) && zombie(halfGone) && kill(halfGone, 0) == 0 && waitpid(halfGone, &status, WNOHANG) == 0, "two processes in state Z, one of them running");
    const std::string part = "/dev/shm/piw_part_";
    const std::string own = std::to_string((unsigned long long)ns.st_ino), other = std::to_string((unsigned long long)ns.st_ino + 1),
                      dead = "/dev/shm/piw_part_" + std::to_string((long)child), live = "/dev/shm/piw_part_" + std::to_string((long)getpid());
    struct Part { std::string path; bool old, stays; const char* what; };
    const std::vector<Part> parts = {
        {dead + "_t7_c0.ims", false, false, "1.4.0's name, a process that ended"},
        {live + "_t7_c0.ims", false, true, "1.4.0's name, a running process"},
        {dead + "_" + own + "_test_t7_c0.ims.partial", false, false, "a process that ended"},
        {live + "_" + own + "_test_t7_c0.ims", true, true, "a running process, 2 days old"},
        {part + std::to_string((long)killed) + "_" + own + "_test_t7_c0.ims", false, false, "a killed process that nobody has waited for"},
        {part + std::to_string((long)halfGone) + "_" + own + "_test_t7_c0.ims", false, true, "a running process whose first thread has ended"},
        {dead + "_" + other + "_test_t7_c0.ims", false, true, "another container's process"},
        {dead + "_" + other + "_old_t7_c0.ims", true, false, "another container's process, 2 days old"}};
    for(const Part& p : parts){
        std::ofstream(p.path) << "x";
        if(p.old){ struct utimbuf t; t.actime = t.modtime = time(NULL) - 2*86400; utime(p.path.c_str(), &t); }
    }
    writeZarr(work/"stale.zarr", volume(3));
    piw::Status s = piw::clusterPlan(planOptions(work/"stale", work/"stale.zarr"));
    if(s.ok()) asOlderPlan(work/"stale");
    piw::ClusterTaskResult res;
    if(s.ok()) s = piw::clusterTask((work/"stale").string(), "convert", 0, piw::ClusterTaskOptions(), &res);
    check(s.ok(), "a task (" + s.message + ")");
    if(!res.memoryStage) std::printf("  skip: this machine has no room to stage in memory\n");
    else for(const Part& p : parts) check(fs::exists(p.path) == p.stays, std::string(p.what) + ": the part " + (p.stays ? "stays" : "is removed"));
    for(const Part& p : parts) unlink(p.path.c_str());
    kill(halfGone, SIGKILL); waitpid(halfGone, &status, 0); waitpid(killed, &status, 0);
#else
    (void)work;
#endif
}
#endif

static void commandTests(const fs::path& work){
    std::printf("[runCli in several threads]\n");
    const int NT = 4, plans = 100, files = 5;
    std::vector<std::vector<uint16_t> > data;
    for(int w = 0; w < NT; ++w){
        data.push_back(volume(10 + w, X + 3*w));
        const fs::path dir = work/("cmd" + std::to_string(w));
        fs::create_directories(dir);
        writeZarr(dir/("Cam" + std::to_string(w) + "_t0000.zarr"), data.back(), X + 3*w);
    }
    std::atomic<int> ready(0), bad(0), wrong(0);
    std::vector<std::thread> threads;
    for(int w = 0; w < NT; ++w) threads.push_back(std::thread([&, w]{
        const std::string n = std::to_string(w), dir = native(work/("cmd" + n)), name = "out" + n, wd = native(work/("cmdwd" + n));
        const std::vector<std::string> args = {"-P", "Cam" + n, "-F", dir, "-o", dir, "-n", name, "-r", "zarr", "-v", n + ".5,1,2"};
        std::vector<std::string> plan = {"plan", wd};
        plan.insert(plan.end(), args.begin(), args.end());
        ++ready; while(ready < NT) std::this_thread::yield();
#ifndef _WIN32
        for(int i = 0; i < plans; ++i){
            std::error_code ec; fs::remove_all(wd, ec);
            piw::ClusterPlan p;
            if(run(plan) != 0 || !piw::clusterReadPlan(wd, p).ok()){ ++bad; continue; }
            wrong += p.size[0] != X + 3*(uint64_t)w || fs::path(p.outputFile).filename() != name + ".ims";
        }
#endif
        for(int i = 0; i < files; ++i) if(run(args) != 0) ++bad;
    }));
    for(std::thread& t : threads) t.join();
    for(int w = 0; w < NT; ++w){
        const fs::path ims = work/("cmd" + std::to_string(w))/("out" + std::to_string(w) + ".ims");
        piw::ImsInfo info;
        const bool ok = piw::imsInfo(ims.string(), info).ok() && std::fabs(info.voxelSize[0] - ((float)w + 0.5f)) < 1e-5f;
        wrong += !ok || !holds(ims, data[(size_t)w]);
    }
    check(!bad && !wrong, std::to_string(NT) + " threads x (" + std::to_string(plans) + " plans, " + std::to_string(files) + " conversions): " +
          std::to_string(bad) + " refused, " + std::to_string(wrong) + " with another thread's options");
}

#ifndef _WIN32
// ---- signal handlers ----
static volatile sig_atomic_t gOwn = 0;
static void ownHandler(int, siginfo_t*, void*){ gOwn = gOwn + 1; }
static bool ownHandlers(){
    for(const int s : {SIGTERM, SIGINT}){
        struct sigaction a;
        if(sigaction(s, nullptr, &a) != 0 || !(a.sa_flags & SA_SIGINFO) || a.sa_sigaction != ownHandler) return false;
    }
    const int before = gOwn;
    raise(SIGINT); raise(SIGTERM);
    return gOwn == before + 2;
}
static void signalTests(const fs::path& work){
    std::printf("[signal handlers of the process]\n");
    struct sigaction a, old[2];
    std::memset(&a, 0, sizeof a); a.sa_sigaction = ownHandler; a.sa_flags = SA_SIGINFO; sigemptyset(&a.sa_mask);
    sigaction(SIGTERM, &a, &old[0]); sigaction(SIGINT, &a, &old[1]);
    const uint64_t n = 300;
    const std::vector<uint16_t> data = volume(20, n, n, n/2);
    writeZarr(work/"sig.zarr", data, n, n, n/2);
    std::string wd[5];
    for(int i = 0; i < 5; ++i){
        wd[i] = (work/("sig" + std::to_string(i))).string();
        check(piw::clusterPlan(planOptions(wd[i], work/"sig.zarr")).ok(), "a plan");
    }
    check(run({"task", wd[0], "convert", "0", "--threads", "2"}) == 0 && ownHandlers(), "the handlers after a task");
    check(run({"task", wd[0], "convert", "7"}) == 1 && ownHandlers(), "... after one that fails");
    check(run({"finish", wd[0]}) == 0 && ownHandlers(), "... after finish");
    const std::string mono = (work/"sigmono").string(), part = (work/"sig0"/"output.ims").string();
    check(run({"monoinit", mono, "1", "1", "1,1,1"}) == 0 && run({"monoplace", mono, "0", "0", part}) == 0 && ownHandlers(), "... after monoplace");
    for(const int sig : {SIGTERM, SIGINT}){
        // the signal, as soon as the task has set its handler
        std::atomic<bool> done(false);
        const int before = gOwn;
        std::thread t([&]{
            struct sigaction now;
            while(!done && sigaction(sig, nullptr, &now) == 0 && (now.sa_flags & SA_SIGINFO)) std::this_thread::yield();
            if(!done) kill(getpid(), sig);
        });
        const int rc = run({"task", wd[1], "convert", "0", "--threads", "1"});
        done = true; t.join();
        check(rc == 1 && gOwn == before && ownHandlers(), "a signal stops a task, and the handlers are back (exit " + std::to_string(rc) + ")");
    }
    int rc[2] = {-1, -1};
    {
        // a signal stops the task that runs, not one that starts while the first one still ends
        const auto ours = []{ struct sigaction now; return sigaction(SIGINT, nullptr, &now) == 0 && now.sa_sigaction != ownHandler; };
        std::atomic<bool> done(false);
        std::thread t([&]{ rc[0] = run({"task", wd[3], "convert", "0", "--threads", "1"}); done = true; });
        while(!done && !ours()) std::this_thread::yield();
        if(ours()) raise(SIGINT);
        rc[1] = run({"task", wd[4], "convert", "0", "--threads", "1"});
        t.join();
        check(rc[0] == 1 && rc[1] == 0 && ownHandlers(), "a signal stops the running task and not the next one (exit " + std::to_string(rc[0]) + ", " + std::to_string(rc[1]) + ")");
        // a handler that the host sets while a task runs stays
        done = false;
        std::thread u([&]{ rc[0] = run({"task", wd[3], "convert", "0", "--threads", "1"}); done = true; });
        while(!done && !ours()) std::this_thread::yield();
        const bool during = ours();
        signal(SIGINT, SIG_IGN);
        u.join();
        struct sigaction now;
        check(rc[0] == 0 && during && sigaction(SIGINT, nullptr, &now) == 0 && now.sa_handler == SIG_IGN, "a handler set while a task runs stays");
        sigaction(SIGINT, &a, nullptr);
    }
    together([&]{ rc[0] = run({"task", wd[1], "convert", "0", "--threads", "1"}); }, [&]{ rc[1] = run({"task", wd[2], "convert", "0", "--threads", "1"}); });
    check(!rc[0] && !rc[1] && ownHandlers(), "... after two tasks at once, one of them the stopped one, run again");
    check(run({"finish", wd[1]}) == 0 && [&]{ ImsVolumeInfo i; const std::vector<uint8_t> b = imsReadVolume(work/"sig1"/"output.ims", 0, 0, 0, i);
              return b.size() == data.size()*2 && !std::memcmp(b.data(), data.data(), b.size()); }(), "the stopped task's file holds its voxels");
    sigaction(SIGTERM, &old[0], nullptr); sigaction(SIGINT, &old[1], nullptr);
}
#endif

// ---- LC_NUMERIC with a comma ----
static bool commaLocale(){
    for(const char* n : {"de_DE.UTF-8", "de_DE.utf8", "de_DE", "fr_FR.UTF-8", "fr_FR.utf8", "es_ES.UTF-8", "it_IT.UTF-8", "nl_NL.UTF-8", "German_Germany.1252"}){
        const char* set = std::setlocale(LC_NUMERIC, n);
        if(set && !std::strcmp(localeconv()->decimal_point, ",")){ std::printf("  LC_NUMERIC %s\n", n); return true; }
    }
    std::setlocale(LC_NUMERIC, "C");
    return false;
}
static std::string fileText(const fs::path& p){
    std::string b; FILE* f = std::fopen(p.string().c_str(), "rb"); if(!f) return b;
    char buf[4096]; size_t n; while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
    std::fclose(f); return b;
}
static std::string firstDifference(const ImsCompareReport& r){
    return !r.error.empty() ? r.error : !r.differences.empty() ? r.differences[0] : !r.thumbnail.empty() ? r.thumbnail[0] : "";
}
static bool same(const fs::path& a, const fs::path& b, const std::string& what){
    ImsCompareReport r;
    const bool ok = imsCompare(a, b, r);
    return check(ok, what + " " + firstDifference(r));
}
#ifndef _WIN32
// A decimal point of two bytes: the manifests' numbers (a series plan's, monoinit's) are read whole.
static void longPointTests(const fs::path& work){
    std::printf("[a decimal point of two bytes]\n");
    const char* found = nullptr;
    for(const char* n : {"ps_AF.UTF-8", "ps_AF", "fa_IR.UTF-8", "fa_IR"})
        if(std::setlocale(LC_NUMERIC, n) && std::strlen(std::localeconv()->decimal_point) > 1){ found = n; break; }
    if(!found){ std::setlocale(LC_NUMERIC, "C"); std::printf("  skip: no such locale is installed\n"); return; }
    std::setlocale(LC_NUMERIC, "C");
    writeZarr(work/"long.zarr", volume(8));
    std::setlocale(LC_NUMERIC, found);
    piw::ClusterPlanOptions o = planOptions(work/"long_wd", work/"long.zarr");
    o.convert.voxelSize[0] = 0.5f; o.convert.voxelSize[1] = 0.25f; o.convert.voxelSize[2] = 1.5f;
    piw::Status s = piw::clusterPlan(o);
    if(s.ok()) s = piw::clusterTask(o.workdir, "convert", 0, piw::ClusterTaskOptions());
    if(s.ok()) s = piw::clusterFinish(o.workdir, "");
    piw::ImsInfo info;
    if(s.ok()) s = piw::imsInfo((work/"long_wd"/"output.ims").string(), info);
    const std::string mono = (work/"long_mono").string();
    const bool placed = s.ok() && run({"monoinit", mono, "1", "1", "0.5,0.25,1.5"}) == 0 &&
                        run({"monoplace", mono, "0", "0", (work/"long_wd"/"output.ims").string()}) == 0;
    std::setlocale(LC_NUMERIC, "C");
    check(s.ok() && info.voxelSize[0] == 0.5f && info.voxelSize[1] == 0.25f && info.voxelSize[2] == 1.5f, std::string("a series plan under ") + found + " (" + s.message + ")");
    check(placed, "monoinit and monoplace");
}
#endif
// A manifest's voxel size 0.5,0.25,1.5 read by the JSON parser and by numbertext, which must agree on the decimal point.
static void manifestNumbers(const std::string& text, const std::string& what){
    float parser[3] = {0, 0, 0}, own[3] = {0, 0, 0};
    try{
        nlohmann::json j; imscore::parseJson(std::vector<uint8_t>(text.begin(), text.end()), j);
        for(int i = 0; i < 3; ++i) parser[i] = j.at("voxel").at(i).get<float>();
    }catch(const std::exception& e){ check(false, what + "the manifest is read: " + e.what()); return; }
    const size_t at = text.find('[', text.find("\"voxel\""));
    const int n = at == std::string::npos ? 0 : numbertext::toFloats(text.c_str() + at + 1, ',', own, 3);
    check(parser[0] == 0.5f && parser[1] == 0.25f && parser[2] == 1.5f, what + "the JSON parser reads the manifest's voxel size");
    check(n == 3 && own[0] == 0.5f && own[1] == 0.25f && own[2] == 1.5f, what + "numbertext reads the manifest's voxel size");
#ifndef _WIN32
    // On macOS strtod does not follow the thread's locale, on Linux it does: only this shows there that a point of one
    // byte is left to the parser.
    const numbertext::PointLocale point;
    check(uselocale((locale_t)0) == LC_GLOBAL_LOCALE, what + "the thread keeps the process's locale");
#endif
}

#ifndef _WIN32
// A thread with a locale of its own (uselocale), whose decimal point is another than the process's: on macOS localeconv
// tells the thread's and strtod takes the process's. o: a conversion of small float32 values, whose ColorRange is computed
// from the limits' texts; plain: its file when both have a point. comma: the name of a locale with a comma.
static void threadLocaleTests(piw::WriteOptions o, const std::vector<piw::Volume>& volumes, const fs::path& plain, const std::string& comma, const fs::path& work){
    for(const bool own : {true, false}){   // the thread's comma in a process with a point, and the other way round
        const std::string what = own ? "a thread's own comma: " : "a thread's own point: ";
        std::setlocale(LC_NUMERIC, own ? "C" : comma.c_str());
        o.outputFile = native(work/(own ? "loc_thread_comma.ims" : "loc_thread_point.ims"));
        double d = 0; float f[2] = {0, 0}, j[2] = {0, 0}; double clean = 0, exact = 0; int n = 0; std::string text, fixed, error; bool kept = false; piw::Status s;
        std::thread([&]{
            const locale_t mine = newlocale(LC_ALL_MASK, own ? comma.c_str() : "C", (locale_t)0);
            if(!mine){ error = "no locale for the thread"; return; }
            uselocale(mine);
            d = numbertext::toDouble("0.0117");
            n = numbertext::toFloats("0.0117 0.25", ' ', f, 2);
            text = numbertext::format("%.4g", 0.0117);
            fixed = imscore::fstr(0.0117f, 4);
            clean = imscore::voxClean(0.0117f);
            exact = imscore::floatExact(0.0117f);
            try{
                const std::string b = "[0.0117, 0.25]";
                nlohmann::json a; imscore::parseJson(std::vector<uint8_t>(b.begin(), b.end()), a);
                for(int i = 0; i < 2; ++i) j[i] = a.at(i).get<float>();
            }catch(const std::exception& e){ error = e.what(); }
            s = piw::writeVolumes(o, volumes);
            kept = uselocale((locale_t)0) == mine;
            uselocale(LC_GLOBAL_LOCALE);
            freelocale(mine);
        }).join();
        std::setlocale(LC_NUMERIC, "C");
        check(d == 0.0117 && n == 2 && f[0] == 0.0117f && f[1] == 0.25f, what + "numbertext reads 0.0117 as " + std::to_string(d) + ", " + std::to_string(f[0]));
        check(text == "0.0117", what + "numbertext writes 0.0117 as " + text);
        check(fixed == "0.0117", what + "the attributes' text of 0.0117 is " + fixed);
        check(clean == 0.0117 && (float)exact == 0.0117f, what + "a voxel size of 0.0117 is " + std::to_string(clean) + ", " + std::to_string(exact) + " in a manifest");
        check(error.empty() && j[0] == 0.0117f && j[1] == 0.25f, what + "the JSON parser reads 0.0117 as " + std::to_string(j[0]) + " " + error);
        check(kept, what + "the thread keeps its locale");
        check(s.ok(), what + "a float32 file of 0 to 1 " + s.message);
        if(s.ok()) same(plain, o.outputFile, what + "... is that of a point");
    }
}
#endif

static void localeTests(const fs::path& work){
    std::printf("[a decimal comma]\n");
    if(!commaLocale()){ std::printf("  skip: no locale with a decimal comma is installed\n"); return; }
#ifndef _WIN32
    const std::string comma = std::setlocale(LC_NUMERIC, nullptr);
#endif
    std::setlocale(LC_NUMERIC, "C");
    const fs::path dir = work/"loc"; fs::create_directories(dir);
    writeZarr(dir/"CamA_t0000.zarr", volume(7));
    std::vector<float> f(X*Y*Z);
    for(size_t i = 0; i < f.size(); ++i) f[i] = (float)(i%977)*0.37f + 0.125f;
    std::vector<float> small(f.size() + 1);
    for(size_t i = 0; i < small.size(); ++i) small[i] = (float)(i%977)/1000.0f + 0.0125f;
    std::string texts[2][3];
    // For linkparts: two channels' parts. The thumbnail's shape comes from their extents, all below 1, and its values
    // from their ColorRange.
    const fs::path link = work/"loc_link";
    writeZarr(dir/"CamB_t0000.zarr", volume(9));
    bool parts = run({"setup", native(dir), "CamA,CamB", native(link), "64,64,64", "0.0033,0.0047,0.0111", "--store", "packs"}) == 0;
    fs::create_directories(link/"parts");
    for(int c = 0; c < 2; ++c){
        const std::vector<uint16_t> data = volume(c ? 9 : 7);
        piw::WriteOptions o; piw::Volume v;
        o.outputFile = native(link/"parts"/("part_t0_c" + std::to_string(c) + ".ims")); o.dataType = piw::DataType::UInt16;
        o.size[0] = X; o.size[1] = Y; o.size[2] = Z; o.voxelSize[0] = 0.0033f; o.voxelSize[1] = 0.0047f; o.voxelSize[2] = 0.0111f;
        v.data = data.data(); v.stride[0] = 1; v.stride[1] = X; v.stride[2] = X*Y;
        parts = piw::writeVolumes(o, {v}).ok() && parts;
    }
    check(parts, "setup and the parts for linkparts");
    for(int k = 0; k < 2; ++k){
        if(k) commaLocale();
        const std::string n = k ? "comma" : "point";
        const char* what = k ? "a comma: " : "a point: ";
        const std::vector<std::string> meta = {"--start-time", "2021-03-04 05:06:07.250", "--emission", "488.5"};
        std::vector<std::string> a = {"-P", "CamA", "-F", native(dir), "-o", native(work/("loc_" + n)), "-n", "u16", "-r", "zarr", "-v", "0.5,0.25,1.5"};
        a.insert(a.end(), meta.begin(), meta.end());
        check(run(a) == 0, std::string(what) + "a conversion with -v 0.5,0.25,1.5");
        piw::ImsInfo info;
        const fs::path u16 = work/("loc_" + n)/"u16.ims";
        check(piw::imsInfo(u16.string(), info).ok() && info.voxelSize[0] == 0.5f && info.voxelSize[1] == 0.25f && info.voxelSize[2] == 1.5f,
              std::string(what) + "imsInfo's voxel size " + std::to_string(info.voxelSize[0]) + " " + std::to_string(info.voxelSize[2]));
        check(imsReadAttribute(u16, "/DataSetInfo/Channel 0", "LSMEmissionWavelength").value_or("") == "488.5", std::string(what) + "the wavelength 488.5 in the file");

        piw::WriteOptions o; piw::Volume v;
        o.outputFile = native(work/("loc_f32_" + n + ".ims")); o.dataType = piw::DataType::Float32; o.startTime = "2021-03-04 05:06:07";
        o.size[0] = X; o.size[1] = Y; o.size[2] = Z; o.voxelSize[0] = 0.37f; o.voxelSize[1] = o.voxelSize[2] = 1;
        v.data = f.data(); v.stride[0] = 1; v.stride[1] = X; v.stride[2] = X*Y;
        check(piw::writeVolumes(o, {v}).ok(), std::string(what) + "a float32 file");

        // two time points of small values: their ColorRange is computed from the limits as the file has them
        piw::WriteOptions two = o;
        two.outputFile = native(work/("loc_small_" + n + ".ims")); two.timepoints = 2;
        piw::Volume a0 = v, a1 = v;
        a0.data = small.data(); a1.data = small.data() + 1;
        check(piw::writeVolumes(two, {a0, a1}).ok(), std::string(what) + "a float32 file of 0 to 1");
#ifndef _WIN32
        if(!k) threadLocaleTests(two, {a0, a1}, work/"loc_small_point.ims", comma, work);
#endif

        std::vector<std::string> s = {"setup", native(dir), "CamA", native(work/("loc_wd_" + n)), "64,64,64", "0.5,0.25,1.5", "--store", "packs"};
        s.insert(s.end(), meta.begin(), meta.end());
        check(run(s) == 0, std::string(what) + "setup with the voxel size 0.5,0.25,1.5");
        texts[k][0] = fileText(work/("loc_wd_" + n)/"manifest.json");
        manifestNumbers(texts[k][0], what);
        check(run({"linkparts", native(link), native(link/(n + ".ims")), "parts"}) == 0, std::string(what) + "linkparts");
#ifndef _WIN32
        const std::string wd = (work/("loc_mono_" + n)).string(), out = (work/("loc_series_" + n + ".ims")).string();
        check(run({"monoinit", wd, "1", "1", "0.37,1,1", "--start-time", "2021-03-04 05:06:07"}) == 0, std::string(what) + "monoinit with the voxel size 0.37,1,1");
        texts[k][1] = fileText(fs::path(wd)/"manifest.json");
        const bool placed = run({"monoplace", wd, "0", "0", o.outputFile}) == 0 && run({"monofinish", wd, out}) == 0;
        check(placed, std::string(what) + "a float32 part is placed and finished");
        if(placed) same(o.outputFile, out, std::string(what) + "... and is its own file");
#endif
    }
    same(work/"loc_point"/"u16.ims", work/"loc_comma"/"u16.ims", "the conversions' files are the same");
    same(work/"loc_f32_point.ims", work/"loc_f32_comma.ims", "the float32 files are the same");
    same(work/"loc_small_point.ims", work/"loc_small_comma.ims", "the float32 files of 0 to 1 are the same");
    same(link/"point.ims", link/"comma.ims", "linkparts' files are the same, with their thumbnails");
    check(texts[0][0] == texts[1][0] && !texts[0][0].empty(), "setup's manifests are the same");
    check(texts[0][1] == texts[1][1], "monoinit's manifests are the same");
    std::setlocale(LC_NUMERIC, "C");
}

static void voxelSizeTests(const fs::path& work){
    std::printf("[voxel sizes]\n");
    const std::vector<uint16_t> data = volume(6);
    writeZarr(work/"vox.zarr", data);
    for(const float bad : {0.0f, -1.0f, std::numeric_limits<float>::infinity(), std::numeric_limits<float>::quiet_NaN()}){
        piw::ConvertOptions c; c.reader = "zarr"; c.files = {{(work/"vox.zarr").string()}}; c.outputFile = native(work/"vox.ims"); c.voxelSize[1] = bad;
        piw::WriteOptions w; w.outputFile = c.outputFile; w.dataType = piw::DataType::UInt16; w.size[0] = X; w.size[1] = Y; w.size[2] = Z; w.voxelSize[2] = bad;
        piw::Volume v; v.data = data.data(); v.stride[0] = 1; v.stride[1] = X; v.stride[2] = X*Y;
        const piw::Status a = piw::convert(c), b = piw::writeVolumes(w, {v});
#ifndef _WIN32
        for(const char* kind : {"series", "tiles"}){
            piw::ClusterPlanOptions p = planOptions(work/"vox_wd", work/"vox.zarr");
            p.kind = kind; p.convert.voxelSize[0] = bad; for(uint64_t& n : p.tileSize) n = 64;
            const piw::Status s = piw::clusterPlan(p);
            check(s.code == piw::Code::InvalidArgument && s.message.find("Voxel sizes") != std::string::npos && !fs::exists(work/"vox_wd"/"manifest.json"),
                  std::string("a ") + kind + " plan with the voxel size " + std::to_string(bad) + " is refused (" + s.message + ")");
        }
#endif
        check(a.code == piw::Code::InvalidArgument && b.code == piw::Code::InvalidArgument && !fs::exists(work/"vox.ims"), "a voxel size of " + std::to_string(bad) + " is refused");
    }
}

// ---- closed standard descriptors ----
#ifdef _WIN32
static int fdDup(int fd){ return _dup(fd); }
static void fdDup2(int from, int to){ _dup2(from, to); }
static void fdClose(int fd){ _close(fd); }
static void fdWrite(int fd, const char* text, unsigned n){ if(_write(fd, text, n) < 0) return; }
#else
static int fdDup(int fd){ return dup(fd); }
static void fdDup2(int from, int to){ dup2(from, to); }
static void fdClose(int fd){ close(fd); }
static void fdWrite(int fd, const char* text, unsigned n){ if(write(fd, text, n) < 0) return; }
#endif
// call in a process where the descriptors of aMask (1: 0, 2: 1, 4: 2) are closed, while a thread prints to those of 1 and 2.
template<class F> static piw::Status withClosed(int aMask, F call){
    std::fflush(stdout); std::fflush(stderr);
    int saved[3];
    for(int fd = 0; fd < 3; ++fd) saved[fd] = fdDup(fd);
    for(int fd = 0; fd < 3; ++fd) if(aMask >> fd & 1) fdClose(fd);
    std::atomic<bool> done(false);
    std::thread host([&]{
        const char text[] = "what the host program prints meanwhile\n";
        while(!done){
            for(int fd = 1; fd < 3; ++fd) if(aMask >> fd & 1) fdWrite(fd, text, sizeof(text) - 1);
            std::this_thread::sleep_for(std::chrono::microseconds(20));
        }
    });
    const piw::Status s = call();
    done = true; host.join();
    std::fflush(stdout); std::fflush(stderr);
    for(int fd = 0; fd < 3; ++fd){ fdDup2(saved[fd], fd); fdClose(saved[fd]); }
    return s;
}
static void closedTests(const fs::path& work, const std::string& program){
    std::printf("[closed standard descriptors]\n");
    const int NC = 2, NT = 12;
    const uint64_t nx = 120, ny = 150, nz = 40;
    const fs::path in = work/"closed";
    fs::create_directories(in);
    std::vector<std::vector<uint16_t> > data;
    piw::ConvertOptions o;
    o.reader = "zarr"; o.startTime = "2021-03-04 05:06:07"; o.files.resize(NC); o.channelNames = {"Cam0", "Cam1"};
    for(int c = 0; c < NC; ++c) for(int t = 0; t < NT; ++t){
        data.push_back(volume(c*NT + t, nx, ny, nz));
        const fs::path p = in/("Cam" + std::to_string(c) + "_t" + std::to_string(10 + t) + ".zarr");
        writeZarr(p, data.back(), nx, ny, nz);
        o.files[c].push_back(p.string());
    }
    const fs::path ref = work/"closed_ref.ims", out = work/"closed_out.ims";
    o.outputFile = ref.string();
    check(piw::convert(o).ok(), "the file of a normal run");
    o.outputFile = out.string();
    piw::WriteOptions wo;
    wo.outputFile = out.string(); wo.size[0] = nx; wo.size[1] = ny; wo.size[2] = nz; wo.channels = NC; wo.timepoints = NT;
    wo.startTime = o.startTime;
    std::vector<piw::Volume> volumes((size_t)NC*NT);
    for(size_t i = 0; i < volumes.size(); ++i){
        volumes[i].data = data[i].data();
        volumes[i].stride[0] = 1; volumes[i].stride[1] = (int64_t)nx; volumes[i].stride[2] = (int64_t)(nx*ny);
    }
    const fs::path writeRef = work/"closed_write_ref.ims";
    piw::WriteOptions wr = wo; wr.outputFile = writeRef.string();
    check(piw::writeVolumes(wr, volumes).ok(), "the file of a normal write");
    auto same = [&](const fs::path& normal, const std::string& what, bool ok, const std::string& message){
        ImsCompareReport r, deep;
        std::string why = ok ? "" : ": " + message;
        if(ok && !imsCompare(normal, out, r)) why = ": " + (!r.error.empty() ? r.error : !r.differences.empty() ? r.differences[0] : "another thumbnail");
        else if(ok && !imsDeepCheck(out, deep)) why = ": " + (deep.differences.empty() ? deep.error : deep.differences[0]);
        check(why.empty(), what + why);
        std::error_code ec; fs::remove(out, ec);
    };
#ifndef _WIN32
    // the steps that only the command line has
    const fs::path stepsRef = work/"closed_steps_ref.ims";
    const std::string stepsDir = (work/"closed_steps").string();
    auto steps = [&](const fs::path& file, const std::function<bool(const std::vector<std::string>&)>& one){
        fs::remove_all(stepsDir);
        piw::ClusterPlan plan;
        bool ok = one({"setup", in.string(), "Cam0,Cam1", stepsDir, "128,128,128", "1,1,1", "--store", "packs"});
        ok = ok && piw::clusterReadPlan(stepsDir, plan).ok();
        for(size_t l = 0; ok && l < plan.stages.size(); ++l) ok = one({"worker", stepsDir, std::to_string(l), "0", std::to_string(plan.stages[l].tasks)});
        return ok && one({"monitor", stepsDir, file.string()});
    };
    check(steps(stepsRef, [](const std::vector<std::string>& a){ return run(a) == 0; }), "the file of normal steps");
#endif
    const struct { int mask; const char* what; const char* shell; } ways[] = {
        {2, "1 closed", ">&-"}, {4, "2 closed", "2>&-"}, {7, "0 to 2 closed", "<&- >&- 2>&-"}};
    for(const auto& w : ways){
        const std::string is = std::string(w.what) + ", ";
        piw::Status s = withClosed(w.mask, [&]{ return piw::convert(o); });
        same(ref, is + "convert", s.ok(), s.message);
        s = withClosed(w.mask, [&]{ return piw::writeVolumes(wo, volumes); });
        same(writeRef, is + "writeVolumes", s.ok(), s.message);
#ifndef _WIN32
        for(const char* kind : {"series", "mono", "packs"}){
            piw::ClusterPlanOptions p;
            const fs::path wd = work/"closed_wd";
            fs::remove_all(wd);
            p.workdir = wd.string(); p.convert = o;
            if(std::string(kind) != "series"){ p.kind = "tiles"; p.store = kind; for(uint64_t& n : p.tileSize) n = 128; }
            piw::ClusterPlan plan;
            s = withClosed(w.mask, [&]{ return piw::clusterPlan(p, &plan); });
            for(const piw::ClusterStage& stage : plan.stages) for(long i = 0; s.ok() && i < stage.tasks; ++i)
                s = withClosed(w.mask, [&]{ return piw::clusterTask(p.workdir, stage.name, i); });
            // the tasks of the series write straight into the single file (not with PIW_ENGINE=iw): their sidecars are of version 2
            const char* const engine = std::getenv("PIW_ENGINE");
            if(s.ok() && std::string(kind) == "series" && !(engine && !std::strcmp(engine, "iw"))){
                int straight = 0;
                for(const auto& e : fs::recursive_directory_iterator(wd)) if(e.path().extension() == ".idx"){
                    std::ifstream f(e.path(), std::ios::binary);
                    char head[12] = {}; uint32_t version = 0;
                    f.read(head, sizeof(head)); std::memcpy(&version, head + 8, 4);
                    straight += version == 2;
                }
                check(straight == NC*NT, is + std::to_string(straight) + " of the series' tasks wrote straight into the single file");
            }
            if(s.ok()) s = withClosed(w.mask, [&]{ return piw::clusterFinish(p.workdir, out.string()); });
            same(ref, is + "the tasks and the finish of a plan, " + kind, s.ok(), s.message);
        }
        // the program, which prints to them itself
        setenv("PIW_TIMING", "1", 1);
        auto shell = [&](const std::string& args){
            return std::system(("'" + program + "' " + args + (w.mask & 2 ? "" : " >/dev/null") + (w.mask & 4 ? "" : " 2>/dev/null") + " " + w.shell).c_str()) == 0; };
        const std::string inputs = " -r zarr -F '" + in.string() + "' -P Cam0,Cam1 -o '" + work.string() + "' -n closed_out --start-time '" + o.startTime + "'";
        for(int i = 0; i < 3; ++i) same(ref, is + "the program", shell(inputs), "it failed");
        const std::string wd = "'" + (work/"closed_wd").string() + "'";
        fs::remove_all(work/"closed_wd");
        bool ok = shell("plan " + wd + inputs);
        for(int i = 0; ok && i < NC*NT; ++i) ok = shell("task " + wd + " convert " + std::to_string(i));
        same(ref, is + "the program's plan, tasks and finish", ok && shell("finish " + wd + " --verify"), "a step failed");
        ok = steps(out, [&](const std::vector<std::string>& a){
            std::string line;
            for(const std::string& x : a) line += " '" + x + "'";
            return shell(line);
        });
        same(stepsRef, is + "the program's setup, workers and monitor", ok, "a step failed");
        unsetenv("PIW_TIMING");
        ok = steps(out, [&](const std::vector<std::string>& a){
            return withClosed(w.mask, [&]{ return run(a) == 0 ? piw::Status() : piw::Status(piw::Code::Internal, ""); }).ok(); });
        same(stepsRef, is + "runCli's setup, workers and monitor", ok, "a step failed");
#endif
    }
}

int main(int argc, char** argv){
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_processtest";
    fs::remove_all(work); fs::create_directories(work);
    const std::string only = argc > 3 ? argv[3] : "";
    auto wanted = [&](const char* name){ return only.empty() || only == name; };
#ifndef _WIN32
    if(wanted("plans")) twoPlansTests(work);
    if(wanted("stale")) stalePartTests(work);
    if(wanted("fork")) forkTests(work);
#endif
    if(wanted("command")) commandTests(work);
#ifndef _WIN32
    if(wanted("signals")) signalTests(work);
#endif
    if(wanted("locale")) localeTests(work);
#ifndef _WIN32
    if(wanted("locale")) longPointTests(work);
#endif
    if(wanted("voxels")) voxelSizeTests(work);
    if(wanted("closed")) closedTests(work, argv[1]);
#ifndef _WIN32
    if(wanted("setup")) setupThreadTests(work);
    if(wanted("forkomp")) forkOmpTests(work);
    if(wanted("forkread")) forkReadTests(work);
#endif
    if(gFailures == 0){ std::printf("processtest PASSED\n"); fs::remove_all(work); return 0; }
    std::printf("processtest FAILED (%d checks)\n", gFailures);
    return 1;
}
