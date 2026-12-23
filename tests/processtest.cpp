// Calls of the library that share one process: what one does must not reach into another. Links the core objects like
// apitest, and makes its own data.
//   two plans   : tasks of two series plans of the same shape run at the same time in two threads, staged in memory
//                 (/dev/shm, where the machine has room) and in one shared folder, many times: each finished file holds
//                 its own dataset's voxels; and the same tile of a packs plan twice at once: both calls succeed (Linux
//                 and macOS)
//   stale parts : a task removes from /dev/shm the parts of killed processes, under the names of 1.4.0 too, and
//                 leaves those of running ones and of another container's processes (Linux, when it stages there)
//   setup       : no thread can be started: the calling thread reads the inputs (Linux and macOS)
//   forkomp     : setup in a child of a process that has used OpenMP (a region of its own, a conversion, setup, a worker)
//                 ends (Linux and macOS)
//   usage: processTest <parallelimariswriter> [workdir]
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>
#ifndef _WIN32
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <utime.h>
#include <omp.h>
#endif
#include "parallelimariswriter.h"
#include "parallel.h"
#include "imsutil.h"
#include "zarr.h"
#include "parallelwritezarr.h"

namespace fs = std::filesystem;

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
}

// libgomp keeps a thread's team for its next parallel region, and a child has the team's memory without its threads: a
// region that the forking thread starts there waits for them without end.
static void forkOmpTests(const fs::path& work){
    std::printf("[setup in a child of a process that used OpenMP]\n");
    const fs::path in = work/"forkomp";
    fs::create_directories(in);
    for(int t = 0; t < 2; ++t) writeZarr(in/("CamA_t" + std::to_string(t) + ".zarr"), volume(t));
    auto setup = [&](const std::string& name){
        return run({"setup", in.string(), "CamA", (work/name).string(), "64,64,64", "1,1,1", "--store", "packs"}); };
    check(waitChild(forkFresh([&]{ return setup("forkomp_tiles"); }), 60) == 0, "a plan for the worker");
    const char* const before[] = {"a parallel region of its own", "a conversion", "setup", "a worker"};
    for(int k = 0; k < 4; ++k){
        const std::string wd = "forkomp_wd" + std::to_string(k);
        const int code = waitChild(forkFresh([&]{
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
            if(child == 0) _exit(setup(wd));
            const int inner = waitChild(child, 20);
            return inner == -1 ? 99 : inner;
        }), 60);
        check(code == 0 && fs::exists(work/wd/"manifest.json"), std::string("after ") + before[k] + (code == 99 ? ": it hung" : "") + " (" + std::to_string(code) + ")");
    }
}

static piw::ClusterPlanOptions planOptions(const fs::path& wd, const fs::path& zarrFile){
    piw::ClusterPlanOptions o;
    o.workdir = wd.string();
    o.convert.reader = "zarr"; o.convert.files = {{zarrFile.string()}};
    o.convert.startTime = "2021-03-04 05:06:07";
    return o;
}
static void twoPlansTests(const fs::path& work){
    std::printf("[tasks of two plans in two threads]\n");
    const std::vector<uint16_t> data[2] = {volume(0), volume(1)};
    fs::path in[2];
    for(int s = 0; s < 2; ++s){ in[s] = work/("set" + std::to_string(s) + ".zarr"); writeZarr(in[s], data[s]); }
    const int rounds = 40;
    for(const std::string& stage : {std::string(), (work/"stage").string()}){
        int right = 0, failed = 0, memory = 0;
        for(int r = 0; r < rounds; ++r){
            fs::path wd[2]; piw::Status s[2]; piw::ClusterTaskResult res[2];
            for(int i = 0; i < 2; ++i){
                wd[i] = work/("plan" + std::to_string(i));
                fs::remove_all(wd[i]);
                s[i] = piw::clusterPlan(planOptions(wd[i], in[i]));
            }
            auto task = [&](int i){
                piw::ClusterTaskOptions o; o.numThreads = 1; o.stageDir = stage;
                if(s[i].ok()) s[i] = piw::clusterTask(wd[i].string(), "convert", 0, o, &res[i]); };
            together([&]{ task(0); }, [&]{ task(1); });
            for(int i = 0; i < 2; ++i){
                memory += res[i].memoryStage;
                if(s[i].ok()) s[i] = piw::clusterFinish(wd[i].string(), "");
                if(!s[i].ok()){ if(!failed++) std::printf("  %s\n", s[i].message.c_str()); continue; }
                right += holds(wd[i]/"output.ims", data[i]);
            }
        }
        check(right == 2*rounds, (stage.empty() ? "staged where the task decides (" + std::to_string(memory) + " in memory): "
                                                : std::string("staged in one folder: ")) + std::to_string(right) + " of " + std::to_string(2*rounds) +
              " files hold their own dataset, " + std::to_string(failed) + " failed");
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

static void stalePartTests(const fs::path& work){
#ifdef __linux__
    std::printf("[parts of other processes in /dev/shm]\n");
    const pid_t child = fork();
    if(child == 0) _exit(0);
    int status = 0; waitpid(child, &status, 0);          // a process id that no longer runs
    struct stat ns;
    if(stat("/proc/self/ns/pid", &ns) != 0){ std::printf("  skip: no /proc/self/ns/pid\n"); return; }
    const std::string own = std::to_string((unsigned long long)ns.st_ino), other = std::to_string((unsigned long long)ns.st_ino + 1),
                      dead = "/dev/shm/piw_part_" + std::to_string((long)child), live = "/dev/shm/piw_part_" + std::to_string((long)getpid());
    struct Part { std::string path; bool old, stays; const char* what; };
    const std::vector<Part> parts = {
        {dead + "_t7_c0.ims", false, false, "1.4.0's name, a process that ended"},
        {live + "_t7_c0.ims", false, true, "1.4.0's name, a running process"},
        {dead + "_" + own + "_test_t7_c0.ims.partial", false, false, "a process that ended"},
        {live + "_" + own + "_test_t7_c0.ims", true, true, "a running process, 2 days old"},
        {dead + "_" + other + "_test_t7_c0.ims", false, true, "another container's process"},
        {dead + "_" + other + "_old_t7_c0.ims", true, false, "another container's process, 2 days old"}};
    for(const Part& p : parts){
        std::ofstream(p.path) << "x";
        if(p.old){ struct utimbuf t; t.actime = t.modtime = time(NULL) - 2*86400; utime(p.path.c_str(), &t); }
    }
    writeZarr(work/"stale.zarr", volume(3));
    piw::Status s = piw::clusterPlan(planOptions(work/"stale", work/"stale.zarr"));
    piw::ClusterTaskResult res;
    if(s.ok()) s = piw::clusterTask((work/"stale").string(), "convert", 0, piw::ClusterTaskOptions(), &res);
    check(s.ok(), "a task (" + s.message + ")");
    if(!res.memoryStage) std::printf("  skip: this machine has no room to stage in memory\n");
    else for(const Part& p : parts) check(fs::exists(p.path) == p.stays, std::string(p.what) + ": the part " + (p.stays ? "stays" : "is removed"));
    for(const Part& p : parts) unlink(p.path.c_str());
#else
    (void)work;
#endif
}
#endif

int main(int argc, char** argv){
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_processtest";
    fs::remove_all(work); fs::create_directories(work);
#ifndef _WIN32
    twoPlansTests(work);
    stalePartTests(work);
#endif
#ifndef _WIN32
    setupThreadTests(work);
    forkOmpTests(work);
#endif
    if(gFailures == 0){ std::printf("processtest PASSED\n"); fs::remove_all(work); return 0; }
    std::printf("processtest FAILED (%d checks)\n", gFailures);
    return 1;
}
