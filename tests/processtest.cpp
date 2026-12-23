// Calls of the library that share one process: what one does must not reach into another. Links the core objects like
// apitest, and makes its own data.
//   setup       : no thread can be started: the calling thread reads the inputs (Linux and macOS)
//   forkomp     : setup in a child of a process that has used OpenMP (a region of its own, a conversion, setup, a worker)
//                 ends (Linux and macOS)
//   usage: processTest <parallelimariswriter> [workdir [setup|forkomp]]
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>
#ifndef _WIN32
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <omp.h>
#endif
#include "parallelimariswriter.h"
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

#ifndef _WIN32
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

// The command line in this process
static int run(std::vector<std::string> args){
    args.insert(args.begin(), "parallelimariswriter");
    std::vector<char*> argv;
    for(std::string& a : args) argv.push_back(&a[0]);
    argv.push_back(nullptr);
    return piw::runCli((int)args.size(), argv.data());
}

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

#endif

int main(int argc, char** argv){
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_processtest";
    fs::remove_all(work); fs::create_directories(work);
    const std::string only = argc > 3 ? argv[3] : "";
    auto wanted = [&](const char* name){ return only.empty() || only == name; };
#ifndef _WIN32
    if(wanted("setup")) setupThreadTests(work);
    if(wanted("forkomp")) forkOmpTests(work);
#else
    (void)wanted;
    std::printf("  skip: no fork on Windows\n");
#endif
    if(gFailures == 0){ std::printf("processtest PASSED\n"); fs::remove_all(work); return 0; }
    std::printf("processtest FAILED (%d checks)\n", gFailures);
    return 1;
}
