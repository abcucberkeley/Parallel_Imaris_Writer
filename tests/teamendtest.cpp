// The OpenMP threads of a thread that ends are gone before libgomp frees what they share (src/teamend.h; macOS only, no
// other system builds this test). Waiting for the crash that this avoids would take many runs, so the test looks at the
// threads in between: a thread_local made before the call is destroyed after the library's and before the pthread keys, of
// which libgomp's is one. Without the library's part the team still waits there for its next region.
//   convert     : a thread that converts, twice, and one that runs a tile task of a plan
//   forked tile : a tile task in a child made by fork(), which runs in a thread of the library's own
//   forked exit : a child made by a thread that has converted, which converts and ends with exit(): that thread has a team
//                 without its threads, and must not wait for them; then the same from the main thread
//   usage: teamEndTest <parallelimariswriter (not used)> [workdir]
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <string>
#include <thread>
#include <vector>
#include <dlfcn.h>
#include <mach/mach.h>
#include <omp.h>
#include <pthread.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#include "parallelimariswriter.h"
#include "parallel.h"
#include "zarr.h"
#include "parallelwritezarr.h"

namespace fs = std::filesystem;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    if(!ok) ++gFailures;
    std::printf("  %s %s\n", ok ? "ok  " : "FAIL", what.c_str());
    std::fflush(stdout);
}

// This process's threads
static int threadCount(){
    thread_act_array_t list; mach_msg_type_number_t n = 0;
    if(task_threads(mach_task_self(), &list, &n) != KERN_SUCCESS){ std::printf("FAIL: task_threads\n"); std::exit(2); }
    for(mach_msg_type_number_t i = 0; i < n; ++i) mach_port_deallocate(mach_task_self(), list[i]);
    vm_deallocate(mach_task_self(), (vm_address_t)list, n*sizeof(list[0]));
    return (int)n;
}
// The threads once they are at most aMost, or after 5 s: one that has ended and was joined can stay in the list for a moment
static int threadsLeft(int aMost){
    int n = threadCount();
    for(int i = 0; i < 500 && n > aMost; ++i){ usleep(10000); n = threadCount(); }
    return n;
}

// Every call here is on a thread that the main thread waits for, with a team of 4, and leaves no other thread behind.
static const int kAlone = 2, kWithTeam = 5;

// The library's calls come here (its objects are part of this program) and go on to libgomp.
static std::atomic<int> gEnded(0);   // calls after which the threads of a team were gone
extern "C" int omp_pause_resource_all(omp_pause_resource_t aKind){
    typedef int (*Function)(omp_pause_resource_t);
    static const Function next = (Function)dlsym(RTLD_NEXT, "omp_pause_resource_all");
    const int before = threadCount(), result = next(aKind);
    if(before >= kWithTeam && threadsLeft(kAlone) == kAlone) ++gEnded;
    return result;
}

struct Seen { int before = 0, after = 0, atEnd = 0; bool ok = false; };
struct Watch {
    Seen* seen = nullptr;
    ~Watch(){ if(seen) seen->atEnd = threadsLeft(kAlone); }
};
// Runs aCall, which has regions of 4 threads, in a thread that ends then.
static void endingThread(const std::string& what, const std::function<bool()>& aCall){
    Seen seen;
    std::thread([&]{
        static thread_local Watch watch;
        watch.seen = &seen;
        omp_set_num_threads(4);
        seen.before = threadsLeft(kAlone);
        seen.ok = aCall();
        seen.after = threadsLeft(kWithTeam);
    }).join();
    check(seen.ok && seen.before == kAlone && seen.after == kWithTeam && seen.atEnd == kAlone, what + (seen.ok ? "" : " failed") + ": " +
          std::to_string(seen.before) + " threads before, " + std::to_string(seen.after) + " after, " + std::to_string(seen.atEnd) +
          " when the thread ends (" + std::to_string(kAlone) + ", " + std::to_string(kWithTeam) + ", " + std::to_string(kAlone) + " expected)");
}

// A child's exit code; -1 when it did not end within 20 s
static int waitChild(pid_t aChild){
    int status = 0;
    for(int i = 0; i < 2000; ++i){
        if(waitpid(aChild, &status, WNOHANG) == aChild) return WIFEXITED(status) ? WEXITSTATUS(status) : 256 + WTERMSIG(status);
        usleep(10000);
    }
    kill(aChild, SIGKILL); waitpid(aChild, &status, 0);
    return -1;
}

int main(int argc, char** argv){
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_teamend";
    fs::remove_all(work); fs::create_directories(work);
    const std::vector<uint64_t> shape = {80, 72, 64};
    std::vector<uint16_t> v(shape[0]*shape[1]*shape[2]);
    for(size_t i = 0; i < v.size(); ++i) v[i] = (uint16_t)(i*7 % 3989);
    const std::string in = (work/"in.zarr").string();
    std::thread([&]{    // not on the main thread, whose team would stay
        zarr z;
        z.set_fileName(in); z.set_cname("zstd"); z.set_clevel(1); z.set_order("F"); z.set_chunks({32, 32, 32});
        z.set_dimension_separator("."); z.set_dtype("<u2"); z.set_shape(shape); z.write_zarray(); z.set_chunkInfo({0, 0, 0}, shape);
        omp_set_num_threads(1);
        if(parallelWriteZarr(z, v.data(), {0, 0, 0}, shape, shape, 16, false, false, false)){ std::printf("FAIL: no input\n"); std::exit(2); }
    }).join();

    auto convert = [&](const char* name){
        piw::ConvertOptions o;
        o.reader = "zarr"; o.files = {{in}}; o.outputFile = (work/name).string(); o.numThreads = 4;
        const piw::Status s = piw::convert(o);
        if(!s.ok()){ std::printf("  %s\n", s.message.c_str()); std::fflush(stdout); }
        return s.ok();
    };
    auto tile = [&](const char* name){      // of a plan of its own: a tile that is there already is not made again
        piw::ClusterPlanOptions p;
        p.workdir = (work/name).string(); p.kind = "tiles"; p.store = "packs"; p.convert.reader = "zarr"; p.convert.files = {{in}};
        for(uint64_t& n : p.tileSize) n = 64;
        piw::ClusterTaskOptions o; o.numThreads = 4;
        piw::Status s = piw::clusterPlan(p);
        if(s.ok()) s = piw::clusterTask(p.workdir, "level0", 0, o);
        if(!s.ok()){ std::printf("  %s\n", s.message.c_str()); std::fflush(stdout); }
        return s.ok();
    };

    std::printf("[convert]\n");
    endingThread("a conversion", [&]{ return convert("one.ims"); });
    endingThread("two conversions", [&]{ return convert("two.ims") && convert("three.ims"); });
    endingThread("a tile task", [&]{ return tile("tile"); });

    std::printf("[forked tile]\n");
    std::fflush(stdout);
    pid_t child = fork();
    if(child == 0){
        gEnded = 0;
        if(!tile("forked")) _exit(1);
        _exit(gEnded == 1 ? 0 : 2);     // the library's thread has ended: its team was gone before
    }
    int code = waitChild(child);
    check(code == 0, "the library's thread ends its team (" + std::to_string(code) + ")");

    std::printf("[forked exit]\n");
    std::fflush(stdout);
    auto exits = [&]{
        code = 50;
        omp_set_num_threads(4);
        if(!convert("parent.ims") || threadsLeft(kWithTeam) < kAlone + 2) return;     // (the main thread and three more, or one more thread)
        std::fflush(stdout);
        child = fork();
        if(child == 0) std::exit(convert("child.ims") ? 0 : 1);
        code = waitChild(child);
    };
    auto exited = [&](const char* thread){ check(code == 0, std::string("a child that converts and exits, forked by ") + thread + (code == -1 ? ": it hangs" : "") + " (" + std::to_string(code) + ")"); };
    std::thread(exits).join();
    exited("another thread");
    exits();                    // last: the main thread's team stays
    exited("the main thread");

    fs::remove_all(work);
    std::printf("%s\n", gFailures ? "FAILED" : "PASS");
    return gFailures ? 1 : 0;
}
