// Has the OpenMP threads of a thread that ends joined before their memory is freed: macOS with GCC only.
//
// GCC's libgomp keeps the team of a thread's last parallel region for its next one. When the thread ends, it ends the
// team's other threads and frees what they share without waiting until they are gone. On macOS the last of them can still
// be in the call that woke the ending thread: libgomp's gomp_sem_post (libgomp/config/posix/sem.c) unlocks first and
// then signals a condition variable, which lies in the freed memory by then, and macOS's pthread_cond_signal can write 8
// bytes there. Whatever has the memory next can so get a wrong value without a word, or the process crashes later.
// Linux (futexes) and Windows (winpthreads) do not use that file.
//
// omp_pause_resource_all ends the calling thread's team too, but joins its threads before it frees anything. Called after
// each conversion it would start all threads anew for the next one, so the destructor of a thread_local calls it, once, as
// the thread ends: macOS runs those before the destructors of pthread keys, of which libgomp's is one.
//
// This makes the fault far rarer and does not end it. A thread of the team that starts faster than macOS's pthread_create
// stores its handle copies what was in that place before, and is not joined: it ends as before the change, and what the
// system keeps for a thread until it is joined stays until the process ends. Counted on one Mac with teams of 4: none in
// 60,000 conversions by threads of a C++ program, 10 in 10,000 through Python; tile tasks with teams of 2: 14 in 9,600
// with eight at once, none in 14,400 with two at once.
//
// What is in that place must not be the handle of another thread, or the join would wait for it, or take it from its owner.
// With that store held back so that every thread of the team copied the place, it never was a live one, for Zarr and TIFF
// inputs and tile tasks with teams of up to 10, and in children made by fork() with teams of up to 4. Only on a stack that
// the caller had filled with such handles, and with teams of 5 or more, it was. To be looked at again when a reader starts
// threads that last on macOS: cpp-tiff's and cpp-zarr's 1.9.0 do so only in a child made by fork(), for the thread that forked.
//
// This ends the teams of the libgomp that this library and the readers bundled with it use; the wheels of cpp-tiff and
// cpp-zarr have copies of their own, which it does not reach.
//
// Two threads are left alone, as before the change. The main thread: the process ends with it, and libgomp frees nothing
// there. And in a child made by fork() the thread that forked: it can have a team without its threads (withOwnTeam in
// src/parallel.cpp), which the call would wait for without end, when the child calls exit() for one.
#ifndef PIW_TEAMEND_H
#define PIW_TEAMEND_H

#if defined(__APPLE__) && !defined(__clang__)
#include <dlfcn.h>
#include <omp.h>
#include <pthread.h>
#endif

namespace piw {
namespace detail {

#if defined(__APPLE__) && !defined(__clang__)
bool leftByFork();   // src/parallel.cpp: whether this is a child made by fork() and the calling thread the one that forked

struct TeamEnd {
    TeamEnd() : mNeeded(false) {}
    ~TeamEnd(){ if(mNeeded && !pthread_main_np() && !leftByFork()) omp_pause_resource_all(omp_pause_hard); }
    bool mNeeded;
};

// The library must not be unloaded while threads live that run the destructor above. (In the program it changes nothing.)
inline bool stayLoaded(){
    Dl_info vSelf;
    return dladdr((const void*)&stayLoaded, &vSelf) != 0 &&
           dlopen(vSelf.dli_fname, RTLD_LAZY | RTLD_NOLOAD | RTLD_NODELETE) != NULL;
}

// For each thread that may run a parallel region, of this library or of the readers, before it does.
inline void endTeamWithThread(){
    static const bool vLoaded = stayLoaded();
    (void)vLoaded;
    static thread_local TeamEnd vEnd;
    vEnd.mNeeded = true;
}
#else
inline void endTeamWithThread(){}
#endif

}  // namespace detail
}  // namespace piw

#endif
