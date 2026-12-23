// A lock of the whole process that a child made by fork() cannot hang on. fork() copies a mutex as it is, but of the
// threads only the one that called it: a mutex that another thread held stays locked in the child for ever. The child
// finds such a lock out right after the fork, and mutex() then throws there, in place of a wait without end.
#ifndef PIW_PROCESSLOCK_H
#define PIW_PROCESSLOCK_H

#include <atomic>
#include <mutex>
#include <stdexcept>
#include <string>
#ifndef _WIN32
#include <pthread.h>
#endif

namespace piw {
namespace detail {

// What mutex() throws there. Its text is for the caller, so an error message begins with it and not with a word about
// an internal error: errorText.
class ForkedError : public std::runtime_error {
public:
    explicit ForkedError(const char* aWhat) : std::runtime_error(aWhat) {}
};
inline std::string errorText(const char* aPrefix, const std::exception& aError){
    return (dynamic_cast<const ForkedError*>(&aError) ? "" : aPrefix) + std::string(aError.what());
}

// Static objects only: they are never taken out of the list.
class ProcessLock {
public:
    ProcessLock() : mLost(false), mNext(first().load()){
        while(!first().compare_exchange_weak(mNext, this)){}
#ifndef _WIN32
        if(!mNext) pthread_atfork(NULL, NULL, &ProcessLock::inChild);
#endif
    }
    // The mutex, for a std::lock_guard; every user asks for it here each time.
    std::mutex& mutex(){
        if(mLost) throw ForkedError("this process was forked while another thread of its parent was in a call of this "
                                           "library, so it cannot make this call: fork while no call runs, or start "
                                           "processes without fork (Python: multiprocessing's spawn or forkserver)");
        return mMutex;
    }
private:
    ProcessLock(const ProcessLock&);
    ProcessLock& operator=(const ProcessLock&);
    static std::atomic<ProcessLock*>& first(){ static std::atomic<ProcessLock*> vFirst(NULL); return vFirst; }
    static void inChild(){
        for(ProcessLock* p = first().load(); p; p = p->mNext){
            if(p->mMutex.try_lock()) p->mMutex.unlock();
            else p->mLost = true;
        }
    }
    std::mutex mMutex;
    std::atomic<bool> mLost;
    ProcessLock* mNext;
};

}  // namespace detail
}  // namespace piw

#endif
