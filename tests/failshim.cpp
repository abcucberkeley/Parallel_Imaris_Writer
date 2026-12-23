// Loaded into the converter by failtest (LD_PRELOAD, Linux): one write to a file is lost with "No space left on device"
// although every write reported success, as on a network file system whose disk is full. The error is kept and told by
// the kernel's rules: it belongs to the inode, and each descriptor is told once, by fsync, fdatasync or a wait for the
// writeback (sync_file_range with SYNC_FILE_RANGE_WAIT_AFTER), but not one opened after another had been told.
// PIW_FAILSHIM=<event>:<n>:<part of the file's path>
//   close: the nth close of a descriptor that can write tells it (the descriptor is closed)
//   late:  the nth such close reports success, and the error is there after it
//   sync:  the nth fsync or fdatasync reports success, and the error is there after it
//   old:   the file was there before the program, with an error that nobody was told
//   write: the nth pwrite reports success, and the error is there after it
//   lock:  the nth write lock (fcntl) of the file was waited for, and the error of another writer is there after it
//   refuse: no write is lost: the nth open for reading only of a file that is there fails with "Too many open files"
// PIW_FAILSHIM_SMB=<ms>: fstatfs says that every file is on an SMB mount, and the error is there only so much later.
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <cerrno>
#include <climits>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <dlfcn.h>
#include <fcntl.h>
#include <pthread.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <unistd.h>

// (no C++ library calls: the converter brings a C++ runtime of its own)
static pthread_mutex_t gMutex = PTHREAD_MUTEX_INITIALIZER;
static int gCalls = 0;
static bool gLost = false, gTold = false;   // the error is recorded, some descriptor was told
static dev_t gDev;
static ino_t gIno;
static double gThere = 0;                   // when it can be seen
static bool gNotFor[65536];                 // descriptors that were told, or opened after another one was

static double now(){
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec*1e3 + t.tv_nsec/1e6;
}
static double smb(){
    const char* set = getenv("PIW_FAILSHIM_SMB");
    return set ? atof(set) : -1;
}
// The event set in the environment, n and the part of the path.
static bool isEvent(const char* event, int& n, const char*& part){
    const char* set = getenv("PIW_FAILSHIM");
    const size_t length = strlen(event);
    if(!set || strncmp(set, event, length) != 0 || set[length] != ':') return false;
    n = atoi(set + length + 1);
    part = strchr(set + length + 1, ':');
    return part && *++part;
}
static bool named(int fd, const char* part){
    char link[64], path[PATH_MAX + 1];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    const ssize_t n = readlink(link, path, PATH_MAX);
    if(n <= 0) return false;
    path[n] = 0;
    return strstr(path, part) != NULL;
}
// Whether this is the nth call of the event on such a file.
static bool happens(const char* event, int fd){
    int n;
    const char* part;
    if(!isEvent(event, n, part) || !named(fd, part)) return false;
    pthread_mutex_lock(&gMutex);
    const bool is = ++gCalls == n;
    pthread_mutex_unlock(&gMutex);
    return is;
}
static void lose(const struct stat& file, double later){
    pthread_mutex_lock(&gMutex);
    gLost = true;
    gTold = false;
    gDev = file.st_dev;
    gIno = file.st_ino;
    gThere = now() + later;
    pthread_mutex_unlock(&gMutex);
}
static bool isLost(int fd){   // with the mutex
    struct stat file;
    return gLost && fd >= 0 && fd < 65536 && fstat(fd, &file) == 0 && file.st_dev == gDev && file.st_ino == gIno && now() >= gThere;
}
static bool tell(int fd){
    pthread_mutex_lock(&gMutex);
    const bool told = isLost(fd) && !gNotFor[fd];
    if(told) gTold = gNotFor[fd] = true;
    pthread_mutex_unlock(&gMutex);
    return told;
}
static void opened(int fd, bool wasThere){
    if(fd < 0 || fd >= 65536) return;
    int n;
    const char* part;
    struct stat file;
    if(wasThere && isEvent("old", n, part) && named(fd, part) && happens("old", fd) && fstat(fd, &file) == 0) lose(file, 0);
    pthread_mutex_lock(&gMutex);
    const bool lost = isLost(fd);
    if(lost && !wasThere) gLost = false;   // a new file with the number of the one that was removed
    gNotFor[fd] = lost && wasThere && gTold;
    pthread_mutex_unlock(&gMutex);
}
static bool isThere(const char* path){
    struct stat file;
    const int before = errno;
    const bool is = stat(path, &file) == 0;
    errno = before;
    return is;
}
static bool canWrite(int fd){
    const int flags = fcntl(fd, F_GETFL);
    return flags >= 0 && (flags & O_ACCMODE) != O_RDONLY;
}
template<class F> static F next(const char* name){ return (F)dlsym(RTLD_NEXT, name); }

static int openWith(const char* name, const char* path, int flags, mode_t mode){
    int n;
    const char* part;
    if((flags & O_ACCMODE) == O_RDONLY && isEvent("refuse", n, part) && strstr(path, part) && isThere(path)){
        pthread_mutex_lock(&gMutex);
        const bool is = ++gCalls == n;
        pthread_mutex_unlock(&gMutex);
        if(is){ errno = EMFILE; return -1; }
    }
    const bool wasThere = isThere(path);
    const int fd = next<int(*)(const char*, int, ...)>(name)(path, flags, mode);
    const int error = errno;
    opened(fd, wasThere);
    errno = error;
    return fd;
}
static FILE* fopenWith(const char* name, const char* path, const char* mode){
    const bool wasThere = isThere(path);
    FILE* file = next<FILE*(*)(const char*, const char*)>(name)(path, mode);
    const int error = errno;
    if(file) opened(fileno(file), wasThere);
    errno = error;
    return file;
}
// A close (what: the real one) of a descriptor.
template<class F> static int closeWith(int fd, F what){
    struct stat file;
    const int error = errno;
    const bool writes = fd >= 0 && canWrite(fd) && fstat(fd, &file) == 0;
    const bool fails = writes && happens("close", fd), late = writes && happens("late", fd);
    errno = error;
    const int result = what();
    if(late) lose(file, smb() > 0 ? smb() : 0);
    if(!fails) return result;
    errno = ENOSPC;
    return -1;
}
static int fcntlWith(const char* name, int fd, int command, void* argument){
    const int result = next<int(*)(int, int, ...)>(name)(fd, command, argument);
    const int error = errno;
    struct stat file;
    if(result == 0 && command == F_SETLKW && ((struct flock*)argument)->l_type == F_WRLCK && happens("lock", fd) && fstat(fd, &file) == 0) lose(file, 0);
    errno = error;
    return result;
}
static ssize_t pwriteWith(const char* name, int fd, const void* data, size_t bytes, off64_t offset){
    const ssize_t result = next<ssize_t(*)(int, const void*, size_t, off64_t)>(name)(fd, data, bytes, offset);
    const int error = errno;
    struct stat file;
    if(result >= 0 && happens("write", fd) && fstat(fd, &file) == 0) lose(file, smb() > 0 ? smb() : 0);
    errno = error;
    return result;
}
static int syncWith(const char* name, int fd){
    const int result = next<int(*)(int)>(name)(fd);
    if(result != 0) return result;
    if(tell(fd)){ errno = ENOSPC; return -1; }
    struct stat file;
    if(happens("sync", fd) && fstat(fd, &file) == 0) lose(file, smb() > 0 ? smb() : 0);
    return 0;
}

extern "C" {
int open(const char* path, int flags, ...){
    va_list list; va_start(list, flags); const mode_t mode = va_arg(list, mode_t); va_end(list);
    return openWith("open", path, flags, mode);
}
int open64(const char* path, int flags, ...){
    va_list list; va_start(list, flags); const mode_t mode = va_arg(list, mode_t); va_end(list);
    return openWith("open64", path, flags, mode);
}
FILE* fopen(const char* path, const char* mode){ return fopenWith("fopen", path, mode); }
FILE* fopen64(const char* path, const char* mode){ return fopenWith("fopen64", path, mode); }
int close(int fd){ return closeWith(fd, [fd]{ return next<int(*)(int)>("close")(fd); }); }
int fclose(FILE* file){ return closeWith(fileno(file), [file]{ return next<int(*)(FILE*)>("fclose")(file); }); }
int fcntl(int fd, int command, ...){
    va_list list; va_start(list, command); void* argument = va_arg(list, void*); va_end(list);
    return fcntlWith("fcntl", fd, command, argument);
}
int fcntl64(int fd, int command, ...){
    va_list list; va_start(list, command); void* argument = va_arg(list, void*); va_end(list);
    return fcntlWith("fcntl64", fd, command, argument);
}
ssize_t pwrite(int fd, const void* data, size_t bytes, off_t offset){ return pwriteWith("pwrite", fd, data, bytes, offset); }
ssize_t pwrite64(int fd, const void* data, size_t bytes, off64_t offset){ return pwriteWith("pwrite64", fd, data, bytes, offset); }
int fsync(int fd){ return syncWith("fsync", fd); }
int fdatasync(int fd){ return syncWith("fdatasync", fd); }
int sync_file_range(int fd, off64_t offset, off64_t bytes, unsigned int flags){
    if((flags & SYNC_FILE_RANGE_WAIT_AFTER) && tell(fd)){ errno = ENOSPC; return -1; }
    return next<int(*)(int, off64_t, off64_t, unsigned int)>("sync_file_range")(fd, offset, bytes, flags);
}
int fstatfs(int fd, struct statfs* to) noexcept {
    const int result = next<int(*)(int, struct statfs*)>("fstatfs")(fd, to);
    if(result == 0 && smb() >= 0) to->f_type = 0xfe534d42;
    return result;
}
int fstatfs64(int fd, struct statfs64* to) noexcept {
    const int result = next<int(*)(int, struct statfs64*)>("fstatfs64")(fd, to);
    if(result == 0 && smb() >= 0) to->f_type = 0xfe534d42;
    return result;
}
}
