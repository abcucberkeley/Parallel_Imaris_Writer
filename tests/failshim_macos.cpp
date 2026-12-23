// failshim.cpp for macOS (DYLD_INSERT_LIBRARIES): one write to a file is lost with "No space left on device" although
// every write and the writer's close reported success, as on an SMB mount of a full share. The error is told by the rules
// measured there (macOS 13): it stays with the file as long as that exists, and every later close of a descriptor of it
// tells it, whoever was told before; no fsync does, and neither O_TRUNC nor a good write over the file takes it away.
// PIW_FAILSHIM=<event>:<n>:<part of the file's path>
//   late:   the nth close of a descriptor that can write reports success, and the error is there after it
//   old:    the file was there before the program, with an error (n is not used)
//   refuse: no write is lost: the nth open for reading only of a file that is there fails with "Too many open files"
#include <cerrno>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <pthread.h>
#include <sys/param.h>
#include <sys/stat.h>
#include <unistd.h>

// (no C++ library calls: the converter brings a C++ runtime of its own)
static pthread_mutex_t gMutex = PTHREAD_MUTEX_INITIALIZER;
static int gCalls = 0;
static bool gLost = false;
static dev_t gDev;
static ino_t gIno;

// Whether this is the nth (count: else any) call of the event, for a file with this path.
static bool happens(const char* event, const char* path, bool count){
    const char* set = getenv("PIW_FAILSHIM");
    const size_t length = strlen(event);
    if(!set || strncmp(set, event, length) != 0 || set[length] != ':') return false;
    const char* part = strchr(set + length + 1, ':');
    if(!part || !part[1] || !strstr(path, part + 1)) return false;
    if(!count) return true;
    pthread_mutex_lock(&gMutex);
    const bool is = ++gCalls == atoi(set + length + 1);
    pthread_mutex_unlock(&gMutex);
    return is;
}
static void lose(const struct stat& file){
    pthread_mutex_lock(&gMutex);
    gLost = true;
    gDev = file.st_dev;
    gIno = file.st_ino;
    pthread_mutex_unlock(&gMutex);
}
static bool refused(const char* path){
    struct stat file;
    if(stat(path, &file) != 0 || !happens("refuse", path, true)) return false;
    errno = EMFILE;
    return true;
}
static void markOld(const char* path){
    struct stat file;
    const int before = errno;
    if(happens("old", path, false) && !gLost && stat(path, &file) == 0) lose(file);
    errno = before;
}
template<class F> static int closeWith(int fd, F what){
    struct stat file;
    char path[MAXPATHLEN];
    const int before = errno;
    const bool known = fd >= 0 && fstat(fd, &file) == 0 && S_ISREG(file.st_mode) && fcntl(fd, F_GETPATH, path) == 0;
    pthread_mutex_lock(&gMutex);
    const bool told = known && gLost && file.st_dev == gDev && file.st_ino == gIno;
    pthread_mutex_unlock(&gMutex);
    const bool late = known && (fcntl(fd, F_GETFL) & O_ACCMODE) != O_RDONLY && happens("late", path, true);
    errno = before;
    const int result = what();
    if(late) lose(file);
    if(!told || result != 0) return result;
    errno = ENOSPC;
    return -1;
}

// (in this library the names are the real functions)
static int shimOpen(const char* path, int flags, ...){
    va_list list; va_start(list, flags); const int mode = (flags & O_CREAT) ? va_arg(list, int) : 0; va_end(list);
    if((flags & O_ACCMODE) == O_RDONLY && refused(path)) return -1;
    markOld(path);
    return open(path, flags, mode);
}
static FILE* shimFopen(const char* path, const char* mode){
    markOld(path);
    return fopen(path, mode);
}
static int shimClose(int fd){ return closeWith(fd, [fd]{ return close(fd); }); }
static int shimFclose(FILE* file){ return closeWith(fileno(file), [file]{ return fclose(file); }); }

#define REPLACE(shim, real) \
    __attribute__((used, section("__DATA,__interpose"))) static const struct { const void* with; const void* what; } \
    replace_##real = {(const void*)(unsigned long)&shim, (const void*)(unsigned long)&real};
REPLACE(shimOpen, open)
REPLACE(shimFopen, fopen)
REPLACE(shimClose, close)
REPLACE(shimFclose, fclose)
