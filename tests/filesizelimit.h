// The tests make a write fail with a file-size limit (RLIMIT_FSIZE). Some network file systems ignore it: there every
// write succeeds, so such a case can test nothing. POSIX only.
#ifndef PIW_TESTS_FILESIZELIMIT_H
#define PIW_TESTS_FILESIZELIMIT_H

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <string>
#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <unistd.h>

// Writes behind a limit into a new file, through the page cache and past it. True when each write is refused, and when
// the question could not be asked (the tests then go on as if it were).
inline bool fileSizeLimitHolds(const std::filesystem::path& folder){
    const std::string name = (folder/"file_size_limit.tmp").string();
    void* page = NULL;
    struct rlimit before;
    if(posix_memalign(&page, 4096, 4096) != 0 || getrlimit(RLIMIT_FSIZE, &before) != 0){ std::free(page); return true; }
    for(int i = 0; i < 4096; ++i) ((char*)page)[i] = 1;
    bool holds = true;
#ifdef O_DIRECT
    const int ways[] = {0, O_DIRECT};
#else
    const int ways[] = {0};
#endif
    void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
    struct rlimit limit = before;
    limit.rlim_cur = 4096;
    for(const int way : ways){
        const int fd = open(name.c_str(), O_WRONLY | O_CREAT | O_TRUNC | way, 0644);
        if(fd < 0) continue;                                           // no O_DIRECT here
        if(pwrite(fd, page, 4096, 0) == 4096 && setrlimit(RLIMIT_FSIZE, &limit) == 0){
            if(pwrite(fd, page, 4096, 8192) == 4096) holds = false;
            setrlimit(RLIMIT_FSIZE, &before);
        }
        close(fd);
    }
    signal(SIGXFSZ, handler);
    unlink(name.c_str());
    std::free(page);
    return holds;
}

// Whether the case that needs the limit in this folder can run; else says why not. Asks once a folder.
inline bool canLimitFileSize(const std::filesystem::path& folder, const std::string& what){
    static std::map<std::string, bool> asked;
    const auto found = asked.find(folder.string());
    const bool holds = found != asked.end() ? found->second : (asked[folder.string()] = fileSizeLimitHolds(folder));
    if(!holds){
        std::printf("  skip %s: the file system of the test's folder ignores the file-size limit (RLIMIT_FSIZE)\n", what.c_str());
        std::fflush(stdout);
    }
    return holds;
}

#endif
