// For the tests of readIms, imsInfo and imsDataset only: how they notice, on network storage on Linux, that another
// program changed a file while it was read (see "Files that another program may change" in src/imsread.cpp).
#ifndef PIW_READWATCH_H
#define PIW_READWATCH_H

namespace piw {
namespace detail {
enum class ReadStep {
    Opened,     // a file is open and locked
    Compared,   // everything was read, and the file is about to be compared
    Closed,     // it is closed
    LookedUp    // on every file system: a few chunks were looked up and are about to be read
};
struct ReadWatchTest {
    bool everyFile;           // treat files on every file system as those on network storage
    void (*step)(ReadStep);   // called at each step
    long taken;               // the locks taken so far
    const char* only;         // with everyFile: just the files whose name has this in it
};
extern ReadWatchTest gReadWatchTest;
}
}

#endif
