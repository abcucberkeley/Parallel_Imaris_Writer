// For the tests of readIms, imsInfo, imsDataset and verifyIms only: how they notice, not on Windows, that another
// program changed a file while it was read (see "Files that another program may change" in src/imsread.cpp).
#ifndef PIW_READWATCH_H
#define PIW_READWATCH_H

#include <string>

namespace piw {
namespace detail {
enum class ReadStep {
    Waited,     // a file changed in this tick of the clock is about to be looked at again
    Opened,     // a file is open and its lock was asked for or taken
    Compared,   // everything was read, and the file is about to be compared
    Closed,     // it is closed
    LookedUp    // a few chunks were looked up and are about to be read
};
struct ReadWatchTest {
    bool everyFile;           // treat files on every file system as those on NFS
    long settled;             // the seconds without a change after which only a lock is asked for
    void (*step)(ReadStep);   // called at each step
    long asked, taken;        // the locks asked for and taken so far
    bool neverAsk;            // with everyFile: as on a mount where no lock may be asked for
    const char* only;         // with everyFile: just the files whose name has this in it
    bool otherNetwork;        // treat them as those on another network file system
};
extern ReadWatchTest gReadWatchTest;

// Whether a mount of this type with these options (the ones in /proc/self/mountinfo) is one where a lock may be asked for.
bool asksForLocks(const std::string& aType, const std::string& aOptions);
}
}

#endif
