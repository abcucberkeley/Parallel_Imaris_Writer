// The paths and file moves of PIW's own (not named pathutil.h or helperfunctions.h: cpp-tiff and cpp-zarr
// ship headers of those names on the same include path).
#ifndef PIW_PIWFILE_H
#define PIW_PIWFILE_H

#include <string>
#ifndef _WIN32
#include <stdlib.h>
#endif

namespace piw {
namespace detail {

// A path in folder: folder + "/" + name. On Windows the folder's '\' are written as '/' first (src/piwfile.cpp), so
// the paths PIW builds (the input list, the output file, timepoints.txt) read as on Linux for the same folder text;
// nothing is collapsed ("C:\d\" and "C:/d/" both give "C:/d//name", as Linux gives "d//name"). A folder that
// starts with \\?\ or \\.\ is left as it is and joined with '\': those forms do not take '/'. In a double-byte
// code page (932, 936, 949, 950) the byte after a lead byte is part of its character, even when it is 0x5C, and
// is kept.
#ifdef _WIN32
std::string joinPath(const std::string& aFolder, const std::string& aName);
// aPath with every '\' that is a character of its own written as '/': the byte after a lead byte of aCodePage
// (IsDBCSLeadByteEx) is skipped. joinPath and the input files' sort order use it with fileApiCodePage().
std::string forwardSlashes(const std::string& aPath, unsigned aCodePage);
// The code page the A file functions take char paths in (AreFileApisANSI: CP_ACP, else CP_OEMCP).
unsigned fileApiCodePage();
// Whether both paths are certainly the same folder, however they are written (d, d/, a link to d): their final paths
// (GetFinalPathNameByHandleW), elsewhere their resolved ones (realpath), are equal. False when one cannot be resolved,
// and for one folder mounted at two places. (Not its device and inode: a share that spans several of its server's
// volumes, or a FUSE file system that makes its own numbers, can give two folders the same pair.)
bool sameFolder(const std::string& aA, const std::string& aB);
#else
inline bool sameFolder(const std::string& aA, const std::string& aB){
    char* const vA = realpath(aA.c_str(), NULL);
    char* const vB = realpath(aB.c_str(), NULL);
    const bool vSame = vA && vB && std::string(vA) == vB;
    free(vA);
    free(vB);
    return vSame;
}
inline std::string joinPath(const std::string& aFolder, const std::string& aName){
    return aFolder + "/" + aName;
}
#endif

// Why no file may be written as aOutput, or "" (in mono.cpp). The file it is written under first, <aOutput>.partial, is the
// single file of a cluster workdir (mono.h), which holds the parts placed so far, or will: every writer of an output takes
// such a file for what a killed run left and removes it, and the workdir's first task would write into the one of a
// conversion that runs. Or aOutput is that single file itself, which the rename would replace. From the plan on (not one
// whose tasks write packs); a finished workdir has no single file any more, and its output.ims can be replaced as any other.
// aFinish: for the finish of another single file, which renames its own and removes none: only aOutput itself counts.
std::string placedPartsIn(const std::string& aOutput, bool aFinish = false);
#ifndef _WIN32
// Before a task places something in the workdir aFolder: why it cannot, or "" (in mono.cpp): its single file is another
// program's.
std::string othersPartial(const std::string& aFolder);
#endif

#ifdef _WIN32
// Windows only (src/piwfile.cpp): moving and removing a file that another program's handle is in the way of. A
// file cannot be moved or removed while a handle on it is open that does not share it for delete, and a file
// cannot be replaced while it is open at all: a virus scanner, the indexer, a viewer, or a child process that
// inherited a handle. Such handles are let go within milliseconds as a rule, so the call is made again (cpp-zarr
// 1.8.2's rule): on ERROR_SHARING_VIOLATION and ERROR_LOCK_VIOLATION, and on ERROR_ACCESS_DENIED unless the path
// in the way is a folder or read-only; after pauses of 1, 2, 4 ... 64 ms, then every 64 ms, until it succeeds or
// 2 s have gone by (steady clock). Any other error fails at once. The paths are char strings in the code page
// as fopen and stat take them; they are converted to UTF-16 from fileApiCodePage() and passed to the W functions,
// which take paths longer than MAX_PATH in the \\?\ form (as the C runtime's rename and remove did).
// Each returns 0, or the Windows error of the last attempt.
// aFrom to aTo, replacing a file aTo in one step (MoveFileExW, MOVEFILE_REPLACE_EXISTING; both in one folder):
// when it fails, a file aTo is still there as it was.
unsigned long replaceFile(const std::string& aFrom, const std::string& aTo);
unsigned long removeFile(const std::string& aPath);   // DeleteFileW
// A Windows error as text: the system's message and "(Windows error <n>)".
std::string windowsErrorText(unsigned long aError);
// The errno closest to a Windows error (EACCES for a file in use, ENOENT, else EIO), for messages built with strerror.
int errnoOf(unsigned long aError);
#endif

// Opens the null device under each of the descriptors 0, 1 and 2 that is closed, and leaves it open. A process can be
// started without them (">&-", a daemon) or close them, and then the next file it opens gets the number: what the program,
// or the program that calls the library, prints would be written into the output. Every call of the library that opens a file
// for writing makes this one first, so that no file of ours, of HDF5 or of ImarisWriter can get one of the three. Never closed
// again: another thread may have put a file of its own there meanwhile.
void takeStandardDescriptors() noexcept;

// Writes that were lost after they had reported success. Data goes to the page cache first, and fsync or the close of
// the writer's descriptor tells what the file system answered to it. On SMB mounts of Linux (through kernel 6.8 at
// least) both can miss the last answer: cifs ends the pages' writeback before it records their error, and the call
// looks in between. No call has failed then, the data is nowhere, and what this machine reads of the file can come
// from its cache. A descriptor is told every error since it was opened, once, whoever else was told, so asking again
// on one finds it. Asking waits for no data and syncs no disk; on SMB mounts it takes the pause (aPauseMs), after
// which it asks again.
// On SMB mounts of macOS (measured on 13) the close of the only descriptor starts the last writes and does not look at
// their answer; an fsync never tells it. The error stays with the file, and every later close of a descriptor of it
// tells it, whoever was told before: so asking opens the file and closes it. That costs about 5 ms there and 0.01 ms on
// a disk of the Mac, so every file is asked. (F_FULLFSYNC and F_BARRIERFSYNC do not work there, and msync and a read
// past the cache tell nothing.)
// Windows: these find nothing.
const int kLostPause = 20;       // ms: also under a lock
const int kLostLastPause = 100;  // ms: the last question for a whole output file
// 0, or the errno of a write to aFd's file that was lost since aFd was opened (or before, if nobody was told).
// macOS: the file is opened and closed, which gives up the fcntl locks this process has on it.
int lostWrite(int aFd, int aPauseMs = kLostPause);
// For a file that may have been there before aFd was opened: takes the errors nobody was told, as those of a run that
// was killed, so that aFd is not told them as its own (nor its writes, on NFS). Other descriptors still are.
// macOS: nothing takes them there, and this does nothing.
void dropOldErrors(int aFd);
// Asks on a descriptor of its own, for a file that another library writes and closes.
class LostWrites {
public:
    LostWrites() : mFd(-1), mError(0) {}
    ~LostWrites(){ close(); }
    // Once the file exists, before its data. 0, or why it cannot be opened (too many open files ...): then nothing would
    // be found, so find returns it too. No file of that name is no error here.
    int open(const std::string& aFile);
    int find(int aPauseMs = kLostPause);   // after the writer's close: 0, or the errno
    void close();                          // before the file is renamed or removed
    // The same for a file that has just been closed, whose errors nobody was told. Needs no memory, so it cannot throw:
    // its callers remove the file after it.
    static int in(const std::string& aFile, int aPauseMs = kLostPause);
    // Before a file of a name that may be taken is created by another library, which keeps the file: dropOldErrors.
    // macOS: a file that has such an error is removed, since the error goes only with it.
    static void dropOld(const std::string& aFile);
private:
    LostWrites(const LostWrites&);
    LostWrites& operator=(const LostWrites&);
    int mFd;
    int mError;          // of open
    std::string mFile;   // macOS, in place of mFd
};

}  // namespace detail
}  // namespace piw

#endif
