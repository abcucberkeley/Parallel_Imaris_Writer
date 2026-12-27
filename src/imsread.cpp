// Reading back .ims files: piw::imsInfo, piw::imsDataset, piw::readIms and piw::verifyIms
// (src/parallelimariswriter.h).
//
// An Imaris 5.5 .ims file is HDF5: /DataSet/ResolutionLevel l/TimePoint t/Channel c holds a
// chunked 3-D Data dataset (dims z, y, x) next to its Histogram datasets, and /DataSetInfo holds
// the metadata as string attributes. ImarisWriter compresses every chunk itself (byte shuffle for
// 2- and 4-byte integers, then LZ4 in the HDF5 lz4 filter format, id 32004) and writes it with
// H5Dwrite_chunk, so the chunks are read raw here and decoded here: no HDF5 filter needs to be
// registered. HDF5 says where the chunks are; threads then read them from the file themselves and
// decode them (src/chunkread.h), or, where that is not possible, HDF5 reads them one by one.
// Like the rest of the core: no printing (HDF5's error stack is silenced for each call), no exit,
// errors come back as a Status, and every call holds the library mutex (HDF5 here is not
// thread-safe). verifyIms opens the file through a read-only driver that prefetches the nodes of
// the chunk indexes (Prefetch, below).
#include "parallelimariswriter.h"
#include "readwatch.h"   // ReadWatchTest: for the tests
#include "chunkread.h"   // chunks read, decoded and placed on several threads
#include "imscore.h"     // GetOptimalImagePyramid: the levels ImarisWriter makes
#include "numbertext.h"
#include "processlock.h"
#include "hdf5.h"
#include "H5FDdevelop.h"
#include <zlib.h>
#include <omp.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#ifndef _WIN32
#include <fcntl.h>
#include <sys/file.h>
#include <time.h>
#include <unistd.h>
#endif
#if defined(__linux__)
#include <sys/sysmacros.h>
#include <sys/vfs.h>
#elif !defined(_WIN32)
#include <sys/param.h>
#include <sys/mount.h>
#endif
#include <algorithm>
#include <climits>
#include <condition_variable>
#include <deque>
#include <exception>
#include <fstream>
#include <map>
#include <mutex>
#include <new>
#include <sstream>
#include <thread>
#include <string>
#include <vector>

namespace piw {
namespace detail {
std::mutex& libraryMutex();   // src/converter.cpp
ReadWatchTest gReadWatchTest = {false, 5, NULL, 0, 0, false, NULL, false};

// Asking needs an answer from the server to every question for the state, pages that follow the rules of version 3 (a
// file's pages are dropped when its lock is taken, and when its times are seen to change), and locks that every machine
// sees. So: NFS version 3, local_lock=none, and no other option
// than these, which say how the server is reached, how much is sent at a time or what a failure does. Not, among others,
// - noac, actimeo, acregmin, acregmax, acdirmin, acdirmax: how long the client believes the attributes it has;
// - nocto: a file is opened without asking for them;
// - relmtime (of some vendors' clients): the question alone does not write out this machine's changes first;
// - lookupcache: which file a name stands for;
// - fsc: pages kept on a local disk;
// - nolock, local_lock=flock, posix or all: locks of this machine alone;
// - optlockflush and whatever else a vendor's client adds, and options that are not known here.
bool asksForLocks(const std::string& aType, const std::string& aOptions){
    static const char* const kHarmless[] = {"rw", "ro", "vers=3", "rsize", "wsize", "namlen", "hard", "soft", "softerr", "forcerdirplus",
        "nordirplus", "noacl", "noresvport", "proto", "port", "timeo", "retrans", "nconnect", "sec", "addr", "mountaddr",
        "mountvers", "mountport", "mountproto", "remoteports", "localports", "localports_failover", "local_lock=none"};
    if(aType != "nfs") return false;
    bool vThree = false, vShared = false;
    std::istringstream vOptions(aOptions);
    std::string vOption;
    while(std::getline(vOptions, vOption, ',')){
        const std::string vName = vOption.substr(0, vOption.find('='));
        bool vKnown = false;
        for(const char* vHarmless : kHarmless) vKnown = vKnown || vOption == vHarmless || (vName == vHarmless && vName != "local_lock" && vName != "vers");
        if(!vKnown) return false;
        vThree = vThree || vOption == "vers=3";
        vShared = vShared || vOption == "local_lock=none";
    }
    return vThree && vShared;
}
Status verifyImsLocked(const std::string& aFile, ImsVerifyResult& aResult);
}

namespace {

// Owns one HDF5 id and closes it with the matching H5?close.
class Hid {
public:
    Hid() : mId(-1), mClose(NULL) {}
    Hid(hid_t aId, herr_t (*aClose)(hid_t)) : mId(aId), mClose(aClose) {}
    ~Hid(){ reset(-1, NULL); }
    void reset(hid_t aId, herr_t (*aClose)(hid_t)){
        if(mId >= 0 && mClose) mClose(mId);
        mId = aId;
        mClose = aClose;
    }
    bool valid() const { return mId >= 0; }
    operator hid_t() const { return mId; }
private:
    Hid(const Hid&);
    Hid& operator=(const Hid&);
    hid_t mId;
    herr_t (*mClose)(hid_t);
};

// Turns off HDF5's error-stack printing for one call (missing objects are probed on purpose).
class QuietErrors {
public:
    QuietErrors() : mFunc(NULL), mData(NULL) {
        H5Eget_auto2(H5E_DEFAULT, &mFunc, &mData);
        H5Eset_auto2(H5E_DEFAULT, NULL, NULL);
    }
    ~QuietErrors(){ H5Eset_auto2(H5E_DEFAULT, mFunc, mData); }
private:
    QuietErrors(const QuietErrors&);
    QuietErrors& operator=(const QuietErrors&);
    H5E_auto2_t mFunc;
    void* mData;
};

const H5Z_filter_t kFilterLZ4 = 32004;

Status internalError(const char* aWhat){
    return Status(Code::Internal, std::string("Internal error: ") + aWhat);
}
Status internalError(const std::exception& aError){
    return Status(Code::Internal, detail::errorText("Internal error: ", aError));
}

std::string datasetGroup(unsigned aLevel, unsigned aTimepoint, unsigned aChannel){
    return "/DataSet/ResolutionLevel " + std::to_string(aLevel) + "/TimePoint " + std::to_string(aTimepoint) +
           "/Channel " + std::to_string(aChannel);
}

Status cannotOpen(hid_t aFile, const std::string& aPath){ return Status(Code::ReadFailed, imscore::h5CannotFind(aFile, aPath)); }

Status cannotRead(hid_t aFile, const std::string& aWhat, const std::string& aPath, hid_t aObject){
    return Status(Code::ReadFailed, "could not read " + aWhat + " of " + aPath + imscore::h5OtherFile(aFile, aObject));
}

// An error of reading names the file (one in a linked file names both).
Status withFile(const std::string& aFile, Status aStatus){
    const std::string vOpen = "could not open " + aFile;   // openFile's
    if((aStatus.code == Code::ReadFailed || aStatus.code == Code::Unsupported) &&
       aStatus.message.compare(0, aFile.size(), aFile) && aStatus.message.compare(0, vOpen.size(), vOpen)){
        aStatus.message = aFile + ": " + aStatus.message;
    }
    return aStatus;
}

// Whether an object is there, its links followed; ReadFailed if HDF5 cannot tell (a damaged file, a read error, a link
// that it cannot follow).
Status findObject(hid_t aFile, const std::string& aPath, bool& aFound){
    const imscore::H5Found vFound = imscore::h5Find(aFile, aPath, true);
    aFound = vFound == imscore::H5Found::Yes;
    return vFound == imscore::H5Found::Failed ? cannotOpen(aFile, aPath) : Status();
}

// Prefetch: a read-only HDF5 file driver (POSIX pread) that reads the nodes of chunk indexes ahead,
// in parallel. Counting the chunks of a dataset (H5Dget_num_chunks) walks its v1 B-tree one node
// at a time, and on a network file system every node read waits for a round trip (a 43 GB
// uint16 file has about 2900 nodes: 1.4 s, of which 0.06 s is CPU time; with this driver 0.2 s,
// 16 reads at a time). When HDF5 reads a
// B-tree node of an inner level of a chunk index, this driver queues its children, and helper
// threads read them (and the children of inner ones) while HDF5 is still working through earlier
// nodes; HDF5's later reads of those nodes are then served from memory. What is read ahead are
// plain file bytes at the addresses HDF5 will ask for, so the decoding below only decides what to
// read ahead: a node it misreads costs one wasted read, never wrong data. At most kPrefetchBytes
// are held at once (beyond that, nodes are left to HDF5's own reads). Not on Windows (there the
// default driver is used).
// On an NFS mount (Linux) the file is read with O_DIRECT. A file this node has just written is
// still in its page cache, and the NFS client drops all of those pages before the first buffered
// read after the writer closed the file (3.5 s for 43 GB, whatever is read); direct reads leave
// them to be dropped later, by the kernel or by the next reader, as without the check.
#ifndef _WIN32
const size_t kPrefetchThreads = 16;
const size_t kPrefetchBytes = (size_t)128 << 20;

// What this driver and the one that watches a file (watchedDriver) have in common: files opened for reading only.
struct DriverFile {
    H5FD_t pub;                                          // first: HDF5 casts between the two
    int fd;
    haddr_t eoa, eof;
    dev_t dev;
    ino_t ino;
};

// A new File (which begins with a DriverFile, all else zero) for the open descriptor, NULL without the memory.
template<class File> File* newDriverFile(int aFd, const struct stat& aInfo){
    File* vFile = (File*)calloc(1, sizeof(File));
    if(!vFile) return NULL;
    vFile->file.fd = aFd;
    vFile->file.eof = (haddr_t)aInfo.st_size;
    vFile->file.dev = aInfo.st_dev;
    vFile->file.ino = aInfo.st_ino;
    return vFile;
}

int openToRead(const char* aName, unsigned aFlags){
    if(aFlags & (H5F_ACC_RDWR | H5F_ACC_TRUNC | H5F_ACC_CREAT | H5F_ACC_EXCL)) return -1;
    return open(aName, O_RDONLY | O_CLOEXEC);
}

int driverCmp(const H5FD_t* aA, const H5FD_t* aB){
    const DriverFile& a = *(const DriverFile*)aA;
    const DriverFile& b = *(const DriverFile*)aB;
    if(a.dev != b.dev) return a.dev < b.dev ? -1 : 1;
    if(a.ino != b.ino) return a.ino < b.ino ? -1 : 1;
    return 0;
}

// The file descriptor, with which HDF5 finds the folder of a file that is opened through a symbolic link: the files of
// its external links are beside the file, not the symbolic link.
herr_t driverGetHandle(H5FD_t* aFile, hid_t, void** aHandle){ *aHandle = &((DriverFile*)aFile)->fd; return 0; }
haddr_t driverGetEoa(const H5FD_t* aFile, H5FD_mem_t){ return ((const DriverFile*)aFile)->eoa; }
herr_t driverSetEoa(H5FD_t* aFile, H5FD_mem_t, haddr_t aAddress){ ((DriverFile*)aFile)->eoa = aAddress; return 0; }
haddr_t driverGetEof(const H5FD_t* aFile, H5FD_mem_t){ return ((const DriverFile*)aFile)->eof; }
herr_t driverWrite(H5FD_t*, H5FD_mem_t, hid_t, haddr_t, size_t, const void*){ return -1; }   // read-only

// Registers a driver once; aClass has its number, name, open, close, query, read, lock and unlock.
hid_t registerDriver(H5FD_class_t& aClass, hid_t& aId){
    if(aId >= 0 && H5Iis_valid(aId) > 0) return aId;
    aClass.version = H5FD_CLASS_VERSION;
    aClass.maxaddr = (haddr_t)INT64_MAX;
    aClass.fc_degree = H5F_CLOSE_WEAK;
    aClass.cmp = driverCmp;
    aClass.get_eoa = driverGetEoa;
    aClass.set_eoa = driverSetEoa;
    aClass.get_eof = driverGetEof;
    aClass.get_handle = driverGetHandle;
    aClass.write = driverWrite;
    const H5FD_mem_t vMap[H5FD_MEM_NTYPES] = H5FD_FLMAP_DICHOTOMY;
    memcpy(aClass.fl_map, vMap, sizeof vMap);
    aId = H5FDregister(&aClass);
    return aId;
}

// The read-ahead state of one open file.
struct Prefetcher {
    enum State { Queued, Reading, Ready };
    struct Entry { State state; std::vector<char> bytes; };
    const DriverFile& file;
    explicit Prefetcher(const DriverFile& aFile) : file(aFile) {}
    std::mutex mutex;
    std::condition_variable changed;
    std::map<haddr_t, Entry> entries;                    // by address; the queue holds the Queued ones
    std::deque<std::pair<haddr_t, size_t> > queue;
    size_t held = 0;                                     // bytes of Reading and Ready entries
    bool stop = false;
    std::vector<std::thread> threads;
};
struct Watching;                                         // what is known of a file that another program may change (below)
Watching* startWatching(const char* aName, int aFd);     // NULL: no memory
bool takeState(Watching& aWatching, int aFd);            // before the first read; false: the file does not tell its state
void endWatching(Watching* aWatching, int aFd);          // compares and frees it
struct ReadWatch;
extern ReadWatch* gReadWatch;
struct PrefetchFile {
    DriverFile file;                                     // first
    Prefetcher* p;
    Watching* watching;                                  // NULL for the converter's check of the file it wrote
};
Prefetcher& stateOf(const H5FD_t* aFile){ return *((const PrefetchFile*)aFile)->p; }

bool preadAll(int aFd, char* aBuffer, size_t aSize, haddr_t aAddress){
    size_t vGot = 0;
    while(vGot < aSize){
        const ssize_t k = pread(aFd, aBuffer + vGot, std::min(aSize - vGot, detail::kMostRead), (off_t)(aAddress + vGot));
        if(k < 0 && errno == EINTR) continue;
        if(k < 0) return false;
        if(k == 0) break;
        vGot += (size_t)k;
    }
    if(vGot < aSize) memset(aBuffer + vGot, 0, aSize - vGot);   // past the end reads as zeros, like sec2
    return true;
}

void prefetchWorker(Prefetcher* aState);

// A node of a chunk index ("TREE", node type 1) of an inner level: queues its children, which are
// nodes of the same size. The node: signature, type, level, entries used (2 bytes), two sibling
// addresses, then key, child, key, ..., key; with 8-byte addresses a key of a 3-D dataset's index
// is 40 bytes (chunk size, filter mask, 4 offsets), so a node of 2K entries is 96 K + 64 bytes (no
// other rank gives such a size). Called with the mutex held.
void queueChildren(Prefetcher& aState, const char* aNode, size_t aSize){
    if(aSize < 64 || (aSize - 64) % 96 || memcmp(aNode, "TREE", 4) || aNode[4] != 1 || aNode[5] == 0) return;
    const size_t vCapacity = 2*((aSize - 64)/96);
    const size_t vUsed = (unsigned char)aNode[6] | (size_t)(unsigned char)aNode[7] << 8;
    if(!vUsed || vUsed > vCapacity) return;
    bool vQueued = false;
    for(size_t i = 0; i < vUsed; ++i){
        const unsigned char* vChild = (const unsigned char*)aNode + 24 + 40*(i + 1) + 8*i;
        haddr_t vAddress = 0;
        for(int b = 7; b >= 0; --b) vAddress = vAddress << 8 | vChild[b];
        if(!vAddress || vAddress >= aState.file.eof || aSize > aState.file.eof - vAddress) return;   // not what it seemed
        if(aState.entries.count(vAddress)) continue;
        aState.entries[vAddress].state = Prefetcher::Queued;
        aState.queue.push_back(std::make_pair(vAddress, aSize));
        vQueued = true;
    }
    if(!vQueued) return;
    try{
        aState.threads.reserve(kPrefetchThreads);   // push_back must not throw: it would destroy a running thread
        while(aState.threads.size() < kPrefetchThreads) aState.threads.push_back(std::thread(prefetchWorker, &aState));
    }
    catch(...){}   // fewer helpers (with none, HDF5 reads every node itself)
    aState.changed.notify_all();
}

void prefetchWorker(Prefetcher* aState){
    Prefetcher& s = *aState;
    std::unique_lock<std::mutex> vLock(s.mutex);
    for(;;){
        s.changed.wait(vLock, [&s]{ return s.stop || !s.queue.empty(); });
        if(s.stop) return;
        const haddr_t vAddress = s.queue.front().first;
        const size_t vSize = s.queue.front().second;
        s.queue.pop_front();
        std::map<haddr_t, Prefetcher::Entry>::iterator it = s.entries.find(vAddress);
        if(it == s.entries.end() || it->second.state != Prefetcher::Queued) continue;   // HDF5 read it itself
        if(s.held + vSize > kPrefetchBytes){ s.entries.erase(it); continue; }
        try{
            std::vector<char> vBytes(vSize);
            it->second.state = Prefetcher::Reading;
            s.held += vSize;
            vLock.unlock();
            const bool vRead = preadAll(s.file.fd, vBytes.data(), vSize, vAddress);
            vLock.lock();
            it = s.entries.find(vAddress);               // still there: only this thread removes a Reading entry
            if(vRead){
                it->second.bytes.swap(vBytes);
                it->second.state = Prefetcher::Ready;
                queueChildren(s, it->second.bytes.data(), vSize);
            }
            else{
                s.held -= vSize;
                s.entries.erase(it);
            }
        }
        catch(...){                                      // out of memory: HDF5 reads that node itself
            if(!vLock.owns_lock()) vLock.lock();
            it = s.entries.find(vAddress);
            if(it != s.entries.end() && it->second.state != Prefetcher::Queued){
                s.held -= it->second.state == Prefetcher::Ready ? it->second.bytes.size() : vSize;
                s.entries.erase(it);
            }
        }
        s.changed.notify_all();
    }
}

#if defined(__linux__)
const long kNfs = 0x6969;   // NFS_SUPER_MAGIC
#endif

// Set when the driver could not open or read a file for want of memory. It must not throw through HDF5, which reports such
// a file as one that it cannot read (verifyImsLocked).
bool gPrefetchNoMemory = false;

H5FD_t* prefetchOpen(const char* aName, unsigned aFlags, hid_t, haddr_t){
    const int vFd = openToRead(aName, aFlags);
    if(vFd < 0) return NULL;
    #if defined(__linux__)
    struct statfs vFs;
    if(fstatfs(vFd, &vFs) == 0 && (long)vFs.f_type == kNfs){
        const int vFlags = fcntl(vFd, F_GETFL);
        if(vFlags != -1) fcntl(vFd, F_SETFL, vFlags | O_DIRECT);   // if refused: buffered reads
    }
    #endif
    struct stat vInfo;
    PrefetchFile* vFile = NULL;
    Watching* vWatching = NULL;
    try{
        if(gReadWatch && (!(vWatching = startWatching(aName, vFd)) || !takeState(*vWatching, vFd))) throw 0;
        if(fstat(vFd, &vInfo) < 0) throw 0;
        vFile = newDriverFile<PrefetchFile>(vFd, vInfo);
        if(!vFile) throw std::bad_alloc();
        vFile->watching = vWatching;
        vFile->p = new Prefetcher(vFile->file);
        return &vFile->file.pub;
    }
    catch(const std::bad_alloc&){ gPrefetchNoMemory = true; }
    catch(...){}
    if(vWatching) endWatching(vWatching, vFd);
    free(vFile);
    close(vFd);
    return NULL;
}

herr_t prefetchClose(H5FD_t* aFile){
    PrefetchFile* vFile = (PrefetchFile*)aFile;
    Prefetcher* vState = vFile->p;
    {
        std::lock_guard<std::mutex> vLock(vState->mutex);
        vState->stop = true;
    }
    vState->changed.notify_all();
    for(size_t i = 0; i < vState->threads.size(); ++i) vState->threads[i].join();
    if(vFile->watching) endWatching(vFile->watching, vFile->file.fd);
    const int vClosed = close(vFile->file.fd);
    delete vState;
    free(vFile);
    return vClosed == 0 ? 0 : -1;
}

herr_t prefetchQuery(const H5FD_t*, unsigned long* aFlags){
    if(aFlags) *aFlags = H5FD_FEAT_AGGREGATE_METADATA | H5FD_FEAT_DATA_SIEVE | H5FD_FEAT_DEFAULT_VFD_COMPATIBLE | H5FD_FEAT_POSIX_COMPAT_HANDLE;
    return 0;
}

herr_t prefetchRead(H5FD_t* aFile, H5FD_mem_t aType, hid_t, haddr_t aAddress, size_t aSize, void* aBuffer){
    Prefetcher& s = stateOf(aFile);
    try{
        std::unique_lock<std::mutex> vLock(s.mutex);
        std::map<haddr_t, Prefetcher::Entry>::iterator it = s.entries.find(aAddress);
        if(it != s.entries.end() && it->second.state == Prefetcher::Reading){
            s.changed.wait(vLock, [&]{
                it = s.entries.find(aAddress);
                return it == s.entries.end() || it->second.state != Prefetcher::Reading; });
        }
        if(it != s.entries.end() && it->second.state == Prefetcher::Ready && it->second.bytes.size() == aSize){
            memcpy(aBuffer, it->second.bytes.data(), aSize);
            s.held -= aSize;
            s.entries.erase(it);
            return 0;
        }
        if(it != s.entries.end()){                       // queued (or read with another size): read here instead
            if(it->second.state == Prefetcher::Ready) s.held -= it->second.bytes.size();
            s.entries.erase(it);
        }
        vLock.unlock();
        if(!preadAll(s.file.fd, (char*)aBuffer, aSize, aAddress)) return -1;
        if(aType == H5FD_MEM_BTREE){
            vLock.lock();
            queueChildren(s, (const char*)aBuffer, aSize);
        }
        return 0;
    }
    catch(const std::bad_alloc&){ gPrefetchNoMemory = true; return -1; }
    catch(...){ return -1; }
}

herr_t prefetchLock(H5FD_t*, hbool_t){ return 0; }
herr_t prefetchUnlock(H5FD_t*){ return 0; }

hid_t prefetchDriver(){
    static hid_t vId = H5I_INVALID_HID;
    static H5FD_class_t vClass;
    vClass.value = (H5FD_class_value_t)302;   // 256-511: drivers that are not registered with The HDF Group
    vClass.name = "piw_prefetch";
    vClass.open = prefetchOpen;
    vClass.close = prefetchClose;
    vClass.query = prefetchQuery;
    vClass.read = prefetchRead;
    vClass.lock = prefetchLock;
    vClass.unlock = prefetchUnlock;
    return registerDriver(vClass, vId);
}
#endif

// Files that another program may change while they are read. HDF5 takes a shared lock on every file it opens, which keeps
// other HDF5 programs from opening it for writing, but no other program from changing it. The bytes read then may be of
// two versions, so such a read is an error. On Linux and macOS every file is opened through the driver below, the parts
// of a link file too (HDF5 opens them with the link file's driver), and verifyIms uses the driver above. They take the
// file's state (its size and the times of its last change) before anything is read and compare it when the file is
// closed, after the last byte: if they differ, the call ends with an error. Where HDF5's lock is taken, the first state is
// the one under it, and HDF5 gives it back by closing the file: a writer that gave it back just now, or waits for it,
// changes nothing in between. fstat tells the state on a local file system.
// On another one the server is asked, on Linux; on NFS after the changes that programs on this machine made and that are
// still in its memory were written out, or the server's times would not be those of the bytes read here.
// The times advance in steps: on a local Linux file system with the kernel's clock tick, 1 to 10 ms. A change in the same
// tick as the one before it leaves the same times. So a file whose last change is in the current tick is looked at again
// in the next one, before it is read; a later change then has a later time. Since Linux 6.13 ext4, xfs, btrfs and tmpfs
// give the first change after a look at the times (fstat is one) a finer time of its own when the tick's would be the
// same: there the first state is enough, and a file with such a time, which is not the tick's, is not waited for.
// What stays unseen: a write call that began before the read and goes on (its time is that of its start), a change
// through a memory map to a page that was changed before, two changes in one step of a server's clock or of a file
// system with coarser times (FAT, or ext4 with inodes of 128 bytes: 1 or 2 s), on another network file system than NFS
// a change whose times the server gives only when the writer has closed the file, and on macOS a change by another
// machine that the system has not noticed yet. On SMB file times are whole seconds there, and HDF5's lock makes another
// client's writes fail, which can leave the file half written: that is read without an error, too. A program on the server
// itself is not kept out, and the Mac may go on giving the old voxels.
// The NFS client drops a file's pages from the machine's memory when a lock is taken, so that no read ever finds them
// there. Where it can, the driver only asks the server whether a writer has the file locked, which is an error as before,
// and takes no lock. But the machine may hold pages from before another machine changed the file: the client drops them
// when it sees a change from elsewhere, but not always, as when a program here had the file open for writing, too. So the
// lock is taken, and the pages dropped, the first time that this process reads a file in a given state. Only a file in the
// state that such a read saw, before and after it, is read without the lock, and that only on mounts with version 3 and
// locks that all machines see (asksForLocks), and unless HDF5_USE_FILE_LOCKING is set: then HDF5 decides about locks.
// A server's clock advances in steps, and two changes within a step leave the same times: a file changed in the last
// seconds is locked, and not remembered.
#ifndef _WIN32
struct FileState {
    dev_t dev; ino_t ino; int64_t size;
    int64_t seconds; uint32_t nanoseconds;               // of the last change of its bytes
    int64_t statusSeconds; uint32_t statusNanoseconds;   // and of those, its name, owner, mode or times
    // The status alone changes with a rename or a chmod, but also when a program sets the time of the last change back
    // after it wrote (as a copy that keeps the times does).
    bool sameBytes(const FileState& b) const {
        return dev == b.dev && ino == b.ino && size == b.size && seconds == b.seconds && nanoseconds == b.nanoseconds;
    }
    bool same(const FileState& b) const { return sameBytes(b) && statusSeconds == b.statusSeconds && statusNanoseconds == b.statusNanoseconds; }
};

void testStep(detail::ReadStep aStep){ if(detail::gReadWatchTest.step) detail::gReadWatchTest.step(aStep); }

// Where a file is: Local if fstat tells the truth about it, Other: on another network file system, or an unknown one.
enum class Storage { Local, Nfs, Other };
Storage storageOf(int aFd, const char* aName){
    #if defined(__linux__)
    if(detail::gReadWatchTest.everyFile && (!detail::gReadWatchTest.only || strstr(aName, detail::gReadWatchTest.only))) return Storage::Nfs;
    if(detail::gReadWatchTest.otherNetwork) return Storage::Other;
    struct statfs vFs;
    if(fstatfs(aFd, &vFs) != 0) return Storage::Nfs;
    switch((unsigned long)vFs.f_type & 0xffffffffUL){
        case (unsigned long)kNfs: return Storage::Nfs;
        case 0x01021994UL:   // tmpfs
        case 0x0000ef53UL:   // ext2, ext3, ext4
        case 0x58465342UL:   // xfs
        case 0x9123683eUL:   // btrfs
        case 0x2fc12fc1UL:   // zfs
        case 0xf2f52010UL:   // f2fs
            return Storage::Local;
        default: return Storage::Other;
    }
    #else
    (void)aName;
    if(detail::gReadWatchTest.otherNetwork) return Storage::Other;
    struct statfs vFs;
    return fstatfs(aFd, &vFs) == 0 && (vFs.f_flags & MNT_LOCAL) ? Storage::Local : Storage::Other;
    #endif
}

FileState stateFrom(const struct stat& aInfo){
    #ifdef __APPLE__
    const struct timespec vChanged = aInfo.st_mtimespec, vStatus = aInfo.st_ctimespec;
    #else
    const struct timespec vChanged = aInfo.st_mtim, vStatus = aInfo.st_ctim;
    #endif
    const FileState vState = {aInfo.st_dev, aInfo.st_ino, (int64_t)aInfo.st_size, vChanged.tv_sec, (uint32_t)vChanged.tv_nsec,
                              vStatus.tv_sec, (uint32_t)vStatus.tv_nsec};
    return vState;
}

// The state of an open file. Of one that is not local fstat may give the one the client remembers, so the server is
// asked. Through the descriptor, so that a file that took over the name is not taken for this one.
bool fileState(int aFd, Storage aStorage, FileState& aState){
    struct stat vInfo;
    #if defined(__linux__)
    if(aStorage == Storage::Nfs){
        // The NFS client writes all programs' changes out before it gives a lock back. This one nobody has: no lock changes,
        // and an error of those writes stays for the writer's own fsync or close, which an fsync here would take from it.
        struct flock vNone;
        memset(&vNone, 0, sizeof vNone);
        vNone.l_type = F_UNLCK;
        vNone.l_whence = SEEK_SET;
        (void)fcntl(aFd, F_OFD_SETLK, &vNone);
    }
    if(aStorage != Storage::Local){
        #ifdef AT_STATX_FORCE_SYNC
        const unsigned kWanted = STATX_SIZE | STATX_MTIME | STATX_CTIME;
        struct statx vNew;
        if(statx(aFd, "", AT_EMPTY_PATH | AT_STATX_FORCE_SYNC, kWanted, &vNew) == 0 && (vNew.stx_mask & kWanted) == kWanted){
            if(fstat(aFd, &vInfo) != 0) return false;
            const FileState vState = {vInfo.st_dev, vInfo.st_ino, (int64_t)vNew.stx_size, vNew.stx_mtime.tv_sec, vNew.stx_mtime.tv_nsec,
                                      vNew.stx_ctime.tv_sec, vNew.stx_ctime.tv_nsec};
            aState = vState;
            return true;
        }
        #endif
        const int vFd = open(("/proc/self/fd/" + std::to_string(aFd)).c_str(), O_RDONLY | O_CLOEXEC);   // open asks the server
        const bool vGot = fstat(vFd < 0 ? aFd : vFd, &vInfo) == 0;   // (without /proc: as the client remembers it)
        if(vFd >= 0) close(vFd);
        if(vGot) aState = stateFrom(vInfo);
        return vGot;
    }
    #else
    (void)aStorage;
    #endif
    if(fstat(aFd, &vInfo) != 0) return false;
    aState = stateFrom(vInfo);
    return true;
}

// The state of a file that is about to be read, with a last change before the current tick of the clock; aBusy: it was
// changed in every tick while this waited.
bool stateToCompare(int aFd, Storage aStorage, FileState& aState, bool& aBusy){
    aBusy = false;
    if(!fileState(aFd, aStorage, aState)) return false;
    #if defined(__linux__)
    if(aStorage == Storage::Nfs) return true;
    const auto thisTick = [&]{
        struct timespec vNow;   // the clock of the times; read after the state
        return clock_gettime(CLOCK_REALTIME_COARSE, &vNow) == 0 && vNow.tv_sec == aState.statusSeconds && (uint32_t)vNow.tv_nsec == aState.statusNanoseconds;
    };
    for(int vTry = 0; thisTick(); ++vTry){
        if(vTry == 10){ aBusy = true; return true; }
        struct timespec vTick;
        if(clock_getres(CLOCK_REALTIME_COARSE, &vTick) != 0) return true;
        nanosleep(&vTick, NULL);
        testStep(detail::ReadStep::Waited);
        if(!fileState(aFd, aStorage, aState)) return false;
    }
    #endif
    return true;
}

// True if a file system's mount is one where a lock may be asked for (detail::asksForLocks).
bool mountAsksForLocks(dev_t aDevice){
    #if defined(__linux__)
    const std::string vDevice = std::to_string(major(aDevice)) + ":" + std::to_string(minor(aDevice));
    std::ifstream vMounts("/proc/self/mountinfo");
    std::string vLine;
    while(std::getline(vMounts, vLine)){   // id, parent, major:minor, root, mount point, options, [tags], -, type, source, options
        std::istringstream vFields(vLine);
        std::string vField, vType, vSource, vOptions;
        vFields >> vField >> vField >> vField;
        if(vField != vDevice) continue;
        while(vFields >> vField && vField != "-"){}
        vFields >> vType >> vSource >> vOptions;
        return detail::asksForLocks(vType, vOptions);
    }
    #else
    (void)aDevice;
    #endif
    return false;
}

struct Watching {
    std::string name;
    Storage storage;
    dev_t dev; ino_t ino;
    FileState state;                 // before the first byte is read
    bool known;                      // it was taken
    bool asks;                       // the lock is asked for, not taken
    bool settled;                    // not changed in the last seconds
    bool locked;                     // the lock was taken
};
struct WatchedFile {
    DriverFile file;                 // first
    Watching* watching;
};

// One call of the library: what it found out about the files it opened.
struct ReadWatch {
    std::map<dev_t, bool> asks;                 // by file system
    std::map<std::string, FileState> seen;      // the files opened, some parts of a link file many times
    std::string changed;                        // the first file that was changed
    std::string touched;                        // the first one of which only the status did
    bool noMemory;                              // a file was not opened, or not compared, for want of memory
    ReadWatch* before;
    ReadWatch();
    ~ReadWatch();
    bool mayAsk(dev_t aDevice){
        if(getenv("HDF5_USE_FILE_LOCKING")) return false;
        if(detail::gReadWatchTest.everyFile) return !detail::gReadWatchTest.neverAsk;
        std::map<dev_t, bool>::iterator it = asks.find(aDevice);
        if(it == asks.end()) it = asks.insert(std::make_pair(aDevice, mountAsksForLocks(aDevice))).first;
        return it->second;
    }
    // On another network file system the times alone may still settle after the writer closed the file (SMB): read again.
    void compare(const Watching& aFile, const FileState& aBefore, const FileState& aNow){
        const bool vTimes = aFile.storage == Storage::Other && !aNow.sameBytes(aBefore) && aNow.size == aBefore.size && aNow.dev == aBefore.dev && aNow.ino == aBefore.ino;
        if(!aNow.sameBytes(aBefore) && !vTimes){ if(changed.empty()) changed = aFile.name; }
        else if(!aNow.same(aBefore) && touched.empty() && (vTimes || named(aFile.name, aNow))) touched = aFile.name;
    }
    // Whether the file still has its name. One that was removed, renamed or replaced meanwhile has another status for that
    // reason, and its bytes are those that were read.
    static bool named(const std::string& aName, const FileState& aState){
        struct stat vInfo;
        return stat(aName.c_str(), &vInfo) != 0 ? errno != ENOENT : vInfo.st_dev == aState.dev && vInfo.st_ino == aState.ino;
    }
};
ReadWatch* gReadWatch = NULL;        // the running call's (one at a time: the library mutex)
ReadWatch::ReadWatch() : noMemory(false), before(gReadWatch) { gReadWatch = this; }
ReadWatch::~ReadWatch(){ gReadWatch = before; }

// The files on NFS that this process read with the lock, in the state they had. The pages that the machine holds of a file
// that is still in this state came from the server after that lock was taken.
std::map<std::pair<dev_t, ino_t>, FileState> gReadLocked;
const size_t kMostRemembered = 10000;

// Takes the state of a file that is about to be read, and tells whether it settled.
bool takeState(Watching& aFile, int aFd){   // called by HDF5, as all of these: nothing may throw
    bool vBusy = false;
    try{
        aFile.known = stateToCompare(aFd, aFile.storage, aFile.state, vBusy);
        if(vBusy && gReadWatch->touched.empty()) gReadWatch->touched = aFile.name;
    }
    catch(...){ gReadWatch->noMemory = true; aFile.known = false; }
    if(aFile.known) aFile.settled = (int64_t)time(NULL) - std::max(aFile.state.seconds, aFile.state.statusSeconds) >= detail::gReadWatchTest.settled;   // (the two clocks may differ a little)
    return aFile.known;
}

// Finds out where a file is and whether it may be read without the lock; only then its state is taken here.
Watching* startWatching(const char* aName, int aFd){
    Watching* vFile = NULL;
    try{
        struct stat vInfo;
        if(fstat(aFd, &vInfo) != 0) return NULL;
        vFile = new Watching();
        vFile->name = aName;
        vFile->storage = storageOf(aFd, aName);
        vFile->dev = vInfo.st_dev;
        vFile->ino = vInfo.st_ino;
        const std::map<std::pair<dev_t, ino_t>, FileState>::const_iterator vRead = gReadLocked.find(std::make_pair(vFile->dev, vFile->ino));
        if(vFile->storage == Storage::Nfs && vRead != gReadLocked.end() && gReadWatch->mayAsk(vFile->dev) && takeState(*vFile, aFd))
            vFile->asks = vFile->settled && vRead->second.same(vFile->state);
        return vFile;
    }
    catch(...){ gReadWatch->noMemory = true; }
    delete vFile;
    return NULL;
}

// Compares the state that a file has after it was read with the one before, and that with the one of its first opening.
void endWatching(Watching* aWatching, int aFd){
    if(gReadWatch && aWatching->known && gReadWatch->changed.empty()){   // (not known: nothing was read)
        FileState vNow;
        bool vSame = false;
        try{
            testStep(detail::ReadStep::Compared);
            gReadWatch->compare(*aWatching, gReadWatch->seen.insert(std::make_pair(aWatching->name, aWatching->state)).first->second, aWatching->state);
            if(fileState(aFd, aWatching->storage, vNow)){
                gReadWatch->compare(*aWatching, aWatching->state, vNow);
                vSame = vNow.same(aWatching->state);
            }
            else gReadWatch->changed = aWatching->name;
        }
        catch(...){ gReadWatch->noMemory = true; }
        try{
            if(vSame && aWatching->settled && aWatching->locked && aWatching->storage == Storage::Nfs){
                if(gReadLocked.size() >= kMostRemembered) gReadLocked.clear();
                gReadLocked[std::make_pair(vNow.dev, vNow.ino)] = vNow;
            }
        }
        catch(...){}                                               // locked again the next time
    }
    delete aWatching;
}

H5FD_t* watchedOpen(const char* aName, unsigned aFlags, hid_t, haddr_t){
    const int vFd = gReadWatch ? openToRead(aName, aFlags) : -1;
    if(vFd < 0) return NULL;
    struct stat vInfo;
    WatchedFile* vFile = NULL;
    if(fstat(vFd, &vInfo) == 0){
        vFile = newDriverFile<WatchedFile>(vFd, vInfo);
        if(!vFile) gReadWatch->noMemory = true;
        else if((vFile->watching = startWatching(aName, vFd))) return &vFile->file.pub;
    }
    free(vFile);
    close(vFd);
    return NULL;
}

herr_t watchedClose(H5FD_t* aFile){
    WatchedFile* vFile = (WatchedFile*)aFile;
    endWatching(vFile->watching, vFile->file.fd);
    const int vClosed = close(vFile->file.fd);
    free(vFile);
    testStep(detail::ReadStep::Closed);
    return vClosed == 0 ? 0 : -1;
}

herr_t watchedQuery(const H5FD_t*, unsigned long* aFlags){
    if(aFlags) *aFlags = H5FD_FEAT_AGGREGATE_METADATA | H5FD_FEAT_ACCUMULATE_METADATA | H5FD_FEAT_DATA_SIEVE |
                         H5FD_FEAT_AGGREGATE_SMALLDATA | H5FD_FEAT_POSIX_COMPAT_HANDLE | H5FD_FEAT_DEFAULT_VFD_COMPATIBLE;
    return 0;
}

bool takeState(WatchedFile& aFile){
    if(!takeState(*aFile.watching, aFile.file.fd)) return false;
    aFile.file.eof = (haddr_t)aFile.watching->state.size;
    return true;
}
herr_t watchedRead(H5FD_t* aFile, H5FD_mem_t, hid_t, haddr_t aAddress, size_t aSize, void* aBuffer){
    WatchedFile* vFile = (WatchedFile*)aFile;
    if(!vFile->watching->known && !takeState(*vFile)) return -1;   // HDF5_USE_FILE_LOCKING=FALSE: no lock was asked for
    return preadAll(((DriverFile*)aFile)->fd, (char*)aBuffer, aSize, aAddress) ? 0 : -1;
}

// Whether a file system without locks is no error: as HDF5's own driver has it.
bool ignoresNoLocks(){
    const char* const vSet = getenv("HDF5_USE_FILE_LOCKING");
    return !vSet || (strcmp(vSet, "TRUE") != 0 && strcmp(vSet, "1") != 0 && strcmp(vSet, "FALSE") != 0 && strcmp(vSet, "0") != 0);
}

// HDF5 calls it right after the file is opened, before it reads. Where the lock is only asked for, a program that locks the
// file after the answer writes after the state was taken.
herr_t watchedLock(H5FD_t* aFile, hbool_t aWrite){
    WatchedFile* vFile = (WatchedFile*)aFile;
    if(vFile->watching->asks && !aWrite){
        struct flock vLock;
        memset(&vLock, 0, sizeof vLock);
        vLock.l_type = F_RDLCK;
        vLock.l_whence = SEEK_SET;   // the whole file
        if(fcntl(vFile->file.fd, F_GETLK, &vLock) == 0){
            if(vLock.l_type != F_UNLCK){ vFile->watching->known = false; return -1; }   // a writer's lock is the error, not its changes
            ++detail::gReadWatchTest.asked;
            testStep(detail::ReadStep::Opened);
            return 0;
        }
        vFile->watching->asks = false;
    }
    vFile->watching->locked = flock(vFile->file.fd, (aWrite ? LOCK_EX : LOCK_SH) | LOCK_NB) == 0;
    if(!vFile->watching->locked && !(errno == ENOSYS && ignoresNoLocks())){ vFile->watching->known = false; return -1; }
    if(!takeState(*vFile)) return -1;   // not before: what a writer did until it gave the lock back is no change
    ++detail::gReadWatchTest.taken;
    testStep(detail::ReadStep::Opened);
    return 0;
}
herr_t watchedUnlock(H5FD_t* aFile){
    WatchedFile* vFile = (WatchedFile*)aFile;
    return vFile->watching->asks || flock(vFile->file.fd, LOCK_UN) == 0 || errno == ENOSYS ? 0 : -1;
}

hid_t watchedDriver(){
    static hid_t vId = H5I_INVALID_HID;
    static H5FD_class_t vClass;
    vClass.value = (H5FD_class_value_t)303;   // as the prefetch driver's
    vClass.name = "piw_watched";
    vClass.open = watchedOpen;
    vClass.close = watchedClose;
    vClass.query = watchedQuery;
    vClass.read = watchedRead;
    vClass.lock = watchedLock;
    vClass.unlock = watchedUnlock;
    return registerDriver(vClass, vId);
}

// How to open a file with it: H5P_DEFAULT if HDF5_DRIVER names another driver. Kept, since making it for each opening
// took 4 % of the time of a small file's read.
hid_t watchedAccess(){
    static hid_t vId = H5I_INVALID_HID;
    if(vId >= 0 && H5Iis_valid(vId) > 0) return vId;
    const hid_t vDriver = watchedDriver();
    vId = H5Pcreate(H5P_FILE_ACCESS);
    const bool vOther = vId >= 0 && H5Pget_driver(vId) != H5FD_SEC2;
    if(vId >= 0 && vDriver >= 0 && !vOther && H5Pset_driver(vId, vDriver, NULL) >= 0) return vId;
    if(vId >= 0) H5Pclose(vId);
    vId = H5I_INVALID_HID;
    if(vOther) return H5P_DEFAULT;
    gReadWatch->noMemory = true;      // never a read that is not compared
    return vId;
}
#else
struct ReadWatch { std::string changed, touched; bool noMemory = false; };
#endif

// Runs a call that opens files with openFile and closes them all; one that was changed meanwhile is its error, whatever
// else the call says. If only a file's status changed, which does not tell whether its bytes did, the call runs again.
template<class Call> Status watched(const Call& aCall){
    for(int vTry = 1;; ++vTry){
        ReadWatch vWatch;
        const Status vStatus = aCall();
        if(vWatch.noMemory) throw std::bad_alloc();
        if(vWatch.changed.empty() && vWatch.touched.empty()) return vStatus;
        if(vWatch.changed.empty() && vTry < 3) continue;
        return Status(Code::ReadFailed, (vWatch.changed.empty() ? vWatch.touched : vWatch.changed) + " was changed by another program while it was read; read it again when that program is done");
    }
}

// aPrefetch: through the Prefetch driver (POSIX); else, not on Windows, through the one above, unless HDF5_DRIVER names another
// one; else HDF5's default one. External links (a link file's parts) are opened with the same driver.
Status openFile(const std::string& aFile, Hid& aId, bool aPrefetch = false){
    struct stat vInfo;
    if(stat(aFile.c_str(), &vInfo) != 0) return Status(Code::NotFound, aFile + " does not exist.");
    Hid vFapl;
    #ifndef _WIN32
    if(aPrefetch){
        const hid_t vDriver = prefetchDriver();
        vFapl.reset(H5Pcreate(H5P_FILE_ACCESS), H5Pclose);
        if(vDriver < 0 || !vFapl.valid() || H5Pset_driver(vFapl, vDriver, NULL) < 0) vFapl.reset(-1, NULL);
    }
    const hid_t vAccess = !aPrefetch && gReadWatch ? watchedAccess() : vFapl.valid() ? (hid_t)vFapl : H5P_DEFAULT;
    #else
    (void)aPrefetch;
    const hid_t vAccess = H5P_DEFAULT;
    #endif
    hid_t vId = H5Fopen(aFile.c_str(), H5F_ACC_RDONLY, vAccess);
    if(vId < 0) return Status(Code::ReadFailed, "could not open " + aFile + " as an HDF5 file");
    aId.reset(vId, H5Fclose);
    return Status();
}

void appendNumber(std::string& aText, const char* aFormat, ...)
#if defined(__GNUC__) && !defined(_WIN32)
    __attribute__((format(printf, 2, 3)))
#endif
    ;
void appendNumber(std::string& aText, const char* aFormat, ...){
    char vBuffer[64];
    va_list vArgs;
    va_start(vArgs, aFormat);
    vsnprintf(vBuffer, sizeof(vBuffer), aFormat, vArgs);
    va_end(vArgs);
    if(!aText.empty()) aText += ' ';
    aText += vBuffer;
}

// An attribute as text: strings as they are (.ims attributes are 1-D arrays of 1-byte strings
// without a NUL; trailing NUL padding is dropped), numbers separated by spaces.
bool attributeText(hid_t aObject, const char* aName, std::string& aText){
    aText.clear();
    Hid vAttr(H5Aopen(aObject, aName, H5P_DEFAULT), H5Aclose);
    if(!vAttr.valid()) return false;
    Hid vType(H5Aget_type(vAttr), H5Tclose), vSpace(H5Aget_space(vAttr), H5Sclose);
    if(!vType.valid() || !vSpace.valid()) return false;
    hssize_t vCount = H5Sget_simple_extent_npoints(vSpace);
    if(vCount < 0) return false;
    const H5T_class_t vClass = H5Tget_class(vType);
    if(vClass == H5T_STRING && H5Tis_variable_str(vType) > 0){
        std::vector<char*> vStrings((size_t)vCount, (char*)NULL);
        Hid vMemType(H5Tcopy(H5T_C_S1), H5Tclose);
        H5Tset_size(vMemType, H5T_VARIABLE);
        H5Tset_cset(vMemType, H5Tget_cset(vType));   // HDF5 converts no character sets; h5py's strings are UTF-8
        if(vCount && H5Aread(vAttr, vMemType, vStrings.data()) < 0) return false;
        for(size_t i = 0; i < vStrings.size(); ++i){
            if(i) aText += '\n';
            if(vStrings[i]) aText += vStrings[i];
        }
        if(vCount) H5Treclaim(vMemType, vSpace, H5P_DEFAULT, vStrings.data());
        return true;
    }
    if(vClass == H5T_STRING){
        std::vector<char> vBytes((size_t)vCount*H5Tget_size(vType) + 1, 0);
        if(vCount && H5Aread(vAttr, vType, vBytes.data()) < 0) return false;
        aText.assign(vBytes.data(), vBytes.size() - 1);
        const size_t vNul = aText.find('\0');
        if(vNul != std::string::npos) aText.erase(vNul);
        return true;
    }
    if(vClass == H5T_INTEGER){
        const bool vSigned = H5Tget_sign(vType) == H5T_SGN_2;
        if(vSigned){
            std::vector<long long> vValues((size_t)vCount);
            if(vCount && H5Aread(vAttr, H5T_NATIVE_LLONG, vValues.data()) < 0) return false;
            for(size_t i = 0; i < vValues.size(); ++i) appendNumber(aText, "%lld", vValues[i]);
        } else {
            std::vector<unsigned long long> vValues((size_t)vCount);
            if(vCount && H5Aread(vAttr, H5T_NATIVE_ULLONG, vValues.data()) < 0) return false;
            for(size_t i = 0; i < vValues.size(); ++i) appendNumber(aText, "%llu", vValues[i]);
        }
        return true;
    }
    if(vClass == H5T_FLOAT){
        const bool vSingle = H5Tget_size(vType) <= 4;
        std::vector<double> vValues((size_t)vCount);
        if(vCount && H5Aread(vAttr, H5T_NATIVE_DOUBLE, vValues.data()) < 0) return false;
        for(size_t i = 0; i < vValues.size(); ++i) aText += (i ? " " : "") + numbertext::format(vSingle ? "%.9g" : "%.17g", vValues[i]);
        return true;
    }
    aText = "<attribute of HDF5 type class " + std::to_string((int)vClass) + ">";
    return true;
}

// The names of an object's attributes, or of a group's links, in name order; false if they cannot be read.
bool attributeNames(hid_t aObject, std::vector<std::string>& aNames){
    aNames.clear();
    H5O_info2_t vInfo;
    if(H5Oget_info3(aObject, &vInfo, H5O_INFO_NUM_ATTRS) < 0) return false;
    for(hsize_t i = 0; i < vInfo.num_attrs; ++i){
        ssize_t vLength = H5Aget_name_by_idx(aObject, ".", H5_INDEX_NAME, H5_ITER_INC, i, NULL, 0, H5P_DEFAULT);
        if(vLength < 0) return false;
        std::vector<char> vName((size_t)vLength + 1, 0);
        if(H5Aget_name_by_idx(aObject, ".", H5_INDEX_NAME, H5_ITER_INC, i, vName.data(), vName.size(), H5P_DEFAULT) < 0) return false;
        aNames.push_back(vName.data());
    }
    return true;
}

bool linkNames(hid_t aGroup, std::vector<std::string>& aNames){
    aNames.clear();
    H5G_info_t vInfo;
    if(H5Gget_info(aGroup, &vInfo) < 0) return false;
    for(hsize_t i = 0; i < vInfo.nlinks; ++i){
        ssize_t vLength = H5Lget_name_by_idx(aGroup, ".", H5_INDEX_NAME, H5_ITER_INC, i, NULL, 0, H5P_DEFAULT);
        if(vLength < 0) return false;
        std::vector<char> vName((size_t)vLength + 1, 0);
        if(H5Lget_name_by_idx(aGroup, ".", H5_INDEX_NAME, H5_ITER_INC, i, vName.data(), vName.size(), H5P_DEFAULT) < 0) return false;
        aNames.push_back(vName.data());
    }
    return true;
}

// Every attribute of the object at aPath and below it, depth first in name order. Hard and
// external links are followed (a linkparts .ims holds its data behind external links); soft links are not (they could
// make a cycle). What HDF5 cannot open behind a link to another file (aLinked) is left out: this file is sound. So a
// circle of external links ends, too: HDF5 follows at most 16 links in a path.
Status collectAttributes(hid_t aFile, const std::string& aPath, bool aLinked, std::vector<std::pair<std::string, std::string> >& aOut){
    Hid vObject(H5Oopen(aFile, aPath.c_str(), H5P_DEFAULT), H5Oclose);
    if(!vObject.valid()) return aLinked ? Status() : cannotOpen(aFile, aPath);
    const std::string vPrefix = aPath == "/" ? "/" : aPath + "/";
    std::vector<std::string> vNames;
    if(!attributeNames(vObject, vNames)) return cannotRead(aFile, "the attributes", aPath, vObject);
    for(size_t i = 0; i < vNames.size(); ++i){
        std::string vText;
        if(!attributeText(vObject, vNames[i].c_str(), vText)) return cannotRead(aFile, "the attribute " + vNames[i], aPath, vObject);
        aOut.push_back(std::make_pair(vPrefix + vNames[i], vText));
    }
    H5O_info2_t vInfo;
    if(H5Oget_info3(vObject, &vInfo, H5O_INFO_BASIC) < 0) return cannotRead(aFile, "the type", aPath, vObject);
    if(vInfo.type != H5O_TYPE_GROUP) return Status();
    if(!linkNames(vObject, vNames)) return cannotRead(aFile, "the links", aPath, vObject);
    Status vStatus;
    for(size_t i = 0; vStatus.ok() && i < vNames.size(); ++i){
        H5L_info2_t vLink;
        if(H5Lget_info2(vObject, vNames[i].c_str(), &vLink, H5P_DEFAULT) < 0) return cannotRead(aFile, "the link " + vNames[i], aPath, vObject);
        if(vLink.type != H5L_TYPE_SOFT) vStatus = collectAttributes(aFile, vPrefix + vNames[i], vLink.type != H5L_TYPE_HARD, aOut);
    }
    return vStatus;
}

// An attribute's text, "" if there is no such object or attribute.
Status objectAttribute(hid_t aFile, const std::string& aPath, const std::string& aName, std::string& aText){
    aText.clear();
    bool vFound = false;
    Status vStatus = findObject(aFile, aPath, vFound);
    if(!vStatus.ok() || !vFound) return vStatus;
    Hid vObject(H5Oopen(aFile, aPath.c_str(), H5P_DEFAULT), H5Oclose);
    if(!vObject.valid()) return cannotOpen(aFile, aPath);
    const htri_t vHas = H5Aexists(vObject, aName.c_str());
    if(vHas < 0 || (vHas > 0 && !attributeText(vObject, aName.c_str(), aText))) return cannotRead(aFile, "the attribute " + aName, aPath, vObject);
    return Status();
}

Status dataTypeOf(hid_t aDataset, const std::string& aPath, DataType& aType){
    Hid vType(H5Dget_type(aDataset), H5Tclose);
    if(!vType.valid()) return Status(Code::ReadFailed, "could not read the type of " + aPath);
    const H5T_class_t vClass = H5Tget_class(vType);
    const size_t vSize = H5Tget_size(vType);
    if(vClass == H5T_INTEGER && H5Tget_sign(vType) == H5T_SGN_NONE){
        if(vSize == 1){ aType = DataType::UInt8; return Status(); }
        if(vSize == 2){ aType = DataType::UInt16; return Status(); }
        if(vSize == 4){ aType = DataType::UInt32; return Status(); }
    }
    if(vClass == H5T_FLOAT && vSize == 4){ aType = DataType::Float32; return Status(); }
    return Status(Code::Unsupported, aPath + " holds a sample type other than uint8, uint16, uint32 or float32.");
}

const char* dataTypeName(DataType aType){
    switch(aType){
        case DataType::UInt8: return "uint8";
        case DataType::UInt16: return "uint16";
        case DataType::UInt32: return "uint32";
        case DataType::Float32: return "float32";
    }
    return "unknown";
}

size_t dataTypeBytes(DataType aType){
    return aType == DataType::UInt8 ? 1 : aType == DataType::UInt16 ? 2 : 4;
}

// ImageSizeX/Y/Z of a dataset group.
Status imageSize(hid_t aFile, const std::string& aGroup, uint64_t aSize[3]){
    static const char* const kNames[3] = {"ImageSizeX", "ImageSizeY", "ImageSizeZ"};
    for(int i = 0; i < 3; ++i){
        std::string vText;
        const Status vStatus = objectAttribute(aFile, aGroup, kNames[i], vText);
        if(!vStatus.ok()) return vStatus;
        char* vEnd = NULL;
        aSize[i] = strtoull(vText.c_str(), &vEnd, 10);
        if(vText.empty() || *vEnd || !aSize[i]) return Status(Code::ReadFailed, aGroup + " has no usable " + kNames[i] + ".");
    }
    return Status();
}

// The filter pipeline of a Data dataset: only shuffle and LZ4 are decoded here.
struct Pipeline {
    std::vector<H5Z_filter_t> filters;   // in the order they were applied when writing
    size_t shuffleBytes = 0;
};

Status pipelineOf(hid_t aDataset, const std::string& aPath, Pipeline& aPipeline){
    Hid vPlist(H5Dget_create_plist(aDataset), H5Pclose);
    if(!vPlist.valid()) return Status(Code::ReadFailed, "could not read the creation properties of " + aPath);
    if(H5Pget_layout(vPlist) != H5D_CHUNKED) return Status(Code::Unsupported, aPath + " is not chunked.");
    const int vCount = H5Pget_nfilters(vPlist);
    if(vCount < 0) return Status(Code::ReadFailed, "could not read the filters of " + aPath);
    for(int i = 0; i < vCount; ++i){
        unsigned vFlags = 0, vConfig = 0;
        size_t vNValues = 8;
        unsigned vValues[8] = {0};
        char vName[64];
        const H5Z_filter_t vId = H5Pget_filter2(vPlist, (unsigned)i, &vFlags, &vNValues, vValues, sizeof(vName), vName, &vConfig);
        if(vId == H5Z_FILTER_SHUFFLE) aPipeline.shuffleBytes = vNValues && vValues[0] ? vValues[0] : 1;
        else if(vId != kFilterLZ4){
            return Status(Code::Unsupported, aPath + " uses HDF5 filter " + std::to_string((int)vId) +
                          "; only files with LZ4 chunks (as this library writes) can be read.");
        }
        aPipeline.filters.push_back(vId);
    }
    return Status();
}

// Undoes the lz4 filter; false if it does not decode or gives more than aLimit bytes.
bool lz4Decode(const std::vector<uint8_t>& aIn, std::vector<uint8_t>& aOut, uint64_t aLimit){
    uint64_t vRaw = 0;
    if(!detail::lz4Header(aIn.data(), aIn.size(), vRaw) || vRaw > aLimit) return false;
    aOut.resize((size_t)vRaw);
    return detail::lz4DecodeTo(aIn.data(), aIn.size(), aOut.data(), aOut.size());
}

// Undoes the HDF5 byte shuffle: byte b of element k was stored at b*n + k.
void unshuffle(const std::vector<uint8_t>& aIn, std::vector<uint8_t>& aOut, size_t aBytes){
    aOut.resize(aIn.size());
    const size_t vN = aIn.size()/aBytes;
    for(size_t b = 0; b < aBytes; ++b){
        const uint8_t* vSrc = aIn.data() + b*vN;
        uint8_t* vDst = aOut.data() + b;
        for(size_t k = 0; k < vN; ++k) vDst[k*aBytes] = vSrc[k];
    }
    if(vN*aBytes < aIn.size()) memcpy(aOut.data() + vN*aBytes, aIn.data() + vN*aBytes, aIn.size() - vN*aBytes);
}

// Decodes one stored chunk in place (aWork is scratch), whatever its filters; false if it does not decode to aBytes.
bool decodeChunk(const Pipeline& aPipeline, unsigned aMask, std::vector<uint8_t>& aChunk, std::vector<uint8_t>& aWork,
                 size_t aBytes){
    for(int i = (int)aPipeline.filters.size() - 1; i >= 0; --i){
        if(aMask & (1u << i)) continue;   // bit i set: filter i was skipped for this chunk
        if(aPipeline.filters[i] == kFilterLZ4){
            if(!lz4Decode(aChunk, aWork, detail::storedLimit(aBytes))) return false;
        } else if(aPipeline.shuffleBytes > 1){
            unshuffle(aChunk, aWork, aPipeline.shuffleBytes);
        } else continue;
        aChunk.swap(aWork);
    }
    return aChunk.size() == aBytes;
}

// Turns the bytes of every sample round (big-endian data).
void swapBytes(std::vector<uint8_t>& aData, size_t aBytes){
    for(size_t i = 0; i + aBytes <= aData.size(); i += aBytes) std::reverse(aData.begin() + i, aData.begin() + i + aBytes);
}

// Copies the part of a decoded chunk (dims aChunk, X fastest, at aOrigin) inside [aStart, aEnd)
// to the output; with aData NULL it writes zeros there (a chunk that is not stored; its fill value is 0).
template<typename T>
void scatterChunk(const T* aData, const uint64_t aChunk[3], const uint64_t aOrigin[3], const uint64_t aStart[3],
                  const uint64_t aEnd[3], T* aOut, const int64_t aStride[3]){
    uint64_t vLo[3], vHi[3];
    for(int i = 0; i < 3; ++i){
        vLo[i] = std::max(aOrigin[i], aStart[i]);
        vHi[i] = std::min(aOrigin[i] + aChunk[i], aEnd[i]);
        if(vLo[i] >= vHi[i]) return;
    }
    const uint64_t vN = vHi[0] - vLo[0];
    for(uint64_t z = vLo[2]; z < vHi[2]; ++z){
        for(uint64_t y = vLo[1]; y < vHi[1]; ++y){
            T* vDst = aOut + (int64_t)(vLo[0] - aStart[0])*aStride[0] + (int64_t)(y - aStart[1])*aStride[1] +
                      (int64_t)(z - aStart[2])*aStride[2];
            const T* vSrc = aData ? aData + (vLo[0] - aOrigin[0]) + (y - aOrigin[1])*aChunk[0] +
                                    (z - aOrigin[2])*aChunk[0]*aChunk[1] : NULL;
            if(aStride[0] == 1){
                if(vSrc) memcpy(vDst, vSrc, vN*sizeof(T));
                else memset(vDst, 0, vN*sizeof(T));
            } else if(vSrc){
                for(uint64_t x = 0; x < vN; ++x) vDst[(int64_t)x*aStride[0]] = vSrc[x];
            } else {
                for(uint64_t x = 0; x < vN; ++x) vDst[(int64_t)x*aStride[0]] = 0;
            }
        }
    }
}

void scatterChunk(size_t aBytes, const void* aData, const uint64_t aChunk[3], const uint64_t aOrigin[3],
                  const uint64_t aStart[3], const uint64_t aEnd[3], void* aOut, const int64_t aStride[3]){
    if(aBytes == 1) scatterChunk((const uint8_t*)aData, aChunk, aOrigin, aStart, aEnd, (uint8_t*)aOut, aStride);
    else if(aBytes == 2) scatterChunk((const uint16_t*)aData, aChunk, aOrigin, aStart, aEnd, (uint16_t*)aOut, aStride);
    else scatterChunk((const uint32_t*)aData, aChunk, aOrigin, aStart, aEnd, (uint32_t*)aOut, aStride);
}

// --- stored chunks ---

std::string chunkAt(const std::string& aPath, const uint64_t aOrigin[3]){
    return "a chunk of " + aPath + " at (x, y, z) " + std::to_string(aOrigin[0]) + "," + std::to_string(aOrigin[1]) + "," + std::to_string(aOrigin[2]);
}

// An index that cannot be read, which does not say whether a chunk is there; so is a record with only an address or only
// a size.
Status noLookUp(const std::string& aPath, const uint64_t aOrigin[3]){
    return Status(Code::ReadFailed, "could not look up " + chunkAt(aPath, aOrigin) + ": its chunk index is damaged or cannot be read");
}

// The records of a chunk index in the order in which H5Dchunk_iter gives them. A version-1 B-tree, the index of every .ims
// file and the only one without checksums of its own, holds them in the order of their offsets (z, y, x and, in units
// of the samples' bytes, a 0), all inside the dataset: another one is damaged.
struct IndexOrder {
    const bool ordered;          // a version-1 B-tree
    bool disorder;               // from the first record on that is out of order
    uint64_t count;              // the records
    hsize_t last[3], extent[3];  // the offsets of the last one in order; the dataset's dims
    IndexOrder(hid_t aDataset, const hsize_t aExtent[3]) : ordered(isBtree(aDataset)), disorder(false), count(0) {
        std::copy(aExtent, aExtent + 3, extent);
        std::fill(last, last + 3, 0);
    }
    static bool isBtree(hid_t aDataset){
        H5D_chunk_index_t vIndex;
        return H5Dget_chunk_index_type(aDataset, &vIndex) >= 0 && vIndex == H5D_CHUNK_IDX_BTREE;
    }
    bool behindLast(const hsize_t aOffset[3]) const { return !count || std::lexicographical_compare(last, last + 3, aOffset, aOffset + 3); }
    bool add(const hsize_t* aOffset){   // whether all is in order up to this record
        if(ordered && !disorder){
            disorder = !behindLast(aOffset) || aOffset[3] != 0;
            for(int a = 0; a < 3; ++a) disorder = disorder || aOffset[a] >= extent[a];
            if(!disorder) std::copy(aOffset, aOffset + 3, last);
        }
        ++count;
        return !disorder;
    }
};

// Whether two of the chunks, sorted by their address, share bytes of the file.
template<class Chunk> bool overlap(const std::vector<Chunk>& aChunks){
    for(size_t i = 1; i < aChunks.size(); ++i) if(aChunks[i].address - aChunks[i - 1].address < aChunks[i - 1].size) return true;
    return false;
}
Status onEachOther(const std::string& aPath){
    return Status(Code::ReadFailed, "two chunks of " + aPath + " lie on each other in the file: its chunk index is damaged");
}

// Whether HDF5's walk through the index may give wrong offsets: an extensible array whose growing dimension is not the
// first one. It stores the chunks with that dimension first, and H5Dchunk_iter (2.3.0) does not turn the offsets back.
// The calls that look one chunk up by its offset (H5Dget_chunk_storage_size, H5Dread_chunk) do.
bool turnedIndex(hid_t aDataset){
    H5D_chunk_index_t vIndex;
    hsize_t vDims[3], vMost[3];
    Hid vSpace(H5Dget_space(aDataset), H5Sclose);
    return H5Dget_chunk_index_type(aDataset, &vIndex) >= 0 && vIndex == H5D_CHUNK_IDX_EARRAY && vSpace.valid() &&
           H5Sget_simple_extent_ndims(vSpace) == 3 && H5Sget_simple_extent_dims(vSpace, vDims, vMost) == 3 && vMost[0] != H5S_UNLIMITED;
}

// Looks the chunks 0 to aPlaces - 1 up one after the other, until all that the index holds are found: aOffset(i, offset)
// gives chunk i's offset (z, y, x), aFound(i, size) takes the stored ones. HDF5 does not say whether a chunk that it does
// not find is not stored or cannot be looked up; but all of the index can be read if its chunks can be counted, and that
// is done first. aCount: the chunks it holds. False if they cannot be counted.
template<class Offset, class Found> bool lookUpEach(hid_t aDataset, uint64_t aPlaces, const Offset& aOffset, const Found& aFound, uint64_t& aCount){
    hsize_t vCount = 0;
    if(H5Dget_num_chunks(aDataset, H5S_ALL, &vCount) < 0) return false;
    aCount = vCount;
    uint64_t vFound = 0;
    for(uint64_t i = 0; i < aPlaces && vFound < vCount; ++i){
        hsize_t vOffset[3], vSize = 0;
        aOffset(i, vOffset);
        if(H5Dget_chunk_storage_size(aDataset, vOffset, &vSize) < 0 || !vSize) continue;
        aFound(i, vSize);
        ++vFound;
    }
    return true;
}

// The descriptor of the file that holds a dataset's chunks (a link file's are in another one) at the addresses HDF5
// gives for them, or -1: with another driver than HDF5's default one or the one that watches the file, with a user block
// in front of the file, and on Windows, HDF5 reads the chunks. Never the descriptor of the Prefetch driver, though HDF5
// gives that one too: it can be open for direct reads (O_DIRECT), which take aligned addresses and buffers only.
int chunkDescriptor(hid_t aDataset){
    #ifndef _WIN32
    Hid vFile(H5Iget_file_id(aDataset), H5Fclose);
    if(!vFile.valid()) return -1;
    Hid vFcpl(H5Fget_create_plist(vFile), H5Pclose), vFapl(H5Fget_access_plist(vFile), H5Pclose);
    hsize_t vUser = 1;
    if(!vFcpl.valid() || !vFapl.valid() || H5Pget_userblock(vFcpl, &vUser) < 0 || vUser != 0) return -1;
    bool vOwn = H5Pget_driver(vFapl) == H5FD_SEC2;
    vOwn = vOwn || H5Pget_driver(vFapl) == watchedDriver();
    if(!vOwn) return -1;
    void* vHandle = NULL;
    if(H5Fget_vfd_handle(vFile, vFapl, &vHandle) < 0 || !vHandle) return -1;
    return *(int*)vHandle;
    #else
    (void)aDataset;
    return -1;
    #endif
}

// Has HDF5 read aN chunks one after the other and calls aUse(thread, i, bytes, size, mask, text) for them on several
// threads, 256 MiB of stored bytes at a time. aOffset(i, offset) gives a chunk's offset (z, y, x), aSize(i) its stored
// size; with aMissing the sizes are looked up here, each by a descent of the index, and *aMissing is set, and nothing
// more read, when a chunk is not stored, or cannot be looked up or read (HDF5 does not say which).
template<class Offset, class Size, class Use>
void readThroughHdf5(hid_t aDataset, size_t aN, uint64_t aLimit, int aThreads, const Offset& aOffset, const Size& aSize,
                     const Use& aUse, detail::ReadFailure& aFailure, bool* aMissing = NULL){
    const size_t kBatchBytes = (size_t)256 << 20;
    struct Stored { size_t at, size; uint32_t mask; };
    std::vector<Stored> vBatch;
    detail::RawBuffer vBytes;
    auto fail = [&](){ if(aMissing) *aMissing = true; else { aFailure.failed = true; aFailure.error = EIO; } };
    for(size_t vFrom = 0; vFrom < aN && !aFailure.failed; vFrom += vBatch.size()){
        vBatch.clear();
        size_t vAll = 0;
        hsize_t vOffset[3];
        while(vFrom + vBatch.size() < aN && vBatch.size() < 4096 && vAll < kBatchBytes){
            const size_t i = vFrom + vBatch.size();
            hsize_t vSize = 0;
            if(aMissing){
                aOffset(i, vOffset);
                if(H5Dget_chunk_storage_size(aDataset, vOffset, &vSize) < 0 || !vSize) return fail();
            }
            else vSize = aSize(i);
            if(vSize > aLimit) return fail();
            const Stored vOne = {vAll, (size_t)vSize, 0};
            vBatch.push_back(vOne);
            vAll += (size_t)vSize;
        }
        uint8_t* vTo = vBytes.get(vAll);
        if(aMissing && detail::gReadWatchTest.step) detail::gReadWatchTest.step(detail::ReadStep::LookedUp);
        for(size_t k = 0; k < vBatch.size(); ++k){
            aOffset(vFrom + k, vOffset);
            if(vBatch[k].size && piwReadRawChunk(aDataset, vOffset, &vBatch[k].mask, vTo + vBatch[k].at, vBatch[k].size) < 0) return fail();
        }
        detail::runTeam(vBatch.size(), std::min<int>(aThreads, (int)vBatch.size()), [&](int aThread, size_t k, std::string& aText){
            aUse(aThread, vFrom + k, vTo + vBatch[k].at, vBatch[k].size, vBatch[k].mask, aText);
            return 0;
        }, aFailure);
    }
}

// --- checksums ---

void putLittleEndian(uint8_t* aBytes, uint64_t aValue){
    for(int i = 0; i < 8; ++i) aBytes[i] = (uint8_t)(aValue >> (8*i));
}

uLong crcBytes(uLong aCrc, const void* aData, size_t aSize){
    const Bytef* vData = (const Bytef*)aData;
    while(aSize){
        const uInt vPart = (uInt)std::min<size_t>(aSize, 1u << 30);
        aCrc = crc32(aCrc, vData, vPart);
        vData += vPart;
        aSize -= vPart;
    }
    return aCrc;
}

struct StoredChunk { hsize_t offset[3]; haddr_t address; hsize_t size; uint32_t crc; };

struct ChunkList {
    IndexOrder order;
    std::vector<StoredChunk> chunks;
    size_t bad;                  // the first chunk out of order
    bool noMemory;
    ChunkList(hid_t aDataset, const hsize_t aExtent[3]) : order(aDataset, aExtent), bad(0), noMemory(false) {}
    void add(const hsize_t aOffset[3], haddr_t aAddress, hsize_t aSize){
        const StoredChunk vChunk = {{aOffset[0], aOffset[1], aOffset[2]}, aAddress, aSize, 0};
        chunks.push_back(vChunk);
    }
};

int collectChunk(const hsize_t* aOffset, unsigned, haddr_t aAddress, hsize_t aSize, void* aUser){
    ChunkList& vList = *(ChunkList*)aUser;
    try{ vList.add(aOffset, aAddress, aSize); }
    catch(...){ vList.noMemory = true; return -1; }   // called by HDF5: nothing may throw
    if(vList.order.add(aOffset)) return 0;
    vList.bad = vList.chunks.size() - 1;
    return 1;
}

bool byAddress(const StoredChunk& aA, const StoredChunk& aB){ return aA.address < aB.address; }
bool byOffset(const StoredChunk& aA, const StoredChunk& aB){
    return std::lexicographical_compare(aA.offset, aA.offset + 3, aB.offset, aB.offset + 3);
}

// The CRC of a Data dataset (see ImsDataset::crc) of chunks of aChunk samples (z, y, x) of aSampleBytes bytes. A chunk index
// that readIms finds damaged is an error here, too. The chunks are read in file order on several threads and their records' CRCs combined in offset order (crc32_combine),
// which gives the CRC of the records concatenated in offset order.
Status dataCrc(hid_t aDataset, const std::string& aPath, const hsize_t aChunk[3], size_t aSampleBytes, uint64_t& aChunks, uint32_t& aCrc){
    Hid vSpace(H5Dget_space(aDataset), H5Sclose);
    hsize_t vExtent[3];
    if(!vSpace.valid() || H5Sget_simple_extent_dims(vSpace, vExtent, NULL) != 3) return Status(Code::ReadFailed, "could not read the size of " + aPath);
    ChunkList vList(aDataset, vExtent);
    const bool vTurned = turnedIndex(aDataset);
    bool vListed;
    if(vTurned){
        hsize_t vCount[3];
        for(int a = 0; a < 3; ++a) vCount[a] = (vExtent[a] + aChunk[a] - 1)/aChunk[a];
        auto offsetOf = [&](uint64_t i, hsize_t aOffset[3]){
            aOffset[2] = i%vCount[2]*aChunk[2];
            aOffset[1] = i/vCount[2]%vCount[1]*aChunk[1];
            aOffset[0] = i/vCount[2]/vCount[1]*aChunk[0];
        };
        uint64_t vHeld = 0;
        vListed = lookUpEach(aDataset, vCount[0]*vCount[1]*vCount[2], offsetOf, [&](uint64_t i, hsize_t aSize){
            hsize_t vOffset[3];
            offsetOf(i, vOffset);
            vList.add(vOffset, i, aSize);
        }, vHeld) && vList.chunks.size() == vHeld;
    }
    else vListed = H5Dchunk_iter(aDataset, H5P_DEFAULT, collectChunk, &vList) >= 0;
    if(vList.noMemory) throw std::bad_alloc();
    if(!vListed) return Status(Code::ReadFailed, "could not list the chunks of " + aPath);
    std::vector<StoredChunk>& vChunks = vList.chunks;
    for(size_t i = 0; i < vChunks.size(); ++i){
        const uint64_t vOrigin[3] = {vChunks[i].offset[2], vChunks[i].offset[1], vChunks[i].offset[0]};
        if((vChunks[i].address == HADDR_UNDEF) != (vChunks[i].size == 0) || (vList.order.disorder && i == vList.bad)) return noLookUp(aPath, vOrigin);
    }
    aChunks = vChunks.size();
    std::sort(vChunks.begin(), vChunks.end(), byAddress);
    if(!vTurned && overlap(vChunks)) return onEachOther(aPath);
    const uint64_t vChunkBytes = aChunk[0]*aChunk[1]*aChunk[2]*aSampleBytes;
    const uint64_t vLimit = detail::storedLimit(vChunkBytes);
    const int vThreads = detail::threadsFor(omp_get_max_threads(), vChunks.size(), vChunkBytes);
    detail::ReadFailure vFailure;
    auto crcOf = [&](size_t i, const uint8_t* aBytes){
        StoredChunk& vChunk = vChunks[i];
        uint8_t vHeader[32];
        for(int a = 0; a < 3; ++a) putLittleEndian(vHeader + 8*a, vChunk.offset[a]);
        putLittleEndian(vHeader + 24, vChunk.size);
        vChunk.crc = (uint32_t)crcBytes(crcBytes(crc32(0L, Z_NULL, 0), vHeader, sizeof(vHeader)), aBytes, (size_t)vChunk.size);
    };
    auto sizeOf = [&](size_t i){ return (uint64_t)vChunks[i].size; };
    const int vFd = vTurned ? -1 : chunkDescriptor(aDataset);
    #ifndef _WIN32
    if(vFd >= 0) detail::readChunks(vFd, vChunks.size(), vLimit, vThreads, [&](size_t i){ return (uint64_t)vChunks[i].address; }, sizeOf,
                                    [&](int, size_t i, const uint8_t* aBytes, std::string&){ crcOf(i, aBytes); }, vFailure);
    #endif
    if(vFd < 0) readThroughHdf5(aDataset, vChunks.size(), vLimit, vThreads, [&](size_t i, hsize_t aOffset[3]){ std::copy(vChunks[i].offset, vChunks[i].offset + 3, aOffset); },
                                sizeOf, [&](int, size_t i, const uint8_t* aBytes, size_t, uint32_t, std::string&){ crcOf(i, aBytes); }, vFailure);
    if(vFailure.failed) return Status(Code::ReadFailed, "could not read a chunk of " + aPath);
    std::sort(vChunks.begin(), vChunks.end(), byOffset);
    uLong vCrc = crc32(0L, Z_NULL, 0);
    for(size_t i = 0; i < vChunks.size(); ++i) vCrc = crc32_combine(vCrc, vChunks[i].crc, (z_off_t)(32 + vChunks[i].size));
    aCrc = (uint32_t)vCrc;
    return Status();
}

// Adds the values of a small dataset (a histogram) as 8-byte little-endian integers.
bool crcHistogram(hid_t aGroup, const char* aName, uLong& aCrc){
    const htri_t vHas = H5Lexists(aGroup, aName, H5P_DEFAULT);
    if(vHas <= 0) return vHas == 0;
    Hid vData(H5Dopen2(aGroup, aName, H5P_DEFAULT), H5Dclose);
    if(!vData.valid()) return false;
    Hid vSpace(H5Dget_space(vData), H5Sclose);
    const hssize_t vCount = H5Sget_simple_extent_npoints(vSpace);
    if(vCount < 0) return false;
    std::vector<unsigned long long> vValues((size_t)vCount);
    if(vCount && H5Dread(vData, H5T_NATIVE_ULLONG, H5S_ALL, H5S_ALL, H5P_DEFAULT, vValues.data()) < 0) return false;
    std::vector<uint8_t> vBytes(vValues.size()*8);
    for(size_t i = 0; i < vValues.size(); ++i) putLittleEndian(vBytes.data() + 8*i, vValues[i]);
    aCrc = crcBytes(aCrc, vBytes.data(), vBytes.size());
    return true;
}

Status histogramCrc(hid_t aFile, const std::string& aGroup, uint32_t& aCrc){
    Hid vGroup(H5Gopen2(aFile, aGroup.c_str(), H5P_DEFAULT), H5Gclose);
    uLong vCrc = crc32(0L, Z_NULL, 0);
    if(!vGroup.valid() || !crcHistogram(vGroup, "Histogram", vCrc) || !crcHistogram(vGroup, "Histogram1024", vCrc)){
        return cannotRead(aFile, "the histograms", aGroup, vGroup);
    }
    std::vector<std::string> vNames;
    if(!attributeNames(vGroup, vNames)) return cannotRead(aFile, "the attributes", aGroup, vGroup);
    for(size_t i = 0; i < vNames.size(); ++i){
        std::string vText;
        if(!attributeText(vGroup, vNames[i].c_str(), vText)) return cannotRead(aFile, "the attribute " + vNames[i], aGroup, vGroup);
        vCrc = crcBytes(vCrc, vNames[i].c_str(), vNames[i].size() + 1);
        vCrc = crcBytes(vCrc, vText.c_str(), vText.size() + 1);
    }
    aCrc = (uint32_t)vCrc;
    return Status();
}

Status thumbnailCrc(hid_t aFile, uint32_t& aCrc){
    aCrc = 0;
    bool vFound = false;
    const Status vStatus = findObject(aFile, "/Thumbnail/Data", vFound);
    if(!vStatus.ok() || !vFound) return vStatus;
    Hid vData(H5Dopen2(aFile, "/Thumbnail/Data", H5P_DEFAULT), H5Dclose);
    Hid vType(H5Dget_type(vData), H5Tclose), vSpace(H5Dget_space(vData), H5Sclose);
    if(!vData.valid() || !vType.valid() || !vSpace.valid()) return Status(Code::ReadFailed, "could not read /Thumbnail/Data");
    Hid vMemType(H5Tget_native_type(vType, H5T_DIR_ASCEND), H5Tclose);
    const hssize_t vCount = H5Sget_simple_extent_npoints(vSpace);
    if(vCount < 0 || !vMemType.valid()) return Status(Code::ReadFailed, "could not read /Thumbnail/Data");
    std::vector<uint8_t> vBytes((size_t)vCount*H5Tget_size(vMemType));
    if(!vBytes.empty() && H5Dread(vData, vMemType, H5S_ALL, H5S_ALL, H5P_DEFAULT, vBytes.data()) < 0){
        return Status(Code::ReadFailed, "could not read /Thumbnail/Data");
    }
    aCrc = (uint32_t)crcBytes(crc32(0L, Z_NULL, 0), vBytes.data(), vBytes.size());
    return Status();
}

// Counts the groups "<aPrefix>0", "<aPrefix>1", ... under aParent. One whose link is there but does not open (the
// part file of a linkparts .ims is missing or unreadable) is an error, not the end of the count.
Status countNumbered(hid_t aFile, const std::string& aParent, const char* aPrefix, unsigned& aCount){
    aCount = 0;
    Status vStatus;
    for(bool vFound = true; vFound; aCount += vFound) vStatus = findObject(aFile, aParent + "/" + aPrefix + std::to_string(aCount), vFound);
    return vStatus;
}

Status infoLocked(const std::string& aFile, ImsInfo& aInfo, bool aChecksums){
    Hid vFile;
    Status vStatus = openFile(aFile, vFile);
    if(!vStatus.ok()) return vStatus;
    ImsInfo vInfo;
    vStatus = countNumbered(vFile, "/DataSet", "ResolutionLevel ", vInfo.levels);
    if(vStatus.ok() && vInfo.levels) vStatus = countNumbered(vFile, "/DataSet/ResolutionLevel 0", "TimePoint ", vInfo.timepoints);
    if(vStatus.ok() && vInfo.timepoints) vStatus = countNumbered(vFile, "/DataSet/ResolutionLevel 0/TimePoint 0", "Channel ", vInfo.channels);
    if(!vStatus.ok()) return vStatus;
    if(!vInfo.channels) return Status(Code::ReadFailed, aFile + " is not an .ims file (it has no " + datasetGroup(0, 0, 0) + ").");

    for(unsigned vL = 0; vL < vInfo.levels; ++vL){
        for(unsigned vT = 0; vT < vInfo.timepoints; ++vT){
            for(unsigned vC = 0; vC < vInfo.channels; ++vC){
                const std::string vGroup = datasetGroup(vL, vT, vC), vPath = vGroup + "/Data";
                bool vFound = false;
                vStatus = findObject(vFile, vPath, vFound);
                if(!vStatus.ok()) return vStatus;
                if(!vFound) return Status(Code::ReadFailed, aFile + " has no " + vPath + ".");
                ImsDataset vSet;
                vSet.level = vL;
                vSet.timepoint = vT;
                vSet.channel = vC;
                vStatus = imageSize(vFile, vGroup, vSet.size);
                if(!vStatus.ok()) return vStatus;
                Hid vData(H5Dopen2(vFile, vPath.c_str(), H5P_DEFAULT), H5Dclose);
                Hid vPlist(H5Dget_create_plist(vData), H5Pclose);
                hsize_t vChunk[3] = {0, 0, 0};
                if(!vData.valid() || !vPlist.valid() || H5Pget_layout(vPlist) != H5D_CHUNKED || H5Pget_chunk(vPlist, 3, vChunk) != 3){
                    return Status(Code::Unsupported, vPath + " is not a chunked 3-D dataset.");
                }
                vSet.chunk[0] = vChunk[2];
                vSet.chunk[1] = vChunk[1];
                vSet.chunk[2] = vChunk[0];
                DataType vType;
                vStatus = dataTypeOf(vData, vPath, vType);
                if(!vStatus.ok()) return vStatus;
                if(!vL && !vT && !vC) vInfo.dataType = vType;
                if(aChecksums){
                    vStatus = dataCrc(vData, vPath, vChunk, dataTypeBytes(vType), vSet.chunks, vSet.crc);
                    if(!vStatus.ok()) return vStatus;
                    vStatus = histogramCrc(vFile, vGroup, vSet.histogramCrc);
                    if(!vStatus.ok()) return vStatus;
                } else {
                    Hid vSpace(H5Dget_space(vData), H5Sclose);
                    hsize_t vCount = 0;
                    if(H5Dget_num_chunks(vData, vSpace, &vCount) < 0) return Status(Code::ReadFailed, "could not count the chunks of " + vPath);
                    vSet.chunks = vCount;
                }
                vInfo.datasets.push_back(vSet);
            }
        }
    }
    for(int i = 0; i < 3; ++i) vInfo.size[i] = vInfo.datasets[0].size[i];

    std::string vText;
    auto attribute = [&](const std::string& aGroup, const std::string& aName){   // into vText; the first failure into vStatus
        if(vStatus.ok()) vStatus = objectAttribute(vFile, aGroup, aName, vText);
        return vText;
    };
    for(int i = 0; i < 3; ++i){
        vInfo.extentMin[i] = numbertext::toFloat(attribute("/DataSetInfo/Image", "ExtMin" + std::to_string(i)).c_str());
        vInfo.extentMax[i] = numbertext::toFloat(attribute("/DataSetInfo/Image", "ExtMax" + std::to_string(i)).c_str());
        vInfo.voxelSize[i] = (vInfo.extentMax[i] - vInfo.extentMin[i])/(float)vInfo.size[i];
    }
    for(unsigned vC = 0; vC < vInfo.channels; ++vC){
        const std::string vGroup = "/DataSetInfo/Channel " + std::to_string(vC);
        vInfo.channelNames.push_back(attribute(vGroup, "Name"));
        vInfo.channelColors.push_back(attribute(vGroup, "Color"));
    }
    for(unsigned vT = 0; vT < vInfo.timepoints; ++vT){
        vInfo.timePoints.push_back(attribute("/DataSetInfo/TimeInfo", "TimePoint" + std::to_string(vT + 1)));
    }
    if(!vStatus.ok()) return vStatus;
    if(aChecksums){
        vStatus = thumbnailCrc(vFile, vInfo.thumbnailCrc);
        if(!vStatus.ok()) return vStatus;
    }
    vStatus = collectAttributes(vFile, "/", false, vInfo.attributes);
    if(!vStatus.ok()) return vStatus;
    std::swap(aInfo, vInfo);
    return Status();
}

// A whole number written as digits only (an attribute's text).
bool wholeNumber(const std::string& aText, uint64_t& aValue){
    if(aText.empty() || aText.size() > 19 || aText.find_first_not_of("0123456789") != std::string::npos) return false;
    aValue = strtoull(aText.c_str(), NULL, 10);
    return true;
}

std::string sizeText(const uint64_t aSize[3]){
    return std::to_string(aSize[0]) + "x" + std::to_string(aSize[1]) + "x" + std::to_string(aSize[2]);
}

// verifyIms with the library mutex held. Every message names the file and the first object that
// is wrong.
Status verifyLocked(const std::string& aFile, ImsVerifyResult& aResult){
    Hid vFile;
    Status vStatus = openFile(aFile, vFile, true);
    if(!vStatus.ok()) return vStatus;
    const std::string vPrefix = aFile + ": ";
    auto bad = [&](const std::string& aWhy){ return Status(Code::ReadFailed, vPrefix + aWhy); };
    ImsVerifyResult vResult;
    auto attribute = [&](const char* aGroup, const char* aName, std::string& aText){
        vStatus = objectAttribute(vFile, aGroup, aName, aText);
        return vStatus.ok();
    };
    auto found = [&](const std::string& aPath){   // false, with vStatus an error, if HDF5 cannot tell
        bool vFound = false;
        vStatus = findObject(vFile, aPath, vFound);
        return vFound;
    };
    // One level, time point or channel too many; one behind a link that leads nowhere is not seen.
    auto surplus = [&](const std::string& aPath){
        if(H5Oexists_by_name(vFile, aPath.c_str(), H5P_DEFAULT) > 0) return true;
        if(imscore::h5Find(vFile, aPath) == imscore::H5Found::Failed) vStatus = cannotOpen(vFile, aPath);
        return false;
    };
    auto failed = [&]{ return Status(vStatus.code, vPrefix + vStatus.message); };

    // What the metadata says (written when the file is finished).
    static const char* const kAxes[3] = {"X", "Y", "Z"};
    for(int i = 0; i < 3; ++i){
        std::string vText;
        if(!attribute("/DataSetInfo/Image", kAxes[i], vText)) return failed();
        if(!wholeNumber(vText, vResult.size[i]) || !vResult.size[i] || vResult.size[i] > UINT_MAX){
            return bad(std::string("no usable /DataSetInfo/Image ") + kAxes[i] + " (the file was not finished)");
        }
    }
    std::string vTimes;
    if(!attribute("/DataSetInfo/TimeInfo", "FileTimePoints", vTimes)) return failed();
    if(vTimes.empty() && !attribute("/DataSetInfo/TimeInfo", "DatasetTimePoints", vTimes)) return failed();
    uint64_t vTimepoints = 0;
    if(!wholeNumber(vTimes, vTimepoints) || !vTimepoints || vTimepoints > UINT_MAX){
        return bad("no usable /DataSetInfo/TimeInfo FileTimePoints (the file was not finished)");
    }
    vResult.timepoints = (unsigned)vTimepoints;
    vStatus = countNumbered(vFile, "/DataSetInfo", "Channel ", vResult.channels);
    if(!vStatus.ok()) return failed();
    if(!vResult.channels) return bad("no /DataSetInfo/Channel 0 (the file was not finished)");

    // Level 0's sample type, and the pyramid ImarisWriter makes of that size and type.
    const std::string vFirst = datasetGroup(0, 0, 0) + "/Data";
    if(!found(vFirst)) return vStatus.ok() ? bad("no " + vFirst) : failed();
    {
        Hid vData(H5Dopen2(vFile, vFirst.c_str(), H5P_DEFAULT), H5Dclose);
        if(!vData.valid()) return bad("cannot open " + vFirst);
        vStatus = dataTypeOf(vData, vFirst, vResult.dataType);
        if(!vStatus.ok()) return Status(vStatus.code, vPrefix + vStatus.message);
    }
    const std::vector<imscore::Vec3> vLevels = imscore::GetOptimalImagePyramid(
        (1024*1024)/dataTypeBytes(vResult.dataType), {vResult.size[0], vResult.size[1], vResult.size[2]}, true);
    vResult.levels = (unsigned)vLevels.size();
    const std::string vImage = sizeText(vResult.size) + " " + dataTypeName(vResult.dataType) + " image";

    // Exactly those levels, time points and channels.
    if(surplus("/DataSet/ResolutionLevel " + std::to_string(vResult.levels))){
        return bad("more resolution levels than the " + std::to_string(vResult.levels) + " of a " + vImage);
    }
    if(!vStatus.ok()) return failed();
    for(unsigned vL = 0; vL < vResult.levels; ++vL){
        const std::string vLevel = "/DataSet/ResolutionLevel " + std::to_string(vL);
        if(!found(vLevel)){
            return vStatus.ok() ? bad("no " + vLevel + " (a " + vImage + " has " + std::to_string(vResult.levels) + " levels)") : failed();
        }
        if(surplus(vLevel + "/TimePoint " + std::to_string(vResult.timepoints))){
            return bad(vLevel + " has more time points than the " + std::to_string(vResult.timepoints) + " of /DataSetInfo/TimeInfo");
        }
        if(!vStatus.ok()) return failed();
        for(unsigned vT = 0; vT < vResult.timepoints; ++vT){
            const std::string vPoint = vLevel + "/TimePoint " + std::to_string(vT);
            if(surplus(vPoint + "/Channel " + std::to_string(vResult.channels))){
                return bad(vPoint + " has more channels than the " + std::to_string(vResult.channels) + " of /DataSetInfo");
            }
            if(!vStatus.ok()) return failed();
        }
    }

    // Every Data dataset: its size, sample type and every chunk.
    for(unsigned vL = 0; vL < vResult.levels; ++vL){
        for(unsigned vT = 0; vT < vResult.timepoints; ++vT){
            for(unsigned vC = 0; vC < vResult.channels; ++vC){
                const std::string vGroup = datasetGroup(vL, vT, vC), vPath = vGroup + "/Data";
                if(!found(vPath)) return vStatus.ok() ? bad("no " + vPath) : failed();
                uint64_t vSize[3] = {0, 0, 0};
                vStatus = imageSize(vFile, vGroup, vSize);
                if(!vStatus.ok()) return Status(vStatus.code, vPrefix + vStatus.message);
                if(vSize[0] != vLevels[vL][0] || vSize[1] != vLevels[vL][1] || vSize[2] != vLevels[vL][2]){
                    const uint64_t vWant[3] = {vLevels[vL][0], vLevels[vL][1], vLevels[vL][2]};
                    return bad(vGroup + " is " + sizeText(vSize) + "; level " + std::to_string(vL) + " of a " + vImage + " is " + sizeText(vWant));
                }
                Hid vData(H5Dopen2(vFile, vPath.c_str(), H5P_DEFAULT), H5Dclose);
                if(!vData.valid()) return bad("cannot open " + vPath);
                Hid vPlist(H5Dget_create_plist(vData), H5Pclose);
                hsize_t vChunk[3] = {0, 0, 0};
                if(!vPlist.valid() || H5Pget_layout(vPlist) != H5D_CHUNKED || H5Pget_chunk(vPlist, 3, vChunk) != 3 ||
                   !vChunk[0] || !vChunk[1] || !vChunk[2]){
                    return bad(vPath + " is not a chunked 3-D dataset");
                }
                DataType vType;
                vStatus = dataTypeOf(vData, vPath, vType);
                if(!vStatus.ok()) return Status(vStatus.code, vPrefix + vStatus.message);
                if(vType != vResult.dataType){
                    return bad(vPath + " holds " + dataTypeName(vType) + " data, " + vFirst + " " + dataTypeName(vResult.dataType));
                }
                // chunk dims are (z, y, x)
                const uint64_t vWant = ((vSize[0] + vChunk[2] - 1)/vChunk[2])*((vSize[1] + vChunk[1] - 1)/vChunk[1])*
                                       ((vSize[2] + vChunk[0] - 1)/vChunk[0]);
                Hid vSpace(H5Dget_space(vData), H5Sclose);
                hsize_t vCount = 0;
                if(!vSpace.valid() || H5Dget_num_chunks(vData, vSpace, &vCount) < 0) return bad("cannot count the chunks of " + vPath);
                if(vCount != vWant){
                    return bad(vPath + " holds " + std::to_string((unsigned long long)vCount) + " chunks; its size " + sizeText(vSize) +
                               " in chunks of " + std::to_string((unsigned long long)vChunk[2]) + "x" + std::to_string((unsigned long long)vChunk[1]) +
                               "x" + std::to_string((unsigned long long)vChunk[0]) + " needs " + std::to_string((unsigned long long)vWant));
                }
                vResult.chunks += vCount;
            }
        }
    }
    aResult = vResult;
    return Status();
}

Status datasetLocked(const std::string& aFile, unsigned aLevel, unsigned aTimepoint, unsigned aChannel,
                     uint64_t aSize[3], DataType& aType){
    Hid vFile;
    Status vStatus = openFile(aFile, vFile);
    if(!vStatus.ok()) return vStatus;
    bool vFound = false;
    vStatus = findObject(vFile, datasetGroup(0, 0, 0), vFound);
    if(!vStatus.ok()) return vStatus;
    if(!vFound){
        return Status(Code::ReadFailed, aFile + " is not an .ims file (it has no " + datasetGroup(0, 0, 0) + ").");
    }
    const std::string vGroup = datasetGroup(aLevel, aTimepoint, aChannel), vPath = vGroup + "/Data";
    vStatus = findObject(vFile, vPath, vFound);
    if(!vStatus.ok()) return vStatus;
    if(!vFound) return Status(Code::InvalidArgument, aFile + " has no " + vPath + ".");
    vStatus = imageSize(vFile, vGroup, aSize);
    if(!vStatus.ok()) return vStatus;
    Hid vData(H5Dopen2(vFile, vPath.c_str(), H5P_DEFAULT), H5Dclose);
    if(!vData.valid()) return Status(Code::ReadFailed, "could not open " + vPath);
    return dataTypeOf(vData, vPath, aType);
}

// The chunks that hold a region, numbered with X running fastest.
struct ChunkRegion {
    uint64_t chunk[3], first[3], count[3], total;   // a chunk's size; the first chunk's number and the chunks along X, Y, Z
    ChunkRegion(const uint64_t aChunk[3], const uint64_t aStart[3], const uint64_t aEnd[3]) : total(1) {
        for(int a = 0; a < 3; ++a){
            chunk[a] = aChunk[a];
            first[a] = aStart[a]/aChunk[a];
            count[a] = (aEnd[a] - 1)/aChunk[a] - first[a] + 1;
            total *= count[a];
        }
    }
    void origin(uint64_t i, uint64_t aOrigin[3]) const {   // X, Y, Z of the first voxel of chunk i
        aOrigin[0] = (first[0] + i%count[0])*chunk[0];
        aOrigin[1] = (first[1] + i/count[0]%count[1])*chunk[1];
        aOrigin[2] = (first[2] + i/count[0]/count[1])*chunk[2];
    }
    void offset(uint64_t i, hsize_t aOffset[3]) const {   // the same as z, y, x
        uint64_t vOrigin[3];
        origin(i, vOrigin);
        for(int a = 0; a < 3; ++a) aOffset[2 - a] = vOrigin[a];
    }
};

// Where the stored chunks of a region are, from one walk through the dataset's chunk index. (Asking HDF5 for a chunk's
// address, H5Dget_chunk_info_by_coord, walks the index from its first chunk on in every call.) The walk ends when every
// chunk of the region is found.
struct RegionChunk { uint64_t address; uint32_t size, mask; uint64_t number; };
struct RegionWalk {
    const ChunkRegion& region;
    IndexOrder order;
    std::vector<RegionChunk> found;
    std::vector<uint64_t> stored;       // a bit for every chunk of the region
    uint64_t bad;                       // a wrong record's chunk
    bool noMemory;
    RegionWalk(const ChunkRegion& aRegion, hid_t aDataset, const hsize_t aExtent[3])
        : region(aRegion), order(aDataset, aExtent), stored((size_t)((aRegion.total + 63)/64), 0), bad(aRegion.total), noMemory(false) {
        found.reserve((size_t)std::min<uint64_t>(aRegion.total, 1u << 24));
    }
    bool has(uint64_t i) const { return stored[(size_t)(i/64)] >> (i%64) & 1; }
    bool behindLast(uint64_t i) const {   // whether chunk i comes behind the last one the walk passed
        uint64_t o[3];
        region.origin(i, o);
        const hsize_t vOffset[3] = {o[2], o[1], o[0]};
        return order.behindLast(vOffset);
    }
    void add(uint64_t i, uint64_t aAddress, uint64_t aSize, unsigned aMask){
        const RegionChunk vChunk = {aAddress, (uint32_t)aSize, aMask, i};
        found.push_back(vChunk);
        stored[(size_t)(i/64)] |= (uint64_t)1 << (i%64);
    }
};

int walkChunk(const hsize_t* aOffset, unsigned aMask, haddr_t aAddress, hsize_t aSize, void* aUser){   // called by HDF5: nothing may throw
    RegionWalk& w = *(RegionWalk*)aUser;
    const ChunkRegion& r = w.region;
    if(aAddress == HADDR_UNDEF && !w.order.ordered) return 0;    // an index that lists the chunks not stored too
    if(!w.order.add(aOffset)) return 0;                    // only counts the rest
    uint64_t vAt[3];
    for(int a = 0; a < 3; ++a){
        vAt[a] = aOffset[2 - a]/r.chunk[a] - r.first[a];   // wraps round in front of the region
        if(vAt[a] >= r.count[a]) return 0;
    }
    const uint64_t i = (vAt[2]*r.count[1] + vAt[1])*r.count[0] + vAt[0];
    if(aAddress == HADDR_UNDEF || !aSize || aSize > UINT32_MAX || w.has(i)){ w.bad = i; return -1; }
    try{ w.add(i, aAddress, aSize, aMask); }
    catch(...){ w.noMemory = true; return -1; }
    return w.found.size() == r.total ? 1 : 0;
}

// Fills aWalk, its chunks in the order of their addresses. An error that names a chunk: an index that HDF5 cannot read, a
// record with only an address or only a size, records in the wrong order, and an index that holds as many chunks as the
// dataset has places for but not one of the region's, which therefore isn't one that was never written. aLookUp: each
// chunk is looked up by itself (turnedIndex), which gives no addresses; the chunks are then in the order of their numbers.
Status walkRegion(hid_t aDataset, const std::string& aPath, bool aLookUp, RegionWalk& aWalk){
    const ChunkRegion& r = aWalk.region;
    bool vRight;
    if(aLookUp) vRight = lookUpEach(aDataset, r.total, [&](uint64_t i, hsize_t aOffset[3]){ r.offset(i, aOffset); },
                                    [&](uint64_t i, uint64_t aSize){ aWalk.add(i, i, std::min<uint64_t>(aSize, UINT32_MAX), 0); }, aWalk.order.count);
    else vRight = H5Dchunk_iter(aDataset, H5P_DEFAULT, walkChunk, &aWalk) >= 0;
    if(aWalk.noMemory) throw std::bad_alloc();
    if(!vRight || aWalk.order.disorder || aWalk.found.size() < r.total){
        uint64_t vPlaces = 1, i = aWalk.bad, vOrigin[3];
        for(int a = 0; a < 3; ++a) vPlaces *= (aWalk.order.extent[2 - a] + r.chunk[a] - 1)/r.chunk[a];
        const bool vFull = vRight && aWalk.order.count >= vPlaces;
        const bool vLost = aLookUp && r.total == vPlaces && aWalk.found.size() < aWalk.order.count;   // looked up all: one was not found
        if(!vRight || aWalk.order.disorder || vFull || vLost){
            if(i == r.total) for(i = 0; i < r.total && (aWalk.has(i) || !aWalk.behindLast(i)); ++i){}
            if(i == r.total) for(i = 0; i + 1 < r.total && aWalk.has(i); ++i){}
            r.origin(i, vOrigin);
            if(vFull) return Status(Code::ReadFailed, "the chunk index of " + aPath + " is damaged: it holds " + std::to_string(aWalk.order.count) +
                                    " chunks, as many as the dataset has, but none at (x, y, z) " + std::to_string(vOrigin[0]) + "," +
                                    std::to_string(vOrigin[1]) + "," + std::to_string(vOrigin[2]));
            return noLookUp(aPath, vOrigin);
        }
    }
    std::vector<RegionChunk>& c = aWalk.found;
    std::sort(c.begin(), c.end(), [](const RegionChunk& a, const RegionChunk& b){ return a.address < b.address; });
    return aLookUp || !overlap(c) ? Status() : onEachOther(aPath);
}

Status readLocked(const std::string& aFile, unsigned aLevel, unsigned aTimepoint, unsigned aChannel,
                  const uint64_t aStart[3], const uint64_t aEnd[3], DataType aType, void* aOut,
                  const int64_t aStride[3], int aThreads){
    Hid vFile;
    Status vStatus = openFile(aFile, vFile);
    if(!vStatus.ok()) return vStatus;
    const std::string vGroup = datasetGroup(aLevel, aTimepoint, aChannel), vPath = vGroup + "/Data";
    bool vFound = false;
    vStatus = findObject(vFile, vPath, vFound);
    if(!vStatus.ok()) return vStatus;
    if(!vFound) return Status(Code::InvalidArgument, aFile + " has no " + vPath + ".");
    uint64_t vSize[3];
    vStatus = imageSize(vFile, vGroup, vSize);
    if(!vStatus.ok()) return vStatus;
    for(int i = 0; i < 3; ++i){
        if(aEnd[i] > vSize[i]){
            return Status(Code::InvalidArgument, "The region ends at " + std::to_string(aEnd[0]) + "x" + std::to_string(aEnd[1]) +
                          "x" + std::to_string(aEnd[2]) + ", outside " + vPath + " (" + std::to_string(vSize[0]) + "x" +
                          std::to_string(vSize[1]) + "x" + std::to_string(vSize[2]) + ").");
        }
    }
    Hid vData(H5Dopen2(vFile, vPath.c_str(), H5P_DEFAULT), H5Dclose);
    if(!vData.valid()) return Status(Code::ReadFailed, "could not open " + vPath);
    DataType vType;
    vStatus = dataTypeOf(vData, vPath, vType);
    if(!vStatus.ok()) return vStatus;
    if(vType != aType){
        return Status(Code::InvalidArgument, vPath + " holds " + dataTypeName(vType) + " data, not " + dataTypeName(aType) + ".");
    }
    Pipeline vPipeline;
    vStatus = pipelineOf(vData, vPath, vPipeline);
    if(!vStatus.ok()) return vStatus;
    Hid vPlist(H5Dget_create_plist(vData), H5Pclose);
    hsize_t vDims[3] = {0, 0, 0};
    if(H5Pget_chunk(vPlist, 3, vDims) != 3) return Status(Code::Unsupported, vPath + " is not a chunked 3-D dataset.");
    const uint64_t vChunk[3] = {vDims[2], vDims[1], vDims[0]};   // X, Y, Z
    const size_t vBytes = dataTypeBytes(vType);
    const size_t vChunkBytes = (size_t)(vChunk[0]*vChunk[1]*vChunk[2])*vBytes;

    // What files of other programs may have: fewer voxels than ImageSizeX/Y/Z say (an error), big-endian samples
    // (swapped below), and a fill value other than 0, the value of every voxel of a chunk that is not stored.
    Hid vSpace(H5Dget_space(vData), H5Sclose), vFileType(H5Dget_type(vData), H5Tclose);
    hsize_t vExtent[3] = {0, 0, 0};
    if(!vSpace.valid() || !vFileType.valid() || H5Sget_simple_extent_ndims(vSpace) != 3 ||
       H5Sget_simple_extent_dims(vSpace, vExtent, NULL) != 3 ||
       vExtent[2] < vSize[0] || vExtent[1] < vSize[1] || vExtent[0] < vSize[2]){
        const uint64_t vHas[3] = {vExtent[2], vExtent[1], vExtent[0]};
        return Status(Code::ReadFailed, vPath + " holds " + sizeText(vHas) + " voxels, fewer than its ImageSizeX, Y and Z (" +
                      sizeText(vSize) + ").");
    }
    const bool vSwap = vBytes > 1 && H5Tget_order(vFileType) == H5T_ORDER_BE;
    std::vector<uint8_t> vFill;   // a chunk of the fill value; empty: 0
    H5D_fill_value_t vDefined = H5D_FILL_VALUE_DEFAULT;
    if(H5Pfill_value_defined(vPlist, &vDefined) >= 0 && vDefined == H5D_FILL_VALUE_USER_DEFINED){
        uint8_t vValue[4] = {0, 0, 0, 0};
        const hid_t vNative = vType == DataType::Float32 ? H5T_NATIVE_FLOAT : vType == DataType::UInt32 ? H5T_NATIVE_UINT32 :
                              vType == DataType::UInt16 ? H5T_NATIVE_UINT16 : H5T_NATIVE_UINT8;
        if(H5Pget_fill_value(vPlist, vNative, vValue) < 0) return Status(Code::ReadFailed, "could not read the fill value of " + vPath);
        if(vValue[0] || vValue[1] || vValue[2] || vValue[3]){
            vFill.resize(vChunkBytes);
            for(size_t i = 0; i < vChunkBytes; ++i) vFill[i] = vValue[i%vBytes];
        }
    }
    const uint8_t* const vMissing = vFill.empty() ? NULL : vFill.data();

    const ChunkRegion vRegion(vChunk, aStart, aEnd);
    uint64_t vStoredChunks = 1;   // of the whole dataset, when every one is stored
    for(int a = 0; a < 3; ++a) vStoredChunks *= (vSize[a] + vChunk[a] - 1)/vChunk[a];

    // Threads that decode one chunk each and copy its part of the region out. The two pipelines of .ims files, LZ4
    // alone and shuffle and LZ4, are decoded in one step; a chunk that left a filter out, other pipelines and big-endian
    // samples, step by step.
    struct Work { detail::RawBuffer raw, plane; };
    const int vThreads = detail::threadsFor(aThreads > 0 ? aThreads : omp_get_max_threads(), (size_t)vRegion.total, 2*vChunkBytes);
    std::vector<Work> vWork((size_t)vThreads);
    const std::vector<H5Z_filter_t>& vFilters = vPipeline.filters;
    const bool vShuffled = vFilters.size() == 2 && vFilters[0] == H5Z_FILTER_SHUFFLE && vPipeline.shuffleBytes == vBytes && vBytes > 1;
    const bool vOneStep = !vSwap && !vFilters.empty() && vFilters.back() == kFilterLZ4 && (vFilters.size() == 1 || vShuffled);
    auto place = [&](int aThread, uint64_t aNumber, const uint8_t* aStored, size_t aSize, unsigned aMask, std::string& aText){
        uint64_t vOrigin[3];
        vRegion.origin(aNumber, vOrigin);
        bool vRight = false;
        if(vOneStep && !aMask){
            Work& vMine = vWork[(size_t)aThread];
            uint64_t vRaw = 0;
            if(detail::lz4Header(aStored, aSize, vRaw) && vRaw == vChunkBytes){
                uint8_t* vData = vMine.raw.get(vChunkBytes);
                vRight = detail::lz4DecodeTo(aStored, aSize, vData, vChunkBytes);
                if(vRight && vBytes == 1) detail::placeChunk(vData, false, vChunk, vOrigin, aStart, aEnd, (uint8_t*)aOut, aStride, vMine.plane);
                if(vRight && vBytes == 2) detail::placeChunk(vData, vShuffled, vChunk, vOrigin, aStart, aEnd, (uint16_t*)aOut, aStride, vMine.plane);
                if(vRight && vBytes == 4) detail::placeChunk(vData, vShuffled, vChunk, vOrigin, aStart, aEnd, (uint32_t*)aOut, aStride, vMine.plane);
            }
        } else {
            std::vector<uint8_t> vData(aStored, aStored + aSize), vScratch;
            vRight = decodeChunk(vPipeline, aMask, vData, vScratch, vChunkBytes);
            if(vRight && vSwap) swapBytes(vData, vBytes);
            if(vRight) scatterChunk(vBytes, vData.data(), vChunk, vOrigin, aStart, aEnd, aOut, aStride);
        }
        if(!vRight) aText = chunkAt(vPath, vOrigin) + " does not decode";
    };
    const bool vTurned = turnedIndex(vData);
    const int vFd = vTurned ? -1 : chunkDescriptor(vData);
    const uint64_t vLimit = detail::storedLimit(vChunkBytes);
    detail::ReadFailure vFailure;
    auto failure = [&](){ return Status(Code::ReadFailed, vFailure.error ? "could not read a chunk of " + vPath : vFailure.text); };

    // A few chunks of many: HDF5 looks each one up by a descent of the index and reads it. (A walk through the whole
    // index passes about 200 chunks in the time that takes.)
    if(vRegion.total <= (vStoredChunks - 1)/200){
        bool vGap = false;
        readThroughHdf5(vData, (size_t)vRegion.total, vLimit, vThreads, [&](size_t i, hsize_t aOffset[3]){ vRegion.offset(i, aOffset); }, [](size_t){ return (uint64_t)0; }, place, vFailure, &vGap);
        if(vFailure.failed) return failure();
        if(!vGap) return Status();   // else the walk tells which chunks are not stored, or what is wrong
    }
    RegionWalk vWalk(vRegion, vData, vExtent);
    vStatus = walkRegion(vData, vPath, vTurned, vWalk);
    if(!vStatus.ok()) return vStatus;
    const std::vector<RegionChunk>& vChunks = vWalk.found;
    if(!vChunks.empty()){
        auto sizeOf = [&](size_t i){ return (uint64_t)vChunks[i].size; };
        const int vUse = std::min<int>(vThreads, (int)std::min<size_t>(vChunks.size(), INT_MAX));
        #ifndef _WIN32
        detail::OutputPages vPages(aOut, aStart, aEnd, aStride, vBytes, vFd >= 0 ? vUse : 1);
        if(vFd >= 0) detail::readChunks(vFd, vChunks.size(), vLimit, vUse, [&](size_t i){ return vChunks[i].address; }, sizeOf,
                                        [&](int aThread, size_t i, const uint8_t* aBytes, std::string& aText){
            uint64_t vOrigin[3];
            vRegion.origin(vChunks[i].number, vOrigin);
            vPages.touch(aThread, vChunk, vOrigin);
            place(aThread, vChunks[i].number, aBytes, vChunks[i].size, vChunks[i].mask, aText);
        }, vFailure);
        #endif
        if(vFd < 0) readThroughHdf5(vData, vChunks.size(), vLimit, vUse, [&](size_t i, hsize_t aOffset[3]){ vRegion.offset(vChunks[i].number, aOffset); }, sizeOf, [&](int aThread, size_t i, const uint8_t* aBytes, size_t aSize, uint32_t aMask, std::string& aText){
            place(aThread, vChunks[i].number, aBytes, aSize, aMask, aText);
        }, vFailure);
        if(vFailure.failed) return failure();
    }
    // A chunk that was never written holds the fill value.
    if(vChunks.size() < vRegion.total) detail::runTeam(vWalk.stored.size(), vThreads, [&](int, size_t aWord, std::string&){
        for(uint64_t i = (uint64_t)aWord*64; i < std::min<uint64_t>(((uint64_t)aWord + 1)*64, vRegion.total); ++i){
            if(vWalk.has(i)) continue;
            uint64_t vOrigin[3];
            vRegion.origin(i, vOrigin);
            scatterChunk(vBytes, vMissing, vChunk, vOrigin, aStart, aEnd, aOut, aStride);
        }
        return 0;
    }, vFailure);
    return Status();
}

}  // namespace

Status imsInfo(const std::string& file, ImsInfo& info, bool checksums) noexcept{
    try{
        std::lock_guard<std::mutex> vLock(detail::libraryMutex());
        QuietErrors vQuiet;
        ImsInfo vInfo;
        const Status vStatus = withFile(file, watched([&]{ return infoLocked(file, vInfo, checksums); }));
        if(vStatus.ok()) std::swap(info, vInfo);   // nothing that can fail: an error leaves the output alone
        return vStatus;
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

namespace detail {
// verifyIms for the converter, which holds the library mutex already. The file is its own, and not compared.
Status verifyImsLocked(const std::string& aFile, ImsVerifyResult& aResult){
    QuietErrors vQuiet;
    #ifndef _WIN32
    gPrefetchNoMemory = false;
    #endif
    const Status vStatus = verifyLocked(aFile, aResult);
    #ifndef _WIN32
    if(!vStatus.ok() && gPrefetchNoMemory) throw std::bad_alloc();   // not the file's fault
    #endif
    return vStatus;
}
}

Status verifyIms(const std::string& file, ImsVerifyResult* result) noexcept{
    try{
        std::lock_guard<std::mutex> vLock(detail::libraryMutex());
        #ifdef __APPLE__
        // On an SMB mount the Mac reads data that never reached the server from its own cache, until the share is mounted
        // again; the file's close tells it (piwfile.h). Asked before HDF5 opens the file: it keeps one whose close fails.
        const int vLost = detail::LostWrites::in(file);
        if(vLost && access(file.c_str(), R_OK) == 0)
            return Status(Code::ReadFailed, file + ": data written to it from this machine was lost: " + strerror(vLost));
        #endif
        ImsVerifyResult vResult;
        const Status vStatus = watched([&]{ return detail::verifyImsLocked(file, vResult); });
        if(vStatus.ok() && result) *result = vResult;
        return vStatus;
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

Status imsDataset(const std::string& file, unsigned level, unsigned timepoint, unsigned channel,
                  uint64_t size[3], DataType& dataType) noexcept{
    try{
        if(!size) return Status(Code::InvalidArgument, "imsDataset needs an output for the size.");
        std::lock_guard<std::mutex> vLock(detail::libraryMutex());
        QuietErrors vQuiet;
        uint64_t vSize[3];
        DataType vType = DataType::UInt16;
        const Status vStatus = withFile(file, watched([&]{ return datasetLocked(file, level, timepoint, channel, vSize, vType); }));
        if(!vStatus.ok()) return vStatus;
        std::copy(vSize, vSize + 3, size);
        dataType = vType;
        return vStatus;
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

Status readIms(const std::string& file, unsigned level, unsigned timepoint, unsigned channel,
               const uint64_t start[3], const uint64_t end[3], DataType dataType,
               void* out, const int64_t stride[3], int numThreads) noexcept{
    try{
        if(!start || !end || !stride || !out) return Status(Code::InvalidArgument, "readIms needs a region, an output and its strides.");
        if(dataType != DataType::UInt8 && dataType != DataType::UInt16 && dataType != DataType::UInt32 && dataType != DataType::Float32){
            return Status(Code::InvalidArgument, "Unknown data type " + std::to_string((int)dataType) + ".");
        }
        for(int i = 0; i < 3; ++i){
            if(start[i] >= end[i]) return Status(Code::InvalidArgument, "The region must end after it starts along every axis.");
            if(stride[i] <= 0) return Status(Code::InvalidArgument, "Output strides must be positive.");
        }
        if(numThreads < 0) return Status(Code::InvalidArgument, "The number of threads cannot be negative.");
        std::lock_guard<std::mutex> vLock(detail::libraryMutex());
        QuietErrors vQuiet;
        return withFile(file, watched([&]{ return readLocked(file, level, timepoint, channel, start, end, dataType, out, stride, numThreads); }));
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

}  // namespace piw
