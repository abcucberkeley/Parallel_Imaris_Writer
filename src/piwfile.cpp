// Windows: the path joins of piwfile.h (double-byte code pages included), its folder comparison, and its file moves
// and removes, waited for while another program's handle is in the way. Linux: its lost writes.
// (Here rather than in the header, so that <windows.h> and its macros stay out of every other source.)
#include "piwfile.h"
#include <sys/stat.h>

#if defined(__linux__)
#include <cerrno>
#include <chrono>
#include <thread>
#include <fcntl.h>
#include <sys/vfs.h>
#include <unistd.h>
#elif defined(__APPLE__)
#include <cerrno>
#include <fcntl.h>
#include <sys/param.h>
#include <unistd.h>
#endif

namespace piw {
namespace detail {

std::string placedPartsIn(const std::string& aOutput){
    #ifdef _WIN32
    const size_t vEnd = aOutput.find_last_of("/\\");
    #else
    const size_t vEnd = aOutput.find_last_of('/');
    #endif
    const std::string vFolder = vEnd == std::string::npos ? std::string() : aOutput.substr(0, vEnd + 1);
    const std::string vSingle = vFolder + "output.ims.partial";
    struct stat vInfo, vOther;
    const bool vThere = stat(vSingle.c_str(), &vInfo) == 0;
    bool vSame = aOutput.compare(vFolder.size(), std::string::npos, "output.ims") == 0;
    // (Output.ims, where names differ in more than their case)
    if(!vSame && vThere && vInfo.st_ino) vSame = stat((aOutput + ".partial").c_str(), &vOther) == 0 && vOther.st_dev == vInfo.st_dev && vOther.st_ino == vInfo.st_ino;
    if(!vSame || stat((vFolder + "mono/claims.mode").c_str(), &vOther) != 0) return std::string();   // written before the first part is placed
    if(!vThere && stat((vFolder + "mono/finished").c_str(), &vOther) == 0) return std::string();
    return "cannot write " + aOutput + ": " + vSingle + " holds the parts placed in that workdir, whose own finish makes this file; choose another output";
}

#if defined(__linux__)
namespace {
int ask(int aFd){
    // This call waits for the writeback of a range, here one far behind the end of the file, so for nothing, and
    // returns the errors of the whole file. (fsync would write the file to the disk, an SMB server's too.)
    if(sync_file_range(aFd, (off64_t)1 << 60, 1, SYNC_FILE_RANGE_WAIT_AFTER) == 0) return 0;
    return errno == ENOSYS || errno == EPERM ? 0 : errno;   // not on this kernel, or a sandbox refuses the call
}
bool onSmb(int aFd){
    struct statfs vFs;
    if(fstatfs(aFd, &vFs) != 0) return false;
    const unsigned vType = (unsigned)vFs.f_type;
    return vType == 0xff534d42u || vType == 0xfe534d42u;   // CIFS, SMB2
}
}  // namespace

int lostWrite(int aFd, int aPauseMs){
    int vError = ask(aFd);
    if(!vError && onSmb(aFd)){
        // The kernel records the error a moment after the close: some microseconds, more on a machine whose
        // processors are taken away meanwhile.
        std::this_thread::sleep_for(std::chrono::milliseconds(aPauseMs));   // usleep would end at a signal
        vError = ask(aFd);
    }
    return vError;
}

void dropOldErrors(int aFd){ ask(aFd); }

int LostWrites::open(const std::string& aFile){
    close();
    mFd = ::open(aFile.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);   // (never waits, whatever has that name)
    mError = mFd < 0 && errno != ENOENT ? errno : 0;
    return mError;
}

int LostWrites::find(int aPauseMs){ return mFd < 0 ? mError : lostWrite(mFd, aPauseMs); }

void LostWrites::close(){
    if(mFd >= 0) ::close(mFd);
    mFd = -1;
    mError = 0;
}

int LostWrites::in(const std::string& aFile, int aPauseMs){
    LostWrites vLost;
    vLost.open(aFile);
    return vLost.find(aPauseMs);
}

void LostWrites::dropOld(const std::string& aFile){
    LostWrites vLost;
    vLost.open(aFile);
    if(vLost.mFd >= 0) dropOldErrors(vLost.mFd);
}
#elif defined(__APPLE__)
namespace {
// What the close of a new descriptor says. aOpened: whether the file could be opened; else the errno of that.
int ask(const char* aFile, bool& aOpened){
    const int vFd = ::open(aFile, O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    aOpened = vFd >= 0;
    if(!aOpened) return errno == ENOENT ? 0 : errno;
    return ::close(vFd) == 0 || errno == EINTR ? 0 : errno;
}
}  // namespace

int lostWrite(int aFd, int){
    char vFile[MAXPATHLEN];
    bool vOpened;
    return fcntl(aFd, F_GETPATH, vFile) == 0 ? ask(vFile, vOpened) : errno;   // a file that cannot be asked about is an error
}

void dropOldErrors(int){}

int LostWrites::open(const std::string& aFile){
    mFile = aFile;
    return 0;
}

int LostWrites::find(int){
    bool vOpened;
    return mFile.empty() ? 0 : ask(mFile.c_str(), vOpened);
}

void LostWrites::close(){ mFile.clear(); }

int LostWrites::in(const std::string& aFile, int){   // not with open, which copies the name
    bool vOpened;
    return ask(aFile.c_str(), vOpened);
}

void LostWrites::dropOld(const std::string& aFile){
    bool vOpened;
    if(ask(aFile.c_str(), vOpened) != 0 && vOpened) unlink(aFile.c_str());
}
#else
int lostWrite(int, int){ return 0; }
void dropOldErrors(int){}
int LostWrites::open(const std::string&){ return 0; }
int LostWrites::find(int){ return 0; }
int LostWrites::in(const std::string&, int){ return 0; }
void LostWrites::close(){}
void LostWrites::dropOld(const std::string&){}
#endif

}  // namespace detail
}  // namespace piw

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <vector>

namespace piw {
namespace detail {

namespace {

// UTF-16 of a char path in the file functions' code page (empty if it cannot be converted)
std::wstring wide(const std::string& aPath){
    const UINT vCodePage = fileApiCodePage();
    const int n = MultiByteToWideChar(vCodePage, 0, aPath.c_str(), (int)aPath.size(), NULL, 0);
    if(n <= 0) return std::wstring();
    std::wstring w((size_t)n, L'\0');
    MultiByteToWideChar(vCodePage, 0, aPath.c_str(), (int)aPath.size(), &w[0], n);
    return w;
}

const long long kWaitMilliseconds = 2000;

// Whether a move or remove that failed with aError may succeed once a handle is let go: another handle is in
// the way (a sharing or lock violation), or access was denied for a reason the file at aPath does not show
// itself (a move onto a file that is open, a file whose removal is pending); a folder or a read-only file
// there is denied for good.
bool worthWaiting(DWORD aError, const wchar_t* aPath){
    if(aError == ERROR_SHARING_VIOLATION || aError == ERROR_LOCK_VIOLATION) return true;
    if(aError != ERROR_ACCESS_DENIED) return false;
    const DWORD vAttributes = GetFileAttributesW(aPath);
    return vAttributes == INVALID_FILE_ATTRIBUTES || !(vAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY));
}

// Calls aAttempt() (true: done) until it succeeds, its error is not worth waiting for, or the time is up.
// aInTheWay: the path whose attributes tell the cases of ERROR_ACCESS_DENIED apart.
template <class Attempt>
DWORD untilLetGo(Attempt aAttempt, const wchar_t* aInTheWay){
    const std::chrono::steady_clock::time_point vStart = std::chrono::steady_clock::now();
    for(DWORD vPause = 1;; vPause = std::min<DWORD>(2 * vPause, 64)){
        if(aAttempt()) return 0;
        const DWORD vError = GetLastError();
        const long long vWaited = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - vStart).count();
        if(!worthWaiting(vError, aInTheWay) || vWaited >= kWaitMilliseconds) return vError ? vError : ERROR_GEN_FAILURE;
        Sleep(vPause);
    }
}

}  // namespace

unsigned fileApiCodePage(){
    return AreFileApisANSI() ? CP_ACP : CP_OEMCP;
}

std::string forwardSlashes(const std::string& aPath, unsigned aCodePage){
    std::string vPath = aPath;
    for(size_t i = 0; i < vPath.size(); ++i){
        if(IsDBCSLeadByteEx(aCodePage, (BYTE)vPath[i])){ ++i; continue; }   // its trail byte may be 0x5C
        if(vPath[i] == '\\') vPath[i] = '/';
    }
    return vPath;
}

std::string joinPath(const std::string& aFolder, const std::string& aName){
    if(aFolder.size() >= 4 && aFolder[0] == '\\' && aFolder[1] == '\\' && (aFolder[2] == '?' || aFolder[2] == '.') &&
       aFolder[3] == '\\'){
        return aFolder + "\\" + aName;
    }
    return forwardSlashes(aFolder, fileApiCodePage()) + "/" + aName;
}

bool sameFolder(const std::string& aA, const std::string& aB){
    auto finalPath = [](const std::string& aPath){   // empty: not known
        const std::wstring vPath = wide(aPath);
        const HANDLE vHandle = vPath.empty() ? INVALID_HANDLE_VALUE :
            CreateFileW(vPath.c_str(), 0, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, NULL, OPEN_EXISTING,
                        FILE_FLAG_BACKUP_SEMANTICS, NULL);
        if(vHandle == INVALID_HANDLE_VALUE) return std::wstring();
        std::vector<wchar_t> vText(32768);
        const DWORD vLength = GetFinalPathNameByHandleW(vHandle, vText.data(), (DWORD)vText.size(), FILE_NAME_NORMALIZED);
        CloseHandle(vHandle);
        return vLength && vLength < vText.size() ? std::wstring(vText.data(), vLength) : std::wstring();
    };
    const std::wstring vA = finalPath(aA);
    return !vA.empty() && vA == finalPath(aB);
}

unsigned long replaceFile(const std::string& aFrom, const std::string& aTo){
    const std::wstring vFrom = wide(aFrom), vTo = wide(aTo);
    if(vFrom.empty() || vTo.empty()) return ERROR_NO_UNICODE_TRANSLATION;
    return untilLetGo([&]{ return MoveFileExW(vFrom.c_str(), vTo.c_str(), MOVEFILE_REPLACE_EXISTING) != 0; }, vTo.c_str());
}

unsigned long removeFile(const std::string& aPath){
    const std::wstring vPath = wide(aPath);
    if(vPath.empty()) return ERROR_NO_UNICODE_TRANSLATION;
    return untilLetGo([&]{ return DeleteFileW(vPath.c_str()) != 0; }, vPath.c_str());
}

std::string windowsErrorText(unsigned long aError){
    char* vBuffer = NULL;
    const DWORD vLength = FormatMessageA(FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
                                         NULL, (DWORD)aError, MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT), (LPSTR)&vBuffer, 0, NULL);
    std::string vText = vLength && vBuffer ? std::string(vBuffer, vLength) : std::string();
    if(vBuffer) LocalFree(vBuffer);
    while(!vText.empty() && (vText[vText.size() - 1] == '\n' || vText[vText.size() - 1] == '\r' || vText[vText.size() - 1] == ' ' ||
                             vText[vText.size() - 1] == '.')) vText.erase(vText.size() - 1);
    return (vText.empty() ? std::string("error") : vText) + " (Windows error " + std::to_string(aError) + ")";
}

int errnoOf(unsigned long aError){
    switch(aError){
    case ERROR_FILE_NOT_FOUND: case ERROR_PATH_NOT_FOUND: return ENOENT;
    case ERROR_ACCESS_DENIED: case ERROR_SHARING_VIOLATION: case ERROR_LOCK_VIOLATION: return EACCES;
    default: return EIO;
    }
}

}  // namespace detail
}  // namespace piw
#endif
