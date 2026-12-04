// Windows: the path joins of piwfile.h (double-byte code pages included), and its file moves and removes, waited for
// while another program's handle is in the way.
// (Here rather than in the header, so that <windows.h> and its macros stay out of every other source.)
#include "piwfile.h"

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
