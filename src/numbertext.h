// Numbers as text with a decimal point, whatever LC_NUMERIC is: strtod, strtof, sscanf and printf use the decimal
// point of the process's locale, which a host program sets (Qt and GTK with setlocale(LC_ALL, ""), Python with
// locale.setlocale), a comma in much of Europe. Files, manifests and options are always the C locale's; where that is
// the locale, these are the C library's functions and nothing else.
#ifndef PIW_NUMBERTEXT_H
#define PIW_NUMBERTEXT_H

#include <clocale>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#ifndef _WIN32
#include <locale.h>
#ifdef __APPLE__
#include <xlocale.h>
#endif
#endif

namespace numbertext {

// While one lives, this thread has the C locale if the process's decimal point has more than one byte: for the JSON
// parser, which knows any point of one byte. It must not have it for a comma: on macOS the parser would then ask
// localeconv, which tells the thread's point, and call strtod, which still takes the process's. Nothing on Windows,
// whose threads share the locale.
class PointLocale {
public:
    PointLocale();
    ~PointLocale();
private:
    PointLocale(const PointLocale&);
    PointLocale& operator=(const PointLocale&);
#ifndef _WIN32
    locale_t mPoint, mBefore;
#endif
};

inline const char* decimalPoint(){
    const struct lconv* vLocale = localeconv();
    return vLocale && vLocale->decimal_point && *vLocale->decimal_point ? vLocale->decimal_point : ".";
}

#ifndef _WIN32
inline PointLocale::PointLocale() : mPoint(strlen(decimalPoint()) > 1 ? newlocale(LC_ALL_MASK, "C", (locale_t)0) : (locale_t)0),
                                    mBefore(mPoint ? uselocale(mPoint) : (locale_t)0) {}
inline PointLocale::~PointLocale(){ if(mPoint){ uselocale(mBefore); freelocale(mPoint); } }
#else
inline PointLocale::PointLocale(){}
inline PointLocale::~PointLocale(){}
#endif

template<class T> T parse(const char* aText, char** aEnd, T (*aParse)(const char*, char**)){
    const char* vPoint = decimalPoint();
    if(!strcmp(vPoint, ".")) return aParse(aText, aEnd);
    std::string vText(aText);
    const size_t vOther = vText.find(vPoint);
    if(vOther != std::string::npos) vText.erase(vOther);      // the C locale's number ends there
    const size_t vDot = vText.find('.');
    if(vDot != std::string::npos) vText.replace(vDot, 1, vPoint);
    char* vEnd = NULL;
    const T vValue = aParse(vText.c_str(), &vEnd);
    size_t vUsed = (size_t)(vEnd - vText.c_str());
    if(vDot != std::string::npos && vUsed > vDot) vUsed -= strlen(vPoint) - 1;
    if(aEnd) *aEnd = const_cast<char*>(aText) + vUsed;
    return vValue;
}
inline double toDouble(const char* aText, char** aEnd = NULL){ return parse<double>(aText, aEnd, strtod); }
inline float toFloat(const char* aText, char** aEnd = NULL){ return parse<float>(aText, aEnd, strtof); }

// aCount numbers with aSeparator between them (' ': any white space or none, as sscanf takes it). Returns how many
// were read, *aRest what follows the last one.
inline int toFloats(const char* aText, char aSeparator, float* aValues, int aCount, const char** aRest = NULL){
    int n = 0;
    for(; n < aCount; ++n){
        const char* vText = aText;
        if(n && aSeparator != ' '){ if(*vText != aSeparator) break; ++vText; }
        char* vEnd = NULL;
        const float v = toFloat(vText, &vEnd);
        if(vEnd == vText) break;
        aValues[n] = v;
        aText = vEnd;
    }
    if(aRest) *aRest = aText;
    return n;
}

// printf's text of one number (aFormat: "%.9g", ...).
inline std::string format(const char* aFormat, double aValue){
    char vBuffer[64];
    snprintf(vBuffer, sizeof vBuffer, aFormat, aValue);
    std::string vText(vBuffer);
    const char* vPoint = decimalPoint();
    if(strcmp(vPoint, ".")){
        const size_t vAt = vText.find(vPoint);
        if(vAt != std::string::npos) vText.replace(vAt, strlen(vPoint), ".");
    }
    return vText;
}

}  // namespace numbertext

#endif
