// Whether the files found for the channels belong together (pairing.h).
#include "pairing.h"
#include "piwfile.h"

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace piw {
namespace detail {
namespace {

// (not <cctype>: names are bytes, and the locale must not matter)
bool isDigit(char aC){ return aC >= '0' && aC <= '9'; }
bool isLetter(char aC){ return (aC >= 'a' && aC <= 'z') || (aC >= 'A' && aC <= 'Z'); }
std::string lower(std::string aText){
    for(char& vC : aText) if(vC >= 'A' && vC <= 'Z') vC = (char)(vC - 'A' + 'a');
    return aText;
}

const char kPattern = '\1', kNumber = '\2';   // what stands for the pattern and for a number in a name's text

// What a number can be by its digits (a bit each).
enum : unsigned {
    kStamp = 1,         // 10 digits or more: 202601021530, 20260102153012123, seconds or ms since 1970; no count gets there
    kDate = 2,          // 20260102, 02012026 or 01022026
    kClock = 4,         // 1530, 153012, 153012123
    kYear = 8, kMonth = 16, kDay = 32, kHour = 64, kMinute = 128,
    kLate = 256         // a clock or an hour from 01:00 on
};
unsigned kindsOf(const std::string& aDigits){
    const size_t n = aDigits.size();
    auto part = [&](size_t aAt, size_t aLength){ int v = 0; for(size_t i = aAt; i < aAt + aLength; ++i) v = 10*v + (aDigits[i] - '0'); return v; };
    auto isYear = [](int v){ return v >= 1970 && v < 2100; };
    auto isDay = [](int aMonth, int aDay){ return aMonth >= 1 && aMonth <= 12 && aDay >= 1 && aDay <= 31; };
    unsigned vKinds = 0;
    if(n >= 10 && aDigits[0] != '0') vKinds |= kStamp;
    if(n == 8 && ((isYear(part(0, 4)) && isDay(part(4, 2), part(6, 2))) ||
                  (isYear(part(4, 4)) && (isDay(part(2, 2), part(0, 2)) || isDay(part(0, 2), part(2, 2)))))) vKinds |= kDate;
    if((n == 4 || n == 6 || n == 9) && part(0, 2) < 24 && part(2, 2) < 60 && (n == 4 || part(4, 2) < 60)) vKinds |= kClock | (part(0, 2) ? kLate : 0u);
    if(n == 4 && isYear(part(0, 4))) vKinds |= kYear;
    if(n == 2){
        const int v = part(0, 2);
        if(v >= 1 && v <= 12) vKinds |= kMonth;
        if(v >= 1 && v <= 31) vKinds |= kDay;
        if(v < 24) vKinds |= kHour | (v ? kLate : 0u);
        if(v < 60) vKinds |= kMinute;
    }
    return vKinds;
}

struct Number {
    std::string text;       // without leading zeros
    double value;
};

struct Column {
    std::string label;      // the text before it (to the number or pattern before it), the letters after it, and which one
                            // of that label it is
    std::string gap;        // what is between it and the number before it; "" for the first
    bool unordered;         // its order by name says nothing (nm)
    unsigned kinds;         // the kinds that all of its values are; kLate: that one of them is
    bool time;              // not a count: two channels' times differ for good reasons
};

// The names of one form: the same text around their numbers.
struct Form {
    std::string text;       // kNumber for each number, kPattern for the pattern
    std::vector<Column> columns;
};

struct Channel {
    std::vector<Form> forms;
    std::vector<uint32_t> form;                // of each file
    std::vector<std::vector<Number> > numbers; // of each file
    std::vector<std::string> folder[2];        // of each file: as it is, and with the pattern cut out
    std::vector<bool> varies;                  // with one form: whether a number is not the same in every name
    int column(const std::string& aLabel) const{
        const std::vector<Column>& v = forms[0].columns;
        for(size_t i = 0; i < v.size(); ++i) if(v[i].label == aLabel) return (int)i;
        return -1;
    }
};

// aText with aPattern replaced by kPattern wherever it stands, but not where that would cut a number in two
// (the _1 of _100), if it stands elsewhere too.
std::string cutPattern(const std::string& aText, const std::string& aPattern){
    std::vector<size_t> vWhole, vAll;
    const size_t n = aPattern.size();
    for(size_t vAt = aText.find(aPattern); n && vAt != std::string::npos; vAt = aText.find(aPattern, vAt + n)){
        vAll.push_back(vAt);
        const bool vCuts = (vAt && isDigit(aText[vAt - 1]) && isDigit(aPattern[0])) ||
                           (vAt + n < aText.size() && isDigit(aText[vAt + n]) && isDigit(aPattern[n - 1]));
        if(!vCuts) vWhole.push_back(vAt);
    }
    const std::vector<size_t>& vUse = vWhole.empty() ? vAll : vWhole;
    std::string vText;
    size_t vFrom = 0;
    for(size_t vAt : vUse){
        vText.append(aText, vFrom, vAt - vFrom);
        vText += kPattern;
        vFrom = vAt + n;
    }
    return vText.append(aText, vFrom, std::string::npos);
}

// Whether the number that ends at aName[aEnd] is a time by its unit (12s, 0030000msec, 15h30).
bool hasTimeUnit(const std::string& aName, size_t aEnd){
    // the micro sign and the Greek letter
    const bool vMicro = !aName.compare(aEnd, 2, "\xc2\xb5") || !aName.compare(aEnd, 2, "\xce\xbc");
    const size_t vStart = aEnd + (vMicro ? 2 : 0);
    size_t vEnd = vStart;
    while(vEnd < aName.size() && isLetter(aName[vEnd])) ++vEnd;
    const std::string vUnit = (vMicro ? "u" : "") + lower(aName.substr(vStart, vEnd - vStart));
    if(vEnd < aName.size() && isDigit(aName[vEnd]) && vUnit != "h") return false;   // t001s02: s names the next number
    for(const char* v : {"us", "usec", "ms", "msec", "msecs", "msecabs", "s", "sec", "secs", "secabs", "second", "seconds", "m", "min", "mins", "minute",
                         "minutes", "h", "hr", "hrs", "hour", "hours", "d", "day", "days"}) if(vUnit == v) return true;
    return false;
}

// The numbers of aName (its pattern cut out), and its form.
void readName(const std::string& aName, Form& aForm, std::vector<Number>& aNumbers){
    size_t vLast = 0;   // the end of the number or pattern before
    size_t vEndBefore = std::string::npos;   // the end of the number before
    for(size_t vAt = 0; vAt < aName.size();){
        if(aName[vAt] == kPattern) vLast = vAt + 1;
        if(!isDigit(aName[vAt])){ aForm.text += aName[vAt++]; continue; }
        size_t vEnd = vAt, vPoint = 0;
        while(vEnd < aName.size() && isDigit(aName[vEnd])) ++vEnd;
        // 1.25 is one number, 2026.12.24 are three
        if(vEnd + 1 < aName.size() && aName[vEnd] == '.' && isDigit(aName[vEnd + 1]) && !(vAt > 1 && aName[vAt - 1] == '.' && isDigit(aName[vAt - 2]))){
            size_t vTo = vEnd + 1;
            while(vTo < aName.size() && isDigit(aName[vTo])) ++vTo;
            if(!(vTo + 1 < aName.size() && aName[vTo] == '.' && isDigit(aName[vTo + 1]))){ vPoint = vEnd; vEnd = vTo; }
        }
        size_t vFirst = vAt;
        while(vFirst + 1 < (vPoint ? vPoint : vEnd) && aName[vFirst] == '0') ++vFirst;
        Number vNumber = {aName.substr(vFirst, vEnd - vFirst), 0};
        double vScale = 1;
        for(size_t i = vFirst; i < vEnd; ++i){
            if(i == vPoint && vPoint) continue;
            if(vPoint && i > vPoint) vNumber.value += (aName[i] - '0')*(vScale /= 10);
            else vNumber.value = 10*vNumber.value + (aName[i] - '0');
        }
        Column vColumn;
        vColumn.kinds = vPoint ? 0u : kindsOf(aName.substr(vAt, vEnd - vAt));
        aNumbers.push_back(vNumber);
        aForm.text += kNumber;
        size_t vLetters = vEnd;
        while(vLetters < aName.size() && isLetter(aName[vLetters])) ++vLetters;
        const std::string vAfter = aName.substr(vEnd, vLetters - vEnd);
        const std::string vLabel = aName.substr(vLast, vAt - vLast) + kNumber + vAfter + kNumber;
        int vSame = 0;
        for(const Column& v : aForm.columns) if(!v.label.compare(0, vLabel.size(), vLabel)) ++vSame;
        vColumn.label = vLabel + std::to_string(vSame);
        if(vEndBefore != std::string::npos) vColumn.gap = aName.substr(vEndBefore, vAt - vEndBefore);
        vColumn.time = hasTimeUnit(aName, vEnd);
        vColumn.unordered = lower(vAfter) == "nm";
        aForm.columns.push_back(vColumn);
        vLast = vAt = vEndBefore = vEnd;
    }
}

// Dates, and clocks right after them, by the digits of all names of the form. A count has values that are no clock (0060) by
// the time it gets to 0100: if all are clocks and one is from 01:00 on, they are no count.
void findTimes(Form& aForm){
    std::vector<Column>& v = aForm.columns;
    auto near = [&](size_t aAt){ return v[aAt].gap.find_first_not_of(std::string("_- .:T") + kPattern) == std::string::npos; };
    // whether numbers of these kinds follow each other (2026-01-02); then they are times
    auto mark = [&](size_t aAt, std::initializer_list<unsigned> aKinds){
        size_t i = aAt;
        for(unsigned vKind : aKinds){
            if(i == v.size() || !(v[i].kinds & vKind) || (i > aAt && !near(i))) return false;
            ++i;
        }
        while(i > aAt) v[--i].time = true;
        return true;
    };
    for(size_t i = 0; i < v.size(); ++i){
        mark(i, {kStamp});
        if(i && v[i - 1].time && lower(v[i].gap) == "h") v[i].time = true;   // 15h30
        const size_t vNext = i + (mark(i, {kDate}) ? 1 : mark(i, {kYear, kMonth, kDay}) || mark(i, {kDay, kMonth, kYear}) || mark(i, {kMonth, kDay, kYear}) ? 3 : 0);
        if(vNext == i || vNext == v.size() || !(v[vNext].kinds & kLate) || !near(vNext)) continue;
        if(!mark(vNext, {kClock}) && !mark(vNext, {kHour, kMinute, kMinute})) mark(vNext, {kHour, kMinute});
    }
}

Channel readChannel(const std::string& aPattern, const std::vector<std::string>& aFiles){
    Channel vC;
    auto plain = [](std::string v){ for(char& c : v) if(c == kPattern || c == kNumber) c = '?'; return v; };   // (they can be in a name)
    const std::string vPattern = plain(aPattern);
    std::unordered_map<std::string, uint32_t> vForms;
    vC.numbers.resize(aFiles.size());
    for(size_t vT = 0; vT < aFiles.size(); ++vT){
        const std::string vPath = plain(aFiles[vT]);
#ifdef _WIN32
        // (a folder that starts with \\?\ is joined with '\', which can also be a character's second byte)
        const size_t vSlash = forwardSlashes(vPath, fileApiCodePage()).rfind('/');
#else
        const size_t vSlash = vPath.rfind('/');
#endif
        const size_t vStart = vSlash == std::string::npos ? 0 : vSlash + 1;
        Form vForm;
        readName(cutPattern(vPath.substr(vStart), vPattern), vForm, vC.numbers[vT]);
        const auto vFound = vForms.emplace(vForm.text, (uint32_t)vC.forms.size());
        if(vFound.second) vC.forms.push_back(std::move(vForm));
        else{
            std::vector<Column>& vSame = vC.forms[vFound.first->second].columns;
            for(size_t i = 0; i < vSame.size(); ++i){
                const unsigned a = vSame[i].kinds, b = vForm.columns[i].kinds;
                vSame[i].kinds = (a & b) | ((a | b) & kLate);
            }
        }
        vC.form.push_back(vFound.first->second);
        vC.folder[0].push_back(vPath.substr(0, vStart));
        vC.folder[1].push_back(cutPattern(vC.folder[0].back(), vPattern));
    }
    for(Form& vForm : vC.forms) findTimes(vForm);
    if(vC.forms.size() == 1){
        vC.varies.assign(vC.forms[0].columns.size(), false);
        for(const std::vector<Number>& vN : vC.numbers) for(size_t i = 0; i < vN.size(); ++i) if(vN[i].text != vC.numbers[0][i].text) vC.varies[i] = true;
    }
    return vC;
}

typedef std::vector<std::pair<int, int> > Columns;   // the same number's columns in two channels, -1: not there

// What each file's name says of its time point (pairing.h), as text; aColumns: these numbers only (a name of one form).
std::vector<std::string> keysOf(const Channel& aC, const Columns* aColumns, bool aSecond, bool aTimes, const std::vector<std::string>* aFolders){
    std::vector<std::string> vKeys(aC.numbers.size());
    for(size_t vT = 0; vT < vKeys.size(); ++vT){
        const Form& vForm = aC.forms[aC.form[vT]];
        std::string& vKey = vKeys[vT];
        if(aFolders) vKey = (*aFolders)[vT];
        if(!aColumns) vKey += vForm.text;
        const size_t n = aColumns ? aColumns->size() : vForm.columns.size();
        for(size_t i = 0; i < n; ++i){
            const int vColumn = !aColumns ? (int)i : aSecond ? (*aColumns)[i].second : (*aColumns)[i].first;
            vKey += kNumber;
            if(vColumn < 0) vKey += '-';
            else if(aTimes || !vForm.columns[(size_t)vColumn].time) vKey += aC.numbers[vT][(size_t)vColumn].text;
        }
    }
    return vKeys;
}

typedef std::unordered_map<std::string, size_t> Places;
bool placesOf(const std::vector<std::string>& aKeys, Places& aPlaces){   // false: a key twice
    aPlaces.clear();
    aPlaces.reserve(aKeys.size());
    for(size_t vT = 0; vT < aKeys.size(); ++vT) if(!aPlaces.emplace(aKeys[vT], vT).second) return false;
    return true;
}

enum class Pair { Unrelated, Fine, Doubtful, Shifted };   // Shifted: most files have their counterpart, some at another time point

struct Doubt { size_t timepoint; std::string text; };

// Whether a number that counts through both channels says that a time point pairs files of different ones, although other
// numbers of the names differ too (channels of one form each).
bool countsDiffer(const Channel& aA, const Channel& aB, const Columns& aColumns, Doubt& aDoubt, bool& aRelated){
    const size_t vT = aA.numbers.size();
    Columns vAgree, vDiffer;
    for(const std::pair<int, int>& c : aColumns){
        if(c.first < 0 || c.second < 0 || aA.forms[0].columns[(size_t)c.first].time || aB.forms[0].columns[(size_t)c.second].time) continue;
        aRelated = true;
        size_t t = 0;
        while(t < vT && aA.numbers[t][(size_t)c.first].text == aB.numbers[t][(size_t)c.second].text) ++t;
        (t == vT ? vAgree : vDiffer).push_back(c);
    }
    if(vDiffer.empty()) return false;
    // the numbers that agree everywhere tell the time points apart: the pairs are right
    Places vPlaces;
    if(!vAgree.empty() && (placesOf(keysOf(aA, &vAgree, false, true, NULL), vPlaces) || placesOf(keysOf(aA, &vAgree, false, true, &aA.folder[0]), vPlaces))) return false;
    for(const std::pair<int, int>& c : vDiffer){
        const size_t a = (size_t)c.first, b = (size_t)c.second;
        size_t vDown[2] = {0, 0};
        double vStep = 0;   // the smallest between two values of a channel: less is no other time point (1000 and 1001 of 1000, 2000)
        std::unordered_map<std::string, size_t> vCount;
        for(int k = 0; k < 2; ++k){
            const Channel& vC = k ? aB : aA;
            const size_t vColumn = k ? b : a;
            std::vector<double> vSorted(vT);
            for(size_t t = 0; t < vT; ++t){
                const Number& v = vC.numbers[t][vColumn];
                vSorted[t] = v.value;
                if(!k) ++vCount[v.text];
                if(t && v.value < vC.numbers[t - 1][vColumn].value) ++vDown[k];
            }
            std::sort(vSorted.begin(), vSorted.end());
            for(size_t t = 1; t < vT; ++t){
                const double d = vSorted[t] - vSorted[t - 1];
                if(d > 0 && (vStep == 0 || d < vStep)) vStep = d;
            }
        }
        if(4*vDown[0] > vT || 4*vDown[1] > vT) continue;   // no count
        size_t vCommon = 0, vFirst = vT;
        for(size_t t = 0; t < vT; ++t){
            const Number &x = aA.numbers[t][a], &y = aB.numbers[t][b];
            const auto vLeft = vCount.find(y.text);
            if(vLeft != vCount.end() && vLeft->second){ --vLeft->second; ++vCommon; }
            if(vFirst == vT && x.text != y.text && (x.value > y.value ? x.value - y.value : y.value - x.value) >= 0.999*vStep) vFirst = t;
        }
        if(vFirst == vT || 2*vCommon < vT) continue;
        aDoubt.timepoint = vFirst;
        aDoubt.text = aA.numbers[vFirst][a].text + " and " + aB.numbers[vFirst][b].text;
        return true;
    }
    return false;
}

// Two channels: see pairing.h. aText: what is doubtful, as a sentence.
Pair comparePair(const Channel& aA, const Channel& aB, const std::vector<std::string>& aFilesA, const std::vector<std::string>& aFilesB, std::string& aText){
    const size_t vT = aFilesA.size();
    const bool vOneForm = aA.forms.size() == 1 && aB.forms.size() == 1;
    Columns vColumns;   // the numbers that are not the same in both channels' every name
    if(vOneForm){
        for(size_t i = 0; i < aA.varies.size(); ++i){
            const int j = aB.column(aA.forms[0].columns[i].label);
            if(aA.varies[i] || (j >= 0 && aB.varies[(size_t)j])) vColumns.push_back(std::make_pair((int)i, j));
        }
        for(size_t j = 0; j < aB.varies.size(); ++j) if(aB.varies[j] && aA.column(aB.forms[0].columns[j].label) < 0) vColumns.push_back(std::make_pair(-1, (int)j));
    }
    // The folders: as they are or with the patterns cut out (one a channel), where the channels have more of them in common
    const std::vector<std::string> *vFoldersA = &aA.folder[0], *vFoldersB = &aB.folder[0];
    size_t vCommon[2] = {0, 0};
    for(int k = 0; k < 2; ++k){
        const std::unordered_set<std::string> a(aA.folder[k].begin(), aA.folder[k].end()), b(aB.folder[k].begin(), aB.folder[k].end());
        for(const std::string& f : a) vCommon[k] += b.count(f);
    }
    if(vCommon[1] > vCommon[0]){ vFoldersA = &aA.folder[1]; vFoldersB = &aB.folder[1]; }
    // the least that tells the files of each channel apart
    std::vector<std::string> vKeysA, vKeysB;
    Places vPlacesA, vPlacesB;
    bool vTimes = false, vFound = false;
    for(int k = 0; k < 4 && !vFound; ++k){
        vTimes = k > 1;
        vKeysA = keysOf(aA, vOneForm ? &vColumns : NULL, false, vTimes, k%2 ? vFoldersA : NULL);
        if(!placesOf(vKeysA, vPlacesA)) continue;
        vKeysB = keysOf(aB, vOneForm ? &vColumns : NULL, true, vTimes, k%2 ? vFoldersB : NULL);
        vFound = placesOf(vKeysB, vPlacesB);
    }
    const size_t kNone = (size_t)-1;
    std::vector<size_t> vPlace(vT, kNone);   // where the file of A's name is in B
    size_t vShared = 0, vAgree = 0, vFirst = kNone;
    bool vUniform = true;
    long long vShift = 0;
    if(vFound){
        for(size_t t = 0; t < vT; ++t){
            const Places::const_iterator vAt = vPlacesB.find(vKeysA[t]);
            if(vAt != vPlacesB.end()){
                const long long vBy = (long long)vAt->second - (long long)t;
                if(vShared && vBy != vShift) vUniform = false;
                vShift = vBy;
                ++vShared;
                vPlace[t] = vAt->second;
                if(!vBy) ++vAgree;
            }
            if(vFirst == kNone && vKeysA[t] != vKeysB[t] && (vPlace[t] != kNone || vPlacesA.count(vKeysB[t]))) vFirst = t;
        }
    }
    if(vShared > vAgree){
        // times that are all off by as many time points can be a later start of the channel
        if(vUniform && (vTimes || 2*vShared < vT)) return Pair::Fine;
        const bool vOfA = vPlace[vFirst] != kNone;
        const size_t vOther = vOfA ? vPlace[vFirst] : vPlacesA.find(vKeysB[vFirst])->second;
        aText = "time point " + std::to_string(vFirst) + " (from 0) is " + aFilesA[vFirst] + " and " + aFilesB[vFirst] + ", but by its name " +
                (vOfA ? aFilesB[vOther] : aFilesA[vOther]) + ", at time point " + std::to_string(vOther) + ", goes with " +
                (vOfA ? aFilesA[vFirst] : aFilesB[vFirst]);
        return 2*vShared > vT ? Pair::Shifted : Pair::Doubtful;
    }
    if(vShared == vT) return Pair::Fine;
    Doubt vDoubt;
    bool vRelated = vShared > 0;
    if(vOneForm && countsDiffer(aA, aB, vColumns, vDoubt, vRelated)){
        aText = "time point " + std::to_string(vDoubt.timepoint) + " (from 0) is " + aFilesA[vDoubt.timepoint] + " and " + aFilesB[vDoubt.timepoint] +
                ", numbered " + vDoubt.text;
        return Pair::Doubtful;
    }
    return vRelated ? Pair::Fine : Pair::Unrelated;
}

// The first two files that are in name order but not in the order of their numbers (t10, t2); false: none.
bool unpaddedNumbers(const Channel& aC, size_t& aTimepoint, size_t& aColumn){
    if(aC.forms.size() != 1) return false;
    for(size_t t = 1; t < aC.numbers.size(); ++t){
        if(aC.folder[0][t] != aC.folder[0][t - 1]) continue;
        const std::vector<Number> &a = aC.numbers[t - 1], &b = aC.numbers[t];
        size_t i = 0;
        while(i < a.size() && a[i].text == b[i].text) ++i;
        if(i == a.size() || a[i].value <= b[i].value || aC.forms[0].columns[i].unordered) continue;
        aTimepoint = t - 1;
        aColumn = i;
        return true;
    }
    return false;
}

}  // namespace

void checkPairing(const std::vector<std::string>& aPatterns, const std::vector<std::vector<std::string> >& aFiles,
                  std::vector<std::string>& aWarnings){
    if(aFiles.empty() || aFiles[0].size() < 2) return;
    // Each channel is compared with the first one whose names it can be compared with. Only those are kept (at most 8):
    // 100,000 names need about 100 MB.
    std::vector<std::pair<size_t, Channel> > vFirsts;
    std::string vDoubtful, vUnpadded;
    Pair vWorst = Pair::Fine;
    for(size_t vP = 0; vP < aFiles.size(); ++vP){
        Channel vChannel = readChannel(aPatterns[vP], aFiles[vP]);
        size_t vT = 0, vColumn = 0;
        if(vUnpadded.empty() && unpaddedNumbers(vChannel, vT, vColumn)){
            vUnpadded = "The time points of pattern \"" + aPatterns[vP] + "\" may be in the wrong order: files are taken in name order, in which " +
                        aFiles[vP][vT] + " (" + vChannel.numbers[vT][vColumn].text + ") comes before " + aFiles[vP][vT + 1] + " (" +
                        vChannel.numbers[vT + 1][vColumn].text + "); number them with leading zeros.";
        }
        Pair vPair = Pair::Unrelated;
        for(size_t vQ = 0; vQ < vFirsts.size() && vPair == Pair::Unrelated; ++vQ){
            const size_t vOther = vFirsts[vQ].first;
            std::string vText;
            vPair = comparePair(vFirsts[vQ].second, vChannel, aFiles[vOther], aFiles[vP], vText);
            if(vPair <= vWorst) continue;
            vWorst = vPair;
            vDoubtful = "The files of patterns \"" + aPatterns[vOther] + "\" and \"" + aPatterns[vP] + "\" may not belong together: " + vText +
                        ". Check that no file is missing.";
        }
        if(vPair == Pair::Unrelated && vFirsts.size() < 8) vFirsts.push_back(std::make_pair(vP, std::move(vChannel)));
    }
    if(!vDoubtful.empty()) aWarnings.push_back(vDoubtful);
    if(!vUnpadded.empty()) aWarnings.push_back(vUnpadded);
}

}  // namespace detail
}  // namespace piw
