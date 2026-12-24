// The parts of a long test, which CTest runs as several entries (ENTRIES of piw_add_test in CMakeLists.txt), so that
// none comes near its time limit on a slow machine with network storage. A test has one list of its parts. The whole test
// is all of them; the entry <test>_<entry> is those that name it. A part of an entry that CTest does not have, and an
// entry without a part, are an error of every run, so that no part is left out unnoticed.
#ifndef PIW_TESTS_TESTPARTS_H
#define PIW_TESTS_TESTPARTS_H

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

struct TestPart {
    const char* entry;
    const char* name;
    std::function<void(const std::filesystem::path&)> run;   // with the work folder
    bool imarisWriter = false;                               // memorytest.cpp: ImarisWriter writes
    bool asked(const std::string& what) const { return what.empty() || what == entry || what == name; }
};

// Ends the program with status 2 when the parts are not those of CTest's entries, or none of them is the one asked for (an
// entry, a part's name, or "" for all).
inline void checkTestParts(const std::vector<TestPart>& parts, const std::string& asked){
    const std::string entries = "," PIW_TEST_ENTRIES ",";   // "a,b,c"
    const auto fail = [](const std::string& what){ std::printf("FAIL: %s\n", what.c_str()); std::fflush(stdout); std::exit(2); };
    bool any = false;
    for(const TestPart& p : parts){
        if(entries.find("," + std::string(p.entry) + ",") == std::string::npos)
            fail("no CTest entry runs the part \"" + std::string(p.name) + "\": \"" + p.entry + "\" is not in ENTRIES (CMakeLists.txt)");
        any = any || p.asked(asked);
    }
    for(size_t at = 1, end; at < entries.size(); at = end + 1){
        end = entries.find(',', at);
        const std::string entry = entries.substr(at, end - at);
        bool found = false;
        for(const TestPart& p : parts) found = found || entry == p.entry;
        if(!found) fail("the CTest entry \"" + entry + "\" has no part");
    }
    if(!any) fail("there is no part \"" + asked + "\"");
}

#endif
