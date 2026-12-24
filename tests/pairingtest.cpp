// Channels whose files do not belong together (src/pairing.h): counts that are equal because each channel lacks another
// time point once paired images of different times, with exit code 0 (through 1.5.0).
//   usage: pairingTest <path-to-parallelimariswriter> [workdir]
//   1. lists of names, no files: which give a warning, and valid naming schemes, which must stay silent; every pair of
//      missing time points of a series; 100,000 names (the time is printed);
//   2. the fault itself (one channel lacks t3, the other t5 or t4) as TIFF and as Zarr files: findInputFiles, the program (at
//      its start and as its last line), plan, clusterPlan and setup warn, and the pairs are those of the name order.
// Portable; the plans of a time series are not made on Windows, where they are not supported.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <string>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#endif
#include "parallelimariswriter.h"
#include "parallel.h"            // src/: the cluster steps
#include "pairing.h"             // src/
#include "helperfunctions.h"     // cpp-tiff's: its folder comes first
#include "parallelwritetiff.h"
#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"

namespace fs = std::filesystem;
typedef std::vector<std::string> Names;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    std::printf("  %s: %s\n", ok ? "ok" : "FAIL", what.c_str());
    std::fflush(stdout);
    if(!ok) ++gFailures;
}
static std::string native(const fs::path& p){ return fs::path(p).make_preferred().string(); }

// ---- 1. names ----

template <class... Args> static std::string format(const char* f, Args... args){
    char b[512];
    std::snprintf(b, sizeof b, f, args...);
    return b;
}
// name(t) for every t of times
static Names series(const std::vector<int>& times, const std::function<std::string(int)>& name){
    Names v;
    for(int t : times) v.push_back(name(t));
    return v;
}
static std::vector<int> upTo(int n, const std::vector<int>& without = {}){
    std::vector<int> v;
    for(int t = 0; t < n; ++t) if(std::find(without.begin(), without.end(), t) == without.end()) v.push_back(t);
    return v;
}
static Names operator+(Names a, const Names& b){ a.insert(a.end(), b.begin(), b.end()); return a; }

enum Want { Silent, Warning, Counterpart };   // Counterpart: a warning that names a file's counterpart at another time point
static const char* const kWant[] = {"silent", "a warning", "a warning with the counterpart"};

static Want judge(const Names& patterns, std::vector<Names> files, std::string& text){
    for(Names& f : files) std::sort(f.begin(), f.end());
    std::vector<std::string> warnings;
    piw::detail::checkPairing(patterns, files, warnings);
    text.clear();
    for(const std::string& w : warnings) text += (text.empty() ? "" : " | ") + w;
    return warnings.empty() ? Silent : text.find(" goes with ") != std::string::npos ? Counterpart : Warning;
}
// has: what the message must hold
static void names(const std::string& what, Want want, const Names& patterns, const std::vector<Names>& files, const Names& has = {}){
    std::string text;
    const Want got = judge(patterns, files, text);
    bool ok = got == want || (want == Warning && got != Silent);
    for(const std::string& h : has) ok = ok && text.find(h) != std::string::npos;
    check(ok, what + ": " + kWant[got] + (ok ? "" : std::string(" (want ") + kWant[want] + ")") + (text.empty() ? "" : " (" + text + ")"));
}

// A light-sheet microscope's names: the camera, the laser and the times differ between the channels
static std::string sheet(char cam, int iter, int stack, int jitter){
    return format("/d/Scan_Iter_%04d_Cam%c_ch0_CAM%d_stack%05d_%dnm_%07dmsec_%010dmsecAbs_000x_000y_000z_0000t.tif", iter, cam, cam == 'A' ? 1 : 2,
                  stack, cam == 'A' ? 488 : 560, 30000*stack + jitter, 96911024 + 4000000*iter + 30000*stack + jitter);
}

static void nameTests(){
    const Names cams = {"CamA", "CamB"}, sheets = {"CamA_ch0", "CamB_ch0"};
    const std::vector<int> a = upTo(10, {3}), b = upTo(10, {5});
    auto cam = [](char c, const char* f){ return [c, f](int t){ return format(f, c, t); }; };

    std::printf("[a warning]\n");
    names("CamA lacks t3, CamB t5", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_t%04d.tif")), series(b, cam('B', "/d/Cam%c_t%04d.tif"))},
          {"time point 3 (from 0) is /d/CamA_t0004.tif and /d/CamB_t0003.tif", "/d/CamB_t0004.tif, at time point 4", "\"CamA\" and \"CamB\""});
    names("the number before the pattern", Counterpart, cams, {series(a, [](int t){ return format("/d/%04d_CamA.zarr", t); }), series(b, [](int t){ return format("/d/%04d_CamB.zarr", t); })});
    names(".tif and .TIFF, t3 and t0003", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_t%d.tif")), series(b, cam('B', "/d/Cam%c_t%04d.TIFF"))});
    names("a light-sheet microscope's names", Counterpart, sheets,
          {series(a, [](int t){ return sheet('A', 0, t, 0); }), series(b, [](int t){ return sheet('B', 0, t, 7); })}, {"stack00004", "stack00003"});
    names("two iterations whose stacks start again", Counterpart, sheets,
          {series(a, [](int t){ return sheet('A', 0, t, 0); }) + series(upTo(10), [](int t){ return sheet('A', 1, t, 0); }),
           series(upTo(10), [](int t){ return sheet('B', 0, t, 7); }) + series(b, [](int t){ return sheet('B', 1, t, 7); })});
    names("two folders whose numbers start again", Counterpart, cams,
          {series(a, cam('A', "/d/1/Cam%c_t%04d.tif")) + series(upTo(10), cam('A', "/d/2/Cam%c_t%04d.tif")),
           series(upTo(10), cam('B', "/d/1/Cam%c_t%04d.tif")) + series(b, cam('B', "/d/2/Cam%c_t%04d.tif"))});
    names("two folders, the numbers go on", Counterpart, cams,
          {series({0, 1, 2, 4}, cam('A', "/d/1/Cam%c_t%04d.tif")) + series({5, 6, 7, 8, 9}, cam('A', "/d/2/Cam%c_t%04d.tif")),
           series({0, 1, 2, 3, 4}, cam('B', "/d/1/Cam%c_t%04d.tif")) + series({5, 6, 8, 9}, cam('B', "/d/2/Cam%c_t%04d.tif"))});
    names("a folder a channel", Counterpart, cams, {series(a, cam('A', "/d/a/Cam%c_t%04d.tif")), series(b, cam('B', "/d/b/Cam%c_t%04d.tif"))});
    names("a folder a channel and run", Counterpart, cams,
          {series(a, cam('A', "/d/r1_CamA/Cam%c_t%04d.tif")) + series(upTo(10), cam('A', "/d/r2_CamA/Cam%c_t%04d.tif")),
           series(upTo(10), cam('B', "/d/r1_CamB/Cam%c_t%04d.tif")) + series(b, cam('B', "/d/r2_CamB/Cam%c_t%04d.tif"))});
    names("the pattern twice in each name", Counterpart, cams, {series(a, [](int t){ return format("/d/CamA_t%04d_CamA.tif", t); }), series(b, [](int t){ return format("/d/CamB_t%04d_CamB.tif", t); })});
    names("patterns that are numbers", Counterpart, {"_1_", "_2_"}, {series(a, [](int t){ return format("/d/c_1_t%04d.tif", t); }), series(b, [](int t){ return format("/d/c_2_t%04d.tif", t); })});
    names("the third channel of three", Counterpart, {"c0", "c1", "c2"},
          {series(a, cam('0', "/d/c%c_t%04d.tif")), series(a, cam('1', "/d/c%c_t%04d.tif")), series(b, cam('2', "/d/c%c_t%04d.tif"))}, {"\"c0\" and \"c2\""});
    names("the second and third of three, the first with other names", Counterpart, {"ref", "c1", "c2"},
          {series(a, [](int t){ return format("/d/ref-%c.tif", 'a' + t); }), series(a, cam('1', "/d/c%c_t%04d.tif")), series(b, cam('2', "/d/c%c_t%04d.tif"))}, {"\"c1\" and \"c2\""});
    names("tiles, another one missing in each channel", Counterpart, cams,
          {series(a, [](int t){ return format("/d/CamA_x%03d_y%03d.tif", t/5, t%5); }), series(b, [](int t){ return format("/d/CamB_x%03d_y%03d.tif", t/5, t%5); })});
    names("numbers without zeros that the pattern sorts in another way", Counterpart, {"-A", "B"},   // 1-A, 10-A, 2-A; 10B, 1B, 2B
          {series(upTo(12), [](int t){ return format("/d/%d-A.tif", t); }), series(upTo(12), [](int t){ return format("/d/%dB.tif", t); })});

    auto dapi = [](char c, const char* f){ return [c, f](int t){ return format(f, t/10, c == 'A' ? "DAPI" : "GFP", t%10); }; };
    names("folders whose numbers start again, in one that is named after both channels", Counterpart, {"DAPI", "GFP"},
          {series(upTo(20, {3}), dapi('A', "/DAPI_GFP/%d/%s_t%04d.tif")), series(upTo(20, {15}), dapi('B', "/DAPI_GFP/%d/%s_t%04d.tif"))});
    names("a count of 4 digits that is no clock at 0060", Counterpart, cams, {series(upTo(101, {3}), cam('A', "/d/Cam%c_%04d.tif")), series(upTo(101, {5}), cam('B', "/d/Cam%c_%04d.tif"))});
    names("the same right after a date", Counterpart, cams, {series(upTo(70, {3}), cam('A', "/d/Cam%c_20260102_%04d.tif")), series(upTo(70, {5}), cam('B', "/d/Cam%c_20260102_%04d.tif"))});
    names("a count that is named, after a date", Counterpart, cams, {series(a, cam('A', "/d/20260102_Cam%c_t%04d.tif")), series(b, cam('B', "/d/20260102_Cam%c_t%04d.tif"))});
    names("a count of 10 digits", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_%010d.tif")), series(b, cam('B', "/d/Cam%c_%010d.tif"))});
    names("t001s01, where s names a number", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_t%03ds01.tif")), series(b, cam('B', "/d/Cam%c_t%03ds01.tif"))});
    names("a count after a time with a unit", Counterpart, cams, {series(a, [](int t){ return format("/d/CamA_%05dmsec_%03d.tif", 100*t, t); }), series(b, [](int t){ return format("/d/CamB_%05dmsec_%03d.tif", 100*t + 2, t); })});
    names("a count in position 00", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_00_%02d.tif")), series(b, cam('B', "/d/Cam%c_00_%02d.tif"))});
    names("a count after p01t", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_p01t%02d.tif")), series(b, cam('B', "/d/Cam%c_p01t%02d.tif"))});
    names("a count after p01_t", Counterpart, cams, {series(a, cam('A', "/d/Cam%c_p01_t%02d.tif")), series(b, cam('B', "/d/Cam%c_p01_t%02d.tif"))});
    names("the pattern between two numbers", Counterpart, cams, {series(a, cam('A', "/d/s01Cam%c%02d.tif")), series(b, cam('B', "/d/s01Cam%c%02d.tif"))});
    names("patterns that end within the count", Counterpart, {"CamA_0", "CamB_0"}, {series(a, cam('A', "/d/Cam%c_%04d.tif")), series(b, cam('B', "/d/Cam%c_%04d.tif"))});
    names("a pattern that is also in the times of its channel", Counterpart, {"488", "560"}, {series(a, [](int t){ return format("/d/488nm_%07dmsecAbs_%04dt.tif", 488000 + 50*t, t); }), series(b, [](int t){ return format("/d/560nm_%07dmsecAbs_%04dt.tif", 487007 + 50*t, t); })});
    names("a count beside a clock", Warning, cams, {series(a, [](int t){ return format("/d/CamA_%03d_1530%02d.tif", t, 5*t); }), series(b, [](int t){ return format("/d/CamB_%03d_1530%02d.tif", t, 5*t + 1); })});

    names("cameras with different lasers", Warning, sheets,
          {{"/d/CamA_ch0_405nm.tif", "/d/CamA_ch0_561nm.tif", "/d/CamA_ch0_640nm.tif"}, {"/d/CamB_ch0_405nm.tif", "/d/CamB_ch0_488nm.tif", "/d/CamB_ch0_561nm.tif"}});
    names("numbers that are a clock or a count", Warning, cams, {series(upTo(30, {3}), [](int t){ return format("/d/CamA_%04d.tif", 105 + t); }), series(upTo(30, {5}), [](int t){ return format("/d/CamB_%04d.tif", 105 + t); })});
    names("... one channel starting one later", Warning, cams, {series(upTo(30), [](int t){ return format("/d/CamA_%04d.tif", 105 + t); }), series(upTo(30), [](int t){ return format("/d/CamB_%04d.tif", 106 + t); })});
    names("... two missing next to each other", Warning, cams, {series(upTo(30, {3}), [](int t){ return format("/d/CamA_%04d.tif", 105 + t); }), series(upTo(30, {4}), [](int t){ return format("/d/CamB_%04d.tif", 105 + t); })});
    names("a count right after a date, below 60", Warning, cams, {series(a, cam('A', "/d/20260102_Cam%c_%04d.tif")), series(b, cam('B', "/d/20260102_Cam%c_%04d.tif"))});
    names("only times in the names, in folders where they start again", Warning, {"DAPI", "GFP"},
          {series(upTo(20, {3}), dapi('A', "/d/%d/%s_%02dsec.tif")), series(upTo(20, {15}), dapi('B', "/d/%d/%s_%02dsec.tif"))});
    names("two cameras that count their own images, one of them with one more", Warning, cams,
          {series(upTo(30), cam('A', "/d/Cam%c_%05d.tif")), series(upTo(31, {3}), cam('B', "/d/Cam%c_%05d.tif"))});
    names("a count of 10 digits from another start", Warning, cams, {series(upTo(10), cam('A', "/d/Cam%c_%010d.tif")), series(upTo(11, {0}), cam('B', "/d/Cam%c_%010d.tif"))});
    names("t001s01 from another start", Warning, cams, {series(upTo(10), cam('A', "/d/Cam%c_t%03ds01.tif")), series(upTo(11, {0}), cam('B', "/d/Cam%c_t%03ds01.tif"))});
    names("a number from another start, half of them in both", Warning, cams, {series(upTo(12), cam('A', "/d/Cam%c_%05d.tif")), series(upTo(18, {0, 1, 2, 3, 4, 5}), cam('B', "/d/Cam%c_%05d.tif"))});
    // right after a date, but no clocks: 0095, 010060, 2400; and counts that are named
    const struct { const char* what; const char* f; int start; } counts[] = {{"0095", "/d/20260102_Cam%c_%04d.tif", 95}, {"12_t05", "/d/20260102_Cam%c_12_t%02d.tif", 5}, {"010050", "/d/20260102_Cam%c_%06d.tif", 10050},
        {"2400", "/d/20260102_Cam%c_%04d.tif", 2400}, {"t0105", "/d/20260102_Cam%c_t%04d.tif", 105}};
    for(const auto& k : counts){
        names(std::string("a count after a date from another start, ") + k.what, Warning, cams,
              {series(upTo(20), [&](int t){ return format(k.f, 'A', k.start + t); }), series(upTo(20), [&](int t){ return format(k.f, 'B', k.start + t + 1); })});
    }
    names("the plainer of two cases is the one that is named", Counterpart, {"c0", "c1", "c2"},
          {series(a, cam('0', "/d/c%c_t%04d.tif")), series(upTo(10, {4}), cam('1', "/d/c%c_t%04d.tif")), series(b, cam('2', "/d/c%c_t%04d.tif"))}, {"\"c0\" and \"c2\""});
    names("... and else the first", Counterpart, {"c0", "c1", "c2"},
          {series(a, cam('0', "/d/c%c_t%04d.tif")), series(b, cam('1', "/d/c%c_t%04d.tif")), series(b, cam('2', "/d/c%c_t%04d.tif"))}, {"\"c0\" and \"c1\""});
    names("folders of three time points whose numbers start again", Counterpart, {"DAPI", "GFP"},
          {series(upTo(30, {3}), [](int t){ return format("/DAPI_GFP/%d/DAPI_t%04d.tif", t/3, t%3); }), series(upTo(30, {16}), [](int t){ return format("/DAPI_GFP/%d/GFP_t%04d.tif", t/3, t%3); })});
    names("the same with a folder a channel", Counterpart, {"DAPI", "GFP"},
          {series(upTo(30, {3}), [](int t){ return format("/d/%d_DAPI/DAPI_t%04d.tif", t/3, t%3); }), series(upTo(30, {16}), [](int t){ return format("/d/%d_GFP/GFP_t%04d.tif", t/3, t%3); })});
    auto shifted = [](int t){ return format("/d/CamB_t%04d.tif", t + 1); };
    names("one channel from 0, one from 1 (or the first and the last file are missing)", Warning, cams, {series(upTo(10), cam('A', "/d/Cam%c_t%04d.tif")), series(upTo(10), shifted)},
          {"may not belong together"});
    names("t3 and t4 missing: both have no counterpart", Warning, cams, {series(a, cam('A', "/d/Cam%c_t%04d.tif")), series(upTo(10, {4}), cam('B', "/d/Cam%c_t%04d.tif"))},
          {"time point 3 (from 0) is /d/CamA_t0004.tif and /d/CamB_t0003.tif", "numbered 4 and 3"});
    names("a time without a unit", Warning, cams, {series(a, [](int t){ return format("/d/CamA_stack%04d_%07d.tif", t, 30000*t); }), series(b, [](int t){ return format("/d/CamB_stack%04d_%07d.tif", t, 30000*t + 7); })},
          {"numbered 4 and 3"});
    names("other words in the names", Warning, {"ch0", "ch1"}, {series(a, [](int t){ return format("/d/green_ch0_t%04d.tif", t); }), series(b, [](int t){ return format("/d/red_ch1_t%04d.tif", t); })});
    names("only times in the names", Warning, cams, {series(a, [](int t){ return format("/d/CamA_%05dmsec.tif", 100*t); }), series(b, [](int t){ return format("/d/CamB_%05dmsec.tif", 100*t); })});
    names("half of the files have a counterpart", Warning, cams, {series({0, 1, 2, 3}, cam('A', "/d/Cam%c_t%04d.tif")), series({0, 2, 4, 6}, cam('B', "/d/Cam%c_t%04d.tif"))});
    names("counterparts in other folders, which hold both channels", Warning, cams,
          {{"/1/CamA_3.tif", "/2/CamA_7.tif", "/3/CamA_8.tif", "/4/CamA_9.tif"}, {"/1/CamB_7.tif", "/2/CamB_8.tif", "/3/CamB_9.tif", "/4/CamB_11.tif"}});
    names("numbers without leading zeros, one channel", Warning, {"CamA"}, {series(upTo(12), cam('A', "/d/Cam%c_t%d.tif"))}, {"wrong order", "/d/CamA_t11.tif (11) comes before /d/CamA_t2.tif (2)"});
    names("two channels", Warning, cams, {series(upTo(12), cam('A', "/d/Cam%c_t%d.tif")), series(upTo(12), cam('B', "/d/Cam%c_t%d.tif"))}, {"leading zeros"});
    names("times without leading zeros", Warning, {"CamA"}, {series(upTo(12), [](int t){ return format("/d/CamA_%dmsec.tif", 100*t); })});

    std::printf("[silent]\n");
    const std::vector<int> all = upTo(12);
    auto both = [&](const std::string& what, const Names& patterns, const std::function<std::string(int, int)>& name){   // name(channel, timepoint)
        std::vector<Names> files;
        for(int c = 0; c < (int)patterns.size(); ++c) files.push_back(series(all, [&](int t){ return name(c, t); }));
        names(what, Silent, patterns, files);
    };
    both("CamA_t0000", cams, [](int c, int t){ return format("/d/Cam%c_t%04d.tif", 'A' + c, t); });
    names("the same time point missing in both", Silent, cams, {series(a, cam('A', "/d/Cam%c_t%04d.tif")), series(a, cam('B', "/d/Cam%c_t%04d.tif"))});
    both("a light-sheet microscope's names", sheets, [](int c, int t){ return sheet((char)('A' + c), 0, t, 7*c + t%3); });
    both("iterations whose stacks start again", sheets, [](int c, int t){ return sheet((char)('A' + c), t/4, t%4, 7*c + t%3); });
    both("iterations of one stack each, always number 0", sheets, [](int c, int t){ return sheet((char)('A' + c), t, 0, 7*c + t%3); });
    both("only the absolute time differs", sheets, [](int c, int t){ return format("/d/Scan_Cam%c_ch0_CAM%d_%dnm_%010dmsecAbs.tif", 'A' + c, 1 + c, 488 + 72*c, 5000 + 1000*t + 3*c + t%2); });
    both("times in seconds that start one time point later", cams, [](int c, int t){ return format("/d/Cam%c_%04ds.tif", 'A' + c, t + c); });
    both("a time without a unit beside the count", cams, [](int c, int t){ return format("/d/Cam%c_%04d_%06d.tif", 'A' + c, t, 1000*t + 3*c); });
    both("only a time without a unit", cams, [](int c, int t){ return format("/d/Cam%c_%06d.tif", 'A' + c, 1000*t + (t%3 ? c : 0)); });
    both("a date and a clock", cams, [](int c, int t){ return format("/d/Cam%c_20260102_1530%02d.tif", 'A' + c, 4*t + c); });
    both("a date and a clock, one second apart", cams, [](int c, int t){ return format("/d/Cam%c_2026-01-02_15-30-%02d.tif", 'A' + c, t + c); });
    both("one counter for the images of both channels", cams, [](int c, int t){ return format("/d/Cam%c_%04d.tif", 'A' + c, 2*t + c); });
    both("a counter that goes on in the second channel", cams, [](int c, int t){ return format("/d/Cam%c_%04d.tif", 'A' + c, 12*c + t); });
    both("tiles", cams, [](int c, int t){ return format("/d/Cam%c_x%03d_y%03d_z%03d.tif", 'A' + c, t%3, t/3, 5 - t%3); });
    both("tiles at negative positions", cams, [](int c, int t){ return format("/d/Cam%c_x%d.tif", 'A' + c, -t); });
    both("positions with decimals", cams, [](int c, int t){ return format("/d/Cam%c_z%.*f.tif", 'A' + c, 1 + t%3, 1 + t/16.0); });
    both("folders whose numbers start again", cams, [](int c, int t){ return format("/d/%d/Cam%c_t%04d.tif", t/4, 'A' + c, t%4); });
    both("a folder a time point, one name", cams, [](int c, int t){ return format("/d/t%04d/Cam%c.tif", t, 'A' + c); });
    both("a folder a channel", cams, [](int c, int t){ return format("/d/Cam%c/Cam%c_t%04d.tif", 'A' + c, 'A' + c, t); });
    both("the pattern twice in the name", cams, [](int c, int t){ return format("/d/Cam%c_t%04d_Cam%c.tif", 'A' + c, t, 'A' + c); });
    both("a pattern that is in some of the numbers too", {"_1", "_x"}, [](int c, int t){ return c ? format("/d/s_x_%03d.tif", 95 + t) : format("/d/s_1_%03d.tif", 95 + t); });
    both("other words and a number more", {"ch0", "ch1"}, [](int c, int t){ return format(c ? "/d/mark2_ch1_t%04d.tif" : "/d/green_ch0_t%04d.tif", t); });
    both("letters that count", cams, [](int c, int t){ return format("/d/Cam%c_%c.tif", 'A' + c, 'a' + t); });
    both("names of hexadecimal digits", cams, [](int c, int t){ return format("/d/Cam%c_%08x.tif", 'A' + c, (unsigned)(t + 1)*2654435761u + (unsigned)c*7919u); });
    both("a counter of 6 digits that looks like a clock", cams, [](int c, int t){ return format("/d/Cam%c_%06d.tif", 'A' + c, 5 + t); });
    both("four channels, lasers in the names", {"CamA_ch0", "CamA_ch1", "CamB_ch0", "CamB_ch1"},
         [](int c, int t){ return format("/d/Cam%c_ch%d_stack%04d_%dnm_%07dmsec.zarr", 'A' + c/2, c%2, t, 405 + 80*c, 900*t + 11*c); });
    names("one time point, other numbers", Silent, cams, {{"/d/CamA_t0001.tif"}, {"/d/CamB_t0002.tif"}});
    names("one channel", Silent, {"CamA"}, {series(b, cam('A', "/d/Cam%c_t%04d.tif"))});
    names("one channel, two lasers in it", Silent, {"CamA"}, {{"/d/CamA_1064nm.tif", "/d/CamA_488nm.tif"}});
    names("two channels of parts of a series", Silent, {"stack0", "stack1"}, {series(all, [](int t){ return format("/d/stack0%02d.tif", t); }), series(all, [](int t){ return format("/d/stack1%02d.tif", t); })});

    both("a count beside a clock, one second apart", cams, [](int c, int t){ return format("/d/Cam%c_%04d_1530%02d.tif", 'A' + c, t, t + c); });
    both("the same in folders where it starts again", cams, [](int c, int t){ return format("/d/%d/Cam%c_%04d_1530%02d.tif", t/6, 'A' + c, t%6, t + c); });
    both("one counter for both channels, and tiles that they scan in opposite directions", cams, [](int c, int t){ return format("/d/Cam%c_%04d_x%d.tif", 'A' + c, 2*t + c, c ? 2 - t%3 : t%3); });
    both("a date and hours and minutes, one minute apart", cams, [](int c, int t){ return format("/d/Cam%c_20260102_15%02d.tif", 'A' + c, t + c); });
    both("a second count that starts one later", cams, [](int c, int t){ return format("/d/Cam%c_%03d_%04d.tif", 'A' + c, t, 5000 + t + c); });
    both("the same in folders where the first one starts again", cams, [](int c, int t){ return format("/d/%d/Cam%c_%03d_%04d.tif", t/6, 'A' + c, t%6, 5000 + t + c); });
    both("one counter for both channels, and times in seconds", cams, [](int c, int t){ return format("/d/Cam%c_%04d_%05dsec.tif", 'A' + c, 2*t + c, t + (c && t%3 == 0)); });
    both("elapsed seconds without a unit, the second channel 8 s later", cams, [](int c, int t){ return format("/d/Cam%c_%05d.tif", 'A' + c, t + 8*c); });
    names("elapsed seconds without a unit, only the start the same", Silent, cams, {series({0, 1, 10, 20, 30, 40}, cam('A', "/d/Cam%c_%05d.tif")), series({0, 3, 12, 22, 32, 42}, cam('B', "/d/Cam%c_%05d.tif"))});
    both("elapsed seconds without a unit, 5 s apart, some one second later", cams, [](int c, int t){ return format("/d/Cam%c_%05d.tif", 'A' + c, 5*t + (c && t%4 == 3)); });
    both("byte 2 where other names have a number", cams, [](int c, int t){ return format(t%2 ? "/d/Cam%c_\2_%02d.tif" : "/d/Cam%c_1_%02d.tif", 'A' + c, t); });
    both("bytes 1 and 2 in names", cams, [](int c, int t){ return format(t%2 ? "/d/Cam%c_\1\2_%02d_\2\2.tif" : "/d/Cam%c_1_%02d_\1.tif", 'A' + c, t); });

    // Every file of the second channel one step later: a time, and no warning, or a number that can be a count from another
    // start. And two channels half a step apart, with times in whole steps that take a little longer: some pairs have the
    // same number and some do not, which looks as missing files do.
    std::printf("[times, one step later]\n");
    const struct { const char* what; Want want; int step, start; std::function<std::string(int, int, int, int)> name; } times[] = {   // (c, h, m, s)
        {"1530", Warning, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_%02d%02d", c, h, m); }},
        {"15-30", Warning, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_%02d-%02d", c, h, m); }},
        {"153012", Warning, 1, 15*3600, [](int c, int h, int m, int s){ return format("Cam%c_%02d%02d%02d", c, h, m, s); }},
        {"15-30-12", Warning, 1, 15*3600, [](int c, int h, int m, int s){ return format("Cam%c_%02d-%02d-%02d", c, h, m, s); }},
        {"15h30", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_%02dh%02d", c, h, m); }},
        {"20260102_1505", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_20260102_%02d%02d", c, h, m); }},
        {"20260102_0005", Warning, 60, 0, [](int c, int h, int m, int){ return format("Cam%c_20260102_%02d%02d", c, h, m); }},
        {"20260102_0040 to 0110", Silent, 60, 40, [](int c, int h, int m, int){ return format("Cam%c_20260102_%02d%02d", c, h, m); }},
        {"2026-01-02_00-05", Warning, 60, 0, [](int c, int h, int m, int){ return format("Cam%c_2026-01-02_%02d-%02d", c, h, m); }},
        {"2026.01.02_15.30.12", Silent, 1, 15*3600, [](int c, int h, int m, int s){ return format("Cam%c_2026.01.02_%02d.%02d.%02d", c, h, m, s); }},
        {"20260102T150005", Silent, 1, 15*3600, [](int c, int h, int m, int s){ return format("Cam%c_20260102T%02d%02d%02d", c, h, m, s); }},
        {"20260102_153012123", Silent, 1, 15*3600, [](int c, int h, int m, int s){ return format("Cam%c_20260102_%02d%02d%02d123", c, h, m, s); }},
        {"2026-01-02_15-30-12", Silent, 1, 15*3600 + 50, [](int c, int h, int m, int s){ return format("Cam%c_2026-01-02_%02d-%02d-%02d", c, h, m, s); }},
        {"30012026_1505", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_30012026_%02d%02d", c, h, m); }},
        {"01302026_1505", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_01302026_%02d%02d", c, h, m); }},
        {"20260102_CamA_1505", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("20260102_Cam%c_%02d%02d", c, h, m); }},
        {"2026-01-02_15-05", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_2026-01-02_%02d-%02d", c, h, m); }},
        {"30-01-2026_15-05", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_30-01-2026_%02d-%02d", c, h, m); }},
        {"01-30-2026_15-05", Silent, 60, 15*60, [](int c, int h, int m, int){ return format("Cam%c_01-30-2026_%02d-%02d", c, h, m); }},
        {"260102_0005", Warning, 60, 0, [](int c, int h, int m, int){ return format("Cam%c_260102_%02d%02d", c, h, m); }},
        {"202601020005", Silent, 60, 0, [](int c, int h, int m, int){ return format("Cam%c_20260102%02d%02d", c, h, m); }},
        {"1767366905", Silent, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_%d", c, 1767366900 + 60*m + s); }},
        {"00005sec", Silent, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_%05dsec", c, 60*m + s); }},
        {"00005\u00b5s", Silent, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_%05d\xc2\xb5s", c, 60*m + s); }},
        {"00005\u03bcs", Silent, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_%05d\xce\xbcs", c, 60*m + s); }},
        {"time_00005", Warning, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_time_%05d", c, 60*m + s); }},
        {"sec00005", Warning, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_sec%05d", c, 60*m + s); }},
        {"Seconds-00005", Warning, 1, 0, [](int c, int, int m, int s){ return format("Cam%c_Seconds-%05d", c, 60*m + s); }}};
    for(const auto& k : times){
        auto at = [&](int c, double steps){ const int s = (int)((k.start + steps)*k.step); return "/d/" + k.name('A' + c, s/3600, s/60%60, s%60) + ".tif"; };
        names(k.what, k.want, cams, {series(upTo(30), [&](int t){ return at(0, t); }), series(upTo(30), [&](int t){ return at(1, t + 1); })});
        names(std::string(k.what) + ", in the same step", Silent, cams, {series(upTo(30), [&](int t){ return at(0, t); }), series(upTo(30), [&](int t){ return at(1, t + 0.5); })});
        names(std::string(k.what) + ", half a step apart", Warning, cams, {series(upTo(50), [&](int t){ return at(0, 1.017*t); }), series(upTo(50), [&](int t){ return at(1, 1.017*t + 0.5); })});
    }

    std::printf("[every pair of missing files of 12]\n");
    for(int scheme = 0; scheme < 3; ++scheme){
        int got[3][3] = {{0}};   // [none, next to each other or at both ends, others][verdict]
        for(int i = 0; i < 12; ++i) for(int j = 0; j < 12; ++j){
            auto channel = [&](int c, int without){
                return series(upTo(12, {without}), [&](int t){
                    return scheme == 0 ? format("/d/Cam%c_ch0_t%04d.tif", 'A' + c, t) : scheme == 1 ? sheet((char)('A' + c), 0, t, 7*c) :
                           format("/d/Cam%c_ch0_%04d_%07d.tif", 'A' + c, t, 30000*t + 7*c); });
            };
            std::string text;
            ++got[i == j ? 0 : std::abs(i - j) == 1 || std::abs(i - j) == 11 ? 1 : 2][judge(sheets, {channel(0, i), channel(1, j)}, text)];
        }
        const int warned[2] = {got[1][Warning] + got[1][Counterpart], got[2][Warning] + got[2][Counterpart]};
        check(got[0][Silent] == 12 && warned[0] == 24 && warned[1] == 108, std::string(scheme == 0 ? "CamA_ch0_t0000" : scheme == 1 ? "a light-sheet microscope's names" :
              "a time without a unit") + ": the same one silent " + std::to_string(got[0][Silent]) + " of 12; two next to each other or the first and the last, a warning " +
              std::to_string(warned[0]) + " of 24; others " + std::to_string(warned[1]) + " of 108");
    }

    std::printf("[100,000 names]\n");
    for(int wrong = 0; wrong < 2; ++wrong){
        std::vector<Names> files = {series(upTo(50000, {wrong ? 3 : 0}), [](int t){ return sheet('A', 0, t, 0); }), series(upTo(50000, {wrong ? 40000 : 0}), [](int t){ return sheet('B', 0, t, 7); })};
        std::string text;
        const auto t0 = std::chrono::steady_clock::now();
        const Want got = judge(sheets, files, text);
        check(got == (wrong ? Counterpart : Silent), std::string(kWant[got]) + " in " + std::to_string(std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count()) + " s, sorting included");
    }
}

// ---- 2. files ----

static std::string readText(const fs::path& p){
    std::string b;
    if(FILE* f = std::fopen(p.string().c_str(), "rb")){
        char buf[4096]; size_t n;
        while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
        std::fclose(f);
    }
    return b;
}
// The exit code; out, err: what it printed.
static int run(const std::string& exe, const std::string& args, const fs::path& dir, std::string& out, std::string& err){
    std::string cmd = "\"" + native(exe) + "\" " + args + " > \"" + native(dir/"out.log") + "\" 2> \"" + native(dir/"err.log") + "\"";
#ifdef _WIN32
    cmd = "\"" + cmd + "\"";   // cmd.exe needs the whole thing re-quoted
#endif
    std::printf("  $ %s\n", cmd.c_str()); std::fflush(stdout);
    int rc = std::system(cmd.c_str());
#ifndef _WIN32
    rc = WIFEXITED(rc) ? WEXITSTATUS(rc) : 128 + WTERMSIG(rc);
#endif
    out = readText(dir/"out.log"); err = readText(dir/"err.log");
    return rc;
}
static void writeInput(const fs::path& stem, bool isZarr, int seed){
    std::vector<uint16_t> v(16*16*4);
    for(size_t i = 0; i < v.size(); ++i) v[i] = (uint16_t)(seed*100 + i%97 + 1);
    if(!isZarr){
        if(writeTiffParallelWrapper(16, 16, 4, (stem.string() + ".tif").c_str(), v.data(), 16, 0, 8, "w", false, "none", 1, 0)) check(false, "writing " + stem.string());
        return;
    }
    const std::vector<uint64_t> shape = {16, 16, 4}, chunks = {16, 16, 4};
    zarr Zw;
    Zw.set_fileName(stem.string() + ".zarr"); Zw.set_cname("zstd"); Zw.set_clevel(1); Zw.set_order("F");
    Zw.set_chunks(chunks); Zw.set_dimension_separator("."); Zw.set_dtype("<u2"); Zw.set_shape(shape);
    Zw.write_zarray();
    Zw.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(Zw, (void*)v.data(), {0, 0, 0}, shape, shape, {16, 1, 256}, 16, false, false, false)) check(false, "writing " + stem.string());
}

static int count(const std::string& text, const std::string& what){
    int n = 0;
    for(size_t at = text.find(what); at != std::string::npos; at = text.find(what, at + 1)) ++n;
    return n;
}
static void fileTests(const std::string& exe, const fs::path& work){
#ifdef _WIN32
    _putenv_s("PIW_TIMING", "1");
#else
    setenv("PIW_TIMING", "1", 1);   // a line on stderr when the file is written: the second warning comes after it
#endif
    for(const std::string reader : {"tiff", "zarr"}) for(int lacks = 5; lacks > 3; --lacks){   // CamA lacks t3, CamB t5 or t4
        std::printf("[%s, t3 and t%d]\n", reader.c_str(), lacks);
        const fs::path dir = work/(reader + std::to_string(lacks)), in = dir/"in";
        fs::create_directories(in);
        for(int c = 0; c < 2; ++c) for(int t : upTo(7, {c ? lacks : 3})) writeInput(in/format("Cam%c_t%04d", 'A' + c, t), reader == "zarr", 10*c + t);
        const std::string want = "The files of patterns \"CamA\" and \"CamB\" may not belong together: time point 3 (from 0) is ", line = "WARNING: " + want;
        std::vector<std::vector<std::string> > files;
        std::vector<std::string> warnings;
        piw::Status s = piw::findInputFiles({in.string()}, {"CamA", "CamB"}, reader, files, warnings);
        const std::string text = warnings.empty() ? "" : warnings[0];
        check(s.ok() && warnings.size() == 1 && files.size() == 2 && text.find(want) == 0 && text.find("CamA_t0004") != std::string::npos &&
              text.find("CamB_t0003") != std::string::npos, "findInputFiles (" + s.message + text + ")");
        s = piw::findInputFiles({in.string()}, {"CamA", "CamB"}, reader, files);
        check(s.ok() && files.size() == 2, "... without the warnings");

        const std::string common = "-r " + reader + " -F \"" + native(in) + "\" -P CamA,CamB";
        std::string out, err;
        int rc = run(exe, common + " -o \"" + native(dir/"o") + "\" -n x", dir, out, err);
        const size_t timing = err.find("Timing: "), last = err.rfind(line);
        check(rc == 0 && count(err, line) == 2 && err.find(line) == 0 && timing != std::string::npos && last != std::string::npos && last > timing &&
              err.find('\n', last) == err.size() - 1, "the program warns before and after: exit " + std::to_string(rc) + ", stderr " + err);
        for(unsigned c = 0; c < 2; ++c) for(unsigned t = 0; t < 6; ++t){
            const uint64_t start[3] = {0, 0, 0}, end[3] = {1, 1, 1};
            const int64_t stride[3] = {1, 1, 1};
            uint16_t v = 0;
            s = piw::readIms((dir/"o"/"x.ims").string(), 0, t, c, start, end, piw::DataType::UInt16, &v, stride);
            const int of = upTo(7, {c ? lacks : 3})[t];
            if(!s.ok() || v != (10*c + of)*100 + 1) check(false, "time point " + std::to_string(t) + " of channel " + std::to_string(c) + " is not the file t" + std::to_string(of) + " (" + s.message + ")");
        }
        rc = run(exe, common + " -B 0,0,0,99,99,99 -o \"" + native(dir/"o") + "\" -n y", dir, out, err);
        check(rc == 1 && count(err, line) == 1 && err.find(line) == 0 && count(err, "\nERROR: ") == 1, "a conversion that fails, once: exit " + std::to_string(rc) + ", stderr " + err);
        piw::ClusterPlanOptions o;
        o.workdir = (dir/"wd_api").string();
        o.folders = {in.string()}; o.patterns = {"CamA", "CamB"};
        o.convert.reader = reader;
        piw::ClusterPlan plan;
        std::string kind = "";
#ifdef _WIN32
        if(reader == "tiff") continue;
        kind = " --tiles 64,64,64 --store packs";
        o.kind = "tiles"; o.store = "packs";
        for(uint64_t& v : o.tileSize) v = 64;
#endif
        rc = run(exe, "plan \"" + native(dir/"wd") + "\" " + common + kind, dir, out, err);
        check(rc == 0 && fs::exists(dir/"wd"/"manifest.json") && err.find(line) == 0 && count(err, line) == 1, "plan: exit " + std::to_string(rc) + ", stderr " + err);
        s = piw::clusterPlan(o, &plan);
        check(s.ok() && fs::exists(dir/"wd_api"/"manifest.json") && plan.warnings.size() == 1 && plan.warnings[0] == text, "clusterPlan (" + s.message + ")");
        if(reader == "zarr"){
            rc = run(exe, "setup \"" + native(in) + "\" CamA,CamB \"" + native(dir/"wd_setup") + "\" 64,64,64 --store packs", dir, out, err);
            check(rc == 0 && fs::exists(dir/"wd_setup"/"manifest.json") && err.find(line) == 0 && count(err, line) == 1, "setup: exit " + std::to_string(rc) + ", stderr " + err);
        }
    }
}

int main(int argc, char** argv){
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_pairingtest";
    fs::remove_all(work);
    fs::create_directories(work);
    nameTests();
    fileTests(argv[1], work);
    if(!gFailures) fs::remove_all(work);
    std::printf(gFailures ? "pairingTest FAILED (%d)\n" : "pairingTest passed\n", gFailures);
    return gFailures ? 1 : 0;
}
