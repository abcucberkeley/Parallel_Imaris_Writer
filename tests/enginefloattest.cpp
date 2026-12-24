// The direct engine's float32 and uint32 files (src/engine.h) against ImarisWriter's: random images of 1 to 3 time
// points and 1 or 2 channels, blocks, regions (-C), axis orders and threads, with voxels of many kinds: no-data values,
// NaN, infinities, denormals, labels, ranges below 1 and below 0.01, uint32 whose averages round to 2^32.
//   - Equal: every chunk's bytes, the attributes (the ColorRange among them), the thumbnail and level 0's histograms.
//   - Not compared: Histogram, HistogramMin and HistogramMax of the levels above 0. They depend on the order in which
//     ImarisWriter's threads finish the chunks (enginechains.h). They must count every voxel, and the engine's are the
//     same in every run.
//   - A NaN of a level above 0 may have other bits: which of several NaN a sum keeps is the compiler's choice.
//   - The engine's own files are equal in everything, whether 1, 3 or 24 of its threads make them.
//   - A cancel at any poll (their number is ImarisWriter's) and a failed write end the call, with no file left.
//   - Of two conversions to one output at the same time the second is refused.
//   - Level 0's chunks are taken parent by parent.
// CTest runs the parts in several entries (tests/testparts.h); without an argument the program runs them all. One random
// generator goes through all parts: an entry also makes the images of the parts before its own, without writing them, so
// that every image is the one that it is in the whole test.
// Reports "skipped" (exit status 77) on Windows, where the engine is not built.
//   usage: engineFloatTest <not used> [workdir] [images, default 400] [seed] [seconds: go on that long instead]
//          engineFloatTest <not used> <workdir> <entry or part>   (of the list in main)
//          engineFloatTest --second <file>   (the test's second process)
#include <cstdio>
#ifdef _WIN32
int main(){ std::printf("the direct engine is not built on Windows: skipped\n"); return 77; }
#else
#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <random>
#include <string>
#include <vector>
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include "engine.h"
#include "parallelimariswriter.h"
#include "zarr.h"
#include "parallelwritezarr.h"
#include "filesizelimit.h"
#include "imsutil.h"
#include "testparts.h"
namespace fs = std::filesystem;
using namespace piw::detail;

static int gFailures = 0, gChecks = 0, gFiles = 0;
static bool gMakesOnly = false;   // a part that is not asked for: it makes its images, so that the next part's are the same, and no more
static int gImages = 0;           // made
static int gUpperFiles = 0, gNanDatasets = 0;   // what may differ from ImarisWriter's files, and did
static void check(bool ok, const std::string& what){
    ++gChecks;
    if(!ok){ std::printf("  FAIL: %s\n", what.c_str()); std::fflush(stdout); ++gFailures; }
}
template<class T> struct Kind;
template<> struct Kind<float>{ static const char* name(){ return "float32"; } static piw::DataType type(){ return piw::DataType::Float32; } static const char* zarr(){ return "<f4"; } };
template<> struct Kind<uint32_t>{ static const char* name(){ return "uint32"; } static piw::DataType type(){ return piw::DataType::UInt32; } static const char* zarr(){ return "<u4"; } };

struct Size { uint64_t x, y, z; };
static const float kInf = std::numeric_limits<float>::infinity(), kNan = std::numeric_limits<float>::quiet_NaN();

static const int kFloatKinds = 28;
static void fill(std::vector<float>& v, const Size& d, int kind, std::mt19937& rng){
    std::normal_distribution<float> normal(0, 1);
    const float scale = std::ldexp(1.0f, (int)(rng() % 40) - 20), offset = (float)((int)(rng() % 2001) - 1000)*scale;
    const uint32_t a = rng();
    size_t i = 0;
    for(uint64_t z = 0; z < d.z; ++z) for(uint64_t y = 0; y < d.y; ++y) for(uint64_t x = 0; x < d.x; ++x, ++i){
        const float camera = (float)(100 + (x*3 + y*5 + z*7) % 97 + rng() % 13);
        const uint32_t r = rng();
        float f = camera;
        switch(kind){
            case 0: f = camera*0.7f + 0.1f; break;
            case 1: f = normal(rng)*scale + offset; break;
            case 2: f = r % 5000 == 0 ? normal(rng)*1000*scale : normal(rng)*scale; break;            // outliers
            case 3: f = offset + 1; break;                                                             // constant
            case 4: f = 0; break;
            case 5: f = x + y + z > (d.x + d.y + d.z)/4 ? 0.0f : camera; break;                         // mostly zero
            case 6: f = r % 7 == 0 ? kNan : normal(rng); break;
            case 7: f = i == 0 ? kNan : camera; break;
            case 8: f = r % 100000 == 0 ? kInf : camera; break;
            case 9: f = r % 100000 == 0 ? -kInf : camera; break;
            case 10: f = r % 1000 == 0 ? (r & 1024 ? kInf : -kInf) : r % 1000 == 1 ? kNan : normal(rng); break;
            case 11: f = r % 10 == 0 ? -3.4e38f : camera; break;                                       // no-data
            case 12: f = r % 1000 == 0 ? 3.4028235e38f : normal(rng); break;
            case 13: f = std::ldexp(normal(rng), 90 + (int)(a % 37)); break;                           // huge
            case 14: memcpy(&f, &r, 4); break;                                                         // any float
            case 15: f = (float)(r % (a % 5000 + 2)); break;                                           // labels
            case 16: f = r & 1 ? 16777215.0f : 16777216.0f; break;
            case 17: f = std::ldexp((float)(r % 1000), -149); break;                                   // denormals
            case 18: f = (float)z*scale + (float)y*0.01f*scale + (float)(r % 100)*0.001f*scale - offset; break;   // a ramp
            case 19: f = r % 3 ? -0.0f : 0.0f; break;
            case 20: f = std::ldexp(1.0f + (float)(r % 1000)*0.001f, (int)((x + y + z)/40) - 10)*(r & 4096 ? 1.0f : -1.0f); break;   // grows
            case 21: f = r % 200000 == 0 ? 1.0f - 1.0f/16777216.0f : 1.0f; break;
            case 22: f = std::ldexp(normal(rng), (int)((x/40*7 + y/40*5 + z/40*3 + a) % 24)*10 - 130); break;     // parts of very different size
            case 23: f = (x/64 + y/64 + z/64 + a) % 3 ? std::ldexp((float)(r % 1000), -(int)(a % 140)) : camera; break;
            case 25: f = (float)(r % 4096)/4095.0f; break;                                             // 0 to 1
            case 26: f = (float)(r % 1000)*std::ldexp(1.0f, -(int)(a % 30) - 17); break;               // below 0.01
            case 27: f = 100 + (float)(r % 512)/1024.0f; break;                                        // a small range far from 0
            case 24: f = std::ldexp((float)(16777216 - (int)(r % 5000)), (int)((z/30 + a) % 5))*(y/50 % 2 ? -1.0f : 1.0f); break;   // no float between the bins
        }
        v[i] = f;
    }
}
static const int kUintKinds = 12;
static void fill(std::vector<uint32_t>& v, const Size& d, int kind, std::mt19937& rng){
    const uint32_t a = rng();
    size_t i = 0;
    for(uint64_t z = 0; z < d.z; ++z) for(uint64_t y = 0; y < d.y; ++y) for(uint64_t x = 0; x < d.x; ++x, ++i){
        const uint32_t camera = (uint32_t)(100 + (x*3 + y*5 + z*7) % 97 + rng() % 13), r = rng();
        uint32_t u = camera;
        switch(kind){
            case 0: u = camera*70001u; break;
            case 1: u = r; break;
            case 2: u = 0xffffffffu - (r % 300); break;      // the averages round up to 2^32
            case 3: u = r % 40 ? 0xffffffffu : r; break;
            case 4: u = a; break;                             // constant
            case 5: u = 0; break;
            case 6: u = r % (a % 60000 + 2); break;           // labels
            case 7: u = 16777210u + r % 40; break;
            case 8: u = (uint32_t)(z*100000 + y*1000 + r % 100); break;
            case 9: u = r % 20000 == 0 ? r : camera; break;   // outliers
            case 10: { static const uint32_t top[4] = {4294967295u, 4294967168u, 4294967167u, 0u}; u = top[(x/9 + y/9 + z/9 + (r % 60 == 0)) % 4]; break; }
            case 11: u = r % 8; break;                        // a small range: uint32's ColorRange has no rule of its own for it
        }
        v[i] = u;
    }
}
template<class T> static int kinds(){ return std::is_same<T, float>::value ? kFloatKinds : kUintKinds; }

static std::string text(const Size& d){ return std::to_string(d.x) + "x" + std::to_string(d.y) + "x" + std::to_string(d.z); }

// Whether the two files' voxels of that Data dataset, of a level above 0, differ only in voxels that are NaN in both.
static bool onlyNanBits(const fs::path& a, const fs::path& b, const std::string& line){
    unsigned level = 0, timepoint = 0, channel = 0;
    if(std::sscanf(line.c_str(), "/DataSet/ResolutionLevel %u/TimePoint %u/Channel %u/Data", &level, &timepoint, &channel) != 3 || level == 0) return false;
    uint64_t size[3];
    piw::DataType type;
    if(!piw::imsDataset(a.string(), level, timepoint, channel, size, type).ok() || type != piw::DataType::Float32) return false;
    const uint64_t start[3] = {0, 0, 0};
    const int64_t stride[3] = {1, (int64_t)size[0], (int64_t)(size[0]*size[1])};
    std::vector<uint32_t> bits[2];
    for(int k = 0; k < 2; ++k){
        bits[k].resize((size_t)(size[0]*size[1]*size[2]));
        if(!piw::readIms((k ? b : a).string(), level, timepoint, channel, start, size, type, bits[k].data(), stride, 2).ok()) return false;
    }
    size_t nan = 0;
    for(size_t i = 0; i < bits[0].size(); ++i){
        if(bits[0][i] == bits[1][i]) continue;
        if((bits[0][i] & 0x7fffffffu) <= 0x7f800000u || (bits[1][i] & 0x7fffffffu) <= 0x7f800000u) return false;
        ++nan;
    }
    return nan > 0;
}
// Whether the line of imsCompare is about a histogram, or its limits, of a level above 0.
static bool upperHistogram(const std::string& line){
    unsigned level = 0;
    return std::sscanf(line.c_str(), "/DataSet/ResolutionLevel %u/", &level) == 1 && level > 0 && line.find("Histogram") != std::string::npos;
}

// The engine's file against ImarisWriter's (what may differ: at the top) or, with exact, against another of its own.
static void compare(const fs::path& a, const fs::path& b, const std::string& what, bool exact){
    ImsCompareReport report;
    ImsCompareOptions options;
    options.threads = 4;
    imsCompare(a, b, report, options);
    bool upper = false;
    std::vector<std::string> bad = report.thumbnail;
    for(const std::string& line : report.differences){
        if(!exact && upperHistogram(line)) upper = true;
        else if(!exact && onlyNanBits(a, b, line)) ++gNanDatasets;
        else bad.push_back(line);
    }
    if(!report.error.empty()) bad.push_back(report.error);
    check(bad.empty() && report.datasets > 0, what + ": " + std::to_string(bad.size()) + " differences: " + (bad.empty() ? "" : bad[0]));
    if(!exact){ gUpperFiles += upper; ++gFiles; }
}

template<class F> static void runCase(const fs::path& work, const std::string& what, const F& write){
    ++gImages;
    if(gMakesOnly) return;
    setenv("PIW_ENGINE", "iw", 1);
    piw::Status s = write((work/"iw.ims").string());
    unsetenv("PIW_ENGINE");
    check(s.ok(), what + ", ImarisWriter: " + s.message);
    engineProbe().workers = 0;
    engineProbe().mostWaiting = 0;
    s = write((work/"e1.ims").string());
    check(s.ok(), what + ": " + s.message);
    check(engineProbe().mostWaiting > 0, what + ": not written by the engine");
    if(!s.ok()) return;
    compare(work/"iw.ims", work/"e1.ims", what, false);
    ImsCompareReport whole;
    check(imsDeepCheck(work/"e1.ims", whole, 4), what + ": " + (whole.differences.empty() ? whole.error : whole.differences[0]));   // the counts' sums
    static const int some[3] = {1, 3, 24};   // one after the other: each has a third of the images
    const int workers = some[gImages % 3];
    engineProbe().workers = workers;
    s = write((work/"e2.ims").string());
    engineProbe().workers = 0;
    check(s.ok(), what + ": " + s.message);
    if(s.ok()) compare(work/"e1.ims", work/"e2.ims", what + ", " + std::to_string(workers) + " of the engine's threads", true);
}

template<class T> static void arrayCase(const fs::path& work, std::mt19937& rng, bool large){
    Size d;
    const uint64_t most = large ? 0 : (rng() % 12 == 0 ? 260 : 105);
    if(large){ d.x = 700 + rng() % 400; d.y = 700 + rng() % 400; d.z = 150 + rng() % 100; }
    else { d.x = 1 + rng() % most; d.y = 1 + rng() % most; d.z = 1 + rng() % most; }
    const unsigned channels = large ? 1 : 1 + rng() % 2, timepoints = large ? 1 : (rng() % 3 ? 1 : 1 + rng() % 3);
    piw::WriteOptions o;
    o.startTime = "2021-03-04 05:06:07";
    o.dataType = Kind<T>::type();
    const uint64_t size[3] = {d.x, d.y, d.z};
    static const uint64_t some[] = {64, 128, 256, 100, 33, 50, 7};
    for(int a = 0; a < 3; ++a){
        o.size[a] = size[a];
        o.blockSize[a] = large ? some[rng() % 4] : some[rng() % 7];
        o.voxelSize[a] = 0.25f*(float)(a + 1);
    }
    o.hasBlockSize = true;
    o.channels = channels; o.timepoints = timepoints;
    static const int threads[] = {1, 2, 3, 8, 24};
    o.numThreads = large ? 8 : threads[rng() % 5];
    std::vector<std::vector<T> > data;
    std::vector<piw::Volume> volumes;
    std::string names;
    for(unsigned k = 0; k < channels*timepoints; ++k){
        const int kind = (int)(rng() % (unsigned)kinds<T>());
        names += (k ? "," : "") + std::to_string(kind);
        const bool zFastest = rng() % 4 == 0;
        const Size order = zFastest ? Size{d.z, d.y, d.x} : d;
        data.push_back(std::vector<T>((size_t)(d.x*d.y*d.z)));
        fill(data.back(), order, kind, rng);
        piw::Volume v;
        v.data = data.back().data();
        const int64_t step = (int64_t)order.x, plane = (int64_t)(order.x*order.y);
        v.stride[0] = zFastest ? plane : 1; v.stride[1] = step; v.stride[2] = zFastest ? 1 : plane;
        volumes.push_back(v);
    }
    const std::string what = std::string(Kind<T>::name()) + " " + text(d) + ", " + std::to_string(channels) + "x" + std::to_string(timepoints) + ", blocks " +
        text(Size{o.blockSize[0], o.blockSize[1], o.blockSize[2]}) + ", " + std::to_string(o.numThreads) + " threads, data " + names;
    runCase(work, what, [&](const std::string& file){ o.outputFile = file; return piw::writeVolumes(o, volumes); });
}

template<class T> static void slabCase(const fs::path& work, std::mt19937& rng, bool large = false){
    Size d = {80 + rng() % 200, 80 + rng() % 200, 30 + rng() % 120};
    if(large){ d.x += 700; d.y += 600; }   // some hundred chunks, so that several histograms are merged
    std::vector<T> v((size_t)(d.x*d.y*d.z));
    const int kind = (int)(rng() % (unsigned)kinds<T>());
    fill(v, d, kind, rng);
    const std::vector<uint64_t> shape = {d.x, d.y, d.z}, chunks = {50, 60, 20};
    const std::string name = (work/"in.zarr").string();
    zarr z;
    z.set_fileName(name); z.set_cname("none"); z.set_order("F"); z.set_chunks(chunks);
    z.set_dimension_separator("."); z.set_dtype(Kind<T>::zarr()); z.set_shape(shape);
    if(!gMakesOnly){ fs::remove_all(name); z.write_zarray(); }
    z.set_chunkInfo({0, 0, 0}, shape);
    if(!gMakesOnly && parallelWriteZarr(z, (void*)v.data(), {0, 0, 0}, shape, shape, 32, false, false, false)){ check(false, "writing " + name); return; }
    piw::ConvertOptions o;
    o.reader = "zarr";
    o.files = {{name}};
    o.startTime = "2021-03-04 05:06:07";
    static const uint64_t some[] = {64, 50, 33, 20, 47, 128};
    o.hasBlockSize = o.hasProcessBlock = true;
    for(int a = 0; a < 3; ++a){ o.blockSize[a] = some[rng() % 6]; o.processBlock[a] = o.blockSize[a]*(1 + rng() % 3)*(large && a < 2 ? 5 : 1) - (rng() % 3 ? 0 : rng() % 9); }
    static const int threads[] = {1, 3, 8, 24};
    o.numThreads = threads[rng() % 4];
    const std::string what = std::string(Kind<T>::name()) + " Zarr " + text(d) + ", blocks " + text(Size{o.blockSize[0], o.blockSize[1], o.blockSize[2]}) +
        ", -C " + text(Size{o.processBlock[0], o.processBlock[1], o.processBlock[2]}) + ", " + std::to_string(o.numThreads) + " threads, data " + std::to_string(kind);
    runCase(work, what, [&](const std::string& file){ o.outputFile = file; return piw::convert(o); });
}

// ---- two conversions to one output ----

static std::string gSelf;
static piw::Status writeSmall(const std::string& file, const piw::Callbacks& callbacks){
    static const std::vector<float> v(150*150*20, 0.5f);
    piw::WriteOptions o;
    o.outputFile = file;
    o.dataType = piw::DataType::Float32;
    o.size[0] = o.size[1] = 150; o.size[2] = 20;
    o.numThreads = 2;
    piw::Volume volume;
    volume.data = v.data();
    volume.stride[0] = 1; volume.stride[1] = 150; volume.stride[2] = 150*150;
    return piw::writeVolumes(o, {volume}, callbacks);
}
struct Meanwhile { std::string file; int result; };
static void startSecond(float, unsigned long long, void* user){
    Meanwhile& m = *(Meanwhile*)user;
    if(m.result < 0){ const int status = std::system(("\"" + gSelf + "\" --second \"" + m.file + "\"").c_str()); m.result = WIFEXITED(status) ? WEXITSTATUS(status) : 99; }
}
static void sameOutputTest(const fs::path& work){
    if(gMakesOnly) return;
    Meanwhile m = {(work/"same.ims").string(), -1};
    piw::Callbacks callbacks;
    callbacks.progress = startSecond;
    callbacks.user = &m;
    const piw::Status s = writeSmall(m.file, callbacks);
    check(s.ok(), "the first of two conversions to one output: " + s.message);
    check(m.result == 3, "the second of two conversions to one output was not refused: " + std::to_string(m.result));
}

// ---- conversions that end early ----

struct Polls { int seen, cancelAt; };
static int onPoll(void* user){ Polls& p = *(Polls*)user; return ++p.seen == p.cancelAt; }
template<class T> static void endingTest(const fs::path& work, std::mt19937& rng){
    const Size d = {500, 400, 90};
    std::vector<T> v((size_t)(d.x*d.y*d.z));
    fill(v, d, 1, rng);   // noise: not to be compressed much
    if(gMakesOnly) return;
    piw::WriteOptions o;
    const fs::path out = work/"end.ims", partial = work/"end.ims.partial";
    o.outputFile = out.string();
    o.dataType = Kind<T>::type();
    o.size[0] = d.x; o.size[1] = d.y; o.size[2] = d.z;
    o.numThreads = 8;
    piw::Volume volume;
    volume.data = v.data();
    volume.stride[0] = 1; volume.stride[1] = (int64_t)d.x; volume.stride[2] = (int64_t)(d.x*d.y);
    const auto write = [&](Polls& polls){
        piw::Callbacks callbacks;
        callbacks.cancel = onPoll;
        callbacks.user = &polls;
        return piw::writeVolumes(o, {volume}, callbacks);
    };
    const auto noFile = [&]{ return !fs::exists(out) && !fs::exists(partial); };
    const std::string name = Kind<T>::name();
    Polls iw = {0, 0}, engine = {0, 0};
    setenv("PIW_ENGINE", "iw", 1);
    piw::Status s = write(iw);
    unsetenv("PIW_ENGINE");
    check(s.ok(), name + ", ImarisWriter: " + s.message);
    s = write(engine);
    check(s.ok() && iw.seen == engine.seen, name + ": " + std::to_string(engine.seen) + " polls, ImarisWriter's are " + std::to_string(iw.seen) + " " + s.message);
    const uint64_t size = s.ok() ? fs::file_size(out) : 0;
    fs::remove(out);
    for(const int poll : {1, 2, 40, 80, 113}){
        Polls p = {0, poll};
        s = write(p);
        check(s.code == piw::Code::Cancelled && p.seen == poll && noFile(), name + ", cancelled at poll " + std::to_string(poll) + " (" + std::to_string(p.seen) + " made): " + s.message);
    }
    if(canLimitFileSize(work, name + ", a write that fails")) for(const uint64_t limit : {(uint64_t)2 << 20, size/2 + 1234, size - 1}){   // a limit of the file's size: the write behind it fails
        struct rlimit before;
        getrlimit(RLIMIT_FSIZE, &before);
        void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
        std::fflush(stdout);
        struct rlimit set = before;
        set.rlim_cur = (rlim_t)limit;
        setrlimit(RLIMIT_FSIZE, &set);
        Polls p = {0, 0};
        s = write(p);
        setrlimit(RLIMIT_FSIZE, &before);
        signal(SIGXFSZ, handler);
        check(s.code == piw::Code::WriteFailed && noFile(), name + ", a write failed at " + std::to_string(limit) + " bytes: " + s.message);
    }
}

// ---- the order in the file ----

// Level 0's chunks lie in the file in the order in which they were taken, and that is parent by parent: row by row a whole
// plane of parents would be in memory at a time, which nothing else here notices.
template<class T> static void orderTest(const fs::path& work, std::mt19937& rng){
    const uint64_t size[3] = {1024, 768, 96};
    std::vector<T> v((size_t)(size[0]*size[1]*size[2]));
    fill(v, Size{size[0], size[1], size[2]}, 1, rng);
    if(gMakesOnly) return;
    piw::WriteOptions o;
    o.outputFile = (work/"order.ims").string();
    o.dataType = Kind<T>::type();
    piw::Volume volume;
    volume.data = v.data();
    for(int a = 0; a < 3; ++a){ o.size[a] = size[a]; volume.stride[a] = a ? volume.stride[a - 1]*(int64_t)size[a - 1] : 1; }
    o.numThreads = 8;
    const piw::Status s = piw::writeVolumes(o, {volume});
    const std::string name = std::string(Kind<T>::name()) + ", the chunks' order: ";
    check(s.ok(), name + s.message);
    if(!s.ok()) return;
    imsutil::Hid file = imsutil::openFile(o.outputFile);
    std::vector<imsutil::Chunk> chunks[2];
    hsize_t block[2][3] = {{0}};
    for(int r = 0; r < 2; ++r){
        imsutil::Hid d(H5Dopen2(file, (imsutil::datasetGroup(r, 0, 0) + "/Data").c_str(), H5P_DEFAULT), H5Dclose), layout(H5Dget_create_plist(d), H5Pclose);
        check(imsutil::listChunks(d, chunks[r]) && H5Pget_chunk(layout, 3, block[r]) == 3, name + "level " + std::to_string(r) + " cannot be read");
    }
    uint64_t next[3];
    piw::DataType type;
    check(piw::imsDataset(o.outputFile, 1, 0, 0, next, type).ok(), name + "level 1 has no size");
    std::sort(chunks[0].begin(), chunks[0].end(), [](const imsutil::Chunk& a, const imsutil::Chunk& b){ return a.addr < b.addr; });
    std::vector<std::vector<uint64_t> > parents;   // one entry for each run of chunks of the same parent
    for(const imsutil::Chunk& c : chunks[0]){
        std::vector<uint64_t> parent;
        for(int a = 0; a < 3; ++a) parent.push_back(c.off[2 - a]/(size[a]/next[a])/block[1][2 - a]);
        if(parents.empty() || parents.back() != parent) parents.push_back(parent);
    }
    check(chunks[1].size() >= 16 && chunks[0].size() >= 4*chunks[1].size() && parents.size() == chunks[1].size(),
          name + std::to_string(chunks[0].size()) + " chunks change their parent " + std::to_string(parents.size()) + " times, of " + std::to_string(chunks[1].size()) + " parents");
    std::printf("  %s%zu chunks under %zu parents\n", name.c_str(), chunks[0].size(), chunks[1].size());
}

int main(int argc, char** argv){
    if(argc > 2 && std::string(argv[1]) == "--second"){
        const piw::Status s = writeSmall(argv[2], piw::Callbacks());
        std::printf("  the second conversion: %s\n", s.message.c_str());
        return s.ok() ? 0 : s.message.find("another") != std::string::npos ? 3 : 1;
    }
    gSelf = fs::absolute(argv[0]).string();
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_enginefloattest";
    const bool byNumber = argc > 3 && std::isdigit((unsigned char)argv[3][0]);
    const std::string asked = argc > 3 && !byNumber ? argv[3] : "";
    const int images = byNumber ? std::atoi(argv[3]) : 400;
    const unsigned seed = argc > 4 ? (unsigned)std::atoi(argv[4]) : 1;
    const double seconds = argc > 5 ? std::atof(argv[5]) : 0;
    fs::remove_all(work); fs::create_directories(work);
    unsetenv("PIW_ENGINE"); unsetenv("PIW_ENGINE_IO");
    std::mt19937 rng(seed);   // one for all parts, in their order
    const auto start = std::chrono::steady_clock::now();
    const auto elapsed = [&]{ return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count(); };
    const auto imagesUpTo = [&](int share, int of){   // the random images up to that share of them; the last share goes on for the seconds given
        return [&, share, of](const fs::path& w){
            const auto more = [&]{ return gImages < images*share/of || (seconds > 0 && share == of); };
            while(more() && (seconds <= 0 || elapsed() < seconds) && gFailures < 20){
                switch(rng() % 6){
                    case 0: case 1: case 2: arrayCase<float>(w, rng, false); break;
                    case 3: arrayCase<uint32_t>(w, rng, false); break;
                    case 4: slabCase<float>(w, rng); break;
                    default: slabCase<uint32_t>(w, rng); break;
                }
            }
        };
    };
    const std::vector<TestPart> parts = {
        {"first", "one output", sameOutputTest},
        {"first", "ending float32", [&](const fs::path& w){ endingTest<float>(w, rng); }},
        {"first", "ending uint32", [&](const fs::path& w){ endingTest<uint32_t>(w, rng); }},
        {"first", "order float32", [&](const fs::path& w){ orderTest<float>(w, rng); }},
        {"first", "order uint32", [&](const fs::path& w){ orderTest<uint32_t>(w, rng); }},
        {"first", "large float32", [&](const fs::path& w){ arrayCase<float>(w, rng, true); }},
        {"first", "large Zarr float32", [&](const fs::path& w){ slabCase<float>(w, rng, true); }},
        {"first", "large Zarr uint32", [&](const fs::path& w){ slabCase<uint32_t>(w, rng, true); }},
        {"first", "images", imagesUpTo(6, 36)},
        {"second", "more images", imagesUpTo(16, 36)},
        {"third", "still more images", imagesUpTo(26, 36)},
        {"fourth", "the last images", imagesUpTo(36, 36)},
    };
    checkTestParts(parts, asked);
    size_t last = 0;
    for(size_t i = 0; i < parts.size(); ++i) if(parts[i].asked(asked)) last = i;
    for(size_t i = 0; i <= last; ++i){   // what lies before a part makes its images
        const TestPart& p = parts[i];
        gMakesOnly = !p.asked(asked);
        const int before = gChecks;
        const double began = elapsed();
        p.run(work);
        std::printf("%s, %s: %d checks, %.1f s%s\n", p.entry, p.name, gChecks - before, elapsed() - began, gMakesOnly ? " (its images made only)" : "");
        std::fflush(stdout);
    }
    std::printf("%d images in %.0f s, %d checks, %d failures\n", gFiles, elapsed(), gChecks, gFailures);
    std::printf("  histograms above level 0 differ from ImarisWriter's in %d of %d files, only the bits of NaN in %d datasets\n", gUpperFiles, gFiles, gNanDatasets);
    fs::remove_all(work);
    return gFailures ? 1 : 0;
}
#endif
