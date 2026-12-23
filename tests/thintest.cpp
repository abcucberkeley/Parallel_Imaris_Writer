// Thin, long images, most of them with many time points, for which ImarisWriter's rule for the chunk sizes gives chunks
// of 1 voxel along an axis that the next resolution level halves: up to 1.4.0 the conversion of such an image by one
// process ended with SIGFPE (on x86-64), while the cluster steps wrote those chunks. Now they have at least 2 voxels there
// (GetOptimalBlockSizes in src/imscore.h and in third_party/imariswriter's bpOptimalBlockLayout.cxx).
//   - whole conversions of uint8, uint16, uint32 and float32, with ImarisWriter (PIW_ENGINE=iw) and the direct engine:
//     the voxels of every level of every time point are the input's and their averages, read with an independent decoder
//     (tests/imsutil.h) and with readIms, and both files are the same; one image is read in slabs (-C);
//   - the cluster steps (not on Windows): a series plan (all but uint32), tile plans with the single file (uint8 and
//     uint16) and the packs store (uint16), and with a smaller chunk budget: the same file, or the same voxels.
//   usage: thinTest <not used> [workdir]
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <vector>
#include "parallelimariswriter.h"
#include "parallel.h"
#include "imsutil.h"
#include "zarr.h"
#include "parallelwritezarr.h"
namespace fs = std::filesystem;

static int gFailures = 0;
static bool check(bool ok, const std::string& what){
    if(!ok) ++gFailures;
    std::printf("  %s %s\n", ok ? "ok  " : "FAIL", what.c_str());
    std::fflush(stdout);
    return ok;
}
static void setEngine(const char* value){
#ifdef _WIN32
    _putenv_s("PIW_ENGINE", value);
#else
    if(*value) setenv("PIW_ENGINE", value, 1); else unsetenv("PIW_ENGINE");
#endif
}

template<class T> struct Kind;
template<> struct Kind<uint8_t>{ static const char* name(){ return "uint8"; } static const char* zarr(){ return "|u1"; } static piw::DataType type(){ return piw::DataType::UInt8; } };
template<> struct Kind<uint16_t>{ static const char* name(){ return "uint16"; } static const char* zarr(){ return "<u2"; } static piw::DataType type(){ return piw::DataType::UInt16; } };
template<> struct Kind<uint32_t>{ static const char* name(){ return "uint32"; } static const char* zarr(){ return "<u4"; } static piw::DataType type(){ return piw::DataType::UInt32; } };
template<> struct Kind<float>{ static const char* name(){ return "float32"; } static const char* zarr(){ return "<f4"; } static piw::DataType type(){ return piw::DataType::Float32; } };

struct Size { uint64_t n[3]; uint64_t all() const { return n[0]*n[1]*n[2]; } };
template<class T> static std::vector<T> volume(const Size& d, unsigned t){
    std::vector<T> v((size_t)d.all());
    for(size_t i = 0; i < v.size(); ++i) v[i] = (T)((i*7919 + i/101 + t*37) % (sizeof(T) == 1 ? 251 : 4093));
    return v;
}
template<class T> static void writeZarr(const fs::path& path, const std::vector<T>& v, const Size& d){
    const std::vector<uint64_t> shape(d.n, d.n + 3);
    zarr z;
    z.set_fileName(path.string()); z.set_cname("zstd"); z.set_clevel(1); z.set_order("F");
    z.set_chunks({64, 64, 4096}); z.set_dimension_separator("."); z.set_dtype(Kind<T>::zarr()); z.set_shape(shape);
    z.write_zarray();
    z.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(z, (void*)v.data(), {0, 0, 0}, shape, shape, sizeof(T)*8, false, false, false)){
        std::fprintf(stderr, "Zarr write failed: %s\n", z.get_errString().c_str()); std::exit(1); }
}

// The next level of v: averages of 2 voxels along each axis that is halved. (float32: small whole numbers, whose sums and
// halves are exact.)
template<class T> static std::vector<T> halved(const std::vector<T>& v, const Size& from, const Size& to){
    uint64_t step[3];
    for(int a = 0; a < 3; ++a) step[a] = to.n[a] == from.n[a] ? 1 : 2;
    std::vector<T> out((size_t)to.all());
    size_t i = 0;
    for(uint64_t z = 0; z < to.n[2]; ++z) for(uint64_t y = 0; y < to.n[1]; ++y) for(uint64_t x = 0; x < to.n[0]; ++x, ++i){
        double sum = 0;
        for(uint64_t c = 0; c < step[2]; ++c) for(uint64_t b = 0; b < step[1]; ++b) for(uint64_t a = 0; a < step[0]; ++a)
            sum += (double)v[(size_t)((x*step[0] + a) + from.n[0]*((y*step[1] + b) + from.n[1]*(z*step[2] + c)))];
        out[i] = (T)(sum/(double)(step[0]*step[1]*step[2]));
    }
    return out;
}

// The voxels every level should have: [time point][level], made when a level is first asked for.
template<class T> using Pyramids = std::vector<std::vector<std::vector<T> > >;

// What is wrong with the voxels or the chunks of a file ("" if nothing); levels: how many it has.
template<class T> static std::string wrong(const fs::path& file, const Size& d, Pyramids<T>& pyramids, int& levels){
    const unsigned timepoints = (unsigned)pyramids.size();
    levels = 0;
    for(unsigned t = 0; t < timepoints; ++t){
        std::vector<std::vector<T> >& pyramid = pyramids[t];
        Size size = d;
        uint64_t chunk[3] = {0, 0, 0};
        int r = 0;
        for(; imsExists(file, imsutil::datasetGroup(r, (int)t, 0)); ++r){
            const std::string at = "level " + std::to_string(r) + ", time point " + std::to_string(t) + ": ";
            ImsVolumeInfo info;
            const std::vector<uint8_t> got = imsReadVolume(file, r, (int)t, 0, info);
            if(!info.error.empty()) return at + info.error;
            const Size now = {{info.sizeX, info.sizeY, info.sizeZ}};
            for(int a = 0; a < 3; ++a){
                if(now.n[a] == size.n[a]) continue;
                if(now.n[a] != size.n[a]/2) return at + "its size";
                if(chunk[a] < 2) return at + "the chunks above it have " + std::to_string(chunk[a]) + " voxel along axis " + std::to_string(a) + ", which is halved";
            }
            if(r == 0 ? std::memcmp(now.n, d.n, sizeof d.n) != 0 : now.all() == size.all()) return at + "its size";
            if((size_t)r == pyramid.size()) pyramid.push_back(halved(pyramid.back(), size, now));
            const std::vector<T>& expected = pyramid[(size_t)r];
            if(got.size() != expected.size()*sizeof(T) || std::memcmp(got.data(), expected.data(), got.size()) != 0) return at + "other voxels";
            std::vector<T> read(expected.size());
            const uint64_t lo[3] = {0, 0, 0};
            const int64_t stride[3] = {1, (int64_t)now.n[0], (int64_t)(now.n[0]*now.n[1])};
            const piw::Status s = piw::readIms(file.string(), (unsigned)r, t, 0, lo, now.n, Kind<T>::type(), read.data(), stride, 4);
            if(!s.ok() || std::memcmp(read.data(), expected.data(), got.size()) != 0) return at + "readIms gives other voxels " + s.message;
            size = now;
            chunk[0] = info.chunkX; chunk[1] = info.chunkY; chunk[2] = info.chunkZ;
        }
        if(r < 2 || (t > 0 && r != levels)) return "time point " + std::to_string(t) + " has " + std::to_string(r) + " levels";
        levels = r;
    }
    return "";
}

// The same file. Histograms of the levels above 0 of float32 and uint32 depend on the order of ImarisWriter's threads.
static std::string differs(const fs::path& a, const fs::path& b, bool exact){
    ImsCompareReport report;
    ImsCompareOptions options;
    options.threads = 4;
    if(imsCompare(a, b, report, options)) return "";
    if(!report.error.empty() || !report.thumbnail.empty()) return report.error + " " + (report.thumbnail.empty() ? "" : report.thumbnail[0]);
    for(const std::string& d : report.differences)
        if(exact || d.find("Histogram") == std::string::npos || d.find("ResolutionLevel 0/") != std::string::npos) return d;
    return "";
}

template<class T> static void thinCase(const fs::path& work, const Size& d, unsigned timepoints, uint64_t slab){
    const std::string name = std::string(Kind<T>::name()) + " " + std::to_string(d.n[0]) + "x" + std::to_string(d.n[1]) + "x" + std::to_string(d.n[2]) +
                             ", " + std::to_string(timepoints) + " time point(s)";
    std::printf("[%s]\n", name.c_str());
    std::fflush(stdout);
    fs::remove_all(work);
    fs::create_directories(work/"in");
    piw::ConvertOptions o;
    o.reader = "zarr"; o.startTime = "2021-03-04 05:06:07"; o.numThreads = 4; o.files.resize(1);
    Pyramids<T> pyramids(timepoints);
    for(unsigned t = 0; t < timepoints; ++t){
        pyramids[t].push_back(volume<T>(d, t));
        o.files[0].push_back((work/"in"/("CamA_" + std::to_string(1000 + t) + ".zarr")).string());
        writeZarr(o.files[0].back(), pyramids[t][0], d);
    }
    if(slab){ o.hasProcessBlock = true; o.processBlock[0] = d.n[0]; o.processBlock[1] = d.n[1]; o.processBlock[2] = slab; }
    const fs::path iw = work/"iw.ims", file = work/"engine.ims";
    int levels = 0;
    for(const bool upstream : {true, false}){
        setEngine(upstream ? "iw" : "");
        o.outputFile = (upstream ? iw : file).string();
        const piw::Status s = piw::convert(o);
        const std::string bad = s.ok() ? wrong<T>(o.outputFile, d, pyramids, levels) : s.message;
        if(!check(bad.empty(), std::string(upstream ? "ImarisWriter, " : "the default writer, ") + std::to_string(levels) + " levels " + bad)) return;
    }
    const bool exact = sizeof(T) < 4;
    const std::string other = differs(iw, file, exact);
    check(other.empty(), "both write the same file " + other);
#ifndef _WIN32
    struct Plan { const char* kind; const char* store; uint64_t budget; };
    for(const Plan& p : {Plan{"series", "", 0}, Plan{"tiles", "mono", 0}, Plan{"tiles", "packs", 0}, Plan{"tiles", "mono", 1u << 16}}){
        if(p.budget && sizeof(T) != 2) continue;
        if(Kind<T>::type() == piw::DataType::UInt32 || (*p.store && !exact) || (std::string(p.store) == "packs" && sizeof(T) != 2)) continue;
        const std::string what = std::string(p.kind) + " plan " + p.store + (p.budget ? ", chunks of " + std::to_string(p.budget) + " bytes" : "") + " ";
        piw::ClusterPlanOptions c;
        c.workdir = (work/"wd").string();
        fs::remove_all(c.workdir);
        c.kind = p.kind; c.convert = o; c.convert.outputFile.clear();
        if(*p.store){
            c.convert.hasProcessBlock = false;
            c.store = p.store; c.chunkBytes = p.budget; c.tilesPerTask = 1000;
            c.tileSize[0] = c.tileSize[1] = 64; c.tileSize[2] = 16384;
        }
        piw::ClusterPlan plan;
        piw::Status s = piw::clusterPlan(c, &plan);
        piw::ClusterTaskOptions task;
        task.numThreads = 4;
        for(const piw::ClusterStage& stage : plan.stages) for(long i = 0; s.ok() && i < stage.tasks; ++i) s = piw::clusterTask(c.workdir, stage.name, i, task);
        piw::ClusterFinishOptions finish;
        finish.verify = true;
        if(s.ok()) s = piw::clusterFinish(c.workdir, "", finish);
        const fs::path out = fs::path(c.workdir)/"output.ims";
        std::string bad = s.ok() ? wrong<T>(out, d, pyramids, levels) : s.message;
        if(bad.empty() && exact && !p.budget) bad = differs(file, out, true);
        check(bad.empty(), what + bad);
    }
#endif
    fs::remove_all(work);
}

int main(int argc, char** argv){
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_thintest";
    thinCase<uint16_t>(work, Size{{94, 1, 5754}}, 49, 0);
    thinCase<uint8_t>(work, Size{{27, 1, 53795}}, 10, 20000);
    thinCase<float>(work, Size{{1, 20, 16556}}, 8, 0);
    thinCase<float>(work, Size{{30, 1, 160622}}, 1, 0);
    thinCase<uint32_t>(work, Size{{1, 20, 16556}}, 8, 0);
    std::printf(gFailures ? "thintest FAILED (%d checks)\n" : "thintest PASSED\n", gFailures);
    fs::remove_all(work);
    return gFailures ? 1 : 0;
}
