// Sample-type test: uint8 and float32 through the single-file cluster output (src/mono.h, src/parallel.h), on
// synthetic data, through the shipped executable. The reference of each case is ONE single-node conversion of all
// its volumes with the same options.
//
//   uint8 series : 2 channels x 3 timepoints, cropped with -B, with metadata options. The B-4 flow (the converter per
//                  (timepoint, channel), monoinit, monoplace, monofinish --verify) and a series plan (plan, every task,
//                  finish --verify) each give a file identical to the reference: every chunk, histogram (256 bins
//                  over 0..255), attribute, ColorRange and /Thumbnail.
//   uint8 tiles  : the same inputs through a tile plan (mono store, several tiles per task) and through setup's mono
//                  store (worker per level, monitor): identical to the reference.
//   float32      : 2 channels x 3 timepoints (series plan) and 1 timepoint x 2 channels (the B-4 flow). The data is
//                  identical to the reference; the histograms are the parts' own (ImarisWriter's adaptive float32
//                  histograms): level 0 identical, levels >= 1 may differ (ImarisWriter's own runs do), and
//                  ColorRange is identical with one timepoint and within the bound of src/mono.h with three. Only
//                  those attributes, histograms and the /Thumbnail (a pixel may differ by 1) may differ.
//                  Again, 1 timepoint and 3, with values up to 3e12 and a NaN as each volume's first voxel: the
//                  histograms' limits are finite, and the ColorRange's upper one is above 2^31 (int32 held it once).
//                  Again, series whose ColorRange joins histograms with limits far apart: 2 timepoints with one 3e35
//                  each (a bin's position in the common layout is infinite), and constant timepoints of -2e7, 1 and
//                  0.5 (rounding takes 0.5 past the layout's last bin): the ColorRange is the reference's.
//                  Again, small values (a bead of 0..1, 0..1e-4, -0.5..0.5, 0..9.9 and 0..1000, a mask, constants), 1
//                  timepoint and 3: the ColorRange is the reference's, and no thumbnail byte differs by more than 1.
//   uint32       : 2 timepoints with values up to 4294967295 (tests/uint32max.h) through the one cluster path that takes
//                  uint32: setup, the converter per timepoint, linkparts. Read through the link file, every level's
//                  voxels and histogram and the ColorRange are right.
//   setup        : its warning about data that the tile workers do not take names what does: linkparts, and monoplace but for
//                  uint32; both are run.
//   refused      : a float32 or a packs-store uint8 tile plan, a uint32 series plan, setup's packs-store worker on
//                  uint8, a float32 part placed into a uint8 workdir.
//   usage: typesTest <parallelimariswriter> <workdir>
// Exit 0 = pass, 1 = fail, 77 = skipped (Windows: the single-file path is not supported there).
#ifdef _WIN32
#include <cstdio>
int main(){ std::printf("typesTest: skipped (the single-file cluster output is not supported on Windows)\n"); return 77; }
#else
#include <algorithm>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <type_traits>
#include <vector>
#include <sys/wait.h>

#include "zarr.h"                // cpp-zarr (also pulls in nlohmann::json)
#include "parallelwritezarr.h"
#include "uint32max.h"           // uint32 volumes up to 4294967295 and their pyramid
#include "imsutil.h"             // .ims comparison (HDF5 + lz4)

namespace fs = std::filesystem;

static int gFail = 0;
#define CHECK(cond, ...) do{ if(!(cond)){ gFail++; std::printf("  FAIL (line %d): ", __LINE__); std::printf(__VA_ARGS__); std::printf("\n"); } }while(0)

// Odd on every axis; the crop is 191 x 165 x 116: uint8 2 levels (1 Mi-voxel pyramid limit), float32 3 (256 Ki).
static const uint64_t X = 203, Y = 181, Z = 125;
static const char* BB = "7,11,5,198,176,121";
static const char* VOXEL = "0.108,0.108,0.25";
static const char* META = " --colors 00FF00,FF00FF --time-interval 1.5 --start-time \"2024-05-06 07:08:09\"";

// A different range per (timepoint, channel), two populations; float32 values with fractions (and some below 1).
template<class T> static std::vector<T> makeVolume(uint64_t nx, uint64_t ny, uint64_t nz, int t, int c){
    std::vector<T> buf(nx * ny * nz);
    const uint32_t range = sizeof(T) == 1 ? 120 + 40 * t + 50 * c : 900 + 1700 * t + 2300 * c;
    for(uint64_t z = 0; z < nz; z++) for(uint64_t y = 0; y < ny; y++) for(uint64_t x = 0; x < nx; x++){
        uint32_t v = (uint32_t)((x * 7 + y * 13 + z * 17 + (uint64_t)(t * 31 + c * 137)) % range);
        if((x / 16 + y / 8 + z / 4) % 5 == 0) v = v / 3;
        double d = v + 1;
        if(std::is_floating_point<T>::value) d = v * 0.37 + 0.25 * (double)((x + 2 * y + 3 * z) % 4);
        buf[x + y * nx + z * nx * ny] = (T)d;
    }
    return buf;
}
template<class T> static void writeZarr(const fs::path& path, const std::vector<T>& buf, uint64_t nx, uint64_t ny, uint64_t nz, const char* dtype){
    std::vector<uint64_t> shape = {nx, ny, nz}, chunks = {64, 64, 64};
    zarr Zw;
    Zw.set_fileName(path.string());
    Zw.set_cname("zstd"); Zw.set_clevel(1); Zw.set_order("F");
    Zw.set_chunks(chunks); Zw.set_dimension_separator("."); Zw.set_dtype(dtype); Zw.set_shape(shape);
    Zw.write_zarray();
    Zw.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(Zw, (void*)buf.data(), {0, 0, 0}, shape, shape, sizeof(T) * 8, false, false, false)){
        std::fprintf(stderr, "Zarr write failed: %s\n", Zw.get_errString().c_str()); std::exit(1); }
}

static std::string q(const fs::path& p){ return "\"" + p.string() + "\""; }
// C stdio, not iostreams or std::filesystem copies (macOS: see tests/monotest.cpp).
static bool readBytes(const fs::path& p, std::string& b){
    FILE* f = std::fopen(p.string().c_str(), "rb"); if(!f) return false;
    b.clear(); char buf[1 << 16]; size_t n;
    while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
    const bool ok = !std::ferror(f); std::fclose(f); return ok;
}
// Runs a shell command; its exit code (-1 if it did not exit normally). out: its stdout + stderr.
static int run(const std::string& cmd, std::string* out = nullptr, const fs::path& log = fs::path()){
    std::printf("  $ %s\n", cmd.c_str()); std::fflush(stdout);
    std::string full = cmd;
    if(out) full = "(" + cmd + ") > " + q(log) + " 2>&1";
    int rc = std::system(full.c_str());
    if(out){ readBytes(log, *out); std::printf("%s", out->c_str()); }
    return WIFEXITED(rc) ? WEXITSTATUS(rc) : -1;
}
static bool has(const std::string& s, const char* what){ return s.find(what) != std::string::npos; }
static bool compareFiles(const fs::path& ref, const fs::path& out, const char* what){
    std::printf("[compare] %s\n", what);
    ImsCompareOptions opt; ImsCompareReport report;
    imsCompare(ref, out, report, opt);
    imsPrintReport(report);
    const bool ok = report.identical();
    CHECK(ok, "%s: the files differ", what);
    return ok;
}
// The stage names and task counts of a plan.
static bool readStages(const fs::path& wd, std::vector<std::pair<std::string, long> >& stages){
    std::string b; stages.clear();
    if(!readBytes(wd / "manifest.json", b)) return false;
    try{ nlohmann::json j = nlohmann::json::parse(b);
        for(auto& s : j.at("stages")) stages.push_back(std::make_pair(s.at("name").get<std::string>(), s.at("tasks").get<long>())); }
    catch(const std::exception&){ return false; }
    return !stages.empty();
}
// Every task of every stage of a plan, in shuffled order, each a separate process.
static bool runPlan(const std::string& E, const fs::path& wd){
    std::vector<std::pair<std::string, long> > st;
    if(!readStages(wd, st)) return false;
    bool ok = true;
    for(const auto& s : st){
        std::vector<long> order; for(long i = 0; i < s.second; i++) order.push_back(i);
        for(size_t i = 0; i < order.size(); i++) std::swap(order[i], order[(i * 7 + 3) % order.size()]);
        for(long i : order) ok = run(E + " task " + q(wd) + " " + s.first + " " + std::to_string(i) + " --threads 2") == 0 && ok;
    }
    return ok;
}

// ---- float32: what may differ, and the ColorRange bound ----
static int levelOf(const std::string& line){   // the ResolutionLevel a difference line names, -1 for none
    size_t p = line.find("ResolutionLevel "); return p == std::string::npos ? -1 : std::atoi(line.c_str() + p + 16); }
static bool floatPair(const std::string& s, float& a, float& b){ return std::sscanf(s.c_str(), "%f %f", &a, &b) == 2; }
// The reference (a) against the cluster file (b): the data must be identical, and the only differences allowed are
// the histograms of levels >= 1, the ColorRange (one timepoint: identical; more: the bound of src/mono.h) and the
// /Thumbnail (each byte within 1).
static void compareFloat(const fs::path& ref, const fs::path& out, int nT, int nC, const char* what){
    std::printf("[compare float32] %s\n", what);
    ImsCompareOptions opt; ImsCompareReport report;
    imsCompare(ref, out, report, opt);
    imsPrintReport(report);
    CHECK(report.error.empty() && report.datasets > 0, "%s: not compared", what);
    int histHigher = 0, colorRange = 0, other = 0;
    for(const std::string& d : report.differences){
        const bool hist = has(d, "Histogram");
        if(hist && levelOf(d) >= 1) histHigher++;
        else if(has(d, "/DataSetInfo/Channel ") && has(d, "ColorRange")) colorRange++;
        else { other++; std::printf("  not allowed: %s\n", d.c_str()); }
    }
    std::printf("  %d histogram differences at levels >= 1, %d ColorRange differences, %zu /Thumbnail differences\n",
                histHigher, colorRange, report.thumbnail.size());
    CHECK(other == 0, "%s: %d differences other than level >= 1 histograms, ColorRange and /Thumbnail (data or level 0)", what, other);
    for(int c = 0; c < nC; c++){
        const std::string g = "/DataSetInfo/Channel " + std::to_string(c);
        auto ra = imsReadAttribute(ref, g, "ColorRange"), rb = imsReadAttribute(out, g, "ColorRange");
        float a0 = 0, a1 = 0, b0 = 0, b1 = 0;
        CHECK(ra && rb && floatPair(*ra, a0, a1) && floatPair(*rb, b0, b1), "%s: channel %d has no ColorRange", what, c);
        if(!ra || !rb) continue;
        std::printf("  channel %d ColorRange: reference \"%s\", cluster \"%s\"\n", c, ra->c_str(), rb->c_str());
        if(nT == 1){ CHECK(*ra == *rb, "%s: one timepoint, channel %d: ColorRange differs", what, c); continue; }
        float lo = FLT_MAX, hi = -FLT_MAX;   // the channel's value range R over all timepoints (level-0 histograms)
        for(int t = 0; t < nT; t++){
            const std::string lg = "/DataSet/ResolutionLevel 0/TimePoint " + std::to_string(t) + "/Channel " + std::to_string(c);
            auto mn = imsReadAttribute(ref, lg, "HistogramMin"), mx = imsReadAttribute(ref, lg, "HistogramMax");
            if(mn && mx){ lo = std::min(lo, std::strtof(mn->c_str(), NULL)); hi = std::max(hi, std::strtof(mx->c_str(), NULL)); }
        }
        const float R = hi - lo, d = 0.0005f + 0.5f * std::max(std::fabs(lo), std::fabs(hi)) * FLT_EPSILON;
        CHECK(std::fabs(a0 - b0) <= d + R / 1024 + 0.001f, "%s: channel %d ColorRange minimum %g vs %g (bound %g)", what, c, a0, b0, d + R / 1024);
        CHECK(std::fabs(a1 - b1) <= 1.4f * (d + R / 1024) + 1.001f, "%s: channel %d ColorRange maximum %g vs %g (bound %g)", what, c, a1, b1, 1.4f * (d + R / 1024) + 1);
    }
    uint64_t ra = 0, ba = 0, rb = 0, bb = 0; std::vector<uint8_t> ta, tb;
    CHECK(imsReadThumbnail(ref, ra, ba, ta) && imsReadThumbnail(out, rb, bb, tb), "%s: no /Thumbnail", what);
    CHECK(ra == rb && ba == bb && ta.size() == tb.size(), "%s: /Thumbnail shapes differ", what);
    if(ta.size() == tb.size()){ int maxd = 0; size_t n = 0;
        for(size_t i = 0; i < ta.size(); i++){ int e = std::abs((int)ta[i] - (int)tb[i]); if(e){ n++; maxd = std::max(maxd, e); } }
        std::printf("  /Thumbnail: %zu of %zu bytes differ, by at most %d\n", n, ta.size(), maxd);
        if(nT == 1) CHECK(maxd <= 1, "%s: /Thumbnail bytes differ by %d", what, maxd); }
}

int main(int argc, char** argv){
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    if(argc < 3){ std::fprintf(stderr, "usage: %s <parallelimariswriter> <workdir>\n", argv[0]); return 2; }
    const std::string E = q(argv[1]);
    const fs::path work = argv[2];
    fs::remove_all(work); fs::create_directories(work);
    const fs::path log = work / "cmd.log";
    std::string o;
    const int nT = 3, nC = 2; const char* cam[2] = {"CamA", "CamB"};
    const std::string conv = std::string(" -r zarr -v ") + VOXEL + " -B " + BB + META;

    // ---------------- inputs ----------------
    const fs::path z8 = work / "zarr_u8", zf = work / "zarr_f32";
    fs::create_directories(z8); fs::create_directories(zf);
    for(int c = 0; c < nC; c++) for(int t = 0; t < nT; t++){
        char n[64]; std::snprintf(n, sizeof n, "%s_t%04d.zarr", cam[c], t);
        writeZarr(z8 / n, makeVolume<uint8_t>(X, Y, Z, t, c), X, Y, Z, "|u1");
        writeZarr(zf / n, makeVolume<float>(X, Y, Z, t, c), X, Y, Z, "<f4");
    }

    // ---------------- uint8 series ----------------
    std::printf("[uint8 reference] one single-node conversion of all %d volumes\n", nT * nC);
    const fs::path ref8 = work / "ref_u8" / "output.ims";
    CHECK(run(E + " -P CamA,CamB -F " + q(z8) + " -o " + q(work / "ref_u8") + conv) == 0 && fs::exists(ref8), "uint8 reference conversion");
    std::printf("[uint8 B-4 flow] the converter per (timepoint, channel), monoinit, monoplace, monofinish\n");
    const fs::path parts = work / "parts", wdB4 = work / "wd_u8_b4", b4 = work / "u8_b4.ims";
    bool made = run(E + " monoinit " + q(wdB4) + " 3 2 " + VOXEL + " " + q(b4) + " --channel-names CamA,CamB" + META) == 0;
    for(int t = 0; t < nT; t++) for(int c = 0; c < nC; c++){
        char pat[64]; std::snprintf(pat, sizeof pat, "%s_t%04d", cam[c], t);
        const std::string n = "u8_t" + std::to_string(t) + "_c" + std::to_string(c);
        made = made && run(E + " -P " + pat + " -F " + q(z8) + " -o " + q(parts) + " -n " + n + " -r zarr -v " + VOXEL + " -B " + BB) == 0;
        made = made && run(E + " monoplace " + q(wdB4) + " " + std::to_string(t) + " " + std::to_string(c) + " " + q(parts / (n + ".ims"))) == 0;
    }
    made = made && run(E + " monofinish " + q(wdB4) + " --verify") == 0 && fs::exists(b4);
    CHECK(made, "the uint8 B-4 flow failed");
    if(fs::exists(b4)) compareFiles(ref8, b4, "uint8: B-4 flow vs the single-node conversion");
    std::printf("[uint8 series plan]\n");
    const fs::path wd8 = work / "wd_u8", out8 = wd8 / "output.ims";
    CHECK(run(E + " plan " + q(wd8) + " -F " + q(z8) + " -P CamA,CamB" + conv, &o, log) == 0 && has(o, "stage convert: 6 tasks"), "uint8 series plan");
    CHECK(runPlan(E, wd8), "the uint8 series tasks");
    CHECK(run(E + " finish " + q(wd8) + " --verify --threads 3") == 0 && fs::exists(out8), "uint8 series finish --verify");
    if(fs::exists(out8)) compareFiles(ref8, out8, "uint8: series plan vs the single-node conversion");

    // ---------------- uint8 tiles ----------------
    std::printf("[uint8 tile plan] mono store, 4 tiles per task\n");
    const fs::path wdt = work / "wd_u8_tiles", outT = work / "u8_tiles.ims";
    CHECK(run(E + " plan " + q(wdt) + " -F " + q(z8) + " -P CamA,CamB --tiles 96,96,64 --tiles-per-task 4 -o " + q(work) + " -n u8_tiles" + conv, &o, log) == 0 &&
          has(o, "tiles (mono store)"), "uint8 tile plan");
    CHECK(runPlan(E, wdt), "the uint8 tile tasks");
    CHECK(run(E + " finish " + q(wdt) + " --verify") == 0 && fs::exists(outT), "uint8 tile finish --verify");
    if(fs::exists(outT)) compareFiles(ref8, outT, "uint8: tile plan vs the single-node conversion");
    std::printf("[uint8 setup] mono store, worker per level, monitor (uncropped)\n");
    const fs::path refFull = work / "ref_u8_full" / "output.ims", wds = work / "wd_u8_setup", outS = work / "u8_setup.ims";
    CHECK(run(E + " -P CamA,CamB -F " + q(z8) + " -o " + q(work / "ref_u8_full") + " -r zarr -v " + VOXEL + META) == 0, "uncropped uint8 reference");
    made = run(E + " setup " + q(z8) + " CamA,CamB " + q(wds) + " 128,128,128 " + VOXEL + META, &o, log) == 0 && has(o, "single-file");
    std::vector<std::pair<std::string, long> > st;
    {   std::string b; nlohmann::json j;
        made = made && readBytes(wds / "manifest.json", b);
        try{ j = nlohmann::json::parse(b); made = made && j.value("dataType", std::string()) == "uint8";
            int r = 0; for(auto& n : j.at("jobsPerLevel")){ made = made && run(E + " worker " + q(wds) + " " + std::to_string(r) + " 0 " + std::to_string(n.get<long>())) == 0; r++; } }
        catch(const std::exception&){ made = false; } }
    made = made && run(E + " monitor " + q(wds) + " " + q(outS) + " --verify") == 0 && fs::exists(outS);
    CHECK(made, "setup's mono store on uint8");
    if(fs::exists(outS) && fs::exists(refFull)) compareFiles(refFull, outS, "uint8: setup + worker + monitor vs the single-node conversion");

    // ---------------- float32 ----------------
    std::printf("[float32 reference] one single-node conversion of all %d volumes\n", nT * nC);
    const fs::path refF = work / "ref_f32" / "output.ims";
    CHECK(run(E + " -P CamA,CamB -F " + q(zf) + " -o " + q(work / "ref_f32") + conv) == 0 && fs::exists(refF), "float32 reference conversion");
    std::printf("[float32 series plan] 3 timepoints\n");
    const fs::path wdf = work / "wd_f32", outF = wdf / "output.ims";
    CHECK(run(E + " plan " + q(wdf) + " -F " + q(zf) + " -P CamA,CamB" + conv, &o, log) == 0 && has(o, "stage convert: 6 tasks"), "float32 series plan");
    CHECK(runPlan(E, wdf), "the float32 series tasks");
    CHECK(run(E + " finish " + q(wdf) + " --verify --threads 3") == 0 && fs::exists(outF), "float32 series finish --verify");
    if(fs::exists(outF)) compareFloat(refF, outF, nT, nC, "float32, 3 timepoints: series plan vs the single-node conversion");
    std::printf("[float32 B-4 flow] 1 timepoint x 2 channels\n");
    const fs::path ref1 = work / "ref_f32_t0" / "output.ims", wdf1 = work / "wd_f32_t0", outF1 = work / "f32_t0.ims";
    made = run(E + " -P CamA_t0000,CamB_t0000 -F " + q(zf) + " -o " + q(work / "ref_f32_t0") + " -r zarr -v " + VOXEL + " -B " + BB +
               " --channel-names CamA,CamB" + META) == 0;
    made = made && run(E + " monoinit " + q(wdf1) + " 1 2 " + VOXEL + " " + q(outF1) + " --channel-names CamA,CamB" + META) == 0;
    for(int c = 0; c < nC; c++){
        const std::string n = std::string("f32_c") + std::to_string(c);
        made = made && run(E + " -P " + cam[c] + "_t0000 -F " + q(zf) + " -o " + q(parts) + " -n " + n + " -r zarr -v " + VOXEL + " -B " + BB) == 0;
        made = made && run(E + " monoplace " + q(wdf1) + " 0 " + std::to_string(c) + " " + q(parts / (n + ".ims"))) == 0;
    }
    made = made && run(E + " monofinish " + q(wdf1) + " --verify") == 0 && fs::exists(outF1);
    CHECK(made, "the float32 B-4 flow failed");
    if(fs::exists(outF1) && fs::exists(ref1)) compareFloat(ref1, outF1, 1, nC, "float32, 1 timepoint: B-4 flow vs the single-node conversion");

    std::printf("[float32, large values, NaN first] series plans of 1 and 3 timepoints\n");
    const std::string convL = std::string(" -r zarr -v ") + VOXEL + " -B " + BB;   // META names two channels
    const fs::path zl = work / "zarr_large";
    fs::create_directories(zl);
    for(int t = 0; t < nT; t++){
        std::vector<float> v = makeVolume<float>(X, Y, Z, t, 0);
        for(float& x : v) x *= 1e9f;
        v[7 + X * (11 + Y * 5)] = std::nanf("");   // the first voxel of the crop
        char n[64]; std::snprintf(n, sizeof n, "CamA_t%04d.zarr", t);
        writeZarr(zl / n, v, X, Y, Z, "<f4");
    }
    for(int n : {1, nT}){
        const std::string pattern = n == 1 ? "CamA_t0000" : "CamA", s = std::to_string(n);
        const fs::path refL = work / ("ref_large" + s) / "output.ims", wdL = work / ("wd_large" + s), outL = wdL / "output.ims";
        made = run(E + " -P " + pattern + " -F " + q(zl) + " -o " + q(work / ("ref_large" + s)) + convL) == 0;
        made = made && run(E + " plan " + q(wdL) + " -F " + q(zl) + " -P " + pattern + convL, &o, log) == 0 && runPlan(E, wdL);
        made = made && run(E + " finish " + q(wdL) + " --verify --threads 3") == 0;
        CHECK(made && fs::exists(refL) && fs::exists(outL), "large float32 values, %d timepoints", n);
        if(!made) continue;
        compareFloat(refL, outL, n, 1, ("float32, large values, " + s + " timepoints: series plan vs the single-node conversion").c_str());
        float a = 0, b = 0; auto r = imsReadAttribute(refL, "/DataSetInfo/Channel 0", "ColorRange");
        CHECK(r && floatPair(*r, a, b) && a >= 0 && b > 2147483648.f && b < 4e12f, "large float32 values, %d timepoints: ColorRange \"%s\"", n, r ? r->c_str() : "");
        for(int t = 0; t < n; t++){
            float lo = NAN, hi = NAN; const std::string g = "/DataSet/ResolutionLevel 0/TimePoint " + std::to_string(t) + "/Channel 0";
            auto mn = imsReadAttribute(outL, g, "HistogramMin"), mx = imsReadAttribute(outL, g, "HistogramMax");
            if(mn && mx){ lo = std::strtof(mn->c_str(), NULL); hi = std::strtof(mx->c_str(), NULL); }
            CHECK(std::isfinite(lo) && std::isfinite(hi) && lo < hi, "large float32 values, timepoint %d: histogram from %g to %g", t, lo, hi);
        }
    }

    std::printf("[float32, limits far apart] series plans of 2 and 3 timepoints\n");
    for(const std::string name : {"far", "edge"}){
        const fs::path zw = work / ("zarr_" + name), refW = work / ("ref_" + name) / "output.ims", wdW = work / ("wd_" + name), outW = wdW / "output.ims";
        const int n = name == "far" ? 2 : 3;
        fs::create_directories(zw);
        for(int t = 0; t < n; t++){
            std::vector<float> v = makeVolume<float>(X, Y, Z, t, 0);
            if(name == "far") v[X / 2 + X * (Y / 2 + Y * (Z / 2))] = 3e35f;
            else std::fill(v.begin(), v.end(), t == 0 ? -2e7f : t == 1 ? 1.f : 0.5f);
            writeZarr(zw / ("CamA_t000" + std::to_string(t) + ".zarr"), v, X, Y, Z, "<f4");
        }
        made = run(E + " -P CamA -F " + q(zw) + " -o " + q(work / ("ref_" + name)) + convL) == 0;
        made = made && run(E + " plan " + q(wdW) + " -F " + q(zw) + " -P CamA" + convL, &o, log) == 0 && runPlan(E, wdW);
        made = made && run(E + " finish " + q(wdW) + " --verify --threads 3") == 0;
        CHECK(made && fs::exists(refW) && fs::exists(outW), "float32, limits far apart (%s)", name.c_str());
        if(!made) continue;
        compareFloat(refW, outW, n, 1, ("float32, limits far apart (" + name + "): series plan vs the single-node conversion").c_str());
        auto ra = imsReadAttribute(refW, "/DataSetInfo/Channel 0", "ColorRange"), rb = imsReadAttribute(outW, "/DataSetInfo/Channel 0", "ColorRange");
        float a = NAN, b = NAN;
        CHECK(ra && rb && *ra == *rb && floatPair(*ra, a, b) && std::isfinite(a) && std::isfinite(b), "limits far apart (%s): ColorRange \"%s\" and \"%s\"",
              name.c_str(), ra ? ra->c_str() : "", rb ? rb->c_str() : "");
    }

    std::printf("[float32, small values] series plans of 1 and 3 timepoints\n");
    struct Small { const char* name; float scale, offset; };
    for(const Small& k : {Small{"1", 1.f, 0.f}, Small{"1e-4", 1e-4f, 0.f}, Small{"signed", 1.f, -0.5f}, Small{"9.9", 9.9f, 0.f}, Small{"1000", 1000.f, 0.f},
                          Small{"mask", 0.f, 0.f}, Small{"constant", 0.f, 0.3f}}) for(int n : {1, nT}){
        const uint64_t x = 100, y = 80, z = 32;
        const std::string name = std::string(k.name) + "_" + std::to_string(n);
        const fs::path zs = work / ("zarr_small" + name), refS = work / ("ref_small" + name) / "output.ims", wdS = work / ("wd_small" + name), outS2 = wdS / "output.ims";
        fs::create_directories(zs);
        for(int t = 0; t < n; t++){
            std::vector<float> v(x * y * z);
            for(uint64_t i = 0; i < v.size(); i++){
                const double dx = (double)(i % x) - 50, dy = (double)(i / x % y) - 40, dz = (double)(i / (x * y)) - 16;
                const double g = std::exp(-(dz * dz / 50 + dy * dy / 200 + dx * dx / 300));
                v[i] = std::string(k.name) == "mask" ? (g > 0.5 ? 1.f : 0.f) : ((float)g * k.scale + k.offset) / (1.f + 0.3f * (float)t);
            }
            writeZarr(zs / ("CamA_t000" + std::to_string(t) + ".zarr"), v, x, y, z, "<f4");
        }
        const std::string convS = std::string(" -r zarr -v ") + VOXEL;
        made = run(E + " -P CamA -F " + q(zs) + " -o " + q(work / ("ref_small" + name)) + convS) == 0;
        made = made && run(E + " plan " + q(wdS) + " -F " + q(zs) + " -P CamA" + convS, &o, log) == 0 && runPlan(E, wdS);
        made = made && run(E + " finish " + q(wdS) + " --verify") == 0;
        CHECK(made && fs::exists(refS) && fs::exists(outS2), "float32, small values (%s)", name.c_str());
        if(!made) continue;
        compareFloat(refS, outS2, n, 1, ("float32, small values (" + name + "): series plan vs the single-node conversion").c_str());
        auto ra = imsReadAttribute(refS, "/DataSetInfo/Channel 0", "ColorRange"), rb = imsReadAttribute(outS2, "/DataSetInfo/Channel 0", "ColorRange");
        float a = NAN, b = NAN;
        const bool constant = std::string(k.name) == "constant";
        CHECK(ra && rb && *ra == *rb && floatPair(*ra, a, b) && std::isfinite(a) && std::isfinite(b) && (constant && n == 1 ? a == b : a < b),
              "small values (%s): ColorRange \"%s\" and \"%s\"", name.c_str(), ra ? ra->c_str() : "", rb ? rb->c_str() : "");
        uint64_t r1 = 0, b1 = 0, r2 = 0, b2 = 0; std::vector<uint8_t> t1, t2; int most = 0;
        CHECK(imsReadThumbnail(refS, r1, b1, t1) && imsReadThumbnail(outS2, r2, b2, t2) && t1.size() == t2.size(), "small values (%s): /Thumbnail", name.c_str());
        for(size_t i = 0; i < t1.size() && i < t2.size(); i++) most = std::max(most, std::abs((int)t1[i] - (int)t2[i]));
        CHECK(most <= 1, "small values (%s): /Thumbnail bytes differ by %d", name.c_str(), most);
    }

    // ---------------- uint32 ----------------
    std::printf("[uint32, values up to 4294967295] setup, the converter per timepoint, linkparts\n");
    const fs::path zm = work / "zarr_u32max", wdu = work / "wd_u32max", outU = work / "u32max.ims";
    fs::create_directories(zm);
    std::vector<uint32_t> um[2];
    made = true;
    for(int t = 0; t < 2; t++){
        um[t] = uint32MaxVolume(X, Y, Z, (uint64_t)t);
        writeZarr(zm / ("U32_t000" + std::to_string(t) + ".zarr"), um[t], X, Y, Z, "<u4");
        made = made && run(E + " -P U32_t000" + std::to_string(t) + " -F " + q(zm) + " -o " + q(work / "u32parts") + " -n part_t" + std::to_string(t) +
                           "_c0 -r zarr -v " + VOXEL) == 0;
    }
    made = made && run(E + " setup " + q(zm) + " U32 " + q(wdu) + " 128,128,128 " + VOXEL) == 0;
    made = made && run(E + " linkparts " + q(wdu) + " " + q(outU) + " u32parts") == 0 && fs::exists(outU);
    CHECK(made, "the uint32 link flow failed");
    for(int t = 0; made && t < 2; t++)
        for(const std::string& b : uint32MaxProblems(outU, um[t], X, Y, Z, t)) CHECK(false, "uint32, timepoint %d: %s", t, b.c_str());

    // ---------------- what setup says of data that the tile workers do not take ----------------
    std::printf("[setup's warning] what it names takes the data\n");
    struct Warned { const char* type; fs::path in; const char* pattern; const char* store; const char* says; bool places; };
    for(const Warned& w : {Warned{"uint8", z8, "CamA_t0000", "packs", "+ monoplace or linkparts, or setup --store mono\n", true}, Warned{"uint8", z8, "CamA_t0000", "mono", nullptr, true},
                           Warned{"float32", zf, "CamA_t0000", "mono", "+ monoplace or linkparts\n", true}, Warned{"float32", zf, "CamA_t0000", "packs", "+ monoplace or linkparts\n", true},
                           Warned{"uint32", zm, "U32_t0000", "mono", "+ linkparts (monoplace does not take uint32)\n", false}}){
        const std::string name = std::string(w.type) + "_" + w.store;
        const fs::path wd = work / ("wd_warned_" + name), linked = work / ("warned_" + name + ".ims");
        CHECK(run(E + " setup " + q(w.in) + " " + w.pattern + " " + q(wd) + " 128,128,128 " + VOXEL + " --store " + w.store, &o, log) == 0 &&
              (w.says ? has(o, w.says) : !has(o, "WARNING")), "setup's warning, %s", name.c_str());
        if(!w.says) continue;
        CHECK(run(E + " -P " + w.pattern + " -F " + q(w.in) + " -o " + q(wd / "parts") + " -n part_t0_c0 -r zarr -v " + VOXEL) == 0 &&
              run(E + " linkparts " + q(wd) + " " + q(linked) + " wd_warned_" + name + "/parts") == 0 && fs::exists(linked), "linkparts, %s", name.c_str());
        const int rc = run(E + " monoplace " + q(wd) + " 0 0 " + q(wd / "parts" / "part_t0_c0.ims"), &o, log);
        CHECK(w.places ? rc == 0 && run(E + " monofinish " + q(wd) + " --verify") == 0 : rc == 1 && has(o, "uint32"), "monoplace, %s", name.c_str());
    }

    // ---------------- refused ----------------
    std::printf("[refused] nothing is written\n");
    const fs::path wdx = work / "wd_refused", z32 = work / "zarr_u32";
    fs::create_directories(z32);
    writeZarr(z32 / "U32_t0000.zarr", makeVolume<uint32_t>(X, Y, Z, 0, 0), X, Y, Z, "<u4");
    CHECK(run(E + " plan " + q(wdx) + " -F " + q(zf) + " -P CamA -r zarr --tiles 96,96,64", &o, log) == 1 && has(o, "tile plan takes uint8 and uint16"), "a float32 tile plan");
    CHECK(run(E + " plan " + q(wdx) + " -F " + q(z8) + " -P CamA -r zarr --tiles 96,96,64 --store packs", &o, log) == 1 && has(o, "packs store"), "a uint8 packs tile plan");
    CHECK(run(E + " plan " + q(wdx) + " -F " + q(z32) + " -P U32 -r zarr", &o, log) == 1 && has(o, "uint32"), "a uint32 series plan");
    CHECK(!fs::exists(wdx / "manifest.json"), "a refused plan wrote a manifest");
    const fs::path wdp = work / "wd_u8_packs";
    CHECK(run(E + " setup " + q(z8) + " CamA " + q(wdp) + " 128,128,128 " + VOXEL + " --store packs") == 0 &&
          run(E + " worker " + q(wdp) + " 0 0", &o, log) == 1 && has(o, "packs store"), "setup's packs store took uint8 tiles");
    const fs::path wdm = work / "wd_mixed";
    CHECK(run(E + " monoinit " + q(wdm) + " 2 1 " + VOXEL) == 0 && run(E + " monoplace " + q(wdm) + " 0 0 " + q(parts / "u8_t0_c0.ims")) == 0 &&
          run(E + " monoplace " + q(wdm) + " 1 0 " + q(parts / "f32_c0.ims"), &o, log) == 1 && has(o, "float32") && has(o, "data type"),
          "a float32 part was placed into a uint8 workdir");

    if(gFail){ std::printf("typestest FAILED (%d checks)\n", gFail); return 1; }
    fs::remove_all(work);
    std::printf("typestest PASSED\n");
    return 0;
}
#endif
