// Inputs that are not all alike, that change during a run, or that cannot be read whole: the right voxels or an error.
//   usage: inputTest <path-to-parallelimariswriter> [workdir [box|swap|tiles|setup|folders|ims [number of a box case]]]
//   1. a bounding box over inputs of different sizes (channels or time points with more or fewer rows, columns and
//      pages): uint8, uint16, uint32 and float32, striped and tiled TIFFs, LZW, zstd and zlib, an ImageJ stack in one
//      directory beside multi-directory files, and Zarrs; whole and with -C; through piw::convert (the direct engine
//      and ImarisWriter), the program and the cluster steps: every voxel of every channel and time point.
//      Through 1.4.0 the first input's rows and columns were taken for every TIFF's.
//   2. an input replaced by one of another size or type between the check and its read: an error, no output.
//   3. tile plans: Zarrs of different sizes under a box, a Zarr replaced after the plan by a smaller one or one of another
//      type; setup: one sample type written in two ways ("|u1" and "<u1", "<u2" and ">u2") converts, Zarrs of other sizes,
//      types and dimensions are refused.
//   4. folders: a listing that fails part-way (a readdir of this program's, not on Windows), a folder given twice under
//      two spellings or through a link, and names that begin with "._" (macOS's side files), which are no inputs.
//   5. reading .ims files of other programs: an external link to a part that is missing, big-endian samples, fewer
//      voxels than ImageSizeX/Y/Z say (along each axis), chunks that are not stored with a fill value other than 0.
// Portable; the cluster steps of a time series are not run on Windows, where they are not supported.
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <string>
#include <vector>
#ifndef _WIN32
#include <dirent.h>
#include <dlfcn.h>
#include <sys/wait.h>
#endif
#include <hdf5.h>
#include <zlib.h>
#include "parallelimariswriter.h"
#include "parallel.h"            // src/: the cluster steps
#include "imsutil.h"             // independent .ims decoder (imsReadVolume)
#include "helperfunctions.h"     // cpp-tiff's: its folder comes first
#include "parallelwritetiff.h"
#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"

namespace fs = std::filesystem;

#ifndef _WIN32
// This program's readdir, in place of the C library's, which it calls (on Linux both this file and src/ are compiled
// with HDF5's _FILE_OFFSET_BITS=64, which names it readdir64; a 64-bit system's two are the same). It fails with EIO
// after gReaddirLeft more entries (< 0: never).
static int gReaddirLeft = -1;
extern "C" __attribute__((visibility("default"))) struct dirent* readdir(DIR* aDir){
    if(gReaddirLeft == 0){ errno = EIO; return NULL; }
    if(gReaddirLeft > 0) --gReaddirLeft;
    return ((struct dirent* (*)(DIR*))dlsym(RTLD_NEXT, "readdir"))(aDir);
}
#endif

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    std::printf("  %s: %s\n", ok ? "ok" : "FAIL", what.c_str());
    std::fflush(stdout);
    if(!ok) ++gFailures;
}
static void setEngine(const char* value){   // PIW_ENGINE for the conversions that follow; NULL: not set
#ifdef _WIN32
    _putenv_s("PIW_ENGINE", value ? value : "");
#else
    if(value) setenv("PIW_ENGINE", value, 1); else unsetenv("PIW_ENGINE");
#endif
}
static std::string native(const fs::path& p){ return fs::path(p).make_preferred().string(); }
static std::string readText(const fs::path& p){
    std::string b;   // C stdio, as in failtest.cpp
    if(FILE* f = std::fopen(p.string().c_str(), "rb")){
        char buf[4096]; size_t n;
        while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
        std::fclose(f);
    }
    return b;
}
static int runExe(const std::string& exe, const std::string& args, const fs::path& log){
    std::string cmd = "\"" + native(exe) + "\" " + args + " > \"" + native(log) + "\" 2>&1";
#ifdef _WIN32
    cmd = "\"" + cmd + "\"";   // cmd.exe needs the whole thing re-quoted
#endif
    std::printf("  $ %s\n", cmd.c_str()); std::fflush(stdout);
    const int rc = std::system(cmd.c_str());
#ifdef _WIN32
    return rc;
#else
    return WIFEXITED(rc) ? WEXITSTATUS(rc) : 128 + WTERMSIG(rc);
#endif
}

// ---- inputs ----

// An image of rows x columns x pages: its bytes in (page, row, column) order, the column fastest.
struct Image {
    uint64_t rows, cols, pages;
    size_t bytes = 2;
    bool isFloat = false;
    std::vector<uint8_t> data;
};
static size_t bytesOf(const std::string& type){ return type == "uint8" ? 1 : type == "uint16" ? 2 : 4; }

// Random voxels, never 0 (a voxel that was not read is then wrong).
static Image image(const std::string& type, uint64_t rows, uint64_t cols, uint64_t pages, uint32_t seed){
    Image v;
    v.rows = rows; v.cols = cols; v.pages = pages; v.bytes = bytesOf(type); v.isFloat = type == "float32";
    const size_t n = (size_t)(rows*cols*pages);
    v.data.resize(n*v.bytes);
    uint32_t r = 2463534242u + seed*7919u;
    for(size_t i = 0; i < n; ++i){
        r ^= r << 13; r ^= r >> 17; r ^= r << 5;
        const uint32_t value = v.bytes == 1 ? r%250 + 1 : r%5000 + 1;   // (little-endian machines only)
        const float f = (float)value/8;
        if(v.isFloat) std::memcpy(&v.data[i*4], &f, 4); else std::memcpy(&v.data[i*v.bytes], &value, v.bytes);
    }
    return v;
}

// A classic little-endian TIFF, byte by byte: with one directory that says images=<pages> followed by every slice
// (ImageJ's layout), or a directory a page, whose strips of 8 rows are compressed with zlib.
static void writeRawTiff(const fs::path& path, const Image& v, bool imageJ){
    const uint64_t slice = v.rows*v.cols*v.bytes;
    std::vector<uint8_t> out = {'I', 'I', 42, 0, 0, 0, 0, 0};
    auto put = [&](uint64_t value, int n){ for(int i = 0; i < n; ++i) out.push_back((uint8_t)(value >> (8*i))); };
    auto patch = [&](size_t at, uint64_t value){ for(int i = 0; i < 4; ++i) out[at + i] = (uint8_t)(value >> (8*i)); };
    size_t link = 4;   // where the next directory's offset goes
    for(uint64_t p = 0; p < (imageJ ? 1 : v.pages); ++p){
        const std::string text = imageJ ? "ImageJ=1.54f\nimages=" + std::to_string(v.pages) + "\nslices=" + std::to_string(v.pages) + "\nloop=false\n" : "page";
        const size_t textAt = out.size();
        out.insert(out.end(), text.begin(), text.end()); out.push_back(0);
        std::vector<uint64_t> at, size;
        const uint64_t stripRows = imageJ ? v.rows : 8;
        for(uint64_t r = 0; r < v.rows; r += stripRows){
            const uint8_t* raw = v.data.data() + p*slice + r*v.cols*v.bytes;
            const uint64_t n = std::min(stripRows, v.rows - r)*v.cols*v.bytes;
            at.push_back(out.size());
            if(imageJ){ size.push_back(n); out.insert(out.end(), raw, raw + slice*v.pages); break; }
            uLongf packed = compressBound((uLong)n);
            out.resize(out.size() + packed);
            compress2(&out[(size_t)at.back()], &packed, raw, (uLong)n, 6);
            out.resize((size_t)at.back() + packed);
            size.push_back(packed);
        }
        const size_t atAt = out.size(); for(uint64_t x : at) put(x, 4);
        const size_t sizeAt = out.size(); for(uint64_t x : size) put(x, 4);
        if(out.size() & 1) out.push_back(0);
        patch(link, out.size());
        const uint64_t n = at.size();
        const uint64_t tags[11][4] = {{256, 4, 1, v.cols}, {257, 4, 1, v.rows}, {258, 3, 1, v.bytes*8}, {259, 3, 1, imageJ ? 1u : 8u},
            {262, 3, 1, 1}, {270, 2, text.size() + 1, textAt}, {273, 4, n, n == 1 ? at[0] : atAt}, {277, 3, 1, 1},
            {278, 4, 1, stripRows}, {279, 4, n, n == 1 ? size[0] : sizeAt}, {339, 3, 1, v.isFloat ? 3u : 1u}};
        put(11, 2);
        for(const auto& t : tags){ put(t[0], 2); put(t[1], 2); put(t[2], 4); put(t[3], 4); }
        link = out.size();
        put(0, 4);
    }
    if(FILE* f = std::fopen(path.string().c_str(), "wb")){ std::fwrite(out.data(), 1, out.size(), f); std::fclose(f); }
    TiffInfo info;   // what the readers take it for
    if(getTiffInfo(path.string().c_str(), info) || info.x != v.cols || info.y != v.rows || info.z != v.pages || info.imageJ != imageJ)
        check(false, "the TIFF written for the test, " + path.filename().string());
}

// kind: "none", "lzw" or "zstd" (strips of 8 rows; after ":tiled" tiles of 32 x 32), "zlib" or "imagej" (writeRawTiff),
// "zarr" (F order, (row, column, page)) or "zyx" (a Zarr of (page, row, column) in C order)
static std::string writeInput(const fs::path& stem, const Image& v, const std::string& kind){
    if(kind == "zarr" || kind == "zyx"){
        const bool zyx = kind == "zyx";
        const std::string path = stem.string() + ".zarr";
        fs::remove_all(path);
        const std::vector<uint64_t> shape = zyx ? std::vector<uint64_t>{v.pages, v.rows, v.cols} : std::vector<uint64_t>{v.rows, v.cols, v.pages};
        const std::vector<uint64_t> chunks = {16, 16, 16};
        zarr Zw;
        Zw.set_fileName(path); Zw.set_cname("zstd"); Zw.set_clevel(1); Zw.set_order(zyx ? "C" : "F");
        Zw.set_chunks(chunks); Zw.set_dimension_separator(".");
        Zw.set_dtype(v.isFloat ? "<f4" : v.bytes == 1 ? "|u1" : v.bytes == 2 ? "<u2" : "<u4");
        Zw.set_shape(shape);
        Zw.write_zarray();
        Zw.set_chunkInfo({0, 0, 0}, shape);
        const std::vector<uint64_t> strides = zyx ? std::vector<uint64_t>{v.rows*v.cols, v.cols, 1} : std::vector<uint64_t>{v.cols, 1, v.rows*v.cols};
        if(parallelWriteZarr(Zw, (void*)v.data.data(), {0, 0, 0}, shape, shape, strides, v.bytes*8, false, false, false))
            check(false, "writing " + path);
        return path;
    }
    const std::string path = stem.string() + ".tif";
    if(kind == "zlib" || kind == "imagej") writeRawTiff(path, v, kind == "imagej");
    else{
        const size_t colon = kind.find(':');
        if(writeTiffParallelWrapper(v.cols, v.rows, v.pages, path.c_str(), v.data.data(), v.bytes*8, 0, 8, "w", false,
                                    kind.substr(0, colon), v.isFloat ? 3 : 1, colon == std::string::npos ? 0 : 32))
            check(false, "writing " + path);
    }
    return path;
}

// Replaces text in a Zarr's .zarray: its samples are then of another type, or have their bytes in another order.
static void editZarray(const std::string& path, const std::string& from, const std::string& to){
    std::string text = readText(fs::path(path)/".zarray");
    const size_t at = text.find(from);
    check(at != std::string::npos, from + " in " + path + "/.zarray");
    if(at != std::string::npos) std::ofstream(fs::path(path)/".zarray", std::ios::binary | std::ios::trunc) << text.replace(at, from.size(), to);
}
static Image swapped(Image v){   // the bytes of every sample turned round
    for(size_t i = 0; i < v.data.size(); i += v.bytes) std::reverse(v.data.begin() + i, v.data.begin() + i + v.bytes);
    return v;
}

// ---- checks ----

// The box {row0, column0, page0, row1, column1, page1} of v is the volume (t, c) of the file, voxel by voxel
// (Imaris X is the row, Y the column).
static bool holds(const fs::path& file, int t, int c, const Image& v, const uint64_t box[6], std::string& why){
    ImsVolumeInfo info;
    const std::vector<uint8_t> got = imsReadVolume(file, 0, t, c, info);
    const uint64_t nx = box[3] - box[0], ny = box[4] - box[1], nz = box[5] - box[2];
    if(got.empty() || info.sizeX != nx || info.sizeY != ny || info.sizeZ != nz || info.elementSize != v.bytes){
        why = "c" + std::to_string(c) + " t" + std::to_string(t) + ": " + (got.empty() ? info.error : "another size or type");
        return false;
    }
    uint64_t wrong = 0;
    for(uint64_t z = 0; z < nz; ++z) for(uint64_t y = 0; y < ny; ++y) for(uint64_t x = 0; x < nx; ++x)
        wrong += std::memcmp(&got[(size_t)(x + y*nx + z*nx*ny)*v.bytes],
                             &v.data[(size_t)((y + box[1]) + (x + box[0])*v.cols + (z + box[2])*v.rows*v.cols)*v.bytes], v.bytes) != 0;
    if(wrong) why = "c" + std::to_string(c) + " t" + std::to_string(t) + ": " + std::to_string(wrong) + " of " + std::to_string(nx*ny*nz) + " voxels are wrong";
    return !wrong;
}

struct Input { uint64_t rows, cols, pages; std::string kind; };
struct Case {
    std::string name, type;
    std::vector<std::vector<Input> > in;   // [channel][time point]
    uint64_t box[6];
    bool zarr() const { return in[0][0].kind == "zarr" || in[0][0].kind == "zyx"; }
};
static std::string boxText(const uint64_t b[6]){
    std::string s;
    for(int i = 0; i < 6; ++i) s += (i ? "," : "") + std::to_string(b[i]);
    return s;
}

static void boxCase(const std::string& exe, const fs::path& work, const Case& k){
    std::printf("[%s, %s]\n", k.name.c_str(), k.type.c_str());
    const fs::path dir = work/"box", in = dir/"in";
    fs::remove_all(dir);
    fs::create_directories(in);
    std::vector<std::vector<Image> > images(k.in.size());
    std::vector<std::vector<std::string> > files(k.in.size());
    for(size_t c = 0; c < k.in.size(); ++c) for(size_t t = 0; t < k.in[c].size(); ++t){
        const Input& i = k.in[c][t];
        images[c].push_back(image(k.type, i.rows, i.cols, i.pages, (uint32_t)(10*c + t + 1)));
        files[c].push_back(writeInput(in/(std::string("Cam") + (char)('A' + c) + "_t" + std::to_string(t)), images[c][t], i.kind));
    }
    auto right = [&](const fs::path& file, std::string& why){
        for(size_t c = 0; c < images.size(); ++c) for(size_t t = 0; t < images[c].size(); ++t)
            if(!holds(file, (int)t, (int)c, images[c][t], k.box, why)) return false;
        return true;
    };
    const bool zyx = k.in[0][0].kind == "zyx";
    for(int blocks = 0; blocks < 2; ++blocks){
        const std::string with = blocks ? ", -b 16,16,5 -C 16,16,5" : "";
        piw::ConvertOptions o;
        o.reader = k.zarr() ? "zarr" : "tiff";
        o.files = files;
        o.numThreads = 2;
        o.inputAxes = zyx ? piw::InputAxes::ZYX : piw::InputAxes::YXZ;
        o.hasBoundingBox = true;
        for(int i = 0; i < 6; ++i) o.boundingBox[i] = k.box[i];
        if(zyx) for(int i = 0; i < 6; ++i) o.boundingBox[i] = k.box[(i/3)*3 + (i + 2)%3];   // (page, row, column)
        o.hasBlockSize = o.hasProcessBlock = blocks != 0;
        const uint64_t b[3] = {16, 16, 5};
        for(int i = 0; i < 3; ++i) o.blockSize[i] = o.processBlock[i] = b[zyx ? (i + 2)%3 : i];
        for(const char* engine : {(const char*)NULL, "iw"}){
            if(engine && k.type != "uint8" && k.type != "uint16") continue;   // the other types are ImarisWriter's already
            setEngine(engine);
            o.outputFile = (dir/"api.ims").string();
            const piw::Status s = piw::convert(o);
            std::string why = s.message;
            check(s.ok() && right(o.outputFile, why), std::string("piw::convert") + (engine ? ", PIW_ENGINE=iw" : "") + with + (why.empty() ? "" : " (" + why + ")"));
        }
        setEngine(NULL);
        if(!zyx){
            std::string patterns;
            for(size_t c = 0; c < files.size(); ++c) patterns += (c ? ",Cam" : "Cam") + std::string(1, (char)('A' + c));
            const int rc = runExe(exe, "-r " + o.reader + " -F \"" + native(in) + "\" -P " + patterns + " -o \"" + native(dir) + "\" -n exe -B " +
                                  boxText(k.box) + (blocks ? " -b 16,16,5 -C 16,16,5" : ""), dir/"exe.log");
            std::string why = rc ? readText(dir/"exe.log") : "";
            check(rc == 0 && right(dir/"exe.ims", why), "the program" + with + (why.empty() ? "" : " (" + why + ")"));
        }
#ifndef _WIN32
        if(k.type == "uint32") continue;   // not in a series plan
        piw::ClusterPlanOptions p;
        p.workdir = (dir/("wd" + std::to_string(blocks))).string();
        p.convert = o;
        p.convert.outputFile = (dir/"cluster.ims").string();
        piw::ClusterPlan plan;
        piw::Status s = piw::clusterPlan(p, &plan);
        piw::ClusterTaskOptions to; to.numThreads = 2; to.stageDir = (dir/"stage").string();
        for(long i = 0; s.ok() && i < plan.stages[0].tasks; ++i) s = piw::clusterTask(p.workdir, "convert", i, to);
        if(s.ok()) s = piw::clusterFinish(p.workdir, "");
        std::string why = s.message;
        check(s.ok() && right(p.convert.outputFile, why), "the cluster steps" + with + (why.empty() ? "" : " (" + why + ")"));
#endif
    }
}

static void boxTests(const std::string& exe, const fs::path& work, int only){   // only: one case, from 0; -1: all
    typedef std::vector<std::vector<Input> > In;
    const std::vector<Case> cases = {
        {"B has 8 more rows", "uint16", In{{{40, 50, 12, "none"}, {40, 50, 12, "none"}}, {{48, 50, 12, "none"}, {48, 50, 12, "none"}}}, {0, 0, 0, 40, 50, 12}},
        {"B has 8 fewer rows", "uint8", In{{{48, 50, 12, "none"}, {48, 50, 12, "lzw"}}, {{40, 50, 12, "none"}, {40, 50, 12, "lzw"}}}, {0, 0, 0, 40, 50, 12}},
        {"B has 8 more columns", "float32", In{{{40, 50, 12, "zstd"}}, {{40, 58, 12, "zstd"}}}, {0, 0, 0, 40, 50, 12}},
        {"B has 7 fewer columns, tiles", "uint32", In{{{40, 57, 12, "none:tiled"}}, {{40, 50, 12, "zstd:tiled"}}}, {0, 0, 0, 40, 50, 12}},
        {"B has other rows and columns, zlib and LZW tiles", "uint16", In{{{40, 50, 12, "zlib"}}, {{37, 61, 12, "lzw:tiled"}}}, {3, 2, 1, 36, 47, 11}},
        {"B has other rows and columns", "float32", In{{{40, 50, 12, "zlib"}}, {{52, 45, 12, "none"}}}, {1, 2, 3, 38, 44, 12}},
        {"B has one more page", "uint16", In{{{40, 50, 12, "none"}}, {{40, 50, 13, "none"}}}, {0, 0, 0, 40, 50, 12}},
        {"B has one page fewer", "float32", In{{{40, 50, 13, "none"}}, {{40, 50, 12, "none"}}}, {0, 0, 0, 40, 50, 12}},
        {"time points of three sizes", "uint16", In{{{40, 50, 12, "none"}, {60, 54, 15, "zstd"}, {39, 70, 11, "lzw"}}}, {5, 6, 2, 38, 43, 11}},
        {"an ImageJ stack in one directory, then a multi-directory file", "uint16", In{{{40, 50, 12, "imagej"}, {44, 47, 14, "none"}}}, {0, 0, 1, 40, 47, 12}},
        {"a multi-directory file, then an ImageJ stack in one directory", "float32", In{{{40, 50, 12, "none"}, {44, 47, 14, "imagej"}}}, {0, 0, 0, 40, 47, 12}},
        {"one page, B has more rows", "uint16", In{{{40, 50, 1, "none"}}, {{48, 50, 1, "none"}}}, {2, 3, 0, 38, 47, 1}},
        {"one page, B has more columns", "uint16", In{{{40, 50, 1, "none"}}, {{40, 58, 1, "none"}}}, {2, 3, 0, 38, 47, 1}},
        {"one page, B is smaller", "float32", In{{{300, 200, 1, "none"}}, {{40, 50, 1, "lzw"}}}, {2, 3, 0, 38, 47, 1}},
        {"B is much smaller", "uint16", In{{{900, 256, 10, "none"}}, {{128, 128, 10, "none"}}}, {0, 0, 0, 128, 128, 10}},
        {"Zarrs of three sizes", "uint16", In{{{40, 50, 12, "zarr"}, {48, 45, 14, "zarr"}}, {{37, 58, 12, "zarr"}, {40, 50, 11, "zarr"}}}, {2, 3, 1, 36, 44, 11}},
        {"(z, y, x) Zarrs of two sizes", "float32", In{{{40, 50, 12, "zyx"}, {48, 45, 14, "zyx"}}}, {2, 3, 1, 36, 44, 11}},
    };
    for(int i = 0; i < (int)cases.size(); ++i) if(only < 0 || only == i) boxCase(exe, work, cases[(size_t)i]);
}

// The input files[0][1] becomes another one just before it is read, after every input was checked: in the callback
// that gets the line "Current File: <file>".
struct Swap { std::string file; std::function<void()> action; bool done = false; };
static void onMessage(const char* text, void* user){
    Swap& s = *(Swap*)user;
    if(s.done || !std::strstr(text, "Current File: ") || !std::strstr(text, s.file.c_str())) return;
    s.done = true;
    s.action();
}
static void swapTests(const fs::path& work){
    const fs::path dir = work/"swap";
    const struct { const char* what; const char* type; uint64_t rows, cols, pages; } now[] = {
        {"a shorter stack", "uint16", 40, 50, 7}, {"a longer stack", "uint16", 40, 50, 20}, {"fewer rows", "uint16", 30, 50, 12},
        {"rows and columns swapped", "uint16", 50, 40, 12}, {"another type", "uint8", 40, 50, 12}, {"float32", "float32", 40, 50, 12},
    };
    for(const char* kind : {"none", "imagej", "zarr", "zyx"}) for(const auto& n : now) for(int variant = 0; variant < 3; ++variant){
        // 0: the engine; 1: ImarisWriter, with -C; 2: the engine with a box that lies in the new file too
        const bool isZarr = kind[0] == 'z';
        std::printf("[%s: replaced by %s before its read, %d]\n", kind, n.what, variant);
        fs::remove_all(dir);
        fs::create_directories(dir/"in");
        piw::ConvertOptions o;
        o.reader = isZarr ? "zarr" : "tiff";
        o.files.resize(1);
        for(int t = 0; t < 2; ++t) o.files[0].push_back(writeInput(dir/"in"/("CamA_t" + std::to_string(t)), image("uint16", 40, 50, 12, (uint32_t)t + 1), kind));
        o.outputFile = (dir/"o.ims").string();
        o.numThreads = 2;
        if(!std::strcmp(kind, "zyx")) o.inputAxes = piw::InputAxes::ZYX;
        o.hasProcessBlock = variant == 1;
        for(int i = 0; i < 3; ++i) o.processBlock[i] = 16;
        o.hasBoundingBox = variant == 2;
        for(int i = 0; i < 3; ++i){ o.boundingBox[i] = 1; o.boundingBox[i + 3] = 6; }
        setEngine(variant == 1 ? "iw" : NULL);
        Swap s;
        s.file = "CamA_t1";
        s.action = [&]{ writeInput(dir/"in"/"CamA_t1", image(n.type, n.rows, n.cols, n.pages, 9), kind); };
        piw::Callbacks cb;
        cb.message = onMessage; cb.user = &s;
        const piw::Status r = piw::convert(o, cb);
        check(s.done && r.code == piw::Code::ReadFailed && r.message.find(o.files[0][1]) != std::string::npos,
              "an error that names the file (" + (r.ok() ? std::string("none") : r.message) + ")");
        check(!fs::exists(o.outputFile) && !fs::exists(o.outputFile + ".partial"), "no output");
    }
    setEngine(NULL);
}

static void tileTests(const std::string& exe, const fs::path& work){
    const fs::path dir = work/"tiles", in = dir/"in";
    fs::remove_all(dir);
    fs::create_directories(in);
    const Image a = image("uint16", 40, 50, 12, 1), b = image("uint16", 48, 45, 14, 2);
    piw::ClusterPlanOptions p;
    p.kind = "tiles"; p.store = "packs";   // on every platform
    p.convert.reader = "zarr";
    p.convert.files = {{writeInput(in/"CamA_t0", a, "zarr"), writeInput(in/"CamA_t1", b, "zarr")}};
    const uint64_t box[6] = {2, 3, 1, 40, 45, 12};
    p.convert.hasBoundingBox = true;
    for(int i = 0; i < 6; ++i) p.convert.boundingBox[i] = box[i];
    for(int i = 0; i < 3; ++i) p.tileSize[i] = 64;
    piw::ClusterTaskOptions to; to.numThreads = 2;
    auto runAll = [&](const std::string& wd, long* failed, const std::function<void()>& replace = nullptr){
        piw::ClusterPlan plan;
        p.workdir = wd; p.convert.outputFile = wd + ".ims";
        piw::Status s = piw::clusterPlan(p, &plan);
        if(replace) replace();
        for(const piw::ClusterStage& st : plan.stages) for(long i = 0; s.ok() && i < st.tasks; ++i){
            s = piw::clusterTask(wd, st.name, i, to);
            if(!s.ok() && failed) *failed = i;
        }
        return s.ok() ? piw::clusterFinish(wd, "") : s;
    };
    std::printf("[a tile plan of two sizes, with a box]\n");
    piw::Status s = runAll((dir/"wd1").string(), NULL);
    std::string why = s.message;
    check(s.ok() && holds(dir/"wd1.ims", 0, 0, a, box, why) && holds(dir/"wd1.ims", 1, 0, b, box, why), "the box of both (" + why + ")");
    std::printf("[setup of two sizes]\n");
    const int rc = runExe(exe, "setup \"" + native(in) + "\" CamA \"" + native(dir/"wd2") + "\" 64,64,64 --store packs", dir/"setup.log");
    const std::string text = readText(dir/"setup.log");
    check(rc == 1 && text.find("ERROR: ") != std::string::npos && text.find("CamA_t1") != std::string::npos && !fs::exists(dir/"wd2"/"manifest.json"),
          "an error that names the file, no workdir (" + text + ")");
    std::printf("[a Zarr replaced after the plan]\n");
    const std::string t1 = (in/"CamA_t1").string() + ".zarr";
    auto other = [&](const std::string& type, uint64_t rows, uint64_t cols, uint64_t pages, const char* dtype){
        writeInput(in/"CamA_t1", image(type, rows, cols, pages, 3), "zarr");
        if(dtype) editZarray(t1, "\"<u2\"", dtype);
    };
    const std::vector<std::pair<std::string, std::function<void()> > > replacements = {   // (the box ends at 40, 45, 12)
        {"fewer rows", [&]{ other("uint16", 39, 45, 14, NULL); }}, {"fewer columns", [&]{ other("uint16", 48, 44, 14, NULL); }},
        {"fewer pages", [&]{ other("uint16", 48, 45, 11, NULL); }}, {"uint8", [&]{ other("uint8", 48, 45, 14, NULL); }},
        {"uint32", [&]{ other("uint32", 48, 45, 14, NULL); }}, {"int16", [&]{ other("uint16", 48, 45, 14, "\"<i2\""); }},
        {"float16", [&]{ other("uint16", 48, 45, 14, "\"<f2\""); }}};
    int n = 3;
    for(const auto& r : replacements){
        writeInput(in/"CamA_t1", b, "zarr");
        long failed = -1;
        const std::string wd = (dir/("wd" + std::to_string(n++))).string();
        s = runAll(wd, &failed, r.second);
        check(!s.ok() && failed >= 0 && s.message.find("CamA_t1") != std::string::npos && !fs::exists(wd + ".ims"),
              r.first + ": its task fails and names the file (" + s.message + ")");
    }
    writeInput(in/"CamA_t1", b, "zarr");   // the same samples in the other byte order are no other type
    s = runAll((dir/"wd_order").string(), NULL, [&]{   // (with the time of the one that was planned: else it counts as changed)
        const fs::path meta = fs::path(t1)/".zarray"; const auto time = fs::last_write_time(meta);
        writeInput(in/"CamA_t1", swapped(b), "zarr"); editZarray(t1, "\"<u2\"", "\">u2\""); fs::last_write_time(meta, time); });
    why = s.message;
    check(s.ok() && holds(dir/"wd_order.ims", 0, 0, a, box, why) && holds(dir/"wd_order.ims", 1, 0, b, box, why), "big-endian: converted right (" + why + ")");
}
// setup: Zarrs of one size and type whose metadata writes the type in two ways are one series; others are refused.
static void setupTests(const std::string& exe, const fs::path& work){
    const fs::path dir = work/"setup";
    fs::remove_all(dir);
    fs::create_directories(dir);
    const uint64_t whole[6] = {0, 0, 0, 40, 50, 12};
    auto setup = [&](const fs::path& in, const char* store){
        return runExe(exe, "setup \"" + native(in) + "\" CamA \"" + native(in/"wd") + "\" 64,64,64 --store " + store, in/"setup.log");
    };
    std::printf("[setup of one sample type, written in two ways]\n");
    const struct { const char *name, *type, *from, *to; } marks[] = {
        {"u1", "uint8", "\"|u1\"", "\"<u1\""}, {"u2", "uint16", "\"<u2\"", "\">u2\""}};
    for(const auto& k : marks) for(int odd = 0; odd < 2; ++odd){   // the one that is written differently: the first, the second
        const fs::path in = dir/(std::string(k.name) + "_" + std::to_string(odd));
        fs::create_directories(in);
        const Image v[2] = {image(k.type, 40, 50, 12, 1), image(k.type, 40, 50, 12, 2)};
        for(int t = 0; t < 2; ++t){
            const std::string path = writeInput(in/("CamA_t" + std::to_string(t)), t == odd && v[t].bytes == 2 ? swapped(v[t]) : v[t], "zarr");
            if(t == odd) editZarray(path, k.from, k.to);
        }
        const std::string name = std::string(k.from) + " and " + k.to + (odd ? "" : ", the other way round");
#ifdef _WIN32
        if(v[0].bytes == 1){   // no tile tasks: uint8 needs the single file
            check(setup(in, "packs") == 0, name + ": planned (" + readText(in/"setup.log") + ")");
            continue;
        }
        const char* const store = "packs";
#else
        const char* const store = v[0].bytes == 1 ? "mono" : "packs";
#endif
        const std::string wd = "\"" + native(in/"wd") + "\"";
        const bool ran = setup(in, store) == 0 && runExe(exe, "worker " + wd + " 0 0 2", in/"worker.log") == 0 &&
                         runExe(exe, "monitor " + wd + " \"" + native(in/"out.ims") + "\"", in/"monitor.log") == 0;
        std::string why;
        check(ran && holds(in/"out.ims", 0, 0, v[0], whole, why) && holds(in/"out.ims", 1, 0, v[1], whole, why),
              name + ": converted right (" + why + readText(in/"setup.log") + ")");
    }
    std::printf("[setup of Zarrs that are no series]\n");
    const struct { const char *name, *type; uint64_t rows, cols, pages; const char *from, *to, *want; } others[] = {
        {"rows", "uint16", 41, 50, 12, NULL, NULL, "every input must have the same size"},
        {"cols", "uint16", 40, 49, 12, NULL, NULL, "every input must have the same size"},
        {"pages", "uint16", 40, 50, 13, NULL, NULL, "every input must have the same size"},
        {"uint8", "uint8", 40, 50, 12, NULL, NULL, "every input must have the same sample type"},
        {"uint32", "uint32", 40, 50, 12, NULL, NULL, "every input must have the same sample type"},
        {"int16", "uint16", 40, 50, 12, "\"<u2\"", "\"<i2\"", "has samples of type '<i2'"},
        {"4-D", NULL, 0, 0, 0, NULL, NULL, "has 4 dimensions; only 3-D arrays are supported"}};
    for(const auto& k : others) for(int odd = 0; odd < 2; ++odd){
        const fs::path in = dir/(std::string(k.name) + "_" + std::to_string(odd));
        fs::create_directories(in);
        writeInput(in/("CamA_t" + std::to_string(1 - odd)), image("uint16", 40, 50, 12, 1), "zarr");
        const fs::path stem = in/("CamA_t" + std::to_string(odd));
        if(k.type){
            const std::string path = writeInput(stem, image(k.type, k.rows, k.cols, k.pages, 2), "zarr");
            if(k.from) editZarray(path, k.from, k.to);
        }
        else{
            const fs::path path = stem.string() + ".zarr";
            fs::create_directories(path);
            std::ofstream(path/".zarray") << "{\"zarr_format\": 2, \"shape\": [40, 50, 12, 1], \"chunks\": [16, 16, 16, 1], \"dtype\": \"<u2\", "
                                             "\"compressor\": null, \"fill_value\": 0, \"filters\": null, \"order\": \"F\"}";
        }
        const int rc = setup(in, "packs");
        const std::string text = readText(in/"setup.log");
        const std::string named = "CamA_t" + std::to_string(odd) + ".zarr";
        check(rc == 1 && text.find("ERROR: ") != std::string::npos && text.find(k.want) != std::string::npos && text.find(named) != std::string::npos &&
              !fs::exists(in/"wd"/"manifest.json"), std::string(k.name) + (odd ? ", the second" : ", the first") + ": refused (" + text + ")");
    }
    // a name that matches two patterns, as in the converter
    const fs::path in = dir/"patterns";
    fs::create_directories(in);
    for(int t = 0; t < 2; ++t) writeInput(in/("CamA_t" + std::to_string(t)), image("uint16", 40, 50, 12, 1), "zarr");
    const int rc = runExe(exe, "setup \"" + native(in) + "\" CamA,Cam \"" + native(in/"wd") + "\" 64,64,64 --store packs", in/"setup.log");
    const std::string text = readText(in/"setup.log");
    check(rc == 1 && text.find("matches both pattern \"CamA\" and pattern \"Cam\"") != std::string::npos && !fs::exists(in/"wd"/"manifest.json"),
          "a name that matches two patterns: refused (" + text + ")");
}

static void folderTests(const std::string& exe, const fs::path& work){
    const fs::path dir = work/"folders", d = dir/"d";
    fs::remove_all(dir);
    fs::create_directories(d);
    const Image v = image("uint16", 40, 50, 12, 1);
    for(int t = 0; t < 6; ++t) writeInput(d/("CamA_t" + std::to_string(t)), v, "none");
    for(int t = 0; t < 6; ++t) writeInput(d/("CamA_t" + std::to_string(t)), v, "zarr");
    const std::string p = d.string();
    std::vector<std::vector<std::string> > files;
    piw::Status s = piw::findInputFiles({p}, {"CamA"}, "tiff", files);
    check(s.ok() && files.size() == 1 && files[0].size() == 6, "six inputs (" + s.message + ")");

    std::printf("[a folder given twice]\n");
    std::vector<std::vector<std::string> > twice = {{p, p}, {p, p + "/"}, {p + "/.", p}, {p, (d/".."/"d").string()}};
#ifndef _WIN32
    fs::create_directory_symlink(d, dir/"link");
    twice.push_back({p, (dir/"link").string()});
#else
    twice.push_back({p, native(d) + "\\"});
    check(std::system(("mklink /J \"" + native(dir/"link") + "\" \"" + native(d) + "\" >nul").c_str()) == 0, "a junction made for the test");
    twice.push_back({p, (dir/"link").string()});
#endif
    if(fs::exists(dir/"D")) twice.push_back({p, (dir/"D").string()});   // names without case
    for(const auto& f : twice){
        s = piw::findInputFiles(f, {"CamA"}, "tiff", files);
        check(s.code == piw::Code::InvalidArgument && s.message.find("was found twice") != std::string::npos,
              f[0] + " and " + f[1] + ": refused (" + (s.ok() ? std::to_string(files[0].size()) + " inputs" : s.message) + ")");
    }
#ifdef _WIN32
    // now, and the junction only: fs::remove_all of MinGW's library never ends at a junction whose folder is gone
    check(std::system(("rmdir \"" + native(dir/"link") + "\"").c_str()) == 0 && fs::exists(d/"CamA_t0.tif"), "the junction removed");
#endif
    const int rc = runExe(exe, "-r tiff -F \"" + native(d) + "," + native(d) + "/\" -P CamA -o \"" + native(dir) + "\" -n twice", dir/"twice.log");
    check(rc == 1 && readText(dir/"twice.log").find("was found twice") != std::string::npos && !fs::exists(dir/"twice.ims"),
          "the program refuses d,d/ (" + readText(dir/"twice.log") + ")");
    fs::create_directories(dir/"e");
    writeInput(dir/"e"/"CamA_t6", v, "none");
    s = piw::findInputFiles({p, (dir/"e").string()}, {"CamA"}, "tiff", files);
    check(s.ok() && files[0].size() == 7, "two folders: the inputs of both (" + s.message + ")");

#ifndef _WIN32
    std::printf("[a listing that fails part-way]\n");
    for(const char* reader : {"tiff", "zarr", ""}) for(int n : {0, 1, 8, 13}){
        gReaddirLeft = n;
        s = piw::findInputFiles({p}, {"CamA"}, reader, files);
        gReaddirLeft = -1;
        check(s.code == piw::Code::ReadFailed && s.message.find(p) != std::string::npos,
              "after " + std::to_string(n) + " entries: an error that names the folder (" + s.message + ")");
    }
    std::vector<std::string> args = {exe, "setup", p, "CamA", (dir/"wd").string(), "64,64,64"};
    std::vector<char*> argv;
    for(std::string& a : args) argv.push_back(&a[0]);
    gReaddirLeft = 13;   // of ".", ".." and 12 inputs: some Zarrs were seen
    const int code = runParallel((int)argv.size(), argv.data());
    gReaddirLeft = -1;
    check(code == 1 && !fs::exists(dir/"wd"/"manifest.json"), "setup: an error, no plan");
#endif

    std::printf("[names that begin with ._]\n");
    { std::ofstream(d/"._CamA_t0.tif") << "side file"; }
    { std::ofstream(d/"._CamA_t0.zarr") << "side file"; }
    s = piw::findInputFiles({p}, {"CamA"}, "tiff", files);
    check(s.ok() && files[0].size() == 6 && files[0][0].find("._") == std::string::npos, "TIFF: six inputs (" + s.message + ")");
    s = piw::findInputFiles({p}, {"CamA"}, "zarr", files);
    check(s.ok() && files[0].size() == 6 && files[0][0].find("._") == std::string::npos, "Zarr: six inputs (" + s.message + ")");
    for(const char* reader : {"tiff", "zarr"}){
        const fs::path log = dir/"side.log";
        check(runExe(exe, std::string("-r ") + reader + " -F \"" + native(d) + "\" -P CamA -o \"" + native(dir) + "\" -n side", log) == 0,
              "the program converts the folder (" + readText(log) + ")");
    }
    check(runExe(exe, "setup \"" + native(d) + "\" CamA \"" + native(dir/"wd") + "\" 64,64,64 --store packs", dir/"setup.log") == 0,
          "setup plans the folder (" + readText(dir/"setup.log") + ")");
    piw::ClusterPlanOptions o;
    o.workdir = (dir/"wdt").string();
    o.kind = "tiles"; o.store = "packs";
    o.folders = {p}; o.patterns = {"CamA"};
    o.convert.reader = "zarr";
    for(int i = 0; i < 3; ++i) o.tileSize[i] = 64;
    piw::ClusterPlan plan;
    s = piw::clusterPlan(o, &plan);
    check(s.ok() && plan.timepoints == 6, "the cluster plan: six time points (" + s.message + ")");
}

// An .ims-like file of one 40 x 20 x 10 (X, Y, Z) image whose Data has the type, extent and fill value given; the
// voxels (x + 100*y + 10000*z) mod 60000 + 1, of which only the first chunk is written with aSparse.
static const hsize_t kChunkZYX[3] = {5, 10, 16};
static void writeIms(const fs::path& path, hid_t fileType, hid_t memType, const hsize_t extent[3], const void* fill, const void* data, bool sparse){
    const hid_t f = H5Fcreate(path.string().c_str(), H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT);
    const hid_t groups = H5Pcreate(H5P_LINK_CREATE);
    H5Pset_create_intermediate_group(groups, 1);
    const hid_t g = H5Gcreate2(f, "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0", groups, H5P_DEFAULT, H5P_DEFAULT);
    const char* const names[3] = {"ImageSizeX", "ImageSizeY", "ImageSizeZ"};
    const char* const values[3] = {"40", "20", "10"};
    for(int i = 0; i < 3; ++i){   // 1-D arrays of one-byte strings, as in every .ims
        const hsize_t two = 2;
        const hid_t space = H5Screate_simple(1, &two, NULL), a = H5Acreate2(g, names[i], H5T_C_S1, space, H5P_DEFAULT, H5P_DEFAULT);
        H5Awrite(a, H5T_C_S1, values[i]);
        H5Aclose(a); H5Sclose(space);
    }
    const hid_t space = H5Screate_simple(3, extent, NULL), create = H5Pcreate(H5P_DATASET_CREATE);
    H5Pset_chunk(create, 3, kChunkZYX);
    if(fill) H5Pset_fill_value(create, memType, fill);
    const hid_t d = H5Dcreate2(g, "Data", fileType, space, H5P_DEFAULT, create, H5P_DEFAULT);
    const hsize_t zero[3] = {0, 0, 0};
    const hid_t part = H5Scopy(space);
    if(sparse) H5Sselect_hyperslab(part, H5S_SELECT_SET, zero, NULL, kChunkZYX, NULL);
    check(d >= 0 && H5Dwrite(d, memType, part, part, H5P_DEFAULT, data) >= 0, "the file written for the test, " + path.filename().string());
    H5Sclose(part); H5Dclose(d); H5Pclose(create); H5Sclose(space); H5Gclose(g); H5Pclose(groups); H5Fclose(f);
}

template<class T> static void imsTypeTests(const fs::path& dir, const char* name, piw::DataType type, hid_t little, hid_t big, hid_t native){
    const hsize_t extent[3] = {10, 20, 40};
    std::vector<T> want(10*20*40), got(want.size());
    for(size_t z = 0; z < 10; ++z) for(size_t y = 0; y < 20; ++y) for(size_t x = 0; x < 40; ++x)
        want[x + 40*y + 800*z] = (T)((x + 100*y + 10000*z)%60000 + 1);
    const uint64_t start[3] = {0, 0, 0}, end[3] = {40, 20, 10};
    const int64_t stride[3] = {1, 40, 800};
    auto read = [&](const fs::path& p){
        std::fill(got.begin(), got.end(), (T)77);
        return piw::readIms(p.string(), 0, 0, 0, start, end, type, got.data(), stride, 2);
    };
    const fs::path f = dir/(std::string(name) + ".ims");
    writeIms(f, little, native, extent, NULL, want.data(), false);
    piw::Status s = read(f);
    check(s.ok() && got == want, std::string(name) + ", little-endian (" + s.message + ")");
    writeIms(f, big, native, extent, NULL, want.data(), false);
    s = read(f);
    check(s.ok() && got == want, std::string(name) + ", big-endian (" + s.message + ")");
    const hsize_t shorter[3][3] = {{10, 20, 32}, {10, 19, 40}, {9, 20, 40}};
    for(int i = 0; i < 3; ++i){
        writeIms(f, little, native, shorter[i], NULL, want.data(), false);
        s = read(f);
        check(s.code == piw::Code::ReadFailed && s.message.find("fewer than its ImageSize") != std::string::npos,
              std::string(name) + ", Data smaller than ImageSize" + "XYZ"[i] + ": an error (" + (s.ok() ? "none" : s.message) + ")");
    }
    std::vector<T> sparse = want;
    for(const T fill : {(T)0, (T)201}) for(const hid_t order : {little, big}){
        for(size_t z = 0; z < 10; ++z) for(size_t y = 0; y < 20; ++y) for(size_t x = 0; x < 40; ++x)
            if(z >= kChunkZYX[0] || y >= kChunkZYX[1] || x >= kChunkZYX[2]) sparse[x + 40*y + 800*z] = fill;
        writeIms(f, order, native, extent, &fill, want.data(), true);
        s = read(f);
        check(s.ok() && got == sparse, std::string(name) + ", chunks that are not stored, fill value " + (fill ? "201" : "0") +
              (order == big ? ", big-endian (" : " (") + s.message + ")");
    }
}

static void imsTests(const fs::path& work){
    const fs::path dir = work/"ims";
    fs::remove_all(dir);
    fs::create_directories(dir);
    std::printf("[.ims files with a linked part that is missing]\n");
    const Image v = image("uint16", 40, 50, 12, 1);
    piw::WriteOptions o;
    o.outputFile = (dir/"whole.ims").string();
    o.dataType = piw::DataType::UInt16;
    o.size[0] = 50; o.size[1] = 40; o.size[2] = 12;
    o.channels = 2; o.timepoints = 3;
    piw::Volume one;
    one.data = v.data.data();
    one.stride[0] = 1; one.stride[1] = 50; one.stride[2] = 2000;
    piw::Status s = piw::writeVolumes(o, std::vector<piw::Volume>(6, one));
    piw::ImsInfo info;
    if(s.ok()) s = piw::imsInfo(o.outputFile, info);
    check(s.ok() && info.levels == 1 && info.timepoints == 3 && info.channels == 2, "the whole file (" + s.message + ")");
    for(const char* object : {"/DataSet/ResolutionLevel 0/TimePoint 2", "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 1"}){
        const fs::path f = dir/"linked.ims", part = dir/"part.ims";
        // (a stream copy: with MinGW's library fs::copy_file fails with "File exists" although it may overwrite)
        for(const fs::path& to : {f, part})
            std::ofstream(to, std::ios::binary | std::ios::trunc) << std::ifstream(o.outputFile, std::ios::binary).rdbuf();
        const hid_t h = H5Fopen(f.string().c_str(), H5F_ACC_RDWR, H5P_DEFAULT);
        const bool made = H5Ldelete(h, object, H5P_DEFAULT) >= 0 && H5Lcreate_external("part.ims", object, h, object, H5P_DEFAULT, H5P_DEFAULT) >= 0;
        H5Fclose(h);
        info = piw::ImsInfo();
        s = piw::imsInfo(f.string(), info);
        check(made && s.ok() && info.timepoints == 3 && info.channels == 2, std::string(object) + " in a part: 3 time points, 2 channels (" + s.message + ")");
        for(int broken = 0; broken < 2; ++broken){
            fs::remove(part);
            if(broken) std::ofstream(part) << "no HDF5 file";
            info = piw::ImsInfo();
            s = piw::imsInfo(f.string(), info);
            check(s.code == piw::Code::ReadFailed && s.message.find(object) != std::string::npos && s.message.find("part.ims") != std::string::npos,
                  std::string(broken ? "a part that is no HDF5 file" : "no part") + ": an error that names it (" +
                  (s.ok() ? std::to_string(info.timepoints) + " time points, " + std::to_string(info.channels) + " channels" : s.message) + ")");
        }
    }
    // a level more in imsInfo's count, a channel more in verifyIms's, each a link into a file that is not there
    for(const std::string object : {"/DataSet/ResolutionLevel 1", "/DataSetInfo/Channel 2"}){
        const fs::path f = dir/"more.ims";
        std::ofstream(f, std::ios::binary | std::ios::trunc) << std::ifstream(o.outputFile, std::ios::binary).rdbuf();
        const hid_t h = H5Fopen(f.string().c_str(), H5F_ACC_RDWR, H5P_DEFAULT);
        const bool made = H5Lcreate_external("gone.ims", object.c_str(), h, object.c_str(), H5P_DEFAULT, H5P_DEFAULT) >= 0;
        H5Fclose(h);
        const bool level = object.find("Level") != std::string::npos;
        s = level ? piw::imsInfo(f.string(), info) : piw::verifyIms(f.string());
        check(made && s.code == piw::Code::ReadFailed && s.message.find("could not open " + object) != std::string::npos && s.message.find("gone.ims") != std::string::npos,
              std::string(level ? "imsInfo" : "verifyIms") + ", " + object + " in a file that is missing: an error that names it (" + (s.ok() ? "none" : s.message) + ")");
    }
    std::printf("[.ims files with other byte orders, extents and fill values]\n");
    imsTypeTests<uint8_t>(dir, "uint8", piw::DataType::UInt8, H5T_STD_U8LE, H5T_STD_U8BE, H5T_NATIVE_UINT8);
    imsTypeTests<uint16_t>(dir, "uint16", piw::DataType::UInt16, H5T_STD_U16LE, H5T_STD_U16BE, H5T_NATIVE_UINT16);
    imsTypeTests<uint32_t>(dir, "uint32", piw::DataType::UInt32, H5T_STD_U32LE, H5T_STD_U32BE, H5T_NATIVE_UINT32);
    imsTypeTests<float>(dir, "float32", piw::DataType::Float32, H5T_IEEE_F32LE, H5T_IEEE_F32BE, H5T_NATIVE_FLOAT);
}

int main(int argc, char** argv){
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const std::string exe = argv[1];
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_inputtest";
    fs::remove_all(work);
    fs::create_directories(work);
    const std::string part = argc > 3 ? argv[3] : "";
    if(part.empty() || part == "box") boxTests(exe, work, argc > 4 ? std::atoi(argv[4]) : -1);
    if(part.empty() || part == "swap") swapTests(work);
    if(part.empty() || part == "tiles") tileTests(exe, work);
    if(part.empty() || part == "setup") setupTests(exe, work);
    if(part.empty() || part == "folders") folderTests(exe, work);
    if(part.empty() || part == "ims") imsTests(work);
    if(!gFailures) fs::remove_all(work);
    std::printf(gFailures ? "inputTest FAILED (%d)\n" : "inputTest passed\n", gFailures);
    return gFailures ? 1 : 0;
}
