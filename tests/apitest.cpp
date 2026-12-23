// Library-API test.
//
// piw::convert (src/converter.cpp, linked in from the core objects like the executable) must
// write the same .ims as the shipped executable for the same inputs, and must fail with a
// Status -- the process alive and no partial output left -- where the command line used to
// crash. Inputs are generated here (no committed data):
//   - piw::convert against the executable: TIFF and Zarr, whole and with a processing block
//     (-C), and 2 channels x 2 time points: the raw compressed chunks of every Data dataset
//     (all levels, time points, channels) and the per-channel DataSetInfo must be equal
//   - error returns: a .zarr folder without metadata, a truncated chunk, a folder in a chunk file's place
//     (with 4 threads and 1: no output, no thread left, and the next conversion in the process right),
//     inputs of different sizes (refused before any output), channels with different numbers of files, a
//     pattern without a match; the command line exits 1 (not a crash) for the cases that used to crash
//   - findInputFiles' paths: the folder, '/' and the name, for a folder as the system writes it and with a
//     trailing separator, on Windows also with '/' and mixed (written with '/' only)
//   - cancel after a few polls; progress never decreasing and ending at 1; the messages end with
//     "Finishing the file", "Checking the written file" (only with verify) and "Renaming to <file>"
//   - ImarisWriter's C interface destroyed without Finish (what the converter does when it stops early)
//     before the first block, after a few, part-way, after the last one, after a failed write and with
//     an output folder that does not exist, many times: Destroy returns, the file has no /DataSetInfo
//     and no histograms; after Finish it is complete
//   - the early writeback (Linux): its helper thread runs while a file is written and is gone, with its
//     descriptor of the output, when the call returns -- after the file is written, a cancel, a failed
//     read and a failed write; the timing callback (once, only for a written file) and PIW_TIMING=1
//   - small blocks (under 8 MiB) filled several at a time by up to 16 threads: uint8, uint16 and float32 images
//     of no block multiple, with fewer blocks than a batch and than the threads, batches and a rest, a strided
//     source, 2 threads, 8 MiB blocks (one at a time) and a single block give the file of numThreads = 1, with
//     the same cancel polls; a cancel in the middle of a batch stops at that poll, a failed write gives
//     WriteFailed, and either way the output is removed and no fill thread is left (Linux: the "piw-fill"
//     threads are counted)
//   - fail-safe output (A-9): the file is written as <name>.partial and gets its name only when complete and
//     checked; after a cancel or a failed read an existing file of that name is left as it was, a complete
//     write replaces it, verify = false skips the check, a folder of that name is refused before any work;
//     piw::verifyIms on a complete file (its size, counts and chunks), a missing file and a file that is
//     not HDF5
//   - Windows: the final rename and the removes wait for another program's handle (src/piwfile.h): a target
//     or a source held 300 ms is moved after it is let go, a target held 3 s fails after about 2 s with both
//     files as they were, a folder or a read-only file in the way fails at once, a file held 300 ms is
//     removed; the old output held for a whole conversion: WriteFailed, the complete .partial kept, the old
//     output unchanged; held until 300 ms after "Renaming to": written; a \\?\ output path longer than MAX_PATH
//     converted, replaced, and a failed conversion's partial file removed there; forwardSlashes keeps the trail
//     byte 0x5C of a double-byte character (code page 932) and turns it into '/' in code page 1252
//   - two conversions one after the other, two at once from two threads, numThreads (and the
//     caller's OpenMP setting restored), piw::runCli twice in one process
//   - metadata (A-10): every /DataSetInfo attribute with the defaults (names "Channel c", R/G/B,
//     no wavelengths, 1 s apart from the first input's modification time), with the options
//     (names, colors, wavelengths, start time, interval), from "<n>msecAbs" stamps in the file
//     names; the same options as command-line flags, or given to writeVolumes with the same data,
//     give the same file; writeVolumes without a start time takes the current time; bad metadata
//     options are refused before any output; imsmeta.h's time and color helpers
//   - piw::writeVolumes and the read-back (piw::imsInfo, piw::imsDataset, piw::readIms): uint8,
//     uint16, uint32 and float32 volumes of odd sizes, one plane and smaller than a block read
//     back equal to the source at every level (and equal to tests/imsutil.h's independent
//     decoder); imsDataset gives imsInfo's size and type at every level; the same data in other
//     memory layouts ((z, y, x) C order, z fastest, gaps) and with other block sizes gives the
//     same file (CRCs, histograms, attributes, thumbnail); writeVolumes equals convert of Zarrs of
//     the same data (2 channels x 2 time points); level 1 is the 2x2x2 mean; region reads into
//     strided outputs; error returns; without a block size 64 voxels an axis, and up to 256 for uint8 and
//     uint16 that ImarisWriter writes: the same file as with blocks of 64
//   - xOnImarisX: the image's x on Imaris X, for Zarr and TIFF, equals writeVolumes of the
//     transposed data
//   - bounding boxes on TIFF input (-B, through the API and the executable, whole and with -C)
//     give the cropped input, the same file as on a Zarr of the same data
//   - inputAxes ZYX: a C-order (z, y, x) Zarr gives the file of the (y, x, z) Zarr of the same
//     image (with xOnImarisX, -C and a box too); TIFF input refuses it
//   - ImageJ stacks (written here byte by byte): one uncompressed directory with an ImageJ description and
//     images=N, followed by N slices (the layout cpp-tiff's ImageJ reader reads), converts as N slices -- whole and
//     with -C slabs that split it, with 1 thread and 4, through piw::convert, the executable and (Linux, macOS) the
//     cluster steps -- its voxels the stack's and its file the one of the same slices in N directories (the slabs: 16
//     slices with blocks of 32 x 32 x 16, each read with a slice range); a file of N directories whose ImageJ
//     description says another count, and a compressed (PackBits) one-slice file whose description says N, keep their
//     directory count (N; 1)
//   - values that ImarisWriter's adaptive histogram never took in (third_party/imariswriter/README.md, "A histogram that
//     never ended"): a float32 Zarr with one +inf, a uint32 one of 16777216 with one 16777215, a float32 one of 1 with
//     one 0.99999994 convert with piw::convert; the voxels are the source's, and at every level the histogram counts
//     every voxel, its limits are finite, and so is the ColorRange; the same for a -inf, a NaN as the first voxel, one
//     3e35, the no-data values -3.4e38 and 3.4e38, and only NaN, whose limits were nan or inf; and the ColorRange of
//     constant images: their value, on both sides of int32's limits and far beyond them; and 2 time points
//     with a 3e35 each, whose limits are too far apart for a bin's position to be finite
//   - uint32 values up to 4294967295, whose averages round to 2^32 (tests/uint32max.h): every level's voxels and
//     histogram, and the ColorRange, for a Zarr converted whole and in blocks; and float32 values of 1e10, 3e30, +inf,
//     -inf and NaN, whose averages no such limit touches: every level's voxels
//   - float32 images with small values (a bead of 0..1, 0..1e-4, a PSF of sum 1, -0.5..0.5, a mask, 2 time points, ...):
//     the ColorRange is, within 1 % of the values' range, the one the same image times a power of two of 16384 or more
//     gets (the bins are then the same, and the cut to a whole number does not count), it and the histogram limits have
//     at least 4 significant digits of their range and no decimals more, and the thumbnail shows the bead; a ColorRange
//     of 10 or more ends at a whole number and has 3 decimals
//   usage: apiTest <path-to-parallelimariswriter> [workdir]
//          apiTest --tiff <file.tif> <workdir> [bx,by,bz]   (timing: writeVolumes of a TIFF from
//          its (y, x, z) buffer and from a (z, y, x) C-contiguous copy; the files are left there)
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#ifdef _WIN32
#include <direct.h>   // _wrmdir
#endif
#include <iterator>
#include <limits>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>
#ifndef _WIN32
#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#endif

#include <sys/stat.h>
#include <ctime>
#include <omp.h>
#include "parallelimariswriter.h"
#include "parallel.h"             // src/: the cluster steps (imageJTests)
#include "imsmeta.h"             // src/: the metadata helpers both conversion paths use
#include "piwfile.h"             // src/: the Windows moves and removes that wait for other programs' handles
#include "uint32max.h"           // uint32 volumes up to 4294967295, float32 ones past them, and their pyramids
#ifndef _WIN32
#include "filesizelimit.h"
#endif
#include "imsutil.h"             // independent .ims decoder (imsReadVolume), imsCheckDataSetInfo, imsCompare
#include "helperfunctions.h"     // cpp-tiff's (getTiffInfo): its folder comes first
#include "parallelreadtiff.h"    // cpp-tiff
#include "parallelwritetiff.h"
#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"
#include "hdf5.h"                // core HDF5 (statically linked)
#include "bpImageConverterInterfaceC.h"   // ImarisWriter's C interface (destroyTests)
#include "bpThreadPool.h"                 // ImarisWriter's thread pool (destroyTests)

namespace fs = std::filesystem;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    std::printf("  %s: %s\n", ok ? "ok" : "FAIL", what.c_str());
    std::fflush(stdout);
    if(!ok) ++gFailures;
}

static std::string native(const fs::path& p){ return fs::path(p).make_preferred().string(); }
// A path as PIW builds it from a folder: on Windows with '/' in place of every '\' (piwfile.h's joinPath).
static std::string slashed(std::string p){
#ifdef _WIN32
    std::replace(p.begin(), p.end(), '\\', '/');
#endif
    return p;
}

// --- inputs ---

static std::vector<uint16_t> makeVolume(uint64_t X, uint64_t Y, uint64_t Z, int seed){
    std::vector<uint16_t> buf(X*Y*Z);
    // value varies in all three axes so any transpose/offset error corrupts it
    for(uint64_t z=0; z<Z; z++)
      for(uint64_t y=0; y<Y; y++)
        for(uint64_t x=0; x<X; x++)
          buf[x + y*X + z*X*Y] = (uint16_t)((x*7 + y*13 + z*17 + seed*137) % 4096 + 1);
    return buf;
}

// A Zarr of buf (X fastest: dims 0, 1, 2 = X, Y, Z).
template<typename T>
static void writeZarrBuffer(const fs::path& path, std::vector<T> buf, uint64_t X, uint64_t Y, uint64_t Z, const char* dtype = "<u2"){
    std::vector<uint64_t> shape={X,Y,Z}, chunks={32,32,32};   // 32^3 so -C 32,32,32 splits every axis
    zarr Zw;
    Zw.set_fileName(path.string());
    Zw.set_cname("zstd"); Zw.set_clevel(5); Zw.set_order("F");
    Zw.set_chunks(chunks); Zw.set_dimension_separator("."); Zw.set_dtype(dtype); Zw.set_shape(shape);
    Zw.write_zarray();
    Zw.set_chunkInfo({0,0,0}, shape);
    if(parallelWriteZarr(Zw, buf.data(), {0,0,0}, shape, shape, sizeof(T)*8, false, false, false)){
        std::fprintf(stderr,"Zarr write failed: %s\n", Zw.get_errString().c_str()); std::exit(1); }
}

static void writeZarr(const fs::path& path, uint64_t X, uint64_t Y, uint64_t Z, int seed){
    writeZarrBuffer(path, makeVolume(X, Y, Z, seed), X, Y, Z);
}

static void writeTiff(const fs::path& path, uint64_t X, uint64_t Y, uint64_t Z, int seed){
    std::vector<uint16_t> buf = makeVolume(X, Y, Z, seed);
    if(writeTiffParallelWrapper(X,Y,Z,path.string().c_str(), buf.data(),16,0,8,"w",false,std::string("none"),1)){
        std::fprintf(stderr,"TIFF write failed\n"); std::exit(1); }
}

// --- the executable ---

static int exitStatus(int rc){
#ifdef _WIN32
    return rc;
#else
    if(rc == -1) return -1;
    if(WIFEXITED(rc)) return WEXITSTATUS(rc);
    return 128 + WTERMSIG(rc);   // died from a signal
#endif
}

// Runs the executable with args, its output going to log; returns its exit status.
static int runExe(const std::string& exe, const std::string& args, const fs::path& log){
    std::string cmd = "\"" + native(exe) + "\" " + args + " > \"" + native(log) + "\" 2>&1";
#ifdef _WIN32
    cmd = "\"" + cmd + "\"";   // cmd.exe needs the whole thing re-quoted (see roundtrip.cpp)
#endif
    std::printf("  $ %s\n", cmd.c_str()); std::fflush(stdout);
    return exitStatus(std::system(cmd.c_str()));
}

static std::string readText(const fs::path& p){
    std::ifstream in(p);
    return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

// --- .ims comparison: raw compressed chunks of every Data dataset (all resolution levels,
// time points and channels) + per-channel DataSetInfo; as tests/paralleltest.cpp ---

static bool sameData(const fs::path& fa, const fs::path& fb){
    H5Eset_auto2(H5E_DEFAULT, NULL, NULL);
    hid_t a = H5Fopen(fa.string().c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    hid_t b = H5Fopen(fb.string().c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    if(a < 0 || b < 0){
        std::printf("  cannot open %s or %s\n", fa.string().c_str(), fb.string().c_str());
        if(a >= 0) H5Fclose(a);
        if(b >= 0) H5Fclose(b);
        return false;
    }
    bool ok = true; int ndsets = 0; long nchunks = 0;
    for(int r=0; ok; ++r){
        bool foundLevel = false;
        for(int t=0; ok; ++t){
            bool foundTp = false;
            for(int c=0; ok; ++c){
                char path[512];
                std::snprintf(path, sizeof(path), "/DataSet/ResolutionLevel %d/TimePoint %d/Channel %d/Data", r, t, c);
                hid_t da = H5Dopen2(a, path, H5P_DEFAULT);
                if(da < 0) break;                 // no more channels here
                foundLevel = foundTp = true; ++ndsets;
                hid_t db = H5Dopen2(b, path, H5P_DEFAULT);
                if(db < 0){ std::printf("  DIFFERS: %s missing in second file\n", path); ok=false; H5Dclose(da); break; }
                hid_t sa = H5Dget_space(da), sb = H5Dget_space(db);
                hsize_t nch = 0, nchb = 0; H5Dget_num_chunks(da, sa, &nch); H5Dget_num_chunks(db, sb, &nchb);
                if(nch != nchb){ std::printf("  DIFFERS: %s chunk count %llu vs %llu\n", path,
                    (unsigned long long)nch, (unsigned long long)nchb); ok=false; }
                for(hsize_t i=0; i<nch && ok; ++i){
                    hsize_t off[8]; unsigned fma; haddr_t addra; hsize_t sza;
                    H5Dget_chunk_info(da, sa, i, off, &fma, &addra, &sza);
                    hsize_t szb; unsigned fmb; haddr_t addrb;
                    if(H5Dget_chunk_info_by_coord(db, off, &fmb, &addrb, &szb) < 0 || szb != sza){
                        std::printf("  DIFFERS: %s chunk %llu size/coord\n", path, (unsigned long long)i); ok=false; break;
                    }
                    std::vector<char> ba(sza), bb(szb); unsigned fm;
                    if(piwReadRawChunk(da, off, &fm, ba.data(), ba.size()) < 0 || piwReadRawChunk(db, off, &fm, bb.data(), bb.size()) < 0){
                        std::printf("  DIFFERS: %s chunk %llu cannot be read\n", path, (unsigned long long)i); ok=false; break;
                    }
                    if(ba != bb){ std::printf("  DIFFERS: %s chunk %llu bytes\n", path, (unsigned long long)i); ok=false; break; }
                    ++nchunks;
                }
                H5Sclose(sa); H5Sclose(sb); H5Dclose(da); H5Dclose(db);
            }
            if(!foundTp) break;
        }
        if(!foundLevel) break;
    }
    H5Fclose(a); H5Fclose(b);
    if(ok) std::printf("  identical data (%d Data dsets, %ld chunks)\n", ndsets, nchunks);
    return ok && ndsets > 0;
}

// .ims string attributes are a 1-D array of H5T_C_S1 (size-1) elements (no NUL).
static std::string readStrAttr(hid_t grp, const char* name){
    if(H5Aexists(grp, name) <= 0) return "<absent>";
    hid_t at = H5Aopen(grp, name, H5P_DEFAULT);
    hid_t tp = H5Aget_type(at); hid_t sp = H5Aget_space(at);
    hssize_t n = H5Sget_simple_extent_npoints(sp); if(n < 0) n = 0;
    size_t bytes = (size_t)n * H5Tget_size(tp);
    std::vector<char> buf(bytes + 1, 0);
    H5Aread(at, tp, buf.data());
    H5Sclose(sp); H5Tclose(tp); H5Aclose(at);
    return std::string(buf.data(), bytes);
}

static bool sameChannelInfo(const fs::path& fa, const fs::path& fb){
    hid_t a = H5Fopen(fa.string().c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    hid_t b = H5Fopen(fb.string().c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    if(a < 0 || b < 0){
        if(a >= 0) H5Fclose(a);
        if(b >= 0) H5Fclose(b);
        return false;
    }
    static const char* KEYS[] = {"Name","Description","ColorMode","Color","ColorRange",
        "ColorOpacity","GammaCorrection","LSMEmissionWavelength","OtherChannelParameter"};
    bool ok = true; int c = 0;
    for(;;){
        std::string g = "/DataSetInfo/Channel " + std::to_string(c);
        htri_t ea = H5Lexists(a, g.c_str(), H5P_DEFAULT), eb = H5Lexists(b, g.c_str(), H5P_DEFAULT);
        if(ea <= 0 && eb <= 0) break;
        if(ea <= 0 || eb <= 0){ std::printf("  DIFFERS: Channel %d present in only one file\n", c); ok=false; break; }
        hid_t ga = H5Gopen2(a, g.c_str(), H5P_DEFAULT), gb = H5Gopen2(b, g.c_str(), H5P_DEFAULT);
        for(const char* k : KEYS){
            std::string va = readStrAttr(ga, k), vb = readStrAttr(gb, k);
            if(va != vb){ std::printf("  DIFFERS: Channel %d %s: %s vs %s\n", c, k, va.c_str(), vb.c_str()); ok=false; }
        }
        H5Gclose(ga); H5Gclose(gb); ++c;
    }
    H5Fclose(a); H5Fclose(b);
    return ok && c > 0;
}

static bool sameIms(const fs::path& fa, const fs::path& fb){
    return sameData(fa, fb) && sameChannelInfo(fa, fb);
}

// --- piw::convert with recording callbacks ---

struct Recorder {
    std::mutex mutex;
    std::vector<float> progress;
    std::string text;
    std::atomic<int> polls{0};
    int cancelOnPoll = 0;            // 0: never
};
static void onMessage(const char* text, void* user){
    Recorder* r = (Recorder*)user; std::lock_guard<std::mutex> lock(r->mutex); r->text += text;
}
static void onProgress(float fraction, unsigned long long, void* user){
    Recorder* r = (Recorder*)user; std::lock_guard<std::mutex> lock(r->mutex); r->progress.push_back(fraction);
}
static int onCancel(void* user){
    Recorder* r = (Recorder*)user; int n = ++r->polls; return r->cancelOnPoll > 0 && n >= r->cancelOnPoll;
}

static piw::Callbacks callbacksFor(Recorder& r){
    piw::Callbacks cb;
    cb.message = onMessage; cb.progress = onProgress; cb.cancel = onCancel; cb.user = &r;
    return cb;
}

// names: the channel names (the executable names the channels after their -P patterns).
static piw::ConvertOptions optionsFor(const std::string& reader, const std::vector<std::vector<std::string>>& files,
                                      const fs::path& out, const std::string& processBlock,
                                      const std::vector<std::string>& names = std::vector<std::string>()){
    piw::ConvertOptions o;
    o.reader = reader;
    o.files = files;
    o.channelNames = names;
    o.outputFile = native(out);
    o.voxelSize[0] = o.voxelSize[1] = o.voxelSize[2] = 1.0f;   // the executable runs with -v 1,1,1
    if(!processBlock.empty()){
        o.hasProcessBlock = true;
        std::sscanf(processBlock.c_str(), "%llu,%llu,%llu", (unsigned long long*)&o.processBlock[0],
                    (unsigned long long*)&o.processBlock[1], (unsigned long long*)&o.processBlock[2]);
    }
    return o;
}

static std::vector<std::vector<std::string>> findFiles(const fs::path& dir, const std::vector<std::string>& patterns){
    std::vector<std::vector<std::string>> files;
    piw::Status s = piw::findInputFiles({native(dir)}, patterns, files);
    if(!s.ok()){ std::printf("  findInputFiles failed: %s\n", s.message.c_str()); ++gFailures; }
    return files;
}

static bool progressOk(const Recorder& r){
    if(r.progress.empty()) return false;
    for(size_t i = 1; i < r.progress.size(); ++i) if(r.progress[i] < r.progress[i-1]) return false;
    return r.progress.back() == 1.0f;
}

// The end of a conversion's messages: "Finishing the file", "Checking the written file" (only with
// verify) and "Renaming to <file>", each once, in that order, after every other line.
static bool endsWithFinishLines(const std::string& text, const std::string& file, bool verify){
    const std::string want = std::string("Finishing the file\n") + (verify ? "Checking the written file\n" : "") + "Renaming to " + file + "\n";
    return text.size() >= want.size() && text.compare(text.size() - want.size(), want.size(), want) == 0 &&
           text.find("Finishing the file") == text.size() - want.size();
}

static size_t countLines(const std::string& text, const std::string& prefix){
    size_t n = 0, pos = 0;
    while((pos = text.find(prefix, pos)) != std::string::npos){ if(pos == 0 || text[pos-1] == '\n') ++n; pos += prefix.size(); }
    return n;
}

// --- in-memory volumes (piw::writeVolumes) and read-back (piw::imsInfo, piw::readIms) ---

template<typename T> static piw::DataType typeOf();
template<> piw::DataType typeOf<uint8_t>(){ return piw::DataType::UInt8; }
template<> piw::DataType typeOf<uint16_t>(){ return piw::DataType::UInt16; }
template<> piw::DataType typeOf<uint32_t>(){ return piw::DataType::UInt32; }
template<> piw::DataType typeOf<float>(){ return piw::DataType::Float32; }
template<typename T> static const char* typeName(){
    return std::is_same<T, uint8_t>::value ? "uint8" : std::is_same<T, uint16_t>::value ? "uint16" :
           std::is_same<T, uint32_t>::value ? "uint32" : "float32";
}

// A value that differs along every axis (uint32 well above 65535, float with a fraction).
template<typename T> static T sample(uint64_t x, uint64_t y, uint64_t z, int seed){
    const uint64_t k = x*7 + y*13 + z*17 + (uint64_t)seed*137;
    if(std::is_same<T, uint8_t>::value) return (T)(k % 251 + 1);
    if(std::is_same<T, uint16_t>::value) return (T)(k % 4096 + 1);
    if(std::is_same<T, uint32_t>::value) return (T)(70000 + (x*7919 + y*104729 + z*1299709 + (uint64_t)seed*15485863) % 100000);
    return (T)((float)(k % 4096) * 0.25f + 0.5f);
}

struct Dims { uint64_t x, y, z; uint64_t n() const { return x*y*z; } };

// X fastest (the layout of the readers' buffers).
template<typename T> static std::vector<T> makeTyped(const Dims& d, int seed){
    std::vector<T> v(d.n());
    for(uint64_t z = 0; z < d.z; z++)
        for(uint64_t y = 0; y < d.y; y++)
            for(uint64_t x = 0; x < d.x; x++) v[x + y*d.x + z*d.x*d.y] = sample<T>(x, y, z, seed);
    return v;
}

// The same voxels in a buffer with element strides s along X, Y, Z (gaps hold a marker value).
template<typename T> static std::vector<T> relayout(const std::vector<T>& v, const Dims& d, const int64_t s[3]){
    std::vector<T> out((size_t)((d.x - 1)*s[0] + (d.y - 1)*s[1] + (d.z - 1)*s[2] + 1), (T)77);
    for(uint64_t z = 0; z < d.z; z++)
        for(uint64_t y = 0; y < d.y; y++)
            for(uint64_t x = 0; x < d.x; x++) out[x*s[0] + y*s[1] + z*s[2]] = v[x + y*d.x + z*d.x*d.y];
    return out;
}

// The start time of every writeVolumes call here and of the conversions they are compared with
// (without one, writeVolumes takes the current time and a conversion its first input's).
static const char* const kStartTime = "2021-03-04 05:06:07";

static piw::WriteOptions writeOptions(const fs::path& out, piw::DataType type, const Dims& d, unsigned channels = 1,
                                      unsigned timepoints = 1){
    piw::WriteOptions o;
    o.startTime = kStartTime;
    o.outputFile = native(out);
    o.dataType = type;
    o.size[0] = d.x; o.size[1] = d.y; o.size[2] = d.z;
    o.channels = channels; o.timepoints = timepoints;
    o.voxelSize[0] = 0.5f; o.voxelSize[1] = 0.25f; o.voxelSize[2] = 2.0f;
    return o;
}

template<typename T> static piw::Status writeOne(const fs::path& out, const Dims& d, const T* data, const int64_t s[3],
                                                 const uint64_t* block = nullptr, Recorder* rec = nullptr){
    piw::WriteOptions o = writeOptions(out, typeOf<T>(), d);
    if(block){ o.hasBlockSize = true; for(int i = 0; i < 3; ++i) o.blockSize[i] = block[i]; }
    piw::Volume v; v.data = data; v.stride[0] = s[0]; v.stride[1] = s[1]; v.stride[2] = s[2];
    Recorder local;
    return piw::writeVolumes(o, {v}, callbacksFor(rec ? *rec : local));
}

static piw::ImsInfo infoOf(const fs::path& f, bool checksums = true){
    piw::ImsInfo info;
    const piw::Status s = piw::imsInfo(native(f), info, checksums);
    if(!s.ok()){ std::printf("  imsInfo(%s) failed: %s\n", f.string().c_str(), s.message.c_str()); ++gFailures; }
    return info;
}

// ImarisWriter's histograms of 32-bit samples (uint32, float32) are adaptive: their bin range grows
// as the values arrive. At resolution levels 1 and up ImarisWriter's values arrive in the order its
// resampling threads finish, so the same data can give bins shifted by one (other HistogramMin/Max; 12
// and 7 of 200 writes of one 130x70x67 volume); the direct engine's order is fixed but for -C. Only their
// presence is compared below (that each level has its HistogramMin/Max); level 0, and every level of uint8 and uint16 (exact bins), are compared.
static bool isLowerLevelHistogramAttribute(const std::string& key){
    const std::string prefix = "/DataSet/ResolutionLevel ";
    if(key.compare(0, prefix.size(), prefix) != 0 || key.compare(prefix.size(), 2, "0/") == 0) return false;
    const size_t slash = key.rfind('/');
    return key.compare(slash + 1, 9, "Histogram") == 0;
}

// Everything imsInfo reports, compared; why names the first difference.
static bool sameInfo(const piw::ImsInfo& a, const piw::ImsInfo& b, std::string& why){
    auto differ = [&](const std::string& what){ why = what; return false; };
    for(int i = 0; i < 3; ++i){
        if(a.size[i] != b.size[i]) return differ("size");
        if(a.extentMin[i] != b.extentMin[i] || a.extentMax[i] != b.extentMax[i]) return differ("extents");
    }
    if(a.channels != b.channels || a.timepoints != b.timepoints || a.levels != b.levels) return differ("channels/time points/levels");
    if(a.dataType != b.dataType) return differ("data type");
    if(a.thumbnailCrc != b.thumbnailCrc) return differ("thumbnail CRC");
    if(a.channelNames != b.channelNames || a.channelColors != b.channelColors || a.timePoints != b.timePoints) return differ("channel names/colors/time points");
    if(a.datasets.size() != b.datasets.size()) return differ("dataset count");
    if(a.datasets.empty()) return differ("no datasets");
    const bool lowerHistograms = a.dataType != piw::DataType::UInt32 && a.dataType != piw::DataType::Float32;
    for(size_t i = 0; i < a.datasets.size(); ++i){
        const piw::ImsDataset &x = a.datasets[i], &y = b.datasets[i];
        const std::string at = " of level " + std::to_string(x.level) + " time point " + std::to_string(x.timepoint) +
                               " channel " + std::to_string(x.channel);
        if(x.level != y.level || x.timepoint != y.timepoint || x.channel != y.channel) return differ("dataset order");
        for(int k = 0; k < 3; ++k) if(x.size[k] != y.size[k] || x.chunk[k] != y.chunk[k]) return differ("size/chunk" + at);
        if(x.chunks != y.chunks) return differ("chunk count" + at);
        if(x.crc != y.crc) return differ("data CRC" + at);
        if((x.level == 0 || lowerHistograms) && x.histogramCrc != y.histogramCrc) return differ("histogram/attribute CRC" + at);
    }
    auto compared = [&](const std::vector<std::pair<std::string, std::string>>& in){
        std::vector<std::pair<std::string, std::string>> out = in;
        if(!lowerHistograms) for(auto& kv : out) if(isLowerLevelHistogramAttribute(kv.first)) kv.second = "(present)";
        return out;
    };
    const std::vector<std::pair<std::string, std::string>> aa = compared(a.attributes), ba = compared(b.attributes);
    if(aa.size() != ba.size()) return differ("attribute count " + std::to_string(aa.size()) + " vs " + std::to_string(ba.size()));
    for(size_t i = 0; i < aa.size(); ++i)
        if(aa[i] != ba[i])
            return differ("attribute " + aa[i].first + "=\"" + aa[i].second + "\" vs " + ba[i].first + "=\"" + ba[i].second + "\"");
    return true;
}

static void checkSameInfo(const fs::path& a, const fs::path& b, const std::string& what){
    std::string why;
    const bool same = sameInfo(infoOf(a), infoOf(b), why);
    check(same, what + (same ? "" : " (differs: " + why + ")"));
}

// Reads one whole dataset with readIms, X fastest.
template<typename T> static bool readWhole(const fs::path& f, unsigned level, const Dims& d, std::vector<T>& out,
                                           unsigned t = 0, unsigned c = 0){
    out.assign(d.n(), (T)0);
    const uint64_t start[3] = {0, 0, 0}, end[3] = {d.x, d.y, d.z};
    const int64_t stride[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
    const piw::Status s = piw::readIms(native(f), level, t, c, start, end, typeOf<T>(), out.data(), stride);
    if(!s.ok()) std::printf("  readIms failed: %s\n", s.message.c_str());
    return s.ok();
}

// The mean of each 2x2x2 box (along the axes that halved) as ImarisWriter computes it.
template<typename T> static std::vector<T> boxMean(const std::vector<T>& v, const Dims& d, const uint64_t st[3], const Dims& lo){
    std::vector<T> out(lo.n());
    for(uint64_t z = 0; z < lo.z; z++)
        for(uint64_t y = 0; y < lo.y; y++)
            for(uint64_t x = 0; x < lo.x; x++){
                float sum = 0;
                for(uint64_t dz = 0; dz < st[2]; dz++)
                    for(uint64_t dy = 0; dy < st[1]; dy++)
                        for(uint64_t dx = 0; dx < st[0]; dx++)
                            sum += (float)v[(x*st[0] + dx) + (y*st[1] + dy)*d.x + (z*st[2] + dz)*d.x*d.y];
                sum /= (float)(st[0]*st[1]*st[2]);
                out[x + y*lo.x + z*lo.x*lo.y] = (T)sum;
            }
    return out;
}

// One type and size: write from an X-fastest buffer, read back every level (equal to the source
// at level 0 and to imsutil's decoder at every level); then other layouts and block sizes.
template<typename T> static void volumeRoundTrip(const fs::path& work, const Dims& d, bool layouts){
    const std::string tag = std::string(typeName<T>()) + "_" + std::to_string(d.x) + "x" + std::to_string(d.y) + "x" + std::to_string(d.z);
    std::printf("[volumes %s]\n", tag.c_str());
    const std::vector<T> v = makeTyped<T>(d, 3);
    const int64_t xFast[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
    const fs::path a = work/("vol_" + tag + ".ims");
    Recorder rec;
    piw::Status s = writeOne<T>(a, d, v.data(), xFast, nullptr, &rec);
    check(s.ok() && progressOk(rec), "writeVolumes ok, progress ends at 1 (" + s.message + ")");
    if(!s.ok()) return;
    check(countLines(rec.text, "Current Volume: ") == 1 && countLines(rec.text, "Voxel Sizes: 0.500000,0.250000,2.000000") == 1,
          "messages: block and voxel sizes, one Current Volume line");
    const piw::ImsInfo info = infoOf(a);
    check(info.size[0] == d.x && info.size[1] == d.y && info.size[2] == d.z && info.channels == 1 && info.timepoints == 1 &&
          info.dataType == typeOf<T>() && info.levels >= 1 && info.datasets.size() == info.levels,
          "imsInfo: size, one channel and time point, type, " + std::to_string(info.levels) + " levels");
    check(std::fabs(info.extentMax[0] - 0.5*d.x) < 1e-4 && std::fabs(info.extentMax[1] - 0.25*d.y) < 1e-4 &&
          std::fabs(info.extentMax[2] - 2.0*d.z) < 1e-4 && info.extentMin[0] == 0 &&
          std::fabs(info.voxelSize[0] - 0.5f) < 1e-6 && std::fabs(info.voxelSize[2] - 2.0f) < 1e-6,
          "imsInfo: extents and voxel sizes");
    bool levelsOk = true;
    for(const piw::ImsDataset& ds : info.datasets){
        std::vector<T> back;
        const Dims ld = {ds.size[0], ds.size[1], ds.size[2]};
        if(!readWhole(a, ds.level, ld, back)){ levelsOk = false; break; }
        if(ds.level == 0 && back != v){ levelsOk = false; std::printf("  level 0 differs from the source\n"); }
        ImsVolumeInfo vi;
        const std::vector<uint8_t> ref = imsReadVolume(a, (int)ds.level, 0, 0, vi);
        if(!vi.error.empty() || ref.size() != back.size()*sizeof(T) || std::memcmp(ref.data(), back.data(), ref.size()) != 0){
            levelsOk = false; std::printf("  level %u differs from imsReadVolume (%s)\n", ds.level, vi.error.c_str());
        }
    }
    check(levelsOk, "readIms: level 0 equals the source; every level equals imsReadVolume");
    bool datasetsOk = true;
    for(const piw::ImsDataset& ds : info.datasets){
        uint64_t size[3] = {0, 0, 0};
        piw::DataType type = piw::DataType::UInt8;
        const piw::Status ss = piw::imsDataset(native(a), ds.level, 0, 0, size, type);
        datasetsOk = datasetsOk && ss.ok() && type == typeOf<T>() && size[0] == ds.size[0] && size[1] == ds.size[1] &&
                     size[2] == ds.size[2];
    }
    check(datasetsOk, "imsDataset: the size and type imsInfo gives, at every level");
    if(!layouts) return;

    // The same voxels in other layouts: the file does not change.
    const int64_t yFast[3] = {(int64_t)d.y, 1, (int64_t)(d.x*d.y)};        // a (z, y, x) C-contiguous array
    const int64_t zFast[3] = {(int64_t)d.z, (int64_t)(d.x*d.z), 1};
    const int64_t gaps[3] = {2, (int64_t)(2*d.x + 3), (int64_t)((2*d.x + 3)*d.y + 5)};
    const struct { const char* name; const int64_t* s; } views[] = {{"(z, y, x) C-contiguous", yFast}, {"z fastest", zFast},
                                                                    {"with gaps", gaps}};
    for(const auto& view : views){
        const std::vector<T> buf = relayout(v, d, view.s);
        const fs::path b = work/("vol_" + tag + "_" + std::to_string(view.s[0]) + ".ims");
        s = writeOne<T>(b, d, buf.data(), view.s);
        check(s.ok(), std::string("writeVolumes ") + view.name + " (" + s.message + ")");
        if(s.ok()) checkSameInfo(a, b, std::string(view.name) + " layout: the same file");
    }
    // Other block sizes (the pieces handed to the writer): the same file. 256x256x64 of uint16 is
    // 8 MiB, which takes the threaded fill.
    const uint64_t blocks[][3] = {{32, 16, 8}, {256, 256, 64}};
    for(const auto& bl : blocks){
        const fs::path b = work/("vol_" + tag + "_b" + std::to_string(bl[0]) + ".ims");
        const std::vector<T> buf = relayout(v, d, yFast);
        s = writeOne<T>(b, d, buf.data(), yFast, bl);
        check(s.ok(), "writeVolumes block " + std::to_string(bl[0]) + "," + std::to_string(bl[1]) + "," + std::to_string(bl[2]));
        if(s.ok()) checkSameInfo(a, b, "block " + std::to_string(bl[0]) + "," + std::to_string(bl[1]) + "," + std::to_string(bl[2]) +
                                       " from the (z, y, x) layout: the same file");
        s = writeOne<T>(b, d, v.data(), xFast, bl);
        if(s.ok()) checkSameInfo(a, b, "block " + std::to_string(bl[0]) + "," + std::to_string(bl[1]) + "," + std::to_string(bl[2]) +
                                       " from the X-fastest layout: the same file");
    }
}

static void testVolumes(const fs::path& work, const fs::path& mdir){
    volumeRoundTrip<uint8_t>(work, {37, 23, 11}, false);
    volumeRoundTrip<uint8_t>(work, {130, 70, 67}, true);
    volumeRoundTrip<uint16_t>(work, {37, 23, 11}, false);
    volumeRoundTrip<uint16_t>(work, {50, 40, 1}, false);
    volumeRoundTrip<uint16_t>(work, {130, 70, 67}, true);
    volumeRoundTrip<uint32_t>(work, {37, 23, 11}, false);
    volumeRoundTrip<uint32_t>(work, {130, 70, 67}, true);
    volumeRoundTrip<float>(work, {50, 40, 1}, false);
    volumeRoundTrip<float>(work, {130, 70, 67}, true);

    // writeVolumes equals convert of Zarrs holding the same data: 2 channels x 2 time points.
    std::printf("[volumes vs convert, 2 channels x 2 time points]\n");
    {
        const Dims d = {149, 129, 101};
        std::vector<std::vector<uint16_t>> data;
        std::vector<piw::Volume> volumes;
        for(int c = 0; c < 2; ++c)
            for(int t = 0; t < 2; ++t) data.push_back(makeVolume(d.x, d.y, d.z, 2*c + t));   // as the multi Zarrs
        for(const auto& v : data){
            piw::Volume vol; vol.data = v.data(); vol.stride[0] = 1; vol.stride[1] = (int64_t)d.x; vol.stride[2] = (int64_t)(d.x*d.y);
            volumes.push_back(vol);
        }
        piw::WriteOptions o = writeOptions(work/"vol_multi.ims", piw::DataType::UInt16, d, 2, 2);
        o.voxelSize[0] = o.voxelSize[1] = o.voxelSize[2] = 1.0f;
        Recorder rec;
        piw::Status s = piw::writeVolumes(o, volumes, callbacksFor(rec));
        check(s.ok(), "writeVolumes 2 x 2 (" + s.message + ")");
        const fs::path conv = work/"vol_multi_convert.ims";
        piw::ConvertOptions co = optionsFor("zarr", findFiles(mdir, {"CamA", "CamB"}), conv, "");
        co.startTime = kStartTime;
        s = piw::convert(co, callbacksFor(rec));
        check(s.ok(), "convert of the Zarrs (" + s.message + ")");
        checkSameInfo(conv, work/"vol_multi.ims", "writeVolumes equals convert (CRCs, histograms, every attribute, thumbnail)");
        check(sameIms(conv, work/"vol_multi.ims"), "writeVolumes equals convert (raw chunks and channel info, as the executable test)");
        const piw::ImsInfo info = infoOf(work/"vol_multi.ims");
        bool readOk = info.channels == 2 && info.timepoints == 2 && info.channelNames.size() == 2 &&
                      info.channelNames[0] == "Channel 0" && info.timePoints.size() == 2 &&
                      info.timePoints[0] == kStartTime && info.timePoints[1] == "2021-03-04 05:06:08";
        for(int c = 0; c < 2 && readOk; ++c)
            for(int t = 0; t < 2 && readOk; ++t){
                std::vector<uint16_t> back;
                readOk = readWhole(work/"vol_multi.ims", 0, d, back, t, c) && back == data[2*c + t];
            }
        check(readOk, "imsInfo channels, names, time points; readIms of every (channel, time point) equals its source");
        bool hasAttr = false;
        for(const auto& kv : info.attributes) if(kv.first == "/DataSetInfo/Image/X" && kv.second == "149") hasAttr = true;
        check(hasAttr && info.attributes.size() > 40, "imsInfo attributes include /DataSetInfo/Image/X = 149 (" +
              std::to_string(info.attributes.size()) + " attributes)");
    }

    // Level 1 is the 2x2x2 mean (float sum / 8, truncated); a region read into a strided output.
    std::printf("[read-back: level 1, regions]\n");
    {
        const Dims d = {128, 128, 64};
        const std::vector<uint16_t> v = makeTyped<uint16_t>(d, 5);
        const int64_t xFast[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
        const fs::path f = work/"vol_levels.ims";
        check(writeOne<uint16_t>(f, d, v.data(), xFast).ok(), "writeVolumes 128x128x64");
        const piw::ImsInfo info = infoOf(f);
        check(info.levels >= 2, "at least 2 levels (" + std::to_string(info.levels) + ")");
        if(info.levels >= 2){
            const piw::ImsDataset& l1 = info.datasets[1];
            const Dims lo = {l1.size[0], l1.size[1], l1.size[2]};
            uint64_t st[3] = {d.x/lo.x, d.y/lo.y, d.z/lo.z};
            check(l1.level == 1 && st[0] == 2 && st[1] == 2 && st[2] == 2, "level 1 halves every axis (" +
                  std::to_string(lo.x) + "x" + std::to_string(lo.y) + "x" + std::to_string(lo.z) + ")");
            std::vector<uint16_t> back;
            check(readWhole(f, 1, lo, back) && back == boxMean(v, d, st, lo), "level 1 equals the 2x2x2 mean of level 0");
        }
        // region [10, 50) x [5, 30) x [20, 60) into a (z, y, x) C-ordered output with a gap per row
        const uint64_t start[3] = {10, 5, 20}, end[3] = {50, 30, 60};
        const uint64_t n[3] = {end[0] - start[0], end[1] - start[1], end[2] - start[2]};
        const int64_t stride[3] = {(int64_t)n[1] + 1, 1, (int64_t)((n[1] + 1)*n[0])};
        std::vector<uint16_t> out((size_t)(stride[2]*n[2]), 0);
        const piw::Status s = piw::readIms(native(f), 0, 0, 0, start, end, piw::DataType::UInt16, out.data(), stride, 3);
        bool same = s.ok();
        for(uint64_t z = 0; z < n[2] && same; ++z)
            for(uint64_t y = 0; y < n[1] && same; ++y)
                for(uint64_t x = 0; x < n[0] && same; ++x)
                    same = out[x*stride[0] + y*stride[1] + z*stride[2]] ==
                           v[(x + start[0]) + (y + start[1])*d.x + (z + start[2])*d.x*d.y];
        check(same, "region read into a strided output equals the source region (" + s.message + ")");
    }

    // Errors: nothing is written.
    std::printf("[volumes: errors]\n");
    {
        const Dims d = {20, 10, 5};
        const std::vector<uint16_t> v = makeTyped<uint16_t>(d, 0);
        const fs::path out = work/"vol_err.ims";
        const int64_t ok[3] = {1, 20, 200}, neg[3] = {1, -20, 200}, zero[3] = {0, 20, 200};
        piw::Status s = writeOne<uint16_t>(out, d, v.data(), neg);
        check(s.code == piw::Code::InvalidArgument && !fs::exists(out), "negative stride: InvalidArgument, no output (" + s.message + ")");
        s = writeOne<uint16_t>(out, d, v.data(), zero);
        check(s.code == piw::Code::InvalidArgument && !fs::exists(out), "zero stride: InvalidArgument (" + s.message + ")");
        s = writeOne<uint16_t>(out, d, nullptr, ok);
        check(s.code == piw::Code::InvalidArgument && !fs::exists(out), "no data: InvalidArgument (" + s.message + ")");
        piw::WriteOptions o = writeOptions(out, piw::DataType::UInt16, d, 2, 1);
        piw::Volume vol; vol.data = v.data(); vol.stride[0] = 1; vol.stride[1] = 20; vol.stride[2] = 200;
        s = piw::writeVolumes(o, {vol});
        check(s.code == piw::Code::InvalidArgument && !fs::exists(out), "1 volume for 2 channels: InvalidArgument (" + s.message + ")");
        o = writeOptions(out, piw::DataType::UInt16, {0, 10, 5});
        s = piw::writeVolumes(o, {vol});
        check(s.code == piw::Code::InvalidArgument && !fs::exists(out), "size 0: InvalidArgument (" + s.message + ")");
        Recorder rec; rec.cancelOnPoll = 1;
        s = writeOne<uint16_t>(out, d, v.data(), ok, nullptr, &rec);
        check(s.code == piw::Code::Cancelled && !fs::exists(out), "cancel: Cancelled, output removed");

        check(writeOne<uint16_t>(out, d, v.data(), ok).ok(), "a small file to read");
        std::vector<uint16_t> buf(d.n());
        const uint64_t st[3] = {0, 0, 0}, en[3] = {20, 10, 5}, past[3] = {21, 10, 5};
        s = piw::readIms(native(out), 0, 0, 0, st, en, piw::DataType::Float32, buf.data(), ok);
        check(s.code == piw::Code::InvalidArgument, "readIms with the wrong type: InvalidArgument (" + s.message + ")");
        s = piw::readIms(native(out), 0, 0, 0, st, past, piw::DataType::UInt16, buf.data(), ok);
        check(s.code == piw::Code::InvalidArgument, "readIms past the end: InvalidArgument (" + s.message + ")");
        s = piw::readIms(native(out), 0, 0, 0, st, en, piw::DataType::UInt16, buf.data(), neg);
        check(s.code == piw::Code::InvalidArgument, "readIms with a negative stride: InvalidArgument");
        s = piw::readIms(native(out), 9, 0, 0, st, en, piw::DataType::UInt16, buf.data(), ok);
        check(s.code == piw::Code::InvalidArgument, "readIms of a missing level: InvalidArgument (" + s.message + ")");
        piw::ImsInfo info;
        s = piw::imsInfo(native(work/"no_such.ims"), info);
        check(s.code == piw::Code::NotFound, "imsInfo of a missing file: NotFound (" + s.message + ")");
        { std::ofstream(work/"not_hdf5.ims") << "not an hdf5 file"; }
        s = piw::imsInfo(native(work/"not_hdf5.ims"), info);
        check(s.code == piw::Code::ReadFailed, "imsInfo of a text file: ReadFailed (" + s.message + ")");
        uint64_t size[3];
        piw::DataType type;
        s = piw::imsDataset(native(out), 9, 0, 0, size, type);
        check(s.code == piw::Code::InvalidArgument, "imsDataset of a missing level: InvalidArgument (" + s.message + ")");
        s = piw::imsDataset(native(work/"no_such.ims"), 0, 0, 0, size, type);
        check(s.code == piw::Code::NotFound, "imsDataset of a missing file: NotFound (" + s.message + ")");
        s = piw::imsDataset(native(work/"not_hdf5.ims"), 0, 0, 0, size, type);
        check(s.code == piw::Code::ReadFailed, "imsDataset of a text file: ReadFailed (" + s.message + ")");
    }
}

// (z, y, x) Zarr input (InputAxes::ZYX): a C-order Zarr whose dims are the image's (z, y, x) gives
// the file of the (y, x, z) Zarr of the same image, its per-axis values along (z, y, x), with and
// without xOnImarisX, a processing block and a bounding box; TIFF input refuses it.
static void testZyxInput(const fs::path& work, const fs::path& zdir, const fs::path& tdir){
    std::printf("[(z, y, x) Zarr input]\n");
    const Dims d = {100, 70, 200};                   // zdir's Zarr, seed 0: dims (0, 1, 2) = the image's (y, x, z)
    std::vector<uint16_t> v = makeVolume(d.x, d.y, d.z, 0);
    const fs::path cdir = work/"zyx_zarr";
    fs::create_directories(cdir);
    {
        // dims (z, y, x) = (d.z, d.x, d.y), C order: element [z][a][b] is v[a + b*d.x + z*d.x*d.y]
        std::vector<uint64_t> shape = {d.z, d.x, d.y}, chunks = {32, 32, 32};
        zarr Zw;
        Zw.set_fileName((cdir/"CamA_t0000.zarr").string());
        Zw.set_cname("zstd"); Zw.set_clevel(5); Zw.set_order("C");
        Zw.set_chunks(chunks); Zw.set_dimension_separator("."); Zw.set_dtype("<u2"); Zw.set_shape(shape);
        Zw.write_zarray();
        Zw.set_chunkInfo({0,0,0}, shape);
        if(parallelWriteZarr(Zw, v.data(), {0,0,0}, shape, shape, {d.x*d.y, 1, d.x}, 16, false, false, false)){
            std::fprintf(stderr,"Zarr write failed: %s\n", Zw.get_errString().c_str()); std::exit(1); }
    }
    const uint64_t box[6] = {10, 5, 20, 90, 60, 150};          // (y, x, z) of zdir's Zarr
    int i = 0;
    for(bool xOnX : {false, true}){
        for(const char* pb : {"", "32,32,32"}){
            for(bool withBox : {false, true}){
                const std::string tag = std::to_string(i++);
                const std::string what = std::string(xOnX ? "xOnImarisX" : "default") + (*pb ? " -C 32,32,32" : "") +
                                         (withBox ? " with a box" : "");
                const fs::path ref = work/("zyx_ref" + tag + ".ims"), out = work/("zyx_" + tag + ".ims");
                piw::ConvertOptions r = optionsFor("zarr", findFiles(zdir, {"CamA"}), ref, pb);
                piw::ConvertOptions c = optionsFor("zarr", findFiles(cdir, {"CamA"}), out, pb);
                r.voxelSize[0] = 0.1f; r.voxelSize[1] = 0.2f; r.voxelSize[2] = 0.3f;
                c.voxelSize[0] = 0.3f; c.voxelSize[1] = 0.1f; c.voxelSize[2] = 0.2f;
                if(*pb){ c.processBlock[0] = 64; c.processBlock[1] = 32; c.processBlock[2] = 48; }
                c.inputAxes = piw::InputAxes::ZYX;
                r.xOnImarisX = c.xOnImarisX = xOnX;
                r.startTime = c.startTime = kStartTime;
                if(withBox){
                    r.hasBoundingBox = c.hasBoundingBox = true;
                    const uint64_t zyx[6] = {box[2], box[0], box[1], box[5], box[3], box[4]};
                    for(int j = 0; j < 6; ++j){ r.boundingBox[j] = box[j]; c.boundingBox[j] = zyx[j]; }
                }
                Recorder rec;
                const piw::Status rs = piw::convert(r, callbacksFor(rec)), cs = piw::convert(c, callbacksFor(rec));
                check(rs.ok() && cs.ok(), "(z, y, x) Zarr " + what + " (" + rs.message + cs.message + ")");
                if(rs.ok() && cs.ok()) checkSameInfo(ref, out, "(z, y, x) Zarr " + what + ": the (y, x, z) Zarr's file");
            }
        }
    }
    piw::ConvertOptions t = optionsFor("tiff", findFiles(tdir, {"CamA"}), work/"zyx_tiff.ims", "");
    t.inputAxes = piw::InputAxes::ZYX;
    const piw::Status s = piw::convert(t);
    check(s.code == piw::Code::InvalidArgument && !fs::exists(work/"zyx_tiff.ims"),
          "(z, y, x) input axes with TIFF input: InvalidArgument, no output (" + s.message + ")");
}

// The image's x on Imaris X (xOnImarisX), and bounding boxes on TIFF input (fixed in this
// version: the TIFF was cropped in shape but read uncropped, which scrambled the data).
// writeTiff(X, Y, Z) stores makeVolume's buffer as Z pages of Y rows and X columns, and the reader
// hands the converter the rows fastest: the TIFF's axes (row, column, page) are the buffer's
// (y, x, z), the transpose of the Zarr of the same buffer. A Zarr of the TIFF's image (written here
// as tzdir) is its equal.
static void testAxesAndBoxes(const fs::path& work, const fs::path& tdir, const fs::path& zdir, const std::string& exe){
    const Dims d = {100, 70, 200};                   // the TIFF and the Zarr of main(), seed 0
    const std::vector<uint16_t> v = makeVolume(d.x, d.y, d.z, 0);
    const Dims td = {d.y, d.x, d.z};                 // the TIFF's axes
    const int64_t transpose[3] = {(int64_t)d.y, 1, (int64_t)(d.x*d.y)};
    const std::vector<uint16_t> tv = relayout(v, d, transpose);   // the TIFF's image, row fastest
    const fs::path tzdir = work/"tiffimage_zarr";
    fs::create_directories(tzdir);
    writeZarrBuffer(tzdir/"CamA_t0000.zarr", tv, td.x, td.y, td.z);
    std::printf("[xOnImarisX]\n");
    {
        // input axes (a0, a1, a2) -> Imaris (a1, a0, a2), voxel sizes swapped too: writeVolumes of
        // the same bytes with the strides of axes 0 and 1 swapped.
        for(const char* reader : {"zarr", "tiff"}){
            const bool tiff = std::string(reader) == "tiff";
            const Dims in = tiff ? td : d, im = {in.y, in.x, in.z};
            const std::string ref = std::string("axes_vol_") + reader + ".ims";
            piw::WriteOptions o = writeOptions(work/ref, piw::DataType::UInt16, im);
            o.voxelSize[0] = 0.2f; o.voxelSize[1] = 0.1f; o.voxelSize[2] = 0.3f;
            piw::Volume vol; vol.data = tiff ? tv.data() : v.data();   // the input's own buffer
            vol.stride[0] = (int64_t)in.x; vol.stride[1] = 1; vol.stride[2] = (int64_t)(in.x*in.y);
            check(piw::writeVolumes(o, {vol}).ok(), std::string("writeVolumes of the ") + reader + " image with its axes 0 and 1 swapped");
            for(const char* pb : {"", "32,32,32"}){
                Recorder rec;
                const fs::path out = work/(std::string("axes_") + reader + (*pb ? "_C" : "") + ".ims");
                piw::ConvertOptions c = optionsFor(reader, findFiles(tiff ? tdir : zdir, {"CamA"}), out, pb);
                c.voxelSize[0] = 0.1f; c.voxelSize[1] = 0.2f; c.voxelSize[2] = 0.3f;
                c.xOnImarisX = true;
                c.startTime = kStartTime;
                const piw::Status s = piw::convert(c, callbacksFor(rec));
                check(s.ok(), std::string(reader) + (*pb ? " -C" : "") + " with xOnImarisX (" + s.message + ")");
                if(s.ok()) checkSameInfo(work/ref, out, std::string(reader) + (*pb ? " -C " : " ") + pb +
                                         " with xOnImarisX: the same file as writeVolumes with axes 0 and 1 swapped");
            }
        }
        // without it, the TIFF and the Zarr of its image give the same file (the image's y on X)
        Recorder rec;
        const fs::path ta = work/"axes_tiff_default.ims", za = work/"axes_tzarr_default.ims";
        piw::ConvertOptions ct = optionsFor("tiff", findFiles(tdir, {"CamA"}), ta, ""), cz = optionsFor("zarr", findFiles(tzdir, {"CamA"}), za, "");
        ct.startTime = cz.startTime = kStartTime;
        check(piw::convert(ct, callbacksFor(rec)).ok() && piw::convert(cz, callbacksFor(rec)).ok(), "tiff and its zarr");
        checkSameInfo(ta, za, "default axes: the TIFF equals a Zarr of its image");
    }
    std::printf("[TIFF bounding boxes]\n");
    const struct { const char* box; uint64_t b[6]; const char* pb; } boxes[] = {
        {"10,10,10,60,50,100", {10, 10, 10, 60, 50, 100}, ""},
        {"10,10,10,60,50,100", {10, 10, 10, 60, 50, 100}, "200,200,30"},   // two Z-slabs, the second partial
        {"5,7,0,65,95,200",    {5, 7, 0, 65, 95, 200},    ""},             // every page: the whole-file read
        {"0,0,150,70,100,200", {0, 0, 150, 70, 100, 200}, ""},             // the last pages only
    };
    int i = 0;
    for(const auto& k : boxes){
        const std::string tag = std::to_string(i++);
        const std::string what = std::string("-B ") + k.box + (*k.pb ? std::string(" -C ") + k.pb : "");
        fs::path files[2];
        for(int r = 0; r < 2; ++r){
            const char* reader = r ? "zarr" : "tiff";
            files[r] = work/("box" + tag + "_" + reader + ".ims");
            piw::ConvertOptions c = optionsFor(reader, findFiles(r ? tzdir : tdir, {"CamA"}), files[r], k.pb, {"CamA"});
            c.startTime = kStartTime;   // as the executable's below: the TIFF and the Zarr have their own times
            c.hasBoundingBox = true;
            for(int j = 0; j < 6; ++j) c.boundingBox[j] = k.b[j];
            Recorder rec;
            const piw::Status s = piw::convert(c, callbacksFor(rec));
            check(s.ok(), std::string(reader) + " " + what + " (" + s.message + ")");
        }
        checkSameInfo(files[0], files[1], "tiff " + what + ": the same file as a Zarr of the TIFF's image");
        const Dims cd = {k.b[3] - k.b[0], k.b[4] - k.b[1], k.b[5] - k.b[2]};
        std::vector<uint16_t> back;
        bool same = readWhole(files[0], 0, cd, back);
        for(uint64_t z = 0; z < cd.z && same; ++z)
            for(uint64_t y = 0; y < cd.y && same; ++y)
                for(uint64_t x = 0; x < cd.x && same; ++x)
                    same = back[x + y*cd.x + z*cd.x*cd.y] == tv[(x + k.b[0]) + (y + k.b[1])*td.x + (z + k.b[2])*td.x*td.y];
        check(same, "tiff " + what + ": the voxels are the cropped input");
    }
    // through the executable
    for(const char* pb : {"", "200,200,30"}){
        fs::path outs[2];
        for(int r = 0; r < 2; ++r){
            const char* reader = r ? "zarr" : "tiff";
            const fs::path od = work/(std::string("exe_box_") + reader + (*pb ? "_C" : ""));
            fs::create_directories(od);
            std::string args = "-P CamA -F \"" + native(r ? tzdir : tdir) + "\" -o \"" + native(od) + "\" -r " + reader +
                               " -v 1,1,1 -B 10,10,10,60,50,100 --start-time \"" + kStartTime + "\"";
            if(*pb) args += std::string(" -C ") + pb;
            const int rc = runExe(exe, args, od/"log.txt");
            check(rc == 0, std::string("executable ") + reader + " -B exit 0");
            outs[r] = od/"output.ims";
        }
        check(sameIms(outs[0], outs[1]), std::string("executable: tiff -B equals zarr -B") + (*pb ? " (with -C)" : ""));
        checkSameInfo(outs[0], work/(std::string("box") + (*pb ? "1" : "0") + "_tiff.ims"), "executable tiff -B equals piw::convert");
    }
}

// apiTest --tiff <file> <workdir> [bx,by,bz]: writeVolumes of one TIFF from the readers' (y, x, z)
// buffer and from a (z, y, x) C-contiguous copy of it, with the seconds of each.
static int tiffTiming(const std::string& file, const fs::path& work, const char* blocks){
    fs::create_directories(work);
    // (getTiffInfo's z: the slices a read returns, an ImageJ stack's images= count included)
    TiffInfo info;
    if(getTiffInfo(file.c_str(), info) || info.bits != 16){ std::fprintf(stderr, "need a readable 16-bit TIFF\n"); return 2; }
    const Dims d = {info.y, info.x, info.z};
    auto now = []{ return std::chrono::steady_clock::now(); };
    auto seconds = [](std::chrono::steady_clock::time_point a, std::chrono::steady_clock::time_point b){
        return std::chrono::duration<double>(b - a).count(); };
    auto t0 = now();
    uint16_t* yxz = (uint16_t*)readTiffParallelWrapper(file.c_str());
    if(!yxz){ std::fprintf(stderr, "could not read %s\n", file.c_str()); return 2; }
    auto t1 = now();
    // c[z][y][x] (x the TIFF column, fastest) from the readers' buffer (the row fastest)
    std::vector<uint16_t> zyx(d.n());
    #pragma omp parallel for collapse(2) schedule(static)
    for(int64_t z = 0; z < (int64_t)d.z; ++z)
        for(int64_t x0 = 0; x0 < (int64_t)d.y; x0 += 64)
            for(uint64_t r = 0; r < d.x; ++r)
                for(uint64_t c = (uint64_t)x0; c < std::min<uint64_t>(d.y, (uint64_t)x0 + 64); ++c)
                    zyx[z*d.x*d.y + r*d.y + c] = yxz[r + c*d.x + z*d.x*d.y];
    auto t2 = now();
    std::printf("TIFF %s: %llux%llux%llu uint16, read %.2f s, (z, y, x) copy %.2f s, threads %d\n", file.c_str(),
                (unsigned long long)d.x, (unsigned long long)d.y, (unsigned long long)d.z, seconds(t0, t1), seconds(t1, t2),
                omp_get_max_threads());
    piw::WriteOptions o = writeOptions(work/"ims_yxz.ims", piw::DataType::UInt16, d);
    o.voxelSize[0] = 0.108f; o.voxelSize[1] = 0.108f; o.voxelSize[2] = 0.25f;   // the real-data harness's -v
    if(blocks){
        o.hasBlockSize = true;
        std::sscanf(blocks, "%llu,%llu,%llu", (unsigned long long*)&o.blockSize[0], (unsigned long long*)&o.blockSize[1],
                    (unsigned long long*)&o.blockSize[2]);
    }
    piw::Volume a; a.data = yxz; a.stride[0] = 1; a.stride[1] = (int64_t)d.x; a.stride[2] = (int64_t)(d.x*d.y);
    piw::Volume b; b.data = zyx.data(); b.stride[0] = (int64_t)d.y; b.stride[1] = 1; b.stride[2] = (int64_t)(d.x*d.y);
    auto t3 = now();
    piw::Status s = piw::writeVolumes(o, {a});
    auto t4 = now();
    if(!s.ok()){ std::fprintf(stderr, "writeVolumes (y, x, z): %s\n", s.message.c_str()); return 1; }
    o.outputFile = native(work/"ims_zyx.ims");
    s = piw::writeVolumes(o, {b});
    auto t5 = now();
    if(!s.ok()){ std::fprintf(stderr, "writeVolumes (z, y, x): %s\n", s.message.c_str()); return 1; }
    std::printf("writeVolumes (y, x, z) buffer: %.2f s\nwriteVolumes (z, y, x) C-contiguous: %.2f s\nratio zyx/yxz: %.3f\n",
                seconds(t3, t4), seconds(t4, t5), seconds(t4, t5)/seconds(t3, t4));
    free(yxz);
    std::string why;
    const bool same = sameInfo(infoOf(work/"ims_yxz.ims"), infoOf(work/"ims_zyx.ims"), why);
    std::printf("imsInfo checksums: %s\n", same ? "equal" : ("DIFFERENT: " + why).c_str());
    return same && gFailures == 0 ? 0 : 1;
}

struct Case { std::string name, reader; fs::path dir; std::vector<std::string> patterns; std::string processBlock; };

// --- metadata (A-10) ---

// The modification time of p plus aSeconds as "YYYY-MM-DD HH:MM:SS", local time (strftime, not the
// converter's own calendar code).
static std::string localStamp(const fs::path& p, int aSeconds){
    struct stat st;
    if(stat(native(p).c_str(), &st) != 0) return "<no mtime>";
    const time_t t = st.st_mtime + aSeconds;
    const struct tm* lt = std::localtime(&t);
    char b[64];
    if(!lt || !std::strftime(b, sizeof b, "%Y-%m-%d %H:%M:%S", lt)) return "<bad mtime>";
    return b;
}

static ImsExpectedMeta expectedMeta(uint64_t X, uint64_t Y, uint64_t Z){
    ImsExpectedMeta e;
    e.size[0] = X; e.size[1] = Y; e.size[2] = Z;
    e.version = PIW_VERSION;
    return e;
}

static void checkMeta(const fs::path& ims, const ImsExpectedMeta& e, const std::string& what){
    std::vector<std::string> problems;
    const bool ok = imsCheckDataSetInfo(ims, e, problems);
    for(size_t i = 0; i < problems.size() && i < 20; ++i) std::printf("    %s\n", problems[i].c_str());
    check(ok, what + ": every DataSetInfo attribute as expected");
}

static void metadataTests(const std::string& exe, const fs::path& work, const fs::path& mdir){
    std::printf("[metadata: imsmeta.h helpers]\n");
    {
        unsigned jd = 0; unsigned long long ns = 0; int64_t ms = 0;
        check(imsmeta::parseTime("2020-02-05 15:27:04", ms), "parseTime of a plain time");
        imsmeta::julianTime(ms, jd, ns);
        check(jd == 2458885u && ns == 55624ull * 1000000000ull, "julianTime: 2020-02-05 15:27:04 is Julian day 2458885, 55624 s");
        check(imsmeta::timeString(ms) == "2020-02-05 15:27:04", "timeString without milliseconds");
        const char* texts[] = {"2024-02-29 23:59:59.999", "1999-12-31 00:00:00.001", "2026-11-12 08:30:15.250", "1970-01-01 00:00:00", "1969-12-31 23:59:59.500"};
        for(const char* t : texts) check(imsmeta::parseTime(t, ms) && imsmeta::timeString(ms) == t, std::string("parseTime/timeString round trip: ") + t);
        check(imsmeta::parseTime("2026-03-04T05:06", ms) && imsmeta::timeString(ms) == "2026-03-04 05:06:00", "a 'T' separator and no seconds");
        check(imsmeta::parseTime("2026-03-04", ms) && imsmeta::timeString(ms) == "2026-03-04 00:00:00", "a date alone");
        check(imsmeta::parseTime("2026-03-04 05:06:07.1239", ms) && imsmeta::timeString(ms) == "2026-03-04 05:06:07.123", "a fraction beyond milliseconds");
        for(const char* bad : {"2026-02-30 00:00:00", "2025-02-29", "2026-13-01", "2026-01-01 24:00:00", "26-01-01", "2026-01-01 1:00", "2026-01-01 10:00:00.", "2026-01-01x", ""})
            check(!imsmeta::parseTime(bad, ms), std::string("parseTime refuses \"") + bad + "\"");
        int64_t st = 0;
        check(imsmeta::msecAbsStamp("/d/Scan_Iter_0001_CamA_ch0_0000123msec_0012345678msecAbs.zarr", st) && st == 12345678, "msecAbs stamp of a PetaKit5D name");
        check(imsmeta::msecAbsStamp("d\\x_0000042msecAbs_decon.tif", st) && st == 42, "msecAbs stamp with a Windows separator and a suffix");
        check(imsmeta::msecAbsStamp("/d/x_7msecAbs.zarr/", st) && st == 7, "msecAbs stamp of a folder with a trailing separator");
        check(!imsmeta::msecAbsStamp("/d/123msecAbs/CamA_0000123msec.tif", st), "no msecAbs stamp (one in a folder name does not count)");
        check(!imsmeta::msecAbsStamp("/d/CamA_msecAbs.tif", st), "no msecAbs stamp without digits");
        piw::Color c;
        check(imsmeta::parseColor("cyan", c) && c.red == 0 && c.green == 1 && c.blue == 1, "color by name");
        check(imsmeta::parseColor("FF8000", c) && c.red == 1 && c.green == 128.f / 255.f && c.blue == 0, "color as RRGGBB");
        check(imsmeta::parseColor("#0000ff", c) && c.blue == 1 && c.red == 0, "color as #rrggbb");
        check(imsmeta::parseColor("0.25:0.5:0.75", c) && c.red == 0.25f && c.green == 0.5f && c.blue == 0.75f, "color as r:g:b");
        check(!imsmeta::parseColor("purple", c) && !imsmeta::parseColor("FF80", c) && !imsmeta::parseColor("1:2", c), "bad colors refused");
        check(imsmeta::wavelengthString(488.f) == "488" && imsmeta::wavelengthString(561.5f) == "561.5", "wavelength texts");
    }

    // 2 channels x 2 time points (the inputs of the multi cases), 149 x 129 x 101
    const auto files = findFiles(mdir, {"CamA", "CamB"});
    std::printf("[metadata: defaults]\n");
    {
        const fs::path out = work/"meta_default.ims";
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", files, out, ""), callbacksFor(rec));
        check(s.ok(), "convert with the default metadata (" + s.message + ")");
        ImsExpectedMeta e = expectedMeta(149, 129, 101);
        e.names = {"Channel 0", "Channel 1"};
        e.colors = {"1.000 0.000 0.000", "0.000 1.000 0.000"};
        e.times = {localStamp(files[0][0], 0), localStamp(files[0][0], 1)};
        std::printf("  first input's modification time: %s\n", e.times[0].c_str());
        checkMeta(out, e, "defaults");
    }
    std::printf("[metadata: options]\n");
    piw::ConvertOptions opt = optionsFor("zarr", files, work/"meta_options.ims", "");
    opt.channelNames = {"GFP", "mCherry 2"};
    opt.channelColors = {{0.f, 1.f, 1.f}, {0.25f, 0.5f, 0.75f}};
    opt.emissionWavelengths = {525.f, 0.f};
    opt.excitationWavelengths = {488.f, 561.5f};
    opt.startTime = "2026-01-31 23:59:58.250";
    opt.timeInterval = 2.5;
    ImsExpectedMeta eo = expectedMeta(149, 129, 101);
    eo.names = {"GFP", "mCherry 2"};
    eo.colors = {"0.000 1.000 1.000", "0.250 0.500 0.750"};
    eo.emission = {"525", ""};
    eo.excitation = {"488", "561.5"};
    eo.times = {"2026-01-31 23:59:58.250", "2026-02-01 00:00:00.750"};
    {
        Recorder rec;
        const piw::Status s = piw::convert(opt, callbacksFor(rec));
        check(s.ok(), "convert with names, colors, wavelengths, start time and interval (" + s.message + ")");
        checkMeta(opt.outputFile, eo, "options");
    }
    std::printf("[metadata: the same options on the command line]\n");
    {
        const fs::path od = work/"meta_cli"; fs::create_directories(od);
        const std::string args = "-P CamA,CamB -F \"" + native(mdir) + "\" -o \"" + native(od) + "\" -r zarr -v 1,1,1"
            " --channel-names \"GFP,mCherry 2\" --colors cyan,0.25:0.5:0.75 --emission 525,0 --excitation=488,561.5"
            " --start-time \"2026-01-31 23:59:58.250\" --time-interval 2.5";
        const int rc = runExe(exe, args, work/"meta_cli.log");
        check(rc == 0, "executable with the metadata flags (exit " + std::to_string(rc) + ")");
        checkMeta(od/"output.ims", eo, "command line");
        ImsCompareReport report;
        ImsCompareOptions co; co.thumbnail = true;
        const bool same = imsCompare(opt.outputFile, od/"output.ims", report, co);
        imsPrintReport(report);
        check(same, "command line and piw::convert write the same file (data and every attribute)");
    }
    std::printf("[metadata: writeVolumes]\n");
    {
        // the data of the conversion above, from memory, with the same metadata options: the same file
        const Dims d = {149, 129, 101};
        std::vector<std::vector<uint16_t>> data;
        std::vector<piw::Volume> volumes;
        for(int c = 0; c < 2; ++c)
            for(int t = 0; t < 2; ++t) data.push_back(makeVolume(d.x, d.y, d.z, 2*c + t));   // as the multi Zarrs
        for(const auto& v : data){
            piw::Volume vol; vol.data = v.data(); vol.stride[0] = 1; vol.stride[1] = (int64_t)d.x; vol.stride[2] = (int64_t)(d.x*d.y);
            volumes.push_back(vol);
        }
        piw::WriteOptions w = writeOptions(work/"meta_volumes.ims", piw::DataType::UInt16, d, 2, 2);
        w.voxelSize[0] = w.voxelSize[1] = w.voxelSize[2] = 1.0f;
        w.channelNames = opt.channelNames; w.channelColors = opt.channelColors; w.emissionWavelengths = opt.emissionWavelengths;
        w.excitationWavelengths = opt.excitationWavelengths; w.startTime = opt.startTime; w.timeInterval = opt.timeInterval;
        piw::Status s = piw::writeVolumes(w, volumes);
        check(s.ok(), "writeVolumes with the metadata options (" + s.message + ")");
        checkMeta(w.outputFile, eo, "writeVolumes with the metadata options");
        checkSameInfo(opt.outputFile, w.outputFile, "writeVolumes equals convert with the same metadata options");
        // without a start time: the current time, then 1 s apart
        w.outputFile = native(work/"meta_volumes_now.ims"); w.startTime.clear(); w.timeInterval = 0;
        auto stamp = [](time_t t){ char b[64]; const struct tm* lt = std::localtime(&t);
                                   return lt && std::strftime(b, sizeof b, "%Y-%m-%d %H:%M:%S", lt) ? std::string(b) : std::string(); };
        const std::string before = stamp(std::time(NULL));
        s = piw::writeVolumes(w, volumes);
        const std::string after = stamp(std::time(NULL));
        const piw::ImsInfo info = infoOf(work/"meta_volumes_now.ims");
        int64_t ms = 0;
        check(s.ok() && info.timePoints.size() == 2 && info.timePoints[0] >= before && info.timePoints[0] <= after &&
              imsmeta::parseTime(info.timePoints[0], ms) && imsmeta::timeString(ms + 1000) == info.timePoints[1],
              "writeVolumes without a start time: the current time, 1 s apart (" + (info.timePoints.empty() ? std::string("none") : info.timePoints[0]) +
              ", called at " + before + ")");
        // a bad metadata option: nothing is written
        w.outputFile = native(work/"meta_volumes_bad.ims"); w.channelNames = {"only one"};
        s = piw::writeVolumes(w, volumes);
        check(s.code == piw::Code::InvalidArgument && !fs::exists(work/"meta_volumes_bad.ims"),
              "writeVolumes with 1 name for 2 channels: InvalidArgument, no output (" + s.message + ")");
    }
    std::printf("[metadata: msecAbs stamps]\n");
    {
        // PetaKit5D-style names; the second channel's stamps are used, the first channel has none
        const fs::path sdir = work/"stamps"; fs::create_directories(sdir);
        const char* a[] = {"CamA_t0000.zarr", "CamA_t0001.zarr", "CamA_t0002.zarr"};
        const char* b[] = {"Scan_Iter_0000_CamB_ch0_0000000msec_0086399000msecAbs.zarr",
                           "Scan_Iter_0001_CamB_ch0_0001250msec_0086400250msecAbs.zarr",
                           "Scan_Iter_0002_CamB_ch0_0061000msec_0086460000msecAbs.zarr"};
        for(int t = 0; t < 3; ++t){ writeZarr(sdir/a[t], 40, 30, 20, t); writeZarr(sdir/b[t], 40, 30, 20, 10 + t); }
        const auto sf = findFiles(sdir, {"CamA", "CamB"});
        piw::ConvertOptions o = optionsFor("zarr", sf, work/"meta_stamps.ims", "", {"CamA", "CamB"});
        o.startTime = "2026-11-12 23:59:59";
        Recorder rec;
        piw::Status s = piw::convert(o, callbacksFor(rec));
        check(s.ok(), "convert with stamps and a start time (" + s.message + ")");
        ImsExpectedMeta e = expectedMeta(40, 30, 20);
        e.names = {"CamA", "CamB"};
        e.colors = {"1.000 0.000 0.000", "0.000 1.000 0.000"};
        e.times = {"2026-11-12 23:59:59", "2026-11-13 00:00:00.250", "2026-11-13 00:01:00"};
        checkMeta(o.outputFile, e, "msecAbs stamps from the start time");
        // without a start time: from the first input's modification time; an interval overrides the stamps
        o.startTime.clear();
        o.outputFile = native(work/"meta_stamps_mtime.ims");
        s = piw::convert(o, callbacksFor(rec));
        e.times = {localStamp(sf[0][0], 0), localStamp(sf[0][0], 1) + ".250", localStamp(sf[0][0], 61)};
        check(s.ok(), "convert with stamps, no start time (" + s.message + ")");
        checkMeta(o.outputFile, e, "msecAbs stamps from the modification time");
        o.timeInterval = 0.5;
        o.outputFile = native(work/"meta_stamps_interval.ims");
        s = piw::convert(o, callbacksFor(rec));
        e.times = {localStamp(sf[0][0], 0), localStamp(sf[0][0], 0) + ".500", localStamp(sf[0][0], 1)};
        check(s.ok(), "convert with stamps and an interval (" + s.message + ")");
        checkMeta(o.outputFile, e, "an interval overrides the stamps");
    }
    std::printf("[metadata: bad options]\n");
    {
        struct Bad { std::string what; piw::ConvertOptions o; };
        std::vector<Bad> bads;
        piw::ConvertOptions base = optionsFor("zarr", files, work/"meta_bad.ims", "");
        Bad k{"three names for two channels", base}; k.o.channelNames = {"a", "b", "c"}; bads.push_back(k);
        k = Bad{"an empty name", base}; k.o.channelNames = {"a", ""}; bads.push_back(k);
        k = Bad{"a color above 1", base}; k.o.channelColors = {{1.f, 0.f, 0.f}, {0.f, 1.5f, 0.f}}; bads.push_back(k);
        k = Bad{"one wavelength for two channels", base}; k.o.emissionWavelengths = {500.f}; bads.push_back(k);
        k = Bad{"a bad start time", base}; k.o.startTime = "2026-02-30 10:00:00"; bads.push_back(k);
        k = Bad{"a negative interval", base}; k.o.timeInterval = -1; bads.push_back(k);
        for(const Bad& b : bads){
            Recorder rec;
            const piw::Status s = piw::convert(b.o, callbacksFor(rec));
            check(s.code == piw::Code::InvalidArgument && !fs::exists(work/"meta_bad.ims") && rec.text.empty(),
                  b.what + ": InvalidArgument before any output (" + s.message + ")");
        }
        const fs::path od = work/"meta_cli_bad"; fs::create_directories(od);
        const std::string common = "-P CamA,CamB -F \"" + native(mdir) + "\" -o \"" + native(od) + "\" -r zarr ";
        for(const char* flags : {"--colors red,purple", "--start-time yesterday", "--time-interval 0", "--channel-names A", "--emission 500,x"}){
            const int rc = runExe(exe, common + flags, work/"meta_cli_bad.log");
            check(rc == 1 && !fs::exists(od/"output.ims"), std::string(flags) + ": exit 1, no output (exit " + std::to_string(rc) + ", " +
                  readText(work/"meta_cli_bad.log").substr(0, 160) + ")");
        }
    }
}

// --- ImarisWriter's C interface, destroyed at any point ---
// bpImageConverterC_Destroy without bpImageConverterC_Finish stops the converter: the converter does it
// after a read error, a cancel (Python's Ctrl-C too) or a failed write, and the C++ side of ImarisWriter
// must stay sound however far the conversion got. Destroy returns; the file is closed with part of the
// image data, but without /DataSetInfo and without histograms (third_party/imariswriter/README.md).
// Each point is repeated: a teardown race of ImarisWriter's thread pool used to corrupt the heap in a few
// of these stops, which ended the process ("free(): corrupted unsorted chunks").

template<typename T> struct CApi;
template<> struct CApi<uint16_t>{
    static bpConverterTypesC_DataType type(){ return bpConverterTypesC_UInt16Type; }
    static void copy(bpImageConverterCPtr c, uint16_t* b, bpConverterTypesC_Index5D* i){ bpImageConverterC_CopyBlockUInt16(c, b, i); }
};
template<> struct CApi<float>{
    static bpConverterTypesC_DataType type(){ return bpConverterTypesC_FloatType; }
    static void copy(bpImageConverterCPtr c, float* b, bpConverterTypesC_Index5D* i){ bpImageConverterC_CopyBlockFloat(c, b, i); }
};

// Whether every link of an absolute HDF5 path exists.
static bool h5Exists(hid_t f, const std::string& path){
    for(size_t i = 1; i <= path.size(); ){
        size_t j = path.find('/', i);
        if(j == std::string::npos) j = path.size();
        if(H5Lexists(f, path.substr(0, j).c_str(), H5P_DEFAULT) <= 0) return false;
        i = j + 1;
    }
    return true;
}

// One converter for a d.x x d.y x d.z image with nt time points, fed blocks of blk voxels in (x, y, z, t)
// order: Destroy after aStop blocks, or (aStop < 0) after all of them and Finish. Returns the first error
// the converter reported ("" if none); aCopied is the number of blocks copied.
template<typename T>
static std::string destroyRun(const fs::path& out, const Dims& d, unsigned nt, const unsigned blk[3], long aStop,
                              bool aRandom, long& aCopied){
    bpConverterTypesC_Size5D size = {(unsigned)d.x, (unsigned)d.y, (unsigned)d.z, 1, nt};
    bpConverterTypesC_Size5D sampling = {1, 1, 1, 1, 1};
    bpConverterTypesC_Size5D block = {blk[0], blk[1], blk[2], 1, 1};
    bpConverterTypesC_DimensionSequence5D order = {bpConverterTypesC_DimensionX, bpConverterTypesC_DimensionY,
        bpConverterTypesC_DimensionZ, bpConverterTypesC_DimensionC, bpConverterTypesC_DimensionT};
    bpConverterTypesC_Options opt;
    opt.mThumbnailSizeXY = 256;
    opt.mFlipDimensionX = opt.mFlipDimensionY = opt.mFlipDimensionZ = false;
    opt.mForceFileBlockSizeZ1 = false;
    opt.mEnableLogProgress = false;
    opt.mNumberOfThreads = (unsigned)std::max(4, omp_get_max_threads());
    opt.mCompressionAlgorithmType = eCompressionAlgorithmLShuffleLZ4;
    const std::string file = native(out);
    bpImageConverterCPtr c = bpImageConverterC_Create(CApi<T>::type(), &size, &sampling, &order, &block, file.c_str(), &opt,
                                                      "apiTest", "1.0", NULL, NULL);
    std::string err;
    auto failed = [&]{
        const char* e = bpImageConverterC_GetLastException(c);
        if(e && err.empty()) err = e;
        return e != NULL;
    };
    const uint64_t nb[3] = {(d.x + blk[0] - 1) / blk[0], (d.y + blk[1] - 1) / blk[1], (d.z + blk[2] - 1) / blk[2]};
    const long total = (long)(nb[0] * nb[1] * nb[2] * nt);
    std::vector<T> buf((size_t)blk[0] * blk[1] * blk[2]);
    std::mt19937 rng(12345);
    aCopied = 0;
    bool stopped = failed();
    for(long i = 0; i < total && !stopped && (aStop < 0 || i < aStop); ++i){
        const uint64_t bx = i % nb[0], by = (i / nb[0]) % nb[1], bz = (i / (nb[0] * nb[1])) % nb[2];
        const unsigned t = (unsigned)(i / (nb[0] * nb[1] * nb[2]));
        size_t k = 0;
        for(uint64_t z = bz * blk[2]; z < (bz + 1) * blk[2]; ++z)
            for(uint64_t y = by * blk[1]; y < (by + 1) * blk[1]; ++y)
                for(uint64_t x = bx * blk[0]; x < (bx + 1) * blk[0]; ++x, ++k)
                    buf[k] = (x >= d.x || y >= d.y || z >= d.z) ? (T)0 : aRandom ? (T)(rng() & 0xffff) : sample<T>(x, y, z, (int)t);
        bpConverterTypesC_Index5D idx = {(unsigned)bx, (unsigned)by, (unsigned)bz, 0, t};
        CApi<T>::copy(c, buf.data(), &idx);
        ++aCopied;
        stopped = failed();
    }
    if(aStop < 0 && !stopped){
        bpConverterTypesC_ImageExtent extent = {0, 0, 0, (float)d.x, (float)d.y, (float)d.z};
        bpConverterTypesC_Parameter unit = {"Unit", "um"};
        bpConverterTypesC_ParameterSection image = {"Image", &unit, 1};
        bpConverterTypesC_Parameters parameters = {&image, 1};
        std::vector<bpConverterTypesC_TimeInfo> times(nt);
        for(unsigned t = 0; t < nt; ++t){ times[t].mJulianDay = 2459000; times[t].mNanosecondsOfDay = t * 1000000000ULL; }
        bpConverterTypesC_TimeInfos timeInfos = {times.data(), nt};
        bpConverterTypesC_ColorInfo color = {true, {1, 1, 1, 1}, NULL, 0, 0, 0, 255, 1};
        bpConverterTypesC_ColorInfos colors = {&color, 1};
        bpImageConverterC_Finish(c, &extent, &parameters, &timeInfos, &colors, true);
        failed();
    }
    bpImageConverterC_Destroy(c);
    return err;
}

// What a stopped converter left: an HDF5 file without /DataSetInfo and without histograms ("" if so).
static std::string stoppedFileProblem(const fs::path& out){
    H5Eset_auto2(H5E_DEFAULT, NULL, NULL);
    hid_t f = H5Fopen(native(out).c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    if(f < 0) return "cannot open the file";
    std::string problem;
    if(h5Exists(f, "/DataSetInfo")) problem = "has /DataSetInfo";
    else if(h5Exists(f, "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0/Histogram")) problem = "has a histogram";
    H5Fclose(f);
    return problem;
}

template<typename T> static void destroyPoints(const fs::path& dir, int reps){
    const Dims d = {150, 130, 70};
    const unsigned nt = 2, blk[3] = {64, 64, 16};
    const long total = 3 * 3 * 5 * (long)nt;
    for(long stop : {0L, 1L, 7L, total / 2, total, -1L}){
        bool ok = true;
        std::string why;
        const fs::path out = dir/(std::string("destroy_") + typeName<T>() + ".ims");
        for(int rep = 0; rep < reps && ok; ++rep){
            long copied = 0;
            const std::string err = destroyRun<T>(out, d, nt, blk, stop, false, copied);
            if(!err.empty() || copied != (stop < 0 ? total : stop)){ ok = false; why = "error: " + err; break; }
            if(stop >= 0){
                why = stoppedFileProblem(out);
                ok = why.empty();
            } else {
                piw::ImsInfo info;
                const piw::Status s = piw::imsInfo(native(out), info, true);
                ok = s.ok() && !info.datasets.empty() && info.datasets[0].histogramCrc != 0;
                if(!ok) why = "imsInfo: " + s.message;
            }
            fs::remove(out);
        }
        check(ok, std::string(typeName<T>()) + ": " + (stop < 0 ? "every block and Finish, then Destroy: a complete file" :
              "Destroy after " + std::to_string(stop) + " of " + std::to_string(total) + " blocks: returns, no metadata or histograms") +
              " (" + std::to_string(reps) + " times)" + (why.empty() ? "" : " -- " + why));
    }
}

// Destroys a captured object slowly, then records that it is gone.
struct SlowCapture {
    std::atomic<int>* destroyed;
    explicit SlowCapture(std::atomic<int>* d) : destroyed(d) {}
    ~SlowCapture(){
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        destroyed->store(1);
    }
};

static void destroyTests(const fs::path& work, int reps){
    std::printf("[destroy]\n");
    {
        // The root of the old teardown race: WaitAll must return only after a finished task's function, and
        // what it captured, is destroyed (a write task's memory blocks go back to a manager that the waiting
        // thread destroys next).
        bool ok = true;
        for(int rep = 0; rep < 3 && ok; ++rep){
            std::atomic<int> destroyed{0};
            bpThreadPool pool(1);
            {
                std::shared_ptr<SlowCapture> capture = std::make_shared<SlowCapture>(&destroyed);
                pool.Run([capture]{});
            }
            pool.WaitAll();
            ok = destroyed.load() == 1;
        }
        check(ok, "ImarisWriter's thread pool: WaitAll returns after the task's captures are destroyed");
    }
    const fs::path dir = work/"destroy";
    fs::create_directories(dir);
    destroyPoints<uint16_t>(dir, reps);
    destroyPoints<float>(dir, reps);   // float32: the adaptive histograms
    const Dims d = {150, 130, 70};
    const unsigned nt = 2, blk[3] = {64, 64, 16};
    {
        long copied = 0;
        const std::string err = destroyRun<uint16_t>(dir/"missing"/"destroy.ims", d, nt, blk, -1, false, copied);
        check(!err.empty() && !fs::exists(dir/"missing"), "an output folder that does not exist: the error is reported, Destroy returns (" + err + ")");
    }
#ifndef _WIN32
    if(canLimitFileSize(dir, "Destroy after a failed write")){
        // A write that fails part-way: a file-size limit (SIGXFSZ ignored, so the write fails with EFBIG)
        // well below the size of the file, whose random data does not compress.
        struct rlimit before;
        getrlimit(RLIMIT_FSIZE, &before);
        void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
        bool ok = true;
        std::string err;
        for(int rep = 0; rep < reps && ok; ++rep){
            const fs::path out = dir/"destroy_limit.ims";
            std::fflush(stdout);
            struct rlimit limit = before;
            limit.rlim_cur = 1 << 20;
            setrlimit(RLIMIT_FSIZE, &limit);
            long copied = 0;
            err = destroyRun<uint16_t>(out, d, nt, blk, -1, true, copied);
            setrlimit(RLIMIT_FSIZE, &before);
            ok = err.find("write") != std::string::npos || err.find("Write") != std::string::npos;
            fs::remove(out);
        }
        signal(SIGXFSZ, handler);
        check(ok, "a write that fails part-way (file-size limit): the error is reported, Destroy returns (" +
              std::to_string(reps) + " times; " + err + ")");
    }
#endif
    fs::remove_all(dir);
}

// --- The early writeback (src/converter.cpp's Writeback) and the timing callback ---
// On Linux a helper thread named "piw-writeback" holds a descriptor of the output while it is written. It
// must be joined, and the descriptor closed, before convert or writeVolumes returns: when the file is
// written, and on every early stop (a cancel, which is also what Python's Ctrl-C does; a failed read; a
// failed write), before the partial file is removed.

// An environment variable for the time of a block (POSIX; Windows has no direct engine to steer).
class Setting {
public:
    Setting(const char* name, const char* value) : mName(name) {
#ifndef _WIN32
        const char* old = std::getenv(name);
        mHad = old != nullptr;
        if(old) mOld = old;
        setenv(name, value, 1);
#else
        (void)value;
#endif
    }
    ~Setting(){
#ifndef _WIN32
        if(mHad) setenv(mName.c_str(), mOld.c_str(), 1);
        else unsetenv(mName.c_str());
#endif
    }
private:
    std::string mName, mOld;
    bool mHad = false;
};

// Without a block size: 64 voxels an axis; for uint8 and uint16 that ImarisWriter writes (on Windows, or with
// PIW_ENGINE=iw) up to 256, without padding. The same file as with blocks of 64.
template<typename T> static void defaultBlocks(const fs::path& work, const char* engine, const std::string& expected){
    const Setting setting("PIW_ENGINE", engine);
    const std::string what = std::string(typeName<T>()) + (*engine ? ", PIW_ENGINE=iw" : "");
    const Dims d = {300, 70, 10};
    const int64_t xFast[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
    const uint64_t small[3] = {64, 64, 64};
    const std::vector<T> v = makeTyped<T>(d, 7);
    const fs::path a = work/"vol_default.ims", b = work/"vol_default64.ims";
    Recorder ra, rb;
    check(writeOne<T>(a, d, v.data(), xFast, nullptr, &ra).ok() && countLines(ra.text, "Block Sizes: " + expected) == 1,
          what + ": blocks of " + expected + " by default");
    check(writeOne<T>(b, d, v.data(), xFast, small, &rb).ok() && countLines(rb.text, "Block Sizes: 64,64,64") == 1,
          what + ": a block size that is given is used");
    checkSameInfo(a, b, what + ": the default and blocks of 64 give the same file");
}

static void testDefaultBlocks(const fs::path& work){
    std::printf("[volumes: the default block size]\n");
    const std::string cube = "64,64,64", large = "160,70,10";
#ifdef _WIN32
    const std::string normal = large;
#else
    const std::string normal = cube;
#endif
    for(const char* engine : {"", "iw"}){
        const std::string& bytes12 = *engine ? large : normal;
        defaultBlocks<uint8_t>(work, engine, bytes12);
        defaultBlocks<uint16_t>(work, engine, bytes12);
        defaultBlocks<uint32_t>(work, engine, cube);
        defaultBlocks<float>(work, engine, cube);
    }
}

struct Timed {
    std::atomic<int> polls{0};
    int cancelAt = 0;          // 0: never
    int sleepMs = 0;           // per poll, so that the conversion lasts long enough for the helper to run
    bool sawHelper = false;
    int looks = 0;             // for the helper, in all polls
    int timingCalls = 0;
    double read = -1, feed = -1, finish = -1, verify = -1;
};

#if defined(__linux__)
// The name of a thread of this process ("" when it has ended: then the open or the read fails, for which a stream throws).
static std::string threadName(const fs::path& task){
    char name[64] = {0};
    if(FILE* f = std::fopen((task/"comm").string().c_str(), "r")){ if(!std::fgets(name, sizeof name, f)) name[0] = 0; std::fclose(f); }
    name[std::strcspn(name, "\n")] = 0;
    return name;
}
static int threadsNamed(const char* name){
    int n = 0;
    std::error_code ec;
    for(fs::directory_iterator e("/proc/self/task", ec), end; !ec && e != end; e.increment(ec)) if(threadName(e->path()) == name) ++n;
    return n;
}
static int helperThreads(){ return threadsNamed("piw-writeback"); }

// The process's descriptors of the file (also once it is removed: "<path> (deleted)").
static int openDescriptors(const fs::path& file){
    std::error_code ec;
    const std::string path = (fs::canonical(fs::absolute(file).parent_path(), ec)/file.filename()).string();
    int n = 0;
    for(const auto& e : fs::directory_iterator("/proc/self/fd", ec)){
        std::error_code ec2;
        const std::string target = fs::read_symlink(e.path(), ec2).string();
        if(!ec2 && (target == path || target == path + " (deleted)")) ++n;
    }
    return n;
}
#else
static int helperThreads(){ return 0; }
static int openDescriptors(const fs::path&){ return 0; }
#endif

static int onTimedCancel(void* user){
    Timed* t = (Timed*)user;
    const int n = ++t->polls;
    if(t->sleepMs) std::this_thread::sleep_for(std::chrono::milliseconds(t->sleepMs));
#if defined(__linux__)
    // One look can miss a thread that runs: a listing of /proc/self/task skips entries when other threads end meanwhile.
    // The helper runs until it is stopped, so more looks find it, and none finds one that never started.
    while(!t->sawHelper && t->looks < 500){
        ++t->looks;
        t->sawHelper = helperThreads() > 0;
        if(!t->sawHelper) std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
#endif
    return t->cancelAt > 0 && n >= t->cancelAt;
}
static void onTiming(double read, double feed, double finish, double verify, void* user){
    Timed* t = (Timed*)user;
    ++t->timingCalls; t->read = read; t->feed = feed; t->finish = finish; t->verify = verify;
}
static piw::Callbacks timedCallbacks(Timed& t){
    piw::Callbacks cb;
    cb.cancel = onTimedCancel; cb.timing = onTiming; cb.user = &t;
    return cb;
}

static void writebackTests(const std::string& exe, const fs::path& work, const fs::path& zdir, const fs::path& trunc){
    std::printf("[writeback and timing]\n");
    const Setting buffered("PIW_ENGINE_IO", "buffered");   // the helper only serves writes through the page cache
#if defined(__linux__)
    const bool onLinux = true;
#else
    const bool onLinux = false;
#endif
    // 256 x 256 x 128 uint16 in 64^3 blocks: 32 blocks, a poll after each (and one before the volume)
    const Dims d = {256, 256, 128};
    const std::vector<uint16_t> v = makeTyped<uint16_t>(d, 3);
    const int64_t st[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
    auto in64 = [&](const fs::path& out){
        piw::WriteOptions o = writeOptions(out, piw::DataType::UInt16, d);
        o.hasBlockSize = true;   // whichever writer: its default can be larger
        for(uint64_t& b : o.blockSize) b = 64;
        return o;
    };
    piw::Volume vol; vol.data = v.data(); vol.stride[0] = st[0]; vol.stride[1] = st[1]; vol.stride[2] = st[2];
    // the call returned: no descriptor of the output, and no helper thread. join() returns when the kernel
    // clears the thread's id, a moment before the thread leaves /proc/self/task: a joined thread is gone
    // within that wait, a helper that was not stopped would still be listed (it runs until stopped).
    // The file is written as <out>.partial: no descriptor of either name, and no partial file left.
    auto released = [&](const fs::path& out){
        const fs::path partial = out.string() + ".partial";
        const int fds = openDescriptors(out) + openDescriptors(partial);
        int threads = helperThreads();
        for(int i = 0; i < 100 && threads; ++i){
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            threads = helperThreads();
        }
        return std::string(threads ? std::to_string(threads) + " helper thread(s) left; " : "") +
               (fds ? std::to_string(fds) + " descriptor(s) of the output left; " : "") +
               (fs::exists(partial) ? "the partial file is left" : "");
    };
    {
        const fs::path out = work/"wb_written.ims";
        Timed t; t.sleepMs = 40;   // about 1.3 s of feeding: the helper asks for the writeback twice
        const piw::Status s = piw::writeVolumes(in64(out), {vol}, timedCallbacks(t));
        const std::string left = released(out);
        check(s.ok() && fs::exists(out) && infoOf(out).datasets.size() > 1, "written: ok, a complete file (" + s.message + ")");
        check(!onLinux || t.sawHelper, "written: the helper thread ran while the file was written");
        check(left.empty(), "written: the helper is joined and its descriptor closed when the call returns " + left);
        check(t.timingCalls == 1 && t.read == 0 && t.feed >= 1.2 && t.finish >= 0 && t.finish < 60 && t.verify >= 0 && t.verify < 60,
              "written: the timing callback once (read " + std::to_string(t.read) + " s, feed " + std::to_string(t.feed) +
              " s, verify " + std::to_string(t.verify) +
              " s, finish " + std::to_string(t.finish) + " s)");
        fs::remove(out);
    }
    for(int rep = 0; rep < 2; ++rep){
        const fs::path out = work/"wb_cancel.ims";
        Timed t; t.sleepMs = 40; t.cancelAt = 20;   // after 0.8 s
        const piw::Status s = piw::writeVolumes(in64(out), {vol}, timedCallbacks(t));
        const std::string left = released(out);
        check(s.code == piw::Code::Cancelled && !fs::exists(out) && (!onLinux || t.sawHelper) && left.empty() && t.timingCalls == 0,
              "cancel part-way: Cancelled, the helper (seen running) joined and its descriptor closed, output removed, "
              "no timing " + left);
    }
    {
        // a truncated chunk: the read fails after the writer (and its helper) started
        const fs::path out = work/"wb_trunc.ims";
        Timed t;
        piw::ConvertOptions o = optionsFor("zarr", findFiles(trunc, {"CamA"}), out, "");
        const piw::Status s = piw::convert(o, timedCallbacks(t));
        const std::string left = released(out);
        check(s.code == piw::Code::ReadFailed && !fs::exists(out) && (!onLinux || t.sawHelper) && left.empty() && t.timingCalls == 0,
              "failed read: ReadFailed, the helper joined and its descriptor closed, output removed " + left);
    }
#ifndef _WIN32
    if(canLimitFileSize(work, "failed write with the write-behind helper")){
        // a failed write: a file-size limit (SIGXFSZ ignored, so the write fails with EFBIG) below the size of
        // the file, whose random data does not compress
        std::vector<uint16_t> noise(d.n());
        std::mt19937 rng(7);
        for(auto& x : noise) x = (uint16_t)(rng() & 0xffff);
        piw::Volume nv = vol; nv.data = noise.data();
        const fs::path out = work/"wb_limit.ims";
        Timed t; t.sleepMs = 5;
        struct rlimit before;
        getrlimit(RLIMIT_FSIZE, &before);
        void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
        std::fflush(stdout);
        struct rlimit limit = before;
        limit.rlim_cur = 1 << 20;
        setrlimit(RLIMIT_FSIZE, &limit);
        const piw::Status s = piw::writeVolumes(in64(out), {nv}, timedCallbacks(t));
        setrlimit(RLIMIT_FSIZE, &before);
        signal(SIGXFSZ, handler);
        const std::string left = released(out);
        check(s.code == piw::Code::WriteFailed && !fs::exists(out) && (!onLinux || t.sawHelper) && left.empty() && t.timingCalls == 0,
              "failed write (file-size limit): WriteFailed, the helper joined and its descriptor closed, output removed (" +
              s.message + ") " + left);
    }
#endif
    {
        // the command line prints the timing line on stderr with PIW_TIMING=1 only
        const fs::path od = work/"wb_cli"; fs::create_directories(od);
        const std::string args = "-P CamA -F \"" + native(zdir) + "\" -o \"" + native(od) + "\" -r zarr -v 1,1,1";
#ifdef _WIN32
        _putenv_s("PIW_TIMING", "1");
#else
        setenv("PIW_TIMING", "1", 1);
#endif
        const int rc = runExe(exe, args, work/"wb_cli_timing.log");
#ifdef _WIN32
        _putenv_s("PIW_TIMING", "");
#else
        unsetenv("PIW_TIMING");
#endif
        const std::string withTiming = readText(work/"wb_cli_timing.log");
        const int rc2 = runExe(exe, args, work/"wb_cli_plain.log");
        const std::string plain = readText(work/"wb_cli_plain.log");
        check(rc == 0 && countLines(withTiming, "Timing: read ") == 1 && withTiming.find(" s, finish and close ") != std::string::npos &&
              withTiming.find(" s, verify ") != std::string::npos, "PIW_TIMING=1: one timing line");
        check(rc2 == 0 && plain.find("Timing:") == std::string::npos, "without PIW_TIMING: no timing line");
        fs::remove_all(od);
    }
}

// --- Small blocks filled several at a time (src/converter.cpp's FillPool) ---
// For ImarisWriter: blocks under 8 MiB are filled in batches by up to 16 threads ("piw-fill" on Linux) and handed to the Imaris
// writer one by one in the order of one-at-a-time filling: every case must give the file of numThreads = 1
// (the serial fill), with the same number of cancel polls (one per block, and one per volume); a cancel in the
// middle of a batch stops the call at that poll, and a failed write (whose error surfaces at a later CopyBlock
// or at the finish) gives WriteFailed; either way the output is removed and no fill thread is left.
#if defined(__linux__)
static int fillThreads(){ return threadsNamed("piw-fill"); }
#else
static int fillThreads(){ return 0; }
#endif

struct FillWatch {
    int polls = 0;
    int cancelAt = 0;          // 0: never
    int maxFill = 0;           // the most fill threads seen at a poll
};
static int onFillPoll(void* user){
    FillWatch* w = (FillWatch*)user;
    const int n = ++w->polls;
    w->maxFill = std::max(w->maxFill, fillThreads());
    return w->cancelAt > 0 && n >= w->cancelAt;
}

// No fill thread left once the call has returned (join() returns a moment before the thread leaves
// /proc/self/task, as for the writeback helper above).
static int leftOf(int (*threads)()){
    int n = threads();
    for(int i = 0; i < 100 && n; ++i){
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        n = threads();
    }
    return n;
}
static int fillThreadsLeft(){ return leftOf(fillThreads); }

// The process's threads (Linux: /proc/self/task; elsewhere 0, so that the checks with it hold by themselves), and
// their names with how many have each (for a failure's message).
#if defined(__linux__)
static int processThreads(){
    int n = 0;
    std::error_code ec;
    for(fs::directory_iterator e("/proc/self/task", ec), end; !ec && e != end; e.increment(ec)) ++n;
    return n;
}
static std::string threadNames(){
    std::vector<std::string> names;
    std::error_code ec;
    for(fs::directory_iterator e("/proc/self/task", ec), end; !ec && e != end; e.increment(ec)){
        const std::string name = threadName(e->path());
        if(!name.empty()) names.push_back(name);
    }
    std::sort(names.begin(), names.end());
    std::string text;
    for(size_t i = 0; i < names.size();){
        size_t k = i;
        while(k < names.size() && names[k] == names[i]) ++k;
        text += (text.empty() ? "" : ", ") + names[i] + " x" + std::to_string(k - i);
        i = k;
    }
    return "[" + text + "]";
}
#else
static int processThreads(){ return 0; }
static std::string threadNames(){ return ""; }
#endif
// The process's threads after a call, once those leaving have left (up to 1 s, as for fillThreadsLeft).
static int processThreadsAfter(int before){
    int n = processThreads();
    for(int i = 0; i < 100 && n > before; ++i){
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        n = processThreads();
    }
    return n;
}

template<typename T> static piw::Status fillWrite(const fs::path& out, const Dims& d, const T* data, const int64_t st[3],
                                                  const uint64_t* block, int threads, FillWatch& w){
    piw::WriteOptions o = writeOptions(out, typeOf<T>(), d);
    if(block){ o.hasBlockSize = true; for(int i = 0; i < 3; ++i) o.blockSize[i] = block[i]; }
    o.numThreads = threads;
    piw::Volume v; v.data = data; v.stride[0] = st[0]; v.stride[1] = st[1]; v.stride[2] = st[2];
    piw::Callbacks cb; cb.cancel = onFillPoll; cb.user = &w;
    return piw::writeVolumes(o, {v}, cb);
}

template<typename T> static void fillBatchCases(const fs::path& work, bool onLinux){
    // no multiple of any block size used here along any axis
    const Dims d = {301, 157, 83};
    const std::vector<T> v = makeTyped<T>(d, 9);
    const int64_t xFast[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
    const int64_t yFast[3] = {(int64_t)d.y, 1, (int64_t)(d.x*d.y)};
    const std::vector<T> vy = relayout(v, d, yFast);
    const std::string tag = typeName<T>();
    struct Case { const char* what; uint64_t block[3]; int threads; bool strided; };
    const Case cases[] = {
        {"64^3 blocks (30, under one batch), 8 threads", {64, 64, 64}, 8, false},
        {"32x32x16 blocks (300: batches of 256 and a rest), 24 threads", {32, 32, 16}, 24, false},
        {"32x32x16 blocks from a (z, y, x) C-contiguous source, 4 threads", {32, 32, 16}, 4, true},
        {"256x157x64 blocks (4, fewer than the threads), 16 threads", {256, 157, 64}, 16, false},
        {"64^3 blocks, 8 threads", {64, 64, 64}, 8, false},
        {"64^3 blocks, 2 threads (one fill thread)", {64, 64, 64}, 2, false},
        {"256x256x128 blocks (8 MiB or more from 16-bit samples: one at a time, threaded rows)", {256, 256, 128}, 8, false},
        {"a block as large as the image (1 block)", {301, 157, 83}, 8, false},
    };
    for(int k = 0; k < (int)(sizeof(cases)/sizeof(cases[0])); ++k){
        const Case& c = cases[k];
        const bool big = c.block[0]*c.block[1]*c.block[2]*sizeof(T) >= (8u << 20);
        uint64_t nBlocks = 1;
        for(int a = 0; a < 3; ++a) nBlocks *= ((a == 0 ? d.x : a == 1 ? d.y : d.z) + c.block[a] - 1)/c.block[a];
        const fs::path ref = work/("fill_" + tag + "_ref" + std::to_string(k) + ".ims"), out = work/("fill_" + tag + "_" + std::to_string(k) + ".ims");
        FillWatch wr, wb;
        piw::Status s = fillWrite<T>(ref, d, v.data(), xFast, c.block, 1, wr);
        check(s.ok() && wr.maxFill == 0, tag + " " + c.what + ": numThreads = 1, no fill thread (" + s.message + ")");
        std::vector<T> back;
        if(k == 0) check(readWhole(ref, 0, d, back) && back == v, tag + ": the serial fill's level 0 equals the source");
        s = c.strided ? fillWrite<T>(out, d, vy.data(), yFast, c.block, c.threads, wb) : fillWrite<T>(out, d, v.data(), xFast, c.block, c.threads, wb);
        check(s.ok(), tag + " " + c.what + " (" + s.message + ")");
        if(!s.ok()) continue;
        checkSameInfo(ref, out, tag + " " + c.what + ": the file of numThreads = 1");
        check(wb.polls == wr.polls, tag + " " + c.what + ": the same cancel polls (" + std::to_string(wb.polls) + " and " +
              std::to_string(wr.polls) + ")");
        const bool expectFill = !big && nBlocks > 1 && onLinux;
        const int wantFill = std::min(c.threads, 16) - 1;
        check(!onLinux || (expectFill ? wb.maxFill == wantFill : wb.maxFill == 0),
              tag + " " + c.what + ": " + std::to_string(wb.maxFill) + " fill thread(s) seen, " +
              std::to_string(expectFill ? wantFill : 0) + " expected");
        check(fillThreadsLeft() == 0, tag + " " + c.what + ": no fill thread left");
        fs::remove(ref); fs::remove(out);
    }
}

static void fillBatchTests(const fs::path& work){
    std::printf("[small blocks filled several at a time]\n");
    const Setting imarisWriter("PIW_ENGINE", "iw");   // the direct engine (tests/enginetest.cpp) has no fill
#if defined(__linux__)
    const bool onLinux = true;
#else
    const bool onLinux = false;
#endif
    fillBatchCases<uint16_t>(work, onLinux);
    fillBatchCases<uint8_t>(work, onLinux);
    fillBatchCases<float>(work, onLinux);
    const Dims d = {301, 157, 83};
    const int64_t xFast[3] = {1, (int64_t)d.x, (int64_t)(d.x*d.y)};
    const uint64_t small[3] = {32, 32, 16};   // 300 blocks: the first batch holds 256
    {
        const std::vector<uint16_t> v = makeTyped<uint16_t>(d, 9);
        for(int rep = 0; rep < 3; ++rep){
            const fs::path out = work/"fill_cancel.ims";
            FillWatch w; w.cancelAt = 100 + 40*rep;   // in the middle of the first batch
            const piw::Status s = fillWrite<uint16_t>(out, d, v.data(), xFast, small, 8, w);
            check(s.code == piw::Code::Cancelled && w.polls == w.cancelAt && !fs::exists(out) &&
                  !fs::exists(out.string() + ".partial") && fillThreadsLeft() == 0 && (!onLinux || w.maxFill == 7),
                  "cancel at poll " + std::to_string(w.cancelAt) + " (in a batch): Cancelled there, output removed, no fill thread left (" +
                  s.message + ")");
        }
    }
#ifndef _WIN32
    if(canLimitFileSize(work, "failed write with fill threads")){
        // a failed write: a file-size limit (SIGXFSZ ignored, so the write fails with EFBIG) below the size of the
        // file, whose random data does not compress. The writer thread's error surfaces at a later CopyBlock or at
        // the finish, so only the outcome is checked: WriteFailed, the output removed, no fill thread left.
        std::vector<uint16_t> noise(d.n());
        std::mt19937 rng(11);
        for(auto& x : noise) x = (uint16_t)(rng() & 0xffff);
        const fs::path out = work/"fill_limit.ims";
        FillWatch w;
        struct rlimit before;
        getrlimit(RLIMIT_FSIZE, &before);
        void (*handler)(int) = signal(SIGXFSZ, SIG_IGN);
        std::fflush(stdout);
        struct rlimit limit = before;
        limit.rlim_cur = 1 << 20;
        setrlimit(RLIMIT_FSIZE, &limit);
        const piw::Status s = fillWrite<uint16_t>(out, d, noise.data(), xFast, small, 8, w);
        setrlimit(RLIMIT_FSIZE, &before);
        signal(SIGXFSZ, handler);
        check(s.code == piw::Code::WriteFailed && !fs::exists(out) && !fs::exists(out.string() + ".partial") && fillThreadsLeft() == 0,
              "failed write (file-size limit; " + std::to_string(w.polls) + " of 301 polls made): WriteFailed, "
              "output removed, no fill thread left (" + s.message + ")");
    }
#endif
}

// --- Fail-safe output (A-9): <name>.partial until the file is complete and checked ---
static void failSafeTests(const fs::path& work, const fs::path& zdir, const fs::path& trunc){
    std::printf("[fail-safe output]\n");
    const Dims d = {150, 90, 40};
    const std::vector<uint16_t> v = makeTyped<uint16_t>(d, 5);
    piw::Volume vol; vol.data = v.data(); vol.stride[0] = 1; vol.stride[1] = (int64_t)d.x; vol.stride[2] = (int64_t)(d.x*d.y);
    const fs::path out = work/"fs_out.ims", partial = work/"fs_out.ims.partial";
    { std::ofstream(out) << "keep"; }
    {
        Recorder rec; rec.cancelOnPoll = 1;
        const piw::Status s = piw::writeVolumes(writeOptions(out, piw::DataType::UInt16, d), {vol}, callbacksFor(rec));
        check(s.code == piw::Code::Cancelled && readText(out) == "keep" && !fs::exists(partial),
              "cancel: the existing file is left as it was, no partial file (" + s.message + ")");
        Recorder readRec;
        const piw::Status r = piw::convert(optionsFor("zarr", findFiles(trunc, {"CamA"}), out, ""), callbacksFor(readRec));
        check(r.code == piw::Code::ReadFailed && readText(out) == "keep" && !fs::exists(partial),
              "failed read: the existing file is left as it was, no partial file (" + r.message + ")");
    }
    {
        Recorder rec;
        const piw::Status s = piw::writeVolumes(writeOptions(out, piw::DataType::UInt16, d), {vol}, callbacksFor(rec));
        piw::ImsVerifyResult r;
        const piw::Status vs = piw::verifyIms(native(out), &r);
        check(s.ok() && !fs::exists(partial) && vs.ok() && r.size[0] == d.x && r.size[1] == d.y && r.size[2] == d.z &&
              r.dataType == piw::DataType::UInt16 && r.timepoints == 1 && r.channels == 1 && r.levels == infoOf(out, false).levels &&
              r.chunks > 0, "written: the file replaces the existing one, verifyIms finds it complete (" + s.message + vs.message + ")");
        std::uint64_t chunks = 0;
        for(const piw::ImsDataset& ds : infoOf(out, false).datasets) chunks += ds.chunks;
        check(r.chunks == chunks, "verifyIms counts every chunk (" + std::to_string(r.chunks) + " of " + std::to_string(chunks) + ")");
    }
    {
        Recorder rec;
        piw::WriteOptions o = writeOptions(work/"fs_noverify.ims", piw::DataType::UInt8, d);
        o.verify = false;
        const std::vector<uint8_t> v8 = makeTyped<uint8_t>(d, 6);
        piw::Volume v8v = vol; v8v.data = v8.data();
        const piw::Status s = piw::writeVolumes(o, {v8v}, callbacksFor(rec));
        check(s.ok() && piw::verifyIms(native(work/"fs_noverify.ims")).ok() && !fs::exists(work/"fs_noverify.ims.partial"),
              "verify = false: written and renamed (" + s.message + ")");
        check(endsWithFinishLines(rec.text, native(work/"fs_noverify.ims"), false),
              "verify = false: the messages end with finishing and renaming the file, no check");
        piw::ConvertOptions c = optionsFor("zarr", findFiles(zdir, {"CamA"}), work/"fs_noverify2.ims", "");
        c.verify = false;
        Recorder crec;
        const piw::Status cs = piw::convert(c, callbacksFor(crec));
        check(cs.ok() && piw::verifyIms(native(work/"fs_noverify2.ims")).ok(), "convert with verify = false (" + cs.message + ")");
        check(endsWithFinishLines(crec.text, native(work/"fs_noverify2.ims"), false),
              "convert with verify = false: the messages end with finishing and renaming the file, no check");
    }
    {
        const fs::path dir = work/"fs_dir.ims";
        fs::create_directories(dir);
        Recorder rec;
        const piw::Status s = piw::writeVolumes(writeOptions(dir, piw::DataType::UInt16, d), {vol}, callbacksFor(rec));
        const piw::Status c = piw::convert(optionsFor("zarr", findFiles(zdir, {"CamA"}), dir, ""), callbacksFor(rec));
        check(s.code == piw::Code::WriteFailed && c.code == piw::Code::WriteFailed && rec.polls == 0 && fs::is_directory(dir) &&
              !fs::exists(dir.string() + ".partial"), "a folder of the output's name: WriteFailed before any work (" + s.message + ")");
    }
    {
        piw::ImsVerifyResult r;
        const piw::Status missing = piw::verifyIms(native(work/"fs_missing.ims"), &r);
        { std::ofstream(work/"fs_text.ims") << "not an hdf5 file"; }
        const piw::Status text = piw::verifyIms(native(work/"fs_text.ims"), &r);
        check(missing.code == piw::Code::NotFound && text.code == piw::Code::ReadFailed && r.levels == 0,
              "verifyIms: a missing file NotFound, a text file ReadFailed (" + missing.message + "; " + text.message + ")");
    }
}

#ifdef _WIN32
// Holds a file open (fopen: shared for reading and writing, not for delete, so it can be neither moved,
// replaced nor removed) from construction until release(), or for aMilliseconds after start() on a thread.
class Holder {
public:
    explicit Holder(const fs::path& aFile) : mFile(std::fopen(aFile.string().c_str(), "rb")) {}
    ~Holder(){ if(mThread.joinable()) mThread.join(); release(); }
    bool held() const { return mFile != nullptr; }
    void start(int aMilliseconds){
        mThread = std::thread([this, aMilliseconds]{ std::this_thread::sleep_for(std::chrono::milliseconds(aMilliseconds)); release(); });
    }
    void release(){ std::lock_guard<std::mutex> lock(mMutex); if(mFile){ std::fclose(mFile); mFile = nullptr; } }
private:
    std::mutex mMutex;
    FILE* mFile;
    std::thread mThread;
};

static double secondsOf(const std::function<void()>& aCall){
    const auto t0 = std::chrono::steady_clock::now();
    aCall();
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

static void writeFile(const fs::path& p, const std::string& text){ std::ofstream(p, std::ios::binary) << text; }

// The final rename and removes on Windows wait up to 2 s for another program's handle (src/piwfile.h). The
// time bounds are wide: a CI runner's own scanner can hold files too.
static void windowsMoveTests(const fs::path& work, const fs::path& zdir){
    std::printf("[Windows: moves and removes that wait for a handle]\n");
    const fs::path dir = work/"winmove";
    fs::create_directories(dir);
    const fs::path src = dir/"src.bin", dst = dir/"dst.bin";
    {
        writeFile(src, "new"); writeFile(dst, "old");
        Holder h(dst); h.start(300);
        unsigned long e = 1;
        const double t = secondsOf([&]{ e = piw::detail::replaceFile(src.string(), dst.string()); });
        check(e == 0 && t >= 0.25 && t <= 1.5 && readText(dst) == "new" && !fs::exists(src),
              "replaceFile onto a target held 300 ms: done after " + std::to_string(t) + " s (" + std::to_string(e) + ")");
    }
    {
        writeFile(src, "new"); writeFile(dst, "old");
        Holder h(dst); h.start(3000);
        unsigned long e = 0;
        const double t = secondsOf([&]{ e = piw::detail::replaceFile(src.string(), dst.string()); });
        check(e != 0 && t >= 1.9 && t <= 3.0 && fs::exists(src),
              "replaceFile onto a target held 3 s: fails after " + std::to_string(t) + " s, the source still there (" +
              piw::detail::windowsErrorText(e) + ")");
        h.release();
        check(readText(dst) == "old", "replaceFile onto a target held 3 s: the target unchanged");
    }
    {
        writeFile(src, "new"); writeFile(dst, "old");
        Holder h(src); h.start(300);
        unsigned long e = 1;
        const double t = secondsOf([&]{ e = piw::detail::replaceFile(src.string(), dst.string()); });
        check(e == 0 && t >= 0.25 && t <= 1.5 && readText(dst) == "new", "replaceFile of a source held 300 ms: done after " +
              std::to_string(t) + " s (" + std::to_string(e) + ")");
    }
    {
        writeFile(src, "new");
        const fs::path folder = dir/"folder";
        fs::create_directories(folder);
        unsigned long e = 0;
        double t = secondsOf([&]{ e = piw::detail::replaceFile(src.string(), folder.string()); });
        check(e != 0 && t < 0.5 && fs::exists(src) && fs::is_directory(folder),
              "replaceFile onto a folder: fails at once (" + std::to_string(t) + " s, " + piw::detail::windowsErrorText(e) + ")");
        const fs::path ro = dir/"readonly.bin";
        writeFile(ro, "old");
        fs::permissions(ro, fs::perms::owner_write | fs::perms::group_write | fs::perms::others_write, fs::perm_options::remove);
        t = secondsOf([&]{ e = piw::detail::replaceFile(src.string(), ro.string()); });
        check(e != 0 && t < 0.5 && fs::exists(src) && readText(ro) == "old",
              "replaceFile onto a read-only file: fails at once (" + std::to_string(t) + " s, " + piw::detail::windowsErrorText(e) + ")");
        fs::permissions(ro, fs::perms::owner_write, fs::perm_options::add);
    }
    {
        writeFile(dst, "old");
        Holder h(dst); h.start(300);
        unsigned long e = 1;
        const double t = secondsOf([&]{ e = piw::detail::removeFile(dst.string()); });
        check(e == 0 && t >= 0.25 && t <= 1.5 && !fs::exists(dst), "removeFile of a file held 300 ms: done after " +
              std::to_string(t) + " s (" + std::to_string(e) + ")");
    }
    // End to end: the old output held for the whole conversion, and held until 300 ms after "Renaming to"
    const fs::path out = dir/"held.ims", partial = dir/"held.ims.partial";
    std::vector<std::vector<std::string>> files;
    piw::findInputFiles({native(zdir)}, {"CamA"}, "zarr", files);
    const piw::ConvertOptions o = optionsFor("zarr", files, out, "");
    {
        writeFile(out, "old");
        Holder h(out);
        Recorder rec;
        const piw::Status s = piw::convert(o, callbacksFor(rec));
        h.release();
        check(s.code == piw::Code::WriteFailed && s.message.find(native(partial)) != std::string::npos &&
              s.message.find("Windows error") != std::string::npos && piw::verifyIms(native(partial)).ok() && readText(out) == "old",
              "the old output held for the whole conversion: WriteFailed, the complete file kept as .partial, the old output unchanged (" +
              s.message + ")");
        fs::remove(partial);
    }
    {
        writeFile(out, "old");
        struct Hook { Recorder rec; Holder* holder; };
        Holder h(out);
        Hook hook; hook.holder = &h;
        piw::Callbacks cb = callbacksFor(hook.rec);
        cb.user = &hook;
        cb.message = [](const char* text, void* user){
            Hook* k = (Hook*)user;
            onMessage(text, &k->rec);
            if(!std::strncmp(text, "Renaming to ", 12)) k->holder->start(300);
        };
        cb.progress = [](float f, unsigned long long b, void* user){ onProgress(f, b, &((Hook*)user)->rec); };
        cb.cancel = [](void* user){ return onCancel(&((Hook*)user)->rec); };
        const piw::Status s = piw::convert(o, cb);
        check(s.ok() && !fs::exists(partial) && piw::verifyIms(native(out)).ok(),
              "the old output held until 300 ms after \"Renaming to\": written (" + s.message + ")");
    }
    // Paths longer than MAX_PATH in the \\?\ form: the moves and removes go through the W functions
    {
        std::string longName = "long";
        while((native(dir).size() + 2*longName.size() + 40) < 300) longName += "_0123456789";
        const std::string q = "\\\\?\\" + native(dir) + "\\" + longName + "\\" + longName;
        std::error_code ec;
        fs::create_directories(fs::path(q), ec);
        const std::string lout = q + "\\output.ims", lpartial = lout + ".partial";
        check(!ec && lpartial.size() >= 260, "a \\\\?\\ folder whose .partial path has " + std::to_string(lpartial.size()) +
              " characters (" + ec.message() + ")");
        Recorder rec;
        piw::ConvertOptions lo = optionsFor("zarr", files, out, "");
        lo.outputFile = lout;
        piw::Status s = piw::convert(lo, callbacksFor(rec));
        check(s.ok() && fs::exists(fs::path(lout)) && !fs::exists(fs::path(lpartial)) && piw::verifyIms(lout).ok(),
              "convert to a \\\\?\\ path of " + std::to_string(lout.size()) + " characters: renamed, verified (" + s.message + ")");
        s = piw::convert(lo, callbacksFor(rec));
        check(s.ok() && !fs::exists(fs::path(lpartial)), "the same again: the old output replaced (" + s.message + ")");
        const std::string a = q + "\\a.bin", b = q + "\\b.bin";
        writeFile(fs::path(a), "a");
        check(piw::detail::replaceFile(a, b) == 0 && !fs::exists(fs::path(a)) && fs::exists(fs::path(b)),
              "replaceFile of a long \\\\?\\ path");
        check(piw::detail::removeFile(b) == 0 && !fs::exists(fs::path(b)), "removeFile of a long \\\\?\\ path");
        // a failed conversion there removes its partial file
        lo.files = findFiles(work/"trunc", {"CamA"});
        lo.outputFile = q + "\\failed.ims";
        s = piw::convert(lo, callbacksFor(rec));
        check(s.code == piw::Code::ReadFailed && !fs::exists(fs::path(lo.outputFile + ".partial")),
              "a failed conversion to a long \\\\?\\ path: its partial file removed (" + s.message + ")");
        // (removed one by one: std::filesystem::remove_all of a \\?\ folder never returns with MinGW's libstdc++)
        piw::detail::removeFile(lout);
        const std::wstring top = L"\\\\?\\" + fs::path(dir/longName).make_preferred().wstring();
        _wrmdir((top + L"\\" + fs::path(longName).wstring()).c_str());
        _wrmdir(top.c_str());
    }
    // Double-byte code pages: the trail byte 0x5C of a character (Shift-JIS 0x95 0x5C) is not a '\'
    {
        const std::string sjis = std::string("C:\\d\x95\x5C\\x\\");
        check(piw::detail::forwardSlashes(sjis, 932) == std::string("C:/d\x95\x5C/x/"),
              "forwardSlashes in code page 932 keeps the trail byte 0x5C");
        check(piw::detail::forwardSlashes(sjis, 1252) == std::string("C:/d\x95//x/"),
              "forwardSlashes in code page 1252 writes every 0x5C as '/'");
        check(piw::detail::forwardSlashes(std::string("\x81\\\x81"), 932) == std::string("\x81\\\x81"),
              "forwardSlashes in code page 932: a lead byte at the end is kept");
    }
}
#endif

// --- ImageJ stacks ---

// A little-endian, classic TIFF of N slices of W x H uint16 (data: slice p, row r, column c at p*W*H + r*W + c), each
// slice one strip. dirs == 1: one directory, its strip the first slice and the rest after it, contiguous (ImageJ's
// layout for a stack); dirs == N: a directory per slice. desc: the first directory's ImageDescription ("" none).
// packbits: the first slice PackBits-compressed (dirs == 1 only).
static void writeRawTiff(const fs::path& path, uint32_t W, uint32_t H, uint32_t N, const std::vector<uint16_t>& data,
                         uint32_t dirs, const std::string& desc, bool packbits = false){
    std::vector<uint8_t> f(8, 0);
    auto put16 = [&](size_t at, uint32_t v){ f[at] = (uint8_t)v; f[at + 1] = (uint8_t)(v >> 8); };
    auto put32 = [&](size_t at, uint32_t v){ for(int i = 0; i < 4; ++i) f[at + i] = (uint8_t)(v >> (8*i)); };
    f[0] = 'I'; f[1] = 'I'; put16(2, 42);
    const size_t descAt = f.size();
    f.insert(f.end(), desc.begin(), desc.end()); f.push_back(0);
    if(f.size() % 2) f.push_back(0);
    const size_t sliceBytes = (size_t)W*H*2;
    std::vector<size_t> stripAt(N), stripBytes(N, sliceBytes);
    if(packbits){
        // literal runs of at most 128 bytes (a header byte n - 1, then n bytes), row by row
        stripAt[0] = f.size();
        for(uint32_t r = 0; r < H; ++r){
            std::vector<uint8_t> row(W*2);
            for(uint32_t c = 0; c < W; ++c){ row[2*c] = (uint8_t)data[r*W + c]; row[2*c + 1] = (uint8_t)(data[r*W + c] >> 8); }
            for(size_t i = 0; i < row.size(); i += 128){
                const size_t n = std::min<size_t>(128, row.size() - i);
                f.push_back((uint8_t)(n - 1)); f.insert(f.end(), row.begin() + i, row.begin() + i + n);
            }
        }
        stripBytes[0] = f.size() - stripAt[0];
    }
    else for(uint32_t p = 0; p < N; ++p){
        stripAt[p] = f.size();
        for(size_t i = 0; i < (size_t)W*H; ++i){ const uint16_t v = data[(size_t)p*W*H + i]; f.push_back((uint8_t)v); f.push_back((uint8_t)(v >> 8)); }
    }
    if(f.size() % 2) f.push_back(0);
    size_t link = 4;   // where the offset of the next directory goes
    for(uint32_t d = 0; d < dirs; ++d){
        struct E { uint16_t tag, type; uint32_t count, value; };
        std::vector<E> e = {{256, 4, 1, W}, {257, 4, 1, H}, {258, 3, 1, 16}, {259, 3, 1, packbits ? 32773u : 1u},
                            {262, 3, 1, 1}};
        if(d == 0 && !desc.empty()) e.push_back({270, 2, (uint32_t)desc.size() + 1, (uint32_t)descAt});
        e.push_back({273, 4, 1, (uint32_t)stripAt[d]}); e.push_back({277, 3, 1, 1}); e.push_back({278, 4, 1, H});
        e.push_back({279, 4, 1, (uint32_t)stripBytes[d]}); e.push_back({339, 3, 1, 1});
        const size_t at = f.size();
        put32(link, (uint32_t)at);
        f.resize(at + 2 + 12*e.size() + 4, 0);
        put16(at, (uint32_t)e.size());
        for(size_t i = 0; i < e.size(); ++i){
            const size_t q = at + 2 + 12*i;
            put16(q, e[i].tag); put16(q + 2, e[i].type); put32(q + 4, e[i].count);
            if(e[i].type == 3) put16(q + 8, e[i].value); else put32(q + 8, e[i].value);
        }
        link = at + 2 + 12*e.size();
    }
    std::ofstream out(path, std::ios::binary);
    out.write((const char*)f.data(), (std::streamsize)f.size());
}

// The .ims's level 0 against the TIFF's slices 0 .. Z-1: Imaris X is the TIFF's row, Y its column, Z its slice.
static bool imsHoldsSlices(const fs::path& ims, const std::vector<uint16_t>& data, uint32_t W, uint32_t H, uint32_t Z){
    const piw::ImsInfo info = infoOf(ims, false);
    if(info.size[0] != H || info.size[1] != W || info.size[2] != Z){
        std::printf("  %s: size %llu x %llu x %llu, expected %u x %u x %u\n", ims.filename().string().c_str(),
                    (unsigned long long)info.size[0], (unsigned long long)info.size[1], (unsigned long long)info.size[2], H, W, Z);
        return false;
    }
    std::vector<uint16_t> v;
    const Dims d = {H, W, Z};
    if(!readWhole(ims, 0, d, v)) return false;
    for(uint32_t p = 0; p < Z; ++p)
        for(uint32_t c = 0; c < W; ++c)
            for(uint32_t r = 0; r < H; ++r)
                if(v[r + (size_t)c*H + (size_t)p*H*W] != data[(size_t)p*W*H + (size_t)r*W + c]) return false;
    return true;
}

static void imageJTests(const std::string& exe, const fs::path& work){
    std::printf("[ImageJ stacks]\n");
    const uint32_t W = 90, H = 70, N = 200;
    std::vector<uint16_t> data((size_t)W*H*N);
    for(uint32_t p = 0; p < N; ++p)
        for(uint32_t r = 0; r < H; ++r)
            for(uint32_t c = 0; c < W; ++c) data[(size_t)p*W*H + (size_t)r*W + c] = (uint16_t)((c*7 + r*13 + p*17) % 4093 + 1);
    const fs::path ij = work/"ij", multi = work/"ij_multi", packed = work/"ij_packbits";
    for(const fs::path& d : {ij, multi, packed}) fs::create_directories(d);
    const std::string n = std::to_string(N);
    writeRawTiff(ij/"S_t0000.tif", W, H, N, data, 1, "ImageJ=1.54f\nimages=" + n + "\nslices=" + n + "\nunit=micron\nloop=false\n");
    // its description claims 3 slices: the directories (N) count
    writeRawTiff(multi/"S_t0000.tif", W, H, N, data, N, "ImageJ=1.54f\nimages=3\nslices=3\nloop=false\n");
    writeRawTiff(packed/"S_t0000.tif", W, H, N, data, 1, "ImageJ=1.54f\nimages=" + n + "\nslices=" + n + "\nloop=false\n", true);
    TiffInfo info;
    check(!getTiffInfo((ij/"S_t0000.tif").string().c_str(), info) && info.imageJ && info.directories == 1 && info.z == N,
          "the one-directory stack is read as ImageJ, " + n + " slices (cpp-tiff's getTiffInfo)");

    // piw::convert, whole and in slabs, with 1 thread and 4; each against the file of the same slices in N directories,
    // converted with the same options. Slabs: blocks of 32 x 32 x 16 and -C ...,16 make 16-slice slabs (13 of them), each
    // read with a slice range (a TIFF's blocks default to 78 slices, and a -C of fewer slices is rounded up to them).
    const uint64_t blocks[3] = {32, 32, 16};
    auto ijOptions = [&](const fs::path& dir, const fs::path& out, bool slabs){
        piw::ConvertOptions o = optionsFor("tiff", findFiles(dir, {"S"}), out, slabs ? "200,200,16" : "", {"S"});
        if(slabs){ o.hasBlockSize = true; for(int i = 0; i < 3; ++i) o.blockSize[i] = blocks[i]; }
        return o;
    };
    const fs::path ref[2] = {work/"ij_ref_whole.ims", work/"ij_ref_slabs.ims"};
    for(int slabs = 0; slabs < 2; ++slabs){
        Recorder rec;
        const piw::Status s = piw::convert(ijOptions(multi, ref[slabs], slabs), callbacksFor(rec));
        check(s.ok() && imsHoldsSlices(ref[slabs], data, W, H, N),
              "a " + n + "-directory file whose ImageJ description says 3" + (slabs ? ", in 16-slice slabs" : "") +
              ": " + n + " slices, the file's voxels");
    }
    for(int slabs = 0; slabs < 2; ++slabs)
        for(int threads : {1, 4}){
            Recorder rec;
            const std::string what = std::string("ImageJ stack, ") + (slabs ? "-b 32,32,16 -C 200,200,16 (16-slice slabs)" : "whole") +
                                     ", " + std::to_string(threads) + " thread" + (threads > 1 ? "s" : "");
            const fs::path out = work/("ij_" + std::string(slabs ? "C" : "whole") + std::to_string(threads) + ".ims");
            piw::ConvertOptions o = ijOptions(ij, out, slabs);
            o.numThreads = threads;
            const piw::Status s = piw::convert(o, callbacksFor(rec));
            if(!s.ok()) std::printf("  convert: %s\n", s.message.c_str());
            check(s.ok() && imsHoldsSlices(out, data, W, H, N) && sameData(ref[slabs], out),
                  what + ": " + n + " slices, the stack's voxels, the multi-directory file's data");
        }
    {
        const fs::path od = work/"exe_ij"; fs::create_directories(od);
        const int rc = runExe(exe, "-P S -F \"" + native(ij) + "\" -o \"" + native(od) +
                              "\" -r tiff -v 1,1,1 -b 32,32,16 -C 200,200,16", work/"exe_ij.log");
        check(rc == 0 && imsHoldsSlices(od/"output.ims", data, W, H, N) && sameIms(work/"ij_C4.ims", od/"output.ims"),
              "executable, ImageJ stack in 16-slice slabs: " + n + " slices, the stack's voxels, piw::convert's file");
    }
    {
        Recorder rec;
        const fs::path out = work/"ij_packbits.ims";
        const piw::Status s = piw::convert(optionsFor("tiff", findFiles(packed, {"S"}), out, "", {"S"}), callbacksFor(rec));
        check(s.ok() && imsHoldsSlices(out, data, W, H, 1),
              "a compressed one-directory file whose ImageJ description says " + n + ": 1 slice, the first slice's voxels");
    }
#ifndef _WIN32
    // the cluster steps (series), in 16-slice slabs: plan, the convert stage's task, finish
    {
        const fs::path wd = work/"ij_cluster";
        piw::ClusterPlanOptions po;
        po.workdir = native(wd);
        po.folders = {native(ij)}; po.patterns = {"S"};
        po.convert = ijOptions(ij, wd/"output.ims", true);
        po.convert.files.clear();
        piw::ClusterPlan plan;
        piw::Status s = piw::clusterPlan(po, &plan);
        bool ok = s.ok() && plan.size[2] == N;
        for(const piw::ClusterStage& st : plan.stages)
            for(long i = 0; ok && i < st.tasks; ++i){
                piw::ClusterTaskOptions to; to.numThreads = 4;
                s = piw::clusterTask(po.workdir, st.name, i, to);
                ok = s.ok();
            }
        if(ok) s = piw::clusterFinish(po.workdir, "");
        if(!s.ok()) std::printf("  cluster: %s\n", s.message.c_str());
        check(s.ok() && ok && imsHoldsSlices(wd/"output.ims", data, W, H, N) && sameData(ref[1], wd/"output.ims"),
              "cluster plan, tasks and finish of the ImageJ stack in 16-slice slabs: " + n + " slices (plan size Z " +
              std::to_string(plan.size[2]) + ")");
    }
#endif
}

// --- Values for which ImarisWriter's adaptive histogram never returned, or gave limits of nan; ColorRanges ---
template<typename T> static void histogramEndCase(const fs::path& work, const std::string& name, const std::vector<T>& v,
                                                  const Dims& d, const char* dtype, const std::string& colorRange = ""){
    const fs::path dir = work/("hist_" + name), out = work/("hist_" + name + ".ims");
    fs::create_directories(dir);
    writeZarrBuffer(dir/"V_t0000.zarr", v, d.x, d.y, d.z, dtype);
    Recorder rec;
    const piw::Status s = piw::convert(optionsFor("zarr", findFiles(dir, {"V_"}), out, ""), callbacksFor(rec));
    check(s.ok(), name + ": piw::convert (" + s.message + ")");
    if(!s.ok()) return;
    std::vector<T> back;
    check(readWhole(out, 0, d, back) && back.size() == v.size() && std::memcmp(back.data(), v.data(), v.size()*sizeof(T)) == 0, name + ": the voxels equal the source's");
    for(const piw::ImsDataset& l : infoOf(out).datasets){
        const std::string where = name + ", level " + std::to_string(l.level);
        uint64_t n = 0; for(uint64_t c : imsReadHistogram(out, (int)l.level, 0, 0)) n += c;
        check(n == l.size[0]*l.size[1]*l.size[2], where + ": the histogram counts every voxel (" + std::to_string(n) + ")");
        const std::string group = imsutil::datasetGroup((int)l.level, 0, 0);
        const std::string lo = imsReadAttribute(out, group, "HistogramMin").value_or(""), hi = imsReadAttribute(out, group, "HistogramMax").value_or("");
        char *endLo = nullptr, *endHi = nullptr;
        const double a = std::strtod(lo.c_str(), &endLo), b = std::strtod(hi.c_str(), &endHi);
        check(endLo != lo.c_str() && endHi != hi.c_str() && std::isfinite(a) && std::isfinite(b) && a <= b,
              where + ": histogram limits " + lo + " to " + hi);
    }
    const std::string range = imsReadAttribute(out, "/DataSetInfo/Channel 0", "ColorRange").value_or("");
    double a = 0, b = 0; char tail = 0;
    check(std::sscanf(range.c_str(), "%lf %lf%c", &a, &b, &tail) == 2 && std::isfinite(a) && std::isfinite(b) &&
          (colorRange.empty() || range == colorRange), name + ": ColorRange \"" + range + "\"" + (colorRange.empty() ? "" : ", not \"" + colorRange + "\""));
}
static void histogramEndTests(const fs::path& work){
    std::printf("[values the histogram never took in]\n");
    const Dims d = {70, 50, 40};
    const float inf = std::numeric_limits<float>::infinity(), nan = std::numeric_limits<float>::quiet_NaN();
    const std::vector<float> data = makeTyped<float>(d, 3);
    std::vector<float> f = data;
    f[f.size()/2] = inf;
    histogramEndCase(work, "plus_inf", f, d, "<f4");
    std::vector<uint32_t> u(d.n(), 16777216u);
    u[0] = 16777215u;
    histogramEndCase(work, "uint32_2p24", u, d, "<u4");
    std::fill(f.begin(), f.end(), 1.0f);
    f[0] = std::nextafter(1.0f, 0.0f);
    histogramEndCase(work, "below_one", f, d, "<f4");

    // Limits of nan or an infinite one through 1.4.0
    f = data; f[f.size()/2] = -inf;
    histogramEndCase(work, "minus_inf", f, d, "<f4");
    f = data; f[0] = nan;
    histogramEndCase(work, "nan_first", f, d, "<f4");
    f = data; f[f.size()/2] = 3e35f;
    histogramEndCase(work, "one_3e35", f, d, "<f4");
    for(float noData : {std::numeric_limits<float>::lowest(), std::numeric_limits<float>::max()}){
        const std::string name = noData < 0 ? "no_data_lowest" : "no_data_max";
        f = data; f[f.size()/2] = noData;
        histogramEndCase(work, name, f, d, "<f4");
        for(size_t i = 0; i < f.size(); i += 7) f[i] = noData;   // the first voxel too
        histogramEndCase(work, name + "_many", f, d, "<f4");
    }
    // 2 time points with limits so far apart that a bin's position in their common layout is infinite
    {
        const fs::path dir = work/"hist_far", out = work/"hist_far.ims";
        fs::create_directories(dir);
        f = data; f[f.size()/2] = 3e35f;
        for(int t = 0; t < 2; ++t) writeZarrBuffer(dir/("V_t000" + std::to_string(t) + ".zarr"), f, d.x, d.y, d.z, "<f4");
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(dir, {"V_"}), out, ""), callbacksFor(rec));
        check(s.ok(), "limits far apart: piw::convert (" + s.message + ")");
        std::vector<float> back;
        for(unsigned t = 0; s.ok() && t < 2; ++t) check(readWhole(out, 0, d, back, t) && back == f, "limits far apart: the voxels of time point " + std::to_string(t));
        const std::string range = s.ok() ? imsReadAttribute(out, "/DataSetInfo/Channel 0", "ColorRange").value_or("") : "";
        double a = 0, b = 0;
        check(std::sscanf(range.c_str(), "%lf %lf", &a, &b) == 2 && std::isfinite(a) && std::isfinite(b) && a < b, "limits far apart: ColorRange \"" + range + "\"");
    }
    histogramEndCase(work, "all_nan", std::vector<float>(d.n(), nan), d, "<f4", "0.000 0.000");

    // Constant images: both limits are the value's, with its fraction, and not cut to int32
    const struct { const char* name; float value; const char* range; } ranges[] = {
        {"minus_half", -0.5f, "-0.5000 -0.5000"}, {"fraction", 7.75f, "7.750 7.750"}, {"fraction_5000", 5000.25f, "5000.250 5000.250"},
        {"small", 1.0f/65536, "0.00001526 0.00001526"}, {"zero", 0.0f, "0.000 0.000"}, {"one", 1.0f, "1.000 1.000"},
        {"below_2p31", 2147483520.f, "2147483520.000 2147483520.000"}, {"at_2p31", 2147483648.f, "2147483648.000 2147483648.000"},
        {"at_minus_2p31", -2147483648.f, "-2147483648.000 -2147483648.000"}, {"below_minus_2p31", -2147483904.f, "-2147483904.000 -2147483904.000"},
        {"at_1e12", 999999995904.f, "999999995904.000 999999995904.000"},
        {"at_2p100", 1267650600228229401496703205376.f, "1267650600228229401496703205376.000 1267650600228229401496703205376.000"}};
    for(const auto& r : ranges) histogramEndCase(work, r.name, std::vector<float>(d.n(), r.value), d, "<f4", r.range);
    histogramEndCase(work, "uint32_3e9", std::vector<uint32_t>(d.n(), 3000000000u), d, "<u4", "3000000000.000 3000000000.000");
    histogramEndCase(work, "uint32_max", std::vector<uint32_t>(d.n(), 4294967295u), d, "<u4", "4294967296.000 4294967296.000");
}

// The averages of the largest uint32 values: 4294967295 in the reduced levels too.
static void uint32MaxTests(const fs::path& work){
    std::printf("[uint32 values up to 4294967295]\n");
    const Dims d = {171, 150, 121};   // 3 levels
    const std::vector<uint32_t> v = uint32MaxVolume(d.x, d.y, d.z);
    const fs::path dir = work/"u32max";
    fs::create_directories(dir);
    writeZarrBuffer(dir/"V_t0000.zarr", v, d.x, d.y, d.z, "<u4");
    for(const std::string blocks : {"", "64,64,32"}){
        const fs::path out = work/("u32max" + std::to_string(blocks.size()) + ".ims");
        const std::string name = blocks.empty() ? "whole" : "in blocks";
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(dir, {"V_"}), out, blocks), callbacksFor(rec));
        check(s.ok(), name + ": piw::convert (" + s.message + ")");
        if(!s.ok()) continue;
        const std::vector<std::string> bad = uint32MaxProblems(out, v, d.x, d.y, d.z);
        for(const std::string& b : bad) std::printf("  %s\n", b.c_str());
        check(bad.empty(), name + ": every level's voxels and histogram, and the ColorRange");
    }
}

// float32 has no such limit: averages past uint32's values, infinite and NaN are stored as they are.
static void floatLargeTests(const fs::path& work){
    std::printf("[float32 values past uint32's, infinities and NaN]\n");
    const Dims d = {171, 150, 121};   // 3 levels
    const std::vector<float> v = floatLargeVolume(d.x, d.y, d.z);
    const fs::path dir = work/"f32large";
    fs::create_directories(dir);
    writeZarrBuffer(dir/"V_t0000.zarr", v, d.x, d.y, d.z, "<f4");
    for(const std::string blocks : {"", "64,64,32"}){
        const fs::path out = work/("f32large" + std::to_string(blocks.size()) + ".ims");
        const std::string name = blocks.empty() ? "whole" : "in blocks";
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(dir, {"V_"}), out, blocks), callbacksFor(rec));
        check(s.ok(), name + ": piw::convert (" + s.message + ")");
        if(!s.ok()) continue;
        const std::vector<std::string> bad = floatLargeProblems(out, v, d.x, d.y, d.z);
        for(const std::string& b : bad) std::printf("  %s\n", b.c_str());
        check(bad.empty(), name + ": every level's voxels");
    }
}

// --- The display settings of float32 images, small values above all ---
static int decimalsOf(const std::string& s){ const size_t p = s.find('.'); return p == std::string::npos ? 0 : (int)(s.size() - p - 1); }
// The limits "lo" and "hi": plain decimals, in order, at least 4 significant digits of their range, 3 decimals if that
// is enough.
static bool limitTexts(const std::string& lo, const std::string& hi, double& a, double& b){
    if(lo.empty() || hi.empty() || (lo + hi).find_first_not_of("-.0123456789") != std::string::npos) return false;
    a = std::strtod(lo.c_str(), nullptr); b = std::strtod(hi.c_str(), nullptr);
    const int p = decimalsOf(hi);
    const double digits = (b - a)*std::pow(10.0, p);   // the range in units of the last decimal
    return decimalsOf(lo) == p && p >= 3 && a < b && digits > 999 && (p == 3 || digits < 10001);
}
static void smallRangeTests(const fs::path& work){
    std::printf("[display settings of float32 images]\n");
    const Dims d = {100, 80, 32};
    std::vector<float> bead(d.n());
    double sum = 0;
    for(uint64_t z = 0; z < d.z; z++) for(uint64_t y = 0; y < d.y; y++) for(uint64_t x = 0; x < d.x; x++){
        const double dx = x - 50.0, dy = y - 40.0, dz = z - 16.0;
        sum += bead[x + y*d.x + z*d.x*d.y] = (float)std::exp(-(dz*dz/50 + dy*dy/200 + dx*dx/300)); }
    std::vector<float> mask;
    for(float g : bead) mask.push_back(g > 0.5f ? 1.0f : 0.0f);
    struct Case { const char* name; const std::vector<float>* image; float scale, offset; int timepoints; bool whole; };
    const Case cases[] = {
        {"bead_1", &bead, 1, 0, 1, false}, {"bead_1e-2", &bead, 1e-2f, 0, 1, false}, {"bead_1e-4", &bead, 1e-4f, 0, 1, false},
        {"bead_1.9", &bead, 1.9f, 0, 1, false}, {"bead_sum_1", &bead, (float)(1/sum), 0, 1, false}, {"bead_-0.5_0.5", &bead, 1, -0.5f, 1, false},
        {"bead_100_100.5", &bead, 0.5f, 100, 1, false}, {"bead_1e-30", &bead, 1e-30f, 0, 1, false}, {"mask", &mask, 1, 0, 1, false},
        {"bead_9.9", &bead, 9.9f, 0, 1, false}, {"bead_10.1", &bead, 10.1f, 0, 1, false}, {"bead_15", &bead, 15, 0, 1, true}, {"bead_1000", &bead, 1000, 0, 1, true},
        // the second time point has half the values of the first
        {"2_bead_1", &bead, 1, 0, 2, false}, {"2_bead_1e-4", &bead, 1e-4f, 0, 2, false}, {"2_bead_-0.5_0.5", &bead, 1, -0.5f, 2, false},
        {"2_bead_1000", &bead, 1000, 0, 2, true}};
    for(const Case& k : cases){
        const std::string name = k.name;
        const fs::path dir = work/("range_" + name), out = work/("range_" + name + ".ims");
        fs::create_directories(dir);
        std::vector<std::vector<float>> images((size_t)k.timepoints);
        std::vector<float> all;
        const fs::path dirLarge = work/("range_large_" + name), outLarge = work/("range_large_" + name + ".ims");   // times 2^power
        fs::create_directories(dirLarge);
        const int power = 15 - std::ilogb(k.scale);
        for(int t = 0; t < k.timepoints; ++t){
            for(float g : *k.image) images[t].push_back((g*k.scale + k.offset)/(float)(t + 1));
            writeZarrBuffer(dir/("V_t000" + std::to_string(t) + ".zarr"), images[t], d.x, d.y, d.z, "<f4");
            all.insert(all.end(), images[t].begin(), images[t].end());
            std::vector<float> large;
            for(float v : images[t]) large.push_back(std::ldexp(v, power));
            writeZarrBuffer(dirLarge/("V_t000" + std::to_string(t) + ".zarr"), large, d.x, d.y, d.z, "<f4");
        }
        Recorder rec, recLarge;
        piw::Status s = piw::convert(optionsFor("zarr", findFiles(dir, {"V_"}), out, ""), callbacksFor(rec));
        if(s.ok()) s = piw::convert(optionsFor("zarr", findFiles(dirLarge, {"V_"}), outLarge, ""), callbacksFor(recLarge));
        check(s.ok(), name + ": piw::convert (" + s.message + ")");
        if(!s.ok()) continue;
        const auto ends = std::minmax_element(all.begin(), all.end());
        const double lo = *ends.first, hi = *ends.second, percent = (hi - lo)/100;
        double aLarge = 0, bLarge = 0;
        const std::string rangeLarge = imsReadAttribute(outLarge, "/DataSetInfo/Channel 0", "ColorRange").value_or("");
        check(std::sscanf(rangeLarge.c_str(), "%lf %lf", &aLarge, &bLarge) == 2, name + ": ColorRange \"" + rangeLarge + "\" of the image times 2^" + std::to_string(power));
        aLarge = std::ldexp(aLarge, -power); bLarge = std::ldexp(bLarge, -power);
        const piw::ImsInfo info = infoOf(out);
        auto attribute = [&](const std::string& path){ for(const auto& a : info.attributes) if(a.first == path) return a.second; return std::string(); };
        std::vector<float> back;
        for(int t = 0; t < k.timepoints; ++t){
            check(readWhole(out, 0, d, back, (unsigned)t) && back == images[t], name + ": the voxels of time point " + std::to_string(t));
            const std::string g = imsutil::datasetGroup(0, t, 0) + "/";
            const std::string mn = attribute(g + "HistogramMin"), mx = attribute(g + "HistogramMax");
            const auto e = std::minmax_element(images[t].begin(), images[t].end());
            double a = 0, b = 0;
            check(limitTexts(mn, mx, a, b) && a <= *e.first + percent && b >= *e.second - percent && attribute(g + "HistogramMin1024") == mn &&
                  attribute(g + "HistogramMax1024") == mx, name + ": histogram limits " + mn + " to " + mx);
        }
        const std::string range = attribute("/DataSetInfo/Channel 0/ColorRange");
        const size_t space = range.find(' ');
        double a = 0, b = 0;
        check(space != std::string::npos && limitTexts(range.substr(0, space), range.substr(space + 1), a, b), name + ": the text of the ColorRange \"" + range + "\"");
        if(k.whole) check(b == std::floor(b) && b - a >= 9, name + ": ColorRange \"" + range + "\" ends at a whole number");
        else check(std::fabs(a - aLarge) <= percent && std::fabs(b - bLarge) <= percent && a >= lo - percent && b <= hi + percent, name + ": ColorRange \"" + range +
                   "\", of the image times 2^" + std::to_string(power) + " \"" + rangeLarge + "\"");
        uint64_t rows = 0, rowBytes = 0; std::vector<uint8_t> rgba;
        check(imsReadThumbnail(out, rows, rowBytes, rgba) && !rgba.empty(), name + ": /Thumbnail");
        size_t bright = 0, dark = 0, pixels = rgba.size()/4;
        for(size_t i = 0; i < pixels; ++i){
            const int v = std::max(rgba[4*i], std::max(rgba[4*i + 1], rgba[4*i + 2]));
            bright += v >= 200; dark += v <= 50; }
        check(bright > 0 && dark > pixels/10 && bright < pixels/2, name + ": thumbnail, " + std::to_string(100*bright/std::max<size_t>(pixels, 1)) + " % bright and " +
              std::to_string(100*dark/std::max<size_t>(pixels, 1)) + " % dark pixels");
    }
}

int main(int argc, char** argv){
    if(argc >= 4 && std::string(argv[1]) == "--tiff") return tiffTiming(argv[2], argv[3], argc > 4 ? argv[4] : nullptr);
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const std::string exe = argv[1];
    fs::path work = (argc > 2) ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_apitest";
    fs::remove_all(work); fs::create_directories(work);
    std::printf("piw %s, default threads %d\n", piw::version(), piw::defaultThreads());
    check(std::strlen(piw::version()) > 0 && piw::defaultThreads() >= 1, "version() and defaultThreads()");

    // Inputs: none of the sizes is a multiple of the chunk sizes.
    const fs::path tdir = work/"tiff", zdir = work/"zarr", mdir = work/"multi";
    fs::create_directories(tdir); fs::create_directories(zdir); fs::create_directories(mdir);
    writeTiff(tdir/"CamA_t0000.tif", 100, 70, 200, 0);
    writeZarr(zdir/"CamA_t0000.zarr", 100, 70, 200, 0);
    for(int c = 0; c < 2; ++c)
        for(int t = 0; t < 2; ++t)
            writeZarr(mdir/(std::string(c ? "CamB" : "CamA") + "_t000" + std::to_string(t) + ".zarr"), 149, 129, 101, 2*c + t);

    // --- 1. piw::convert writes what the executable writes ---
    const std::vector<Case> cases = {
        {"tiff_whole", "tiff", tdir, {"CamA"}, ""},
        {"tiff_C",     "tiff", tdir, {"CamA"}, "200,200,78"},     // Z-slab blocking
        {"zarr_whole", "zarr", zdir, {"CamA"}, ""},
        {"zarr_C",     "zarr", zdir, {"CamA"}, "32,32,32"},       // 3-D blocking
        {"multi_whole","zarr", mdir, {"CamA","CamB"}, ""},        // 2 channels x 2 time points
        {"multi_C",    "zarr", mdir, {"CamA","CamB"}, "32,32,32"},
    };
    auto exeIms = [&](const Case& k){ return work/("exe_" + k.name)/"output.ims"; };
    for(const Case& k : cases){
        std::printf("[%s] executable vs piw::convert\n", k.name.c_str());
        const fs::path od = work/("exe_" + k.name); fs::create_directories(od);
        std::string pats = k.patterns[0]; for(size_t i = 1; i < k.patterns.size(); ++i) pats += "," + k.patterns[i];
        std::string args = "-P " + pats + " -F \"" + native(k.dir) + "\" -o \"" + native(od) + "\" -r " + k.reader + " -v 1,1,1";
        if(!k.processBlock.empty()) args += " -C " + k.processBlock;
        const int rc = runExe(exe, args, work/("exe_" + k.name + ".log"));
        check(rc == 0 && fs::exists(exeIms(k)), "executable exit 0 and output (rc " + std::to_string(rc) + ")");

        Recorder rec;
        const auto files = findFiles(k.dir, k.patterns);
        const fs::path out = work/("api_" + k.name + ".ims");
        const piw::Status s = piw::convert(optionsFor(k.reader, files, out, k.processBlock, k.patterns), callbacksFor(rec));
        check(s.ok(), "piw::convert ok (" + s.message + ")");
        check(sameIms(exeIms(k), out), "same data chunks and channel info as the executable");
        check(progressOk(rec), "progress never decreases and ends at 1 (" + std::to_string(rec.progress.size()) + " calls)");
        size_t nfiles = 0; for(const auto& ch : files) nfiles += ch.size();
        check(countLines(rec.text, "Current File: ") == nfiles && countLines(rec.text, "Voxel Sizes: 1.000000,1.000000,1.000000") == 1,
              "messages: one Current File line per input, the voxel sizes");
        check(endsWithFinishLines(rec.text, native(out), true), "messages: finishing, checking and renaming the file, in order, at the end");
    }
    const Case& zarrWhole = cases[2];
    const Case& tiffWhole = cases[0];
    const Case& zarrC = cases[3];

    // --- 2. errors come back as a Status, without output ---
    std::printf("[errors]\n");
    {
        // a .zarr folder without metadata
        const fs::path bad = work/"bad"; fs::create_directories(bad/"CamA_t0000.zarr");
        const fs::path out = work/"api_bad.ims";
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(bad, {"CamA"}), out, ""), callbacksFor(rec));
        check(s.code == piw::Code::ReadFailed && !fs::exists(out), "zarr without metadata: ReadFailed, no output (" + s.message + ")");
    }
    const fs::path trunc = work/"trunc";
    {
        // a truncated chunk: fails in the first read, after the writer was opened
        fs::create_directories(trunc);
        fs::copy(zdir/"CamA_t0000.zarr", trunc/"CamA_t0000.zarr", fs::copy_options::recursive);
        std::vector<fs::path> chunks;
        for(const auto& e : fs::directory_iterator(trunc/"CamA_t0000.zarr"))
            if(e.is_regular_file() && e.path().filename().string()[0] != '.') chunks.push_back(e.path());
        std::sort(chunks.begin(), chunks.end());
        fs::resize_file(chunks.front(), 10);
        const fs::path out = work/"api_trunc.ims";
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(trunc, {"CamA"}), out, ""), callbacksFor(rec));
        check(s.code == piw::Code::ReadFailed && s.message.rfind("could not read ", 0) == 0 && !fs::exists(out),
              "truncated chunk: ReadFailed, output removed (" + s.message + ")");
    }
    // a folder in a chunk file's place. cpp-zarr 1.8.4 fails such a read with an error; through 1.8.3 the read took the
    // file's size from the folder and never looked at the read: where the folder has no size or a huge one (tmpfs,
    // ext4, NFS) it failed with std::bad_alloc and left the thread's buffer with room and no memory, so that the next
    // read on that thread, here the next conversion in the process, wrote through a null pointer; where storage gives
    // a folder a small size it read as the chunk the thread had read before. The input is in the temporary folder, as
    // on Linux network storage, calls of up to 8 threads with at least 8 chunk files a thread are read by cpp-zarr's
    // read pool, which always checked its reads; on Windows, which does not open a folder as a file, the read fails at
    // the open with either version. With 4 threads and with 1, twice: ReadFailed
    // naming the Zarr, no output and no partial file, no thread left by the second call (Linux: the process's
    // threads; the first call and the conversion after it start the libraries' pools), and the next conversion in
    // this process, of an intact Zarr with the same threads, gives the executable's file.
    const fs::path dirChunk = fs::temp_directory_path()/("piw_apitest_dirchunk_" + std::to_string(std::random_device{}()));
    {
        fs::remove_all(dirChunk);
        fs::create_directories(dirChunk);
        fs::copy(zdir/"CamA_t0000.zarr", dirChunk/"CamA_t0000.zarr", fs::copy_options::recursive);
        std::vector<fs::path> chunks;
        for(const auto& e : fs::directory_iterator(dirChunk/"CamA_t0000.zarr"))
            if(e.is_regular_file() && e.path().filename().string()[0] != '.') chunks.push_back(e.path());
        std::sort(chunks.begin(), chunks.end());
        const fs::path folder = chunks[chunks.size()/2];   // a chunk in the middle, read after others
        fs::remove(folder);
        fs::create_directory(folder);
        for(int threads : {4, 1}){
            for(int round = 1; round <= 2; ++round){
                const std::string tag = "folder in a chunk file's place (" + folder.filename().string() + "), " +
                                        std::to_string(threads) + " thread(s), call " + std::to_string(round) + ": ";
                const fs::path out = work/("api_dirchunk" + std::to_string(threads) + ".ims");
                const std::string namesBefore = threadNames();
                const int before = processThreads();
                Recorder rec;
                piw::ConvertOptions o = optionsFor("zarr", findFiles(dirChunk, {"CamA"}), out, "");
                o.numThreads = threads;
                const piw::Status s = piw::convert(o, callbacksFor(rec));
                const int after = processThreadsAfter(before);
                check(s.code == piw::Code::ReadFailed && s.message.rfind("could not read ", 0) == 0 &&
                      s.message.find("CamA_t0000.zarr") != std::string::npos,
                      tag + "ReadFailed, naming the Zarr (" + s.message + ")");
                check(!fs::exists(out) && !fs::exists(out.string() + ".partial"), tag + "no output and no partial file");
                check(leftOf(helperThreads) == 0 && fillThreadsLeft() == 0 && (round == 1 || after <= before),
                      tag + "no thread left (" + std::to_string(before) + " threads before the call, " +
                      std::to_string(after) + " after" + (after > before ? ": " + namesBefore + " -> " + threadNames() : "") + ")");
                Recorder rec2;
                const fs::path good = work/("api_dirchunk_next" + std::to_string(threads) + ".ims");
                piw::ConvertOptions o2 = optionsFor("zarr", findFiles(zdir, {"CamA"}), good, "", {"CamA"});
                o2.numThreads = threads;
                const piw::Status s2 = piw::convert(o2, callbacksFor(rec2));
                check(s2.ok() && sameIms(exeIms(zarrWhole), good), tag + "the next conversion in this process is right (" +
                      s2.message + ")");
                fs::remove(good);
            }
        }
    }
    const fs::path sizes = work/"sizes";
    {
        // inputs of different sizes are refused before any output: an existing file stays as it is
        fs::create_directories(sizes);
        writeZarr(sizes/"CamA_t0000.zarr", 100, 70, 200, 0);
        writeZarr(sizes/"CamA_t0001.zarr", 100, 70, 100, 1);
        const fs::path out = work/"api_sizes.ims";
        { std::ofstream(out) << "keep"; }
        Recorder rec;
        const auto files = findFiles(sizes, {"CamA"});
        piw::Status s = piw::convert(optionsFor("zarr", files, out, ""), callbacksFor(rec));
        check(s.code == piw::Code::InvalidArgument && readText(out) == "keep" && rec.text.empty(),
              "different sizes: InvalidArgument before any output (" + s.message + ")");
        // ... unless a bounding box fits all of them
        piw::ConvertOptions o = optionsFor("zarr", files, work/"api_sizes_box.ims", "");
        o.hasBoundingBox = true;
        const uint64_t box[6] = {10, 20, 30, 60, 50, 90};
        for(int i = 0; i < 6; ++i) o.boundingBox[i] = box[i];
        s = piw::convert(o, callbacksFor(rec));
        // every voxel of the crops (Imaris X, Y, Z are the inputs' axes 0, 1, 2)
        const uint64_t pages[2] = {200, 100};
        uint64_t wrong = 0;
        for(int t = 0; t < 2; ++t){
            const std::vector<uint16_t> whole = makeVolume(100, 70, pages[t], t);
            ImsVolumeInfo vi;
            const std::vector<uint8_t> got = s.ok() ? imsReadVolume(work/"api_sizes_box.ims", 0, t, 0, vi) : std::vector<uint8_t>();
            if(got.size() != 50*30*60*sizeof(uint16_t) || vi.sizeX != 50 || vi.sizeY != 30 || vi.sizeZ != 60){ wrong += 50*30*60; continue; }
            for(uint64_t z = 0; z < 60; ++z) for(uint64_t y = 0; y < 30; ++y) for(uint64_t x = 0; x < 50; ++x)
                wrong += std::memcmp(&got[(x + 50*y + 1500*z)*2], &whole[(x + 10) + (y + 20)*100 + (z + 30)*7000], 2) != 0;
        }
        check(s.ok() && !wrong, "different sizes with a bounding box inside both: the crops, " + std::to_string(wrong) + " voxels wrong (" + s.message + ")");
        o.boundingBox[5] = 150;   // beyond the second file
        s = piw::convert(o, callbacksFor(rec));
        check(s.code == piw::Code::InvalidArgument, "bounding box outside one input: InvalidArgument (" + s.message + ")");
    }
    {
        // channels with different numbers of files
        auto files = findFiles(mdir, {"CamA", "CamB"});
        files[1].pop_back();
        const fs::path out = work/"api_counts.ims";
        Recorder rec;
        const piw::Status s = piw::convert(optionsFor("zarr", files, out, ""), callbacksFor(rec));
        check(s.code == piw::Code::InvalidArgument && !fs::exists(out), "channels with 2 and 1 files: InvalidArgument (" + s.message + ")");
    }
    {
        // a pattern without a match, and the selection's order (by full path, folders in order)
        std::vector<std::vector<std::string>> files;
        piw::Status s = piw::findInputFiles({native(zdir)}, {"CamZ"}, files);
        check(s.code == piw::Code::NotFound && s.message == "Given pattern \"CamZ\" was not found in any of the provided folders.",
              "pattern without a match: NotFound (" + s.message + ")");
        const fs::path o1 = work/"order", o2 = work/"order2";
        fs::create_directories(o1); fs::create_directories(o2);
        for(const char* n : {"CamA_t0003.tif", "CamA_t0001.tif", "CamA_t0010.tif", "CamA_t0002.tif", "CamA_t0004.txt", "CamB_t0000.tif"})
            std::ofstream(o1/n) << "x";
        std::ofstream(o2/"CamA_t0000.tif") << "x";
        s = piw::findInputFiles({native(o2), native(o1)}, {"CamA"}, files);
        const std::vector<std::string> want = {slashed(native(o1/"CamA_t0001.tif")), slashed(native(o1/"CamA_t0002.tif")),
                                               slashed(native(o1/"CamA_t0003.tif")), slashed(native(o1/"CamA_t0010.tif")),
                                               slashed(native(o2/"CamA_t0000.tif"))};
        check(s.ok() && files.size() == 1 && files[0] == want, "two folders: .tif/.zarr files containing the pattern, sorted by path");
        // with a reader: only its files; without one, a pattern may not match TIFF and Zarr inputs both
        const fs::path o3 = work/"order3";
        fs::create_directories(o3);
        for(const char* n : {"CamA_t0000.tif", "CamA_t0001.zarr", "CamA_t0002.TIFF"}) std::ofstream(o3/n) << "x";
        s = piw::findInputFiles({native(o3)}, {"CamA"}, "tiff", files);
        check(s.ok() && files.size() == 1 && files[0] == std::vector<std::string>{slashed(native(o3/"CamA_t0000.tif")),
                                                                                slashed(native(o3/"CamA_t0002.TIFF"))},
              "reader tiff: .tif and .TIFF only (" + s.message + ")");
        s = piw::findInputFiles({native(o3)}, {"CamA"}, "zarr", files);
        check(s.ok() && files.size() == 1 && files[0] == std::vector<std::string>{slashed(native(o3/"CamA_t0001.zarr"))},
              "reader zarr: .zarr only (" + s.message + ")");
        s = piw::findInputFiles({native(o3)}, {"CamA"}, files);
        check(s.code == piw::Code::InvalidArgument, "no reader, TIFF and Zarr inputs for one pattern: InvalidArgument (" + s.message + ")");
        s = piw::findInputFiles({native(o3)}, {"CamA"}, "png", files);
        check(s.code == piw::Code::InvalidArgument, "reader png: InvalidArgument (" + s.message + ")");
        // the paths: the folder as given, '/' and the name; on Windows the folder's '\' written as '/', nothing
        // collapsed (a trailing separator gives "//", as on Linux)
        const std::string o3n = native(o3);
        struct FolderCase { std::string what, folder, want; };
        std::vector<FolderCase> folderCases = {
            {"the folder as the system writes it", o3n, slashed(o3n) + "/CamA_t0001.zarr"},
            {"the folder with a trailing separator", native(o3/""), slashed(native(o3/"")) + "/CamA_t0001.zarr"},
        };
#ifdef _WIN32
        const std::string o3g = o3.generic_string();
        folderCases.push_back({"the folder with '/' and a trailing '/'", o3g + "/", o3g + "//CamA_t0001.zarr"});
        folderCases.push_back({"the folder with '/' and '\\' mixed", native(work) + "/order3", o3g + "/CamA_t0001.zarr"});
#endif
#ifdef _WIN32
        // a \\?\ folder is kept as it is and joined with '\' (those paths take no '/')
        folderCases.push_back({"a \\\\?\\ folder", "\\\\?\\" + o3n, "\\\\?\\" + o3n + "\\CamA_t0001.zarr"});
#endif
        for(const FolderCase& k : folderCases){
            s = piw::findInputFiles({k.folder}, {"CamA"}, "zarr", files);
            check(s.ok() && files.size() == 1 && files[0] == std::vector<std::string>{k.want},
                  "findInputFiles of " + k.what + ": \"" + (files.empty() || files[0].empty() ? s.message : files[0][0]) +
                  "\" (want \"" + k.want + "\")");
        }
    }

    // --- 3. cancel ---
    std::printf("[cancel]\n");
    for(int poll : {1, 3}){
        Recorder rec; rec.cancelOnPoll = poll;
        const fs::path out = work/("api_cancel" + std::to_string(poll) + ".ims");
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(zdir, {"CamA"}), out, ""), callbacksFor(rec));
        check(s.code == piw::Code::Cancelled && rec.polls == poll && !fs::exists(out),
              "cancel on poll " + std::to_string(poll) + ": Cancelled, output removed");
    }
    destroyTests(work, 5);
    writebackTests(exe, work, zdir, trunc);
    fillBatchTests(work);
    failSafeTests(work, zdir, trunc);
#ifdef _WIN32
    windowsMoveTests(work, zdir);
#endif

    // --- 4. calls in sequence, at once, with numThreads; runCli twice ---
    std::printf("[calls]\n");
    for(int i = 0; i < 2; ++i){
        Recorder rec;
        const fs::path out = work/("api_seq" + std::to_string(i) + ".ims");
        const piw::Status s = piw::convert(optionsFor("zarr", findFiles(zdir, {"CamA"}), out, "", {"CamA"}), callbacksFor(rec));
        check(s.ok() && sameIms(exeIms(zarrWhole), out), "conversion " + std::to_string(i + 1) + " in sequence");
    }
    {
        piw::Status s1, s2;
        Recorder r1, r2;
        const auto f1 = findFiles(tdir, {"CamA"}), f2 = findFiles(zdir, {"CamA"});
        const fs::path out1 = work/"api_thread1.ims", out2 = work/"api_thread2.ims";
        std::thread t1([&]{ s1 = piw::convert(optionsFor("tiff", f1, out1, "", {"CamA"}), callbacksFor(r1)); });
        std::thread t2([&]{ s2 = piw::convert(optionsFor("zarr", f2, out2, "32,32,32", {"CamA"}), callbacksFor(r2)); });
        t1.join(); t2.join();
        check(s1.ok() && s2.ok() && sameIms(exeIms(tiffWhole), out1) && sameIms(exeIms(zarrC), out2),
              "two conversions at once from two threads");
    }
    {
        const int before = omp_get_max_threads();
        Recorder rec;
        piw::ConvertOptions o = optionsFor("zarr", findFiles(zdir, {"CamA"}), work/"api_threads2.ims", "", {"CamA"});
        o.numThreads = 2;
        const piw::Status s = piw::convert(o, callbacksFor(rec));
        check(s.ok() && sameIms(exeIms(zarrWhole), work/"api_threads2.ims") && omp_get_max_threads() == before,
              "numThreads 2: same file, the caller's OpenMP thread count unchanged");
    }
    for(int i = 0; i < 2; ++i){
        const fs::path od = work/("runcli" + std::to_string(i));
        fs::create_directories(od);
        std::vector<std::string> args = {"parallelimariswriter", "-P", "CamA", "-F", native(zdir), "-o", native(od),
                                         "-r", "zarr", "-v", "1,1,1"};
        std::vector<char*> argvv;
        for(auto& a : args) argvv.push_back(&a[0]);
        argvv.push_back(nullptr);
        const int rc = piw::runCli((int)args.size(), argvv.data());
        check(rc == 0 && sameIms(exeIms(zarrWhole), od/"output.ims"), "piw::runCli call " + std::to_string(i + 1) + " in this process");
    }

    // --- 5. the command line exits 1 (not a crash) where it used to crash ---
    std::printf("[command line]\n");
    {
        const fs::path od = work/"cli_out"; fs::create_directories(od);
        const std::string o = " -o \"" + native(od) + "\"";
        struct CliCase { std::string what, args; };
        const std::vector<CliCase> cliCases = {
            {"no arguments", ""},
            {"no -F", "-P CamA -r zarr" + o},
            {"no -P", "-F \"" + native(zdir) + "\" -r zarr" + o},
            {"unreadable -v", "-P CamA -F \"" + native(zdir) + "\" -r zarr -v 1" + o},
            {"zarr without metadata", "-P CamA -F \"" + native(work/"bad") + "\" -r zarr" + o},
            {"truncated chunk", "-P CamA -F \"" + native(trunc) + "\" -r zarr" + o},
            {"folder in a chunk file's place", "-P CamA -F \"" + native(dirChunk) + "\" -r zarr" + o},
            {"different sizes", "-P CamA -F \"" + native(sizes) + "\" -r zarr" + o},
        };
        int i = 0;
        for(const CliCase& k : cliCases){
            const fs::path log = work/("cli_" + std::to_string(i++) + ".log");
            const int rc = runExe(exe, k.args, log);
            check(rc == 1 && !fs::exists(od/"output.ims"), k.what + ": exit 1, no output (exit " + std::to_string(rc) + ", " +
                  readText(log).substr(0, 160) + ")");
        }
    }

    { std::error_code ec; fs::remove_all(dirChunk, ec); }   // the folder in a chunk file's place, in the temporary folder

    metadataTests(exe, work, mdir);

    // --- 6. in-memory volumes and read-back; xOnImarisX; TIFF bounding boxes; (z, y, x) Zarrs ---
    testVolumes(work, mdir);
    testDefaultBlocks(work);
    testAxesAndBoxes(work, tdir, zdir, exe);
    testZyxInput(work, zdir, tdir);
    imageJTests(exe, work);
    histogramEndTests(work);
    uint32MaxTests(work);
    floatLargeTests(work);
    smallRangeTests(work);

    if(gFailures == 0){ std::printf("apitest PASSED\n"); return 0; }
    std::printf("apitest FAILED (%d checks)\n", gFailures);
    return 1;
}
