// A chunk whose LZ4 block would be exactly as long as the raw chunk: readers of HDF5's LZ4 filter take a block of
// that size as stored without compression, so no writer may leave one (through 1.4.0 they did).
//
//   - an image whose first chunk ImarisWriter's LZ4 call compresses to exactly its size (random bytes behind a run of
//     zeros whose length is searched), uint8 and float32: written by the direct engine, by ImarisWriter
//     (PIW_ENGINE=iw) and, uint8, by the tasks of a tile plan. No chunk of any level is stored with its raw size, a
//     reader that follows the filter's rule (tests/imsutil.h) finds the source's voxels, the writers give the same
//     file, and every other chunk is LZ4's own block;
//   - reading: piw::readIms reads a file with such a chunk as 1.4.0 wrote it, and one whose chunk is really stored raw;
//   - a block as long as its data is taken as LZ4's if LZ4 can have made it, else as stored: also one that LZ4 decodes,
//     with an offset of 0 or against the format's rules for a block's end; and LZ4's own such blocks all decode;
//   - the block of literals only that ends the search for another size: longer than its data and decodable.
//
//   usage: chunkSizeTest <path-to-parallelimariswriter (not used)> [workdir]
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <random>
#include <string>
#include <vector>

#include "parallelimariswriter.h"
#include "imscore.h"
#include "lz4block.h"
#include "zarr.h"
#include "parallelwritezarr.h"
#include "imsutil.h"

namespace fs = std::filesystem;

static int gFail = 0, gChecks = 0;
static void check(bool ok, const std::string& what){
    ++gChecks;
    if(!ok){ ++gFail; std::printf("  FAIL: %s\n", what.c_str()); }
}
static const uint64_t kSize[3] = {256, 256, 128};
static const char* kData = "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0/Data";

static void setEngine(const char* value){
#ifdef _WIN32
    _putenv_s("PIW_ENGINE", value ? value : "");
#else
    if(value) setenv("PIW_ENGINE", value, 1); else unsetenv("PIW_ENGINE");
#endif
}
template<class T> struct Type;
template<> struct Type<uint8_t> { static piw::DataType id(){ return piw::DataType::UInt8; } static const char* name(){ return "uint8"; } static const char* zarr(){ return "|u1"; }
    static uint8_t make(uint32_t r){ return (uint8_t)(r >> 24); } };
template<> struct Type<float> { static piw::DataType id(){ return piw::DataType::Float32; } static const char* name(){ return "float32"; } static const char* zarr(){ return "<f4"; }
    static float make(uint32_t r){ const uint32_t b = 0x3f800000u | r >> 9; float v; std::memcpy(&v, &b, 4); return v; } };   // 1 to 2

template<class T> static piw::Status write(const fs::path& file, const std::vector<T>& v){
    piw::WriteOptions o;
    o.outputFile = file.string();
    o.startTime = "2021-03-04 05:06:07";
    o.dataType = Type<T>::id();
    for(int a = 0; a < 3; ++a) o.size[a] = kSize[a];
    o.numThreads = 4;
    piw::Volume in;
    in.data = v.data();
    in.stride[0] = 1; in.stride[1] = (int64_t)kSize[0]; in.stride[2] = (int64_t)(kSize[0]*kSize[1]);
    return piw::writeVolumes(o, std::vector<piw::Volume>(1, in));
}
// The size of level 0's chunks, x first; false if the file cannot be read.
static bool chunkOf(const fs::path& file, size_t chunk[3]){
    imsutil::Hid f = imsutil::openFile(file);
    if(!f.valid()) return false;
    H5Handle d(H5Dopen2(f, kData, H5P_DEFAULT), H5Dclose);
    if(d < 0) return false;
    H5Handle p(H5Dget_create_plist(d), H5Pclose);
    hsize_t c[3];
    if(p < 0 || H5Pget_chunk(p, 3, c) != 3) return false;
    for(int a = 0; a < 3; ++a) chunk[a] = (size_t)c[2 - a];
    return true;
}
// The first chunk of level 0 in its stored order (x fastest), as bytes; put: writes it into v instead.
template<class T> static void firstChunk(std::vector<T>& v, const size_t c[3], std::vector<char>& bytes, bool put){
    const size_t row = c[0]*sizeof(T);
    bytes.resize(row*c[1]*c[2]);
    for(size_t z = 0; z < c[2]; ++z) for(size_t y = 0; y < c[1]; ++y){
        char* b = bytes.data() + row*(y + c[1]*z);
        T* p = v.data() + kSize[0]*(y + kSize[1]*z);
        if(put) std::memcpy(p, b, row); else std::memcpy(b, p, row);
    }
}
static int upstreamSize(const std::vector<char>& raw, std::vector<char>& block){
    block.resize((size_t)LZ4_compressBound((int)raw.size()));
    return LZ4_compress_default(raw.data(), block.data(), (int)raw.size(), (int)block.size());
}
// Zeros at the start of the first chunk until LZ4 gives exactly its raw size: a byte more is a byte less in the block.
template<class T> static bool craft(std::vector<T>& v, const size_t c[3], std::vector<char>& raw, std::vector<char>& block){
    std::vector<char> random;
    firstChunk(v, c, random, false);
    const size_t about = random.size()/255;
    for(size_t n = about - about/8; n < about + about/4; ++n){
        raw = random;
        std::fill(raw.begin(), raw.begin() + (std::ptrdiff_t)n, 0);
        if(upstreamSize(raw, block) != (int)raw.size()) continue;
        block.resize(raw.size());
        firstChunk(v, c, raw, true);
        return true;
    }
    return false;
}
// Every chunk of the file: how many are stored with their raw size.
static int rawSized(const fs::path& file, int& chunks){
    int found = 0;
    chunks = 0;
    imsutil::Hid f = imsutil::openFile(file);
    if(!f.valid()) return -1;
    for(int level = 0; ; ++level){
        const std::string name = "/DataSet/ResolutionLevel " + std::to_string(level) + "/TimePoint 0/Channel 0/Data";
        if(!imsutil::exists(f, name)) return level ? found : -1;
        H5Handle d(H5Dopen2(f, name.c_str(), H5P_DEFAULT), H5Dclose);
        H5Handle s(H5Dget_space(d), H5Sclose);
        hsize_t n = 0;
        if(d < 0 || H5Dget_num_chunks(d, s, &n) < 0) return -1;
        for(hsize_t i = 0; i < n; ++i, ++chunks){
            hsize_t at[3], size = 0; unsigned mask = 0; haddr_t address = 0; uint32_t filters = 0;
            if(H5Dget_chunk_info(d, s, i, at, &mask, &address, &size) < 0 || size < 16) return -1;
            std::vector<uint8_t> b((size_t)size);
            if(piwReadRawChunk(d, at, &filters, b.data(), b.size()) < 0) return -1;
            const uint64_t raw = imscore::rbe(b.data(), 8), block = imscore::rbe(b.data() + 8, 4), stored = imscore::rbe(b.data() + 12, 4);
            if(raw != block || stored + 16 != size) return -1;
            if(stored == raw) ++found;
        }
    }
}
template<class T> static bool readsAsWritten(const fs::path& file, const std::vector<T>& v){   // by the filter's rule
    ImsVolumeInfo info;
    const std::vector<uint8_t> b = imsReadVolume(file, 0, 0, 0, info);
    if(!info.error.empty()) std::printf("  %s\n", info.error.c_str());
    return b.size() == v.size()*sizeof(T) && !std::memcmp(b.data(), v.data(), b.size());
}
template<class T> static void checkFile(const fs::path& file, const std::vector<T>& v, const std::string& what){
    int chunks = 0;
    const int found = rawSized(file, chunks);
    check(found == 0 && chunks > 4, what + ": " + std::to_string(found) + " of " + std::to_string(chunks) + " chunks are stored with their raw size");
    check(readsAsWritten(file, v), what + ": a reader that follows the filter's rule finds other voxels");
}
// Puts block behind the filter's header in place of level 0's first chunk.
static bool replaceChunk(const fs::path& file, const std::vector<char>& block, size_t raw){
    std::vector<uint8_t> b(16 + block.size());
    imscore::wbe(b.data(), raw, 8); imscore::wbe(b.data() + 8, raw, 4); imscore::wbe(b.data() + 12, block.size(), 4);
    std::memcpy(b.data() + 16, block.data(), block.size());
    H5Handle f(H5Fopen(file.string().c_str(), H5F_ACC_RDWR, H5P_DEFAULT), H5Fclose);
    H5Handle d(f < 0 ? -1 : H5Dopen2(f, kData, H5P_DEFAULT), H5Dclose);
    const hsize_t at[3] = {0, 0, 0};
    const bool written = d >= 0 && H5Dwrite_chunk(d, H5P_DEFAULT, 0, at, b.size(), b.data()) >= 0;
    return d.close() && f.close() && written;
}
template<class T> static bool readImsGives(const fs::path& file, const std::vector<T>& v){
    std::vector<T> out(v.size());
    const uint64_t start[3] = {0, 0, 0};
    const int64_t stride[3] = {1, (int64_t)kSize[0], (int64_t)(kSize[0]*kSize[1])};
    const piw::Status s = piw::readIms(file.string(), 0, 0, 0, start, kSize, Type<T>::id(), out.data(), stride, 2);
    if(!s.ok()) std::printf("  %s\n", s.message.c_str());
    return s.ok() && !std::memcmp(out.data(), v.data(), v.size()*sizeof(T));
}
static bool same(const fs::path& a, const fs::path& b){
    ImsCompareReport r;
    const bool equal = imsCompare(a, b, r);
    if(!equal) imsPrintReport(r);
    return equal;
}
#ifndef _WIN32
static int cli(std::vector<std::string> args){
    args.insert(args.begin(), "parallelimariswriter");
    std::vector<char*> argv;
    for(std::string& a : args) argv.push_back(&a[0]);
    argv.push_back(nullptr);
    return piw::runCli((int)args.size(), argv.data());
}
// A tile plan, whose level tasks read the tiles and compress the chunks themselves.
static bool tilePlan(const fs::path& work, const std::vector<uint8_t>& v, const fs::path& out){
    const fs::path in = work/"in", wd = work/"plan";
    fs::create_directories(in);
    const std::vector<uint64_t> shape(kSize, kSize + 3), chunks = {64, 64, 64};
    zarr z;
    z.set_fileName((in/"A.zarr").string()); z.set_cname("none"); z.set_order("F"); z.set_chunks(chunks);
    z.set_dimension_separator("."); z.set_dtype(Type<uint8_t>::zarr()); z.set_shape(shape);
    z.write_zarray();
    z.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(z, (void*)v.data(), {0, 0, 0}, shape, shape, 8, false, false, false)) return false;
    if(cli({"plan", wd.string(), "-r", "zarr", "-F", in.string(), "-P", "A", "-v", "1,1,1", "--tiles", "128,128,64",
            "-o", out.parent_path().string(), "-n", out.stem().string()})) return false;
    FILE* f = std::fopen((wd/"manifest.json").string().c_str(), "rb");
    if(!f) return false;
    std::string text; char b[4096]; size_t n;
    while((n = std::fread(b, 1, sizeof b, f)) > 0) text.append(b, n);
    std::fclose(f);
    const nlohmann::json j = nlohmann::json::parse(text);
    for(const auto& s : j.at("stages")) for(long i = 0; i < s.at("tasks").get<long>(); ++i)
        if(cli({"task", wd.string(), s.at("name").get<std::string>(), std::to_string(i), "--threads", "2"})) return false;
    return cli({"finish", wd.string(), "--verify"}) == 0;
}
#endif

// n bytes that are, as an LZ4 block, literals, a match of this offset and the last literals, together n bytes again: the
// match is as long as what the block needs beside the literals. With the offset 0, with fewer than 5 literals at the end or
// with a match that starts less than 12 bytes before it no compressor makes such a block; LZ4 itself refuses the last two.
static std::vector<char> blockOf(std::mt19937& g, size_t n, size_t offset, size_t last){
    for(size_t match = 4; match + last < n; ++match){          // what the lengths take is what the match saves
        const size_t first = n - match - last;
        std::vector<char> b;
        const auto length = [&](size_t l){ if(l >= 15) for(l -= 15;; l -= 255){ b.push_back((char)(l < 255 ? l : 255)); if(l < 255) break; } };
        const auto literals = [&](size_t l){ for(size_t i = 0; i < l; ++i) b.push_back((char)g()); };
        b.push_back((char)(std::min<size_t>(first, 15) << 4 | std::min<size_t>(match - 4, 15)));
        length(first); literals(first);
        b.push_back((char)offset); b.push_back((char)(offset >> 8));
        length(match - 4);
        b.push_back((char)(std::min<size_t>(last, 15) << 4));
        length(last); literals(last);
        if(b.size() == n) return b;
    }
    return std::vector<char>();
}

template<class T> static void typeTests(const fs::path& work){
    const std::string name = Type<T>::name();
    std::printf("[%s]\n", name.c_str());
    std::mt19937 g(5);
    std::vector<T> v((size_t)(kSize[0]*kSize[1]*kSize[2]));
    for(T& x : v) x = Type<T>::make((uint32_t)g());
    const fs::path own = work/(name + ".ims"), iw = work/(name + "_iw.ims"), old = work/(name + "_old.ims");
    size_t c[3];
    piw::Status s = write(own, v);
    if(!s.ok() || !chunkOf(own, c)){ check(false, name + ": the chunk size: " + s.message); return; }
    std::vector<char> raw, block;
    if(!craft(v, c, raw, block)){ check(false, name + ": no run of zeros gives a block of the raw size"); return; }

    s = write(own, v);
    check(s.ok(), name + ": " + s.message);
    checkFile(own, v, name);
    setEngine("iw");
    s = write(iw, v);
    setEngine(nullptr);
    check(s.ok(), name + ", ImarisWriter: " + s.message);
    checkFile(iw, v, name + ", ImarisWriter");
    check(same(own, iw), name + ": the two writers' files differ");

    fs::copy_file(own, old);
    check(replaceChunk(old, block, raw.size()) && !readsAsWritten(old, v), name + ": 1.4.0's chunk is not misread by the filter's rule");
    check(readImsGives(old, v), name + ": readIms of 1.4.0's chunk");
    check(replaceChunk(old, raw, raw.size()) && readsAsWritten(old, v), name + ": the chunk stored raw");
    check(readImsGives(old, v), name + ": readIms of a chunk stored raw");
    if(sizeof(T) == 1){                        // (any bytes are voxels)
        raw = blockOf(g, raw.size(), 0, 100);
        if(raw.empty()){ check(false, name + ": no block with the offset 0"); return; }
        firstChunk(v, c, raw, true);
        s = write(old, v);
        check(s.ok() && replaceChunk(old, raw, raw.size()) && readsAsWritten(old, v), name + ": a chunk stored raw that LZ4 decodes");
        check(readImsGives(old, v), name + ": readIms of a chunk stored raw that LZ4 decodes");
    }
#ifndef _WIN32
    if(sizeof(T) == 1){
        const fs::path tiles = work/"tiles.ims";
        check(tilePlan(work, std::vector<uint8_t>(v.begin(), v.end()), tiles), "uint8: the tile plan");
        if(fs::exists(tiles)) checkFile(tiles, v, "uint8, a tile plan");
    }
#endif
}

// The blocks stored with their raw size: which are LZ4's.
static void blockTests(){
    std::printf("[blocks as long as their data]\n");
    std::mt19937 g(7);
    const auto undone = [](const std::vector<char>& b){
        std::vector<char> out(b.size() + 1, 77);
        const bool ok = piw::detail::lz4BlockTo((const uint8_t*)b.data(), b.size(), (uint8_t*)out.data(), b.size()) && out.back() == 77;
        out.resize(ok ? b.size() : 0);
        return out;
    };
    const auto decodes = [](const std::vector<char>& b){
        std::vector<char> out(b.size() + 1);
        return LZ4_decompress_safe(b.data(), out.data(), (int)b.size(), (int)b.size()) == (int)b.size() && std::memcmp(out.data(), b.data(), b.size()) != 0;
    };
    int wrong = 0, accepted = 0, made = 0;
    for(const size_t n : {32, 100, 1000, 5000, 131072}) for(int i = 0; i < 20; ++i){
        const std::vector<char> b = blockOf(g, n, 0, 14);
        ++made; accepted += !b.empty() && decodes(b); wrong += b.empty() || undone(b) != b;
    }
    check(!wrong && accepted == made, "a match with offset 0: " + std::to_string(accepted) + " of " + std::to_string(made) + " are taken by LZ4, " + std::to_string(wrong) + " do not come back as stored");
    wrong = accepted = made = 0;
    for(const size_t n : {30, 100, 200}) for(int i = 0; i < 20; ++i){
        const std::vector<char> b = blockOf(g, n, 1, 5);
        ++made; accepted += !b.empty() && decodes(b); wrong += b.empty() || undone(b) != b;
    }
    check(!wrong, "a last match too near the end: of " + std::to_string(made) + " LZ4 takes " + std::to_string(accepted) + ", " + std::to_string(wrong) + " do not come back as stored");
    const std::vector<char> few = blockOf(g, 1100, 1, 4), enough = blockOf(g, 1100, 1, 5);
    check(!few.empty() && !enough.empty() && undone(few) == few && decodes(enough) && undone(enough) != enough, "4 literals at the end are too few, 5 are not");
    // LZ4's own blocks, one run of equal bytes among random ones.
    std::vector<char> random(65536);
    for(char& x : random) x = (char)g();
    int equal = 0;
    wrong = 0;
    for(size_t n = 20; n < 3000; n += 1 + n/100) for(size_t run = 4; run < 40; ++run) for(int i = 0; i < 4; ++i){
        if(run >= n) continue;
        const std::ptrdiff_t from = g()%60000;
        std::vector<char> in(random.begin() + from, random.begin() + from + (std::ptrdiff_t)n), b((size_t)LZ4_compressBound((int)n));
        const size_t at = g()%(n - run);
        std::fill(in.begin() + (std::ptrdiff_t)at, in.begin() + (std::ptrdiff_t)(at + run), (char)g());
        const int c = LZ4_compress_default(in.data(), b.data(), (int)n, (int)b.size());
        if(c != (int)n) continue;
        b.resize(n);
        ++equal; wrong += undone(b) != in;
    }
    check(!wrong && equal > 100, "LZ4's own blocks: " + std::to_string(equal) + " are as long as their data, " + std::to_string(wrong) + " are misread");
}

static void literalTests(){
    std::printf("[a block of literals only]\n");
    std::mt19937 g(6);
    std::vector<char> in(1 << 20), back(in.size());
    for(char& x : in) x = (char)g();
    for(const int n : {1, 2, 14, 15, 16, 269, 270, 271, 524, 525, 1 << 20}){
        std::vector<char> out((size_t)LZ4_compressBound(n) + 1, 77);
        const int c = imscore::lz4Literals(in.data(), out.data(), n);
        check(c > n && c <= LZ4_compressBound(n) && out.back() == 77 && LZ4_decompress_safe(out.data(), back.data(), c, n) == n &&
              !std::memcmp(in.data(), back.data(), (size_t)n), std::to_string(n) + " bytes: " + std::to_string(c));
    }
}

int main(int argc, char** argv){
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_chunksizetest";
    fs::remove_all(work);
    fs::create_directories(work);
    setEngine(nullptr);
    imscore::registerLZ4();
    typeTests<uint8_t>(work);
    typeTests<float>(work);
    literalTests();
    blockTests();
    if(gFail){ std::printf("chunksizetest FAILED (%d of %d checks)\n", gFail, gChecks); return 1; }
    fs::remove_all(work);
    std::printf("chunksizetest PASSED (%d checks)\n", gChecks);
    return 0;
}
