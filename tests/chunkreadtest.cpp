// readIms and imsInfo's checksums on files made here with HDF5 directly, whose every voxel is known:
//   many    : an image of 262,144 chunks, some of them not stored: a plane (in under 5 s: looking each chunk up from the
//             index's start took ten times that), small regions and the whole;
//   filters : chunks that left out the shuffle, LZ4 or both, read among all chunks and alone;
//   foreign : big-endian samples and fill values other than 0, as other programs may write them, read whole and in part;
//   layouts : every sample type into outputs of every axis order, with gaps, which must stay as they were;
//   pages   : outputs above 16 MiB, whose blocks of 2 MiB one thread touches before the others may write there
//             (Linux): every sample type and axis order, whole and in part, without gaps in memory that nobody has touched
//             yet and with gaps, chunks not stored, 1, 3 and 8 threads, 20 times where blocks are touched: every voxel
//             right, the gaps and the bytes round the output as they were; which blocks are touched, and that none is
//             touched in another output; chunks looked up one by one and then once more; a call that runs again; a chunk
//             that does not decode; and teams that get fewer threads than they asked for;
//   grown   : a dataset that can grow along z, y or x (libver='latest': an extensible array, which HDF5's walk through the
//             index gives wrong offsets for when it is y or x), with and without gaps, whole and in part;
//   user    : a file with a block of 512 bytes of its own in front of the HDF5 file;
//   driver  : with HDF5_DRIVER set to a driver whose handle is no descriptor, HDF5 does the reading;
//   damaged : records in the wrong order, outside the dataset, on each other, and sizes above what a chunk can have, each
//             of which one check alone notices; bits flipped in the chunks' sizes, addresses and offsets in the index,
//             absurd values there, and a file cut short: an error, or the right voxels, with 1 and 8 threads. Bits flipped
//             in a chunk's data: an error, or other voxels in that chunk alone (the format has no checksum that could tell);
//   changed : a file cut, or replaced by another one, while it is read: an error, or the right voxels;
//   cut     : a file cut between the look-up of a few chunks and their reading: an error;
//   compared: (not Windows) a file as it is here, on a local file system, and treated as one on NFS (Linux) and on another
//             network file system: overwritten at each step of read_ims, ims_info, the size and verify, right after it was
//             written, too (Linux): an error, or on another network file system the call again; and one that is written all
//             the time: an error or the voxels of one version;
//   watched : (Linux) a file treated as one on NFS, where a lock is taken when a file is read for the first
//             time in a state, and only asked for after that, or taken always, as on mounts where none may be asked for: an
//             error if it changed while it was read, or while another process has it locked for writing, none for a chmod
//             or a hard link, the voxels of the first try when it was removed, renamed or replaced by another one, the
//             right ones when its times were set back; the same for a part of a link file, also when only the part is on
//             network storage; none for a writer that is done when the lock is taken; when the lock is taken; the mount
//             options with which it is only asked for; and HDF5_USE_FILE_LOCKING. The state is asked for without fsync,
//             which would take a writer's error from it. What needs network storage and two machines is not covered here:
//             that the lock and the change of a writer on another machine are seen, that changes this machine holds are
//             written out before the file is compared and their errors stay the writer's, and that the file's pages stay
//             in memory, or are dropped.
//   usage: chunkReadTest <path-to-parallelimariswriter (not used)> [workdir]
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include <lz4.h>
#include "hdf5.h"
#include "parallelimariswriter.h"
#if defined(__linux__)
#include <cstdarg>
#include <dlfcn.h>
#include <pthread.h>
#endif
#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif
#if defined(__linux__)
#include <malloc.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#include <sys/wait.h>
#include <time.h>
#endif
#include "chunkread.h"
#include "readwatch.h"

namespace fs = std::filesystem;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    std::printf("  %s: %s\n", ok ? "ok" : "FAIL", what.c_str());
    std::fflush(stdout);
    gFailures += !ok;
}

static const char* const GROUP = "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0";

// An image: its size, its chunks' size, its sample type; one in gap chunks is not stored (0: all are).
struct Image {
    uint64_t size[3], chunk[3];
    piw::DataType type;
    uint64_t gap;
    unsigned mask;        // the filters that some chunks (number % 5 == 3) leave out
    uint32_t fill = 0;    // the dataset's fill value (its bits)
    bool big = false;     // big-endian samples
    int grows = -1;       // the dimension (0: z, 1: y, 2: x) without a largest size
    unsigned user = 0;    // the bytes of a user block, in front of the HDF5 file
    uint64_t layers = 0;  // the layers of chunks (along z) that are stored; 0: all
    size_t bytes() const { return type == piw::DataType::UInt8 ? 1 : type == piw::DataType::UInt16 ? 2 : 4; }
    bool stored(uint64_t cx, uint64_t cy, uint64_t cz) const {
        const uint64_t nx = (size[0] + chunk[0] - 1)/chunk[0], ny = (size[1] + chunk[1] - 1)/chunk[1];
        return (!layers || cz < layers) && (!gap || ((cz*ny + cy)*nx + cx)%gap != gap/2);
    }
    uint32_t written(uint64_t x, uint64_t y, uint64_t z) const {   // a different value for the neighbours along every axis
        const uint64_t v = 1 + x*3 + y*7 + z*13 + x/8*31 + y/8*57 + z/8*101;
        return bytes() == 1 ? (uint32_t)(v%255 + 1) : bytes() == 2 ? (uint32_t)(v%65535 + 1) : (uint32_t)(v*65537 + 1);
    }
    uint32_t voxel(uint64_t x, uint64_t y, uint64_t z) const {
        return stored(x/chunk[0], y/chunk[1], z/chunk[2]) ? written(x, y, z) : fill;
    }
};

static void put(uint8_t* to, uint32_t v, size_t bytes){ for(size_t b = 0; b < bytes; ++b) to[b] = (uint8_t)(v >> (8*b)); }
static uint32_t get(const uint8_t* from, size_t bytes){ uint32_t v = 0; for(size_t b = 0; b < bytes; ++b) v |= (uint32_t)from[b] << (8*b); return v; }

static bool textAttribute(hid_t object, const std::string& name, const std::string& text){
    const hsize_t n = text.size();
    const hid_t space = H5Screate_simple(1, &n, NULL), a = H5Acreate2(object, name.c_str(), H5T_C_S1, space, H5P_DEFAULT, H5P_DEFAULT);
    const bool ok = a >= 0 && H5Awrite(a, H5T_C_S1, text.data()) >= 0;
    if(a >= 0) H5Aclose(a);
    H5Sclose(space);
    return ok;
}

// The bytes of a chunk as the pipeline (shuffle for 2 and 4 bytes, lz4) stores them, without the filters of mask.
static void encode(const std::vector<uint8_t>& raw, size_t bytes, unsigned mask, std::vector<uint8_t>& out){
    std::vector<uint8_t> shuffled(raw);
    const size_t n = raw.size()/bytes;
    const unsigned lz4Bit = bytes > 1 ? 2 : 1;
    if(bytes > 1 && !(mask & 1)) for(size_t k = 0; k < n; ++k) for(size_t b = 0; b < bytes; ++b) shuffled[b*n + k] = raw[k*bytes + b];
    if(mask & lz4Bit){ out = shuffled; return; }
    out.resize(16 + (size_t)LZ4_compressBound((int)raw.size()));
    const int stored = LZ4_compress_default((const char*)shuffled.data(), (char*)out.data() + 16, (int)shuffled.size(), (int)out.size() - 16);
    for(int b = 0; b < 8; ++b) out[(size_t)b] = (uint8_t)((uint64_t)raw.size() >> (8*(7 - b)));
    for(int b = 0; b < 4; ++b) out[8 + (size_t)b] = (uint8_t)(raw.size() >> (8*(3 - b)));
    for(int b = 0; b < 4; ++b) out[12 + (size_t)b] = (uint8_t)((unsigned)stored >> (8*(3 - b)));
    out.resize(16 + (size_t)stored);
}

// An .ims file as far as readIms and imsInfo look at it.
static bool writeFile(const std::string& path, const Image& m){
    const hid_t access = H5Pcreate(H5P_FILE_ACCESS);
    if(m.grows < 0) H5Pset_libver_bounds(access, H5F_LIBVER_V18, H5F_LIBVER_V18);   // as the converter: a version-1 B-tree
    else H5Pset_libver_bounds(access, H5F_LIBVER_LATEST, H5F_LIBVER_LATEST);
    const hid_t block512 = H5Pcreate(H5P_FILE_CREATE);
    H5Pset_userblock(block512, m.user);
    const hid_t file = H5Fcreate(path.c_str(), H5F_ACC_TRUNC, block512, access);
    H5Pclose(block512);
    H5Pclose(access);
    if(file < 0) return false;
    const hid_t links = H5Pcreate(H5P_LINK_CREATE), create = H5Pcreate(H5P_DATASET_CREATE);
    H5Pset_create_intermediate_group(links, 1);
    const hsize_t size[3] = {m.size[2], m.size[1], m.size[0]}, chunk[3] = {m.chunk[2], m.chunk[1], m.chunk[0]};
    H5Pset_chunk(create, 3, chunk);
    if(m.bytes() > 1) H5Pset_shuffle(create);
    const unsigned block = 0;
    H5Pset_filter(create, (H5Z_filter_t)32004, H5Z_FLAG_OPTIONAL, 1, &block);
    hsize_t most[3] = {size[0], size[1], size[2]};
    if(m.grows >= 0) most[m.grows] = H5S_UNLIMITED;
    const hid_t space = H5Screate_simple(3, size, most);
    const hid_t little = m.type == piw::DataType::UInt8 ? H5T_STD_U8LE : m.type == piw::DataType::UInt16 ? H5T_STD_U16LE :
                         m.type == piw::DataType::UInt32 ? H5T_STD_U32LE : H5T_IEEE_F32LE;
    const hid_t type = !m.big ? little : m.type == piw::DataType::UInt16 ? H5T_STD_U16BE :
                       m.type == piw::DataType::UInt32 ? H5T_STD_U32BE : H5T_IEEE_F32BE;
    uint8_t fill[4];
    put(fill, m.fill, 4);
    if(m.fill) H5Pset_fill_value(create, little, fill);
    const hid_t data = H5Dcreate2(file, (std::string(GROUP) + "/Data").c_str(), type, space, links, create, H5P_DEFAULT);
    H5D_chunk_index_t index;
    bool ok = data >= 0 && H5Dget_chunk_index_type(data, &index) >= 0 && index == (m.grows < 0 ? H5D_CHUNK_IDX_BTREE : H5D_CHUNK_IDX_EARRAY);
    std::vector<uint8_t> raw((size_t)(m.chunk[0]*m.chunk[1]*m.chunk[2])*m.bytes()), stored;
    uint64_t number = 0;
    for(uint64_t z = 0; ok && z < m.size[2]; z += m.chunk[2]) for(uint64_t y = 0; ok && y < m.size[1]; y += m.chunk[1])
        for(uint64_t x = 0; ok && x < m.size[0]; x += m.chunk[0], ++number){
            if(!m.stored(x/m.chunk[0], y/m.chunk[1], z/m.chunk[2])) continue;
            size_t i = 0;
            for(uint64_t c = 0; c < m.chunk[2]; ++c) for(uint64_t b = 0; b < m.chunk[1]; ++b) for(uint64_t a = 0; a < m.chunk[0]; ++a, i += m.bytes())
                put(raw.data() + i, m.written(x + a, y + b, z + c), m.bytes());
            if(m.big) for(size_t k = 0; k < raw.size(); k += m.bytes()) std::reverse(raw.begin() + (std::ptrdiff_t)k, raw.begin() + (std::ptrdiff_t)(k + m.bytes()));
            const unsigned mask = number%5 == 3 ? m.mask : 0;
            encode(raw, m.bytes(), mask, stored);
            const hsize_t offset[3] = {z, y, x};
            ok = H5Dwrite_chunk(data, H5P_DEFAULT, mask, offset, stored.size(), stored.data()) >= 0;
        }
    const hid_t g = H5Gopen2(file, GROUP, H5P_DEFAULT);
    static const char* const names[3] = {"ImageSizeX", "ImageSizeY", "ImageSizeZ"};
    for(int a = 0; a < 3; ++a) ok = ok && textAttribute(g, names[a], std::to_string(m.size[a]));
    if(g >= 0) H5Gclose(g);
    if(data >= 0) H5Dclose(data);
    H5Sclose(space); H5Pclose(create); H5Pclose(links);
    return H5Fclose(file) >= 0 && ok;
}

struct Region { uint64_t start[3], end[3]; };
static Region whole(const Image& m){ return Region{{0, 0, 0}, {m.size[0], m.size[1], m.size[2]}}; }

// Reads a region into an output with its axes in this order (order[0] runs fastest) and gap - 1 samples between two;
// wrong: the voxels that are not the written ones, not counting those in the chunk that holds `except`.
struct Result { piw::Status status; uint64_t wrong = 0; bool gaps = true; double seconds = 0; };
static Result read(const std::string& path, const Image& m, const Region& r, int threads, const int order[3], uint64_t gap = 1,
                   const uint64_t* except = NULL){
    const uint64_t n[3] = {r.end[0] - r.start[0], r.end[1] - r.start[1], r.end[2] - r.start[2]};
    int64_t stride[3];
    uint64_t all = gap;
    for(int k = 0; k < 3; ++k){ stride[order[k]] = (int64_t)all; all *= n[order[k]]; }
    const size_t bytes = m.bytes();
    std::vector<uint8_t> v((size_t)all*bytes, 0xee);
    Result out;
    const auto t = std::chrono::steady_clock::now();
    out.status = piw::readIms(path, 0, 0, 0, r.start, r.end, m.type, v.data(), stride, threads);
    out.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - t).count();
    if(!out.status.ok()) return out;
    for(uint64_t z = 0; z < n[2]; ++z) for(uint64_t y = 0; y < n[1]; ++y) for(uint64_t x = 0; x < n[0]; ++x){
        const uint8_t* at = v.data() + (size_t)((int64_t)x*stride[0] + (int64_t)y*stride[1] + (int64_t)z*stride[2])*bytes;
        const uint64_t p[3] = {r.start[0] + x, r.start[1] + y, r.start[2] + z};
        if(except && p[0]/m.chunk[0] == except[0]/m.chunk[0] && p[1]/m.chunk[1] == except[1]/m.chunk[1] && p[2]/m.chunk[2] == except[2]/m.chunk[2]) continue;
        out.wrong += get(at, bytes) != m.voxel(p[0], p[1], p[2]);
        for(size_t k = bytes; k < gap*bytes; ++k) out.gaps = out.gaps && at[k] == 0xee;
    }
    return out;
}
static const int XYZ[3] = {0, 1, 2}, YXZ[3] = {1, 0, 2};
static std::string text(const Result& r){ return r.status.ok() ? std::to_string(r.wrong) + " wrong voxels" : r.status.message; }

static bool readBytes(const std::string& path, std::string& b){
    FILE* f = std::fopen(path.c_str(), "rb");
    if(!f) return false;
    b.clear();
    char part[1 << 16];
    for(size_t n; (n = std::fread(part, 1, sizeof part, f)) > 0;) b.append(part, n);
    return std::fclose(f) == 0;
}
static bool writeBytes(const std::string& path, const std::string& b){
    FILE* f = std::fopen(path.c_str(), "wb");
    if(!f) return false;
    const bool ok = std::fwrite(b.data(), 1, b.size(), f) == b.size();
    return std::fclose(f) == 0 && ok;
}
static uint64_t littleEndian(const std::string& b, size_t at, int n){
    uint64_t v = 0;
    for(int i = n - 1; i >= 0; --i) v = v << 8 | (uint8_t)b[at + (size_t)i];
    return v;
}

// An entry of the chunk index's leaves ("TREE", 1, 0, the entries (2 bytes), two siblings of 8 bytes, then the entries):
// the chunk's stored size and filter mask (4 bytes each), its offsets z, y, x and a 0 (8 bytes each) and its address (8).
struct Entry { size_t at; uint64_t size, origin[3], address; };
static std::vector<Entry> entries(const std::string& b){
    std::vector<Entry> v;
    for(size_t p = b.find("TREE"); p != std::string::npos; p = b.find("TREE", p + 4)){
        if(p + 24 > b.size() || b[p + 4] != 1 || b[p + 5] != 0) continue;
        const uint64_t n = littleEndian(b, p + 6, 2);
        for(uint64_t i = 0; i < n && p + 24 + 48*(i + 1) <= b.size(); ++i){
            const size_t at = p + 24 + 48*(size_t)i;
            const Entry e = {at, littleEndian(b, at, 4), {littleEndian(b, at + 24, 8), littleEndian(b, at + 16, 8), littleEndian(b, at + 8, 8)},
                             littleEndian(b, at + 40, 8)};
            v.push_back(e);
        }
    }
    return v;
}

static void many(const fs::path& work){
    const Image m = {{512, 512, 512}, {8, 8, 8}, piw::DataType::UInt16, 97, 0};
    const std::string file = (work/"many.ims").string();
    check(writeFile(file, m), "a file of 262,144 chunks, one in 97 not stored");
    const Region plane = {{0, 0, 300}, {512, 512, 301}}, small = {{100, 200, 300}, {133, 216, 317}}, one = {{8, 16, 24}, {16, 24, 32}};
    for(int threads : {1, 4}){
        const std::string with = ", " + std::to_string(threads) + " thread(s): ";
        Result r = read(file, m, plane, threads, YXZ);
        check(r.status.ok() && !r.wrong && r.seconds < 5, "many: a plane of 4096 chunks in " + std::to_string(r.seconds) + " s" + with + text(r));
        r = read(file, m, small, threads, XYZ);
        check(r.status.ok() && !r.wrong, "many: a small region" + with + text(r));
        r = read(file, m, one, threads, XYZ);
        check(r.status.ok() && !r.wrong, "many: one chunk" + with + text(r));
    }
    const Result r = read(file, m, whole(m), 4, YXZ);
    check(r.status.ok() && !r.wrong, "many: the whole in " + std::to_string(r.seconds) + " s: " + text(r));
    std::error_code ec;
    fs::remove(file, ec);
}

static void filters(const fs::path& work){
    for(piw::DataType type : {piw::DataType::UInt8, piw::DataType::UInt16, piw::DataType::Float32}) for(unsigned mask = 1; mask < 4; ++mask){
        if(type == piw::DataType::UInt8 && mask > 1) continue;
        const Image m = {{130, 125, 60}, {13, 11, 7}, type, 0, mask};   // 1080 chunks
        const std::string file = (work/"filters.ims").string();
        bool ok = writeFile(file, m);
        for(const int* order : {XYZ, YXZ}){
            Result r = read(file, m, whole(m), 3, order);
            ok = ok && r.status.ok() && !r.wrong;
            for(uint64_t c = 0; c < 6; ++c){           // one chunk alone, with its filters and without
                const Region one = {{13*c, 11, 7}, {13*c + 13, 22, 14}};
                r = read(file, m, one, 2, order);
                ok = ok && r.status.ok() && !r.wrong;
            }
        }
        check(ok, "filters: " + std::to_string(m.bytes()) + "-byte samples, chunks that leave out the filters of mask " + std::to_string(mask));
    }
}

static void foreign(const fs::path& work){
    static const piw::DataType types[4] = {piw::DataType::UInt8, piw::DataType::UInt16, piw::DataType::UInt32, piw::DataType::Float32};
    static const uint32_t fills[4] = {7, 777, 70000, 0x3fc00000};        // the last: 1.5
    const std::string file = (work/"foreign.ims").string();
    for(int t = 0; t < 4; ++t) for(int big = 0; big < (t ? 2 : 1); ++big) for(int filled = 0; filled < 2; ++filled){
        const Image m = {{130, 100, 90}, {16, 16, 8}, types[t], 7, big ? 3u : 0u, filled ? fills[t] : 0, big != 0};
        const Region part = {{20, 30, 40}, {21, 47, 60}}, one = {{33, 33, 33}, {40, 40, 40}};   // `one` lies in one chunk
        bool ok = writeFile(file, m);
        std::string what;
        for(const Region& r : {whole(m), part, one}) for(int threads : {1, 8}){
            const Result got = read(file, m, r, threads, threads == 1 ? XYZ : YXZ);
            if(!got.status.ok() || got.wrong){ ok = false; what = ": " + text(got); }
        }
        check(ok, "foreign: type " + std::to_string(t) + (big ? ", big-endian" : "") + (filled ? ", a fill value" : "") + what);
    }
}

static void layouts(const fs::path& work){
    std::mt19937 random(7);
    int orders[6][3] = {{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}};
    for(piw::DataType type : {piw::DataType::UInt8, piw::DataType::UInt16, piw::DataType::UInt32, piw::DataType::Float32}){
        const Image m = {{150, 131, 40}, {64, 48, 16}, type, 11, 0};
        const std::string file = (work/"layouts.ims").string();
        bool ok = writeFile(file, m);
        for(int i = 0; i < 90; ++i){
            Region r = whole(m);
            if(i >= 12) for(int a = 0; a < 3; ++a){
                r.start[a] = random()%m.size[a];
                r.end[a] = r.start[a] + 1 + random()%(m.size[a] - r.start[a]);
            }
            const Result got = read(file, m, r, 1 + i%5, orders[i%6], 1 + (uint64_t)(i/6)%2);
            ok = ok && got.status.ok() && !got.wrong && got.gaps;
        }
        check(ok, "layouts: 90 regions in every axis order, with and without gaps, sample type " + std::to_string((int)type));
    }
}

#if defined(__linux__)
// The threads that may still start, while gFewer is set: the others fail as where the system has no more.
static std::atomic<bool> gFewer(false);
static std::atomic<int> gMayStart(0), gRefused(0);
extern "C" int pthread_create(pthread_t* thread, const pthread_attr_t* attributes, void* (*start)(void*), void* argument) noexcept {
    typedef int (*Create)(pthread_t*, const pthread_attr_t*, void* (*)(void*), void*);
    static const Create real = (Create)dlsym(RTLD_NEXT, "pthread_create");
    if(gFewer && gMayStart.fetch_sub(1) <= 0){ ++gRefused; return EAGAIN; }
    return real(thread, attributes, start, argument);
}
#endif

// part(from, to) for the parts of 0 to n, each on a thread of its own.
static void inParts(size_t n, const std::function<void(size_t, size_t)>& part){
    std::vector<std::thread> team;
    for(size_t i = 0; i < 8; ++i) team.push_back(std::thread(part, n*i/8, n*(i + 1)/8));
    for(std::thread& t : team) t.join();
}
// An output of a region with its axes in this order (order[0] runs fastest) and a gap as long as each sample, row or plane
// behind it (gap: 0, 1, 2; -1: none), at `at` bytes behind a multiple of 2 MiB.
// fresh: memory that nobody has touched yet (but for its first and last page).
struct Large {
    static const size_t kBlock = (size_t)2 << 20, kGuard = 4096;
    size_t bytes, size, at;
    int64_t stride[3];
    void* memory;
    uint8_t* out;
    Large(const Region& r, size_t sample, const int order[3], int gap, size_t offset, bool fresh) : bytes(sample), at(offset) {
        uint64_t all = 1;
        for(int k = 0; k < 3; ++k){
            if(gap == k) all *= 2;
            stride[order[k]] = (int64_t)all;
            all *= r.end[order[k]] - r.start[order[k]];
        }
        size = (size_t)all*bytes;
        const size_t room = size + 2*kGuard + 2*kBlock;
        memory = std::calloc(room, 1);                       // (this large: from the system, without a page)
        if(!memory) throw std::bad_alloc();
        const uintptr_t first = ((uintptr_t)memory + kGuard + kBlock - 1)/kBlock*kBlock;
        out = (uint8_t*)first + at;
        if(!fresh) std::memset(out, 0xee, size);
        std::memset(out - kGuard, 0xee, kGuard);
        std::memset(out + size, 0xee, kGuard);
    }
    Large(const Large&) = delete;
    ~Large(){ std::free(memory); }
    bool guards() const {
        for(size_t i = 0; i < kGuard; ++i) if(out[size + i] != 0xee || *(out - 1 - i) != 0xee) return false;
        return true;
    }
    bool holds(const std::vector<uint8_t>& want) const {     // and the bytes round it are as they were
        std::atomic<bool> same(want.size() == size && guards());
        if(same) inParts(size, [&](size_t from, size_t to){ if(std::memcmp(out + from, want.data() + from, to - from)) same = false; });
        return same;
    }
    piw::Status read(const std::string& file, const Image& m, const Region& r, int threads){
        return piw::readIms(file, 0, 0, 0, r.start, r.end, m.type, out, stride, threads);
    }
};
// The region's voxels in such an output, the gaps as they are before a read.
static std::vector<uint8_t> expected(const Image& m, const Region& r, const Large& l){
    std::vector<uint8_t> v(l.size, 0xee);
    inParts((size_t)(r.end[2] - r.start[2]), [&](size_t from, size_t to){
        for(uint64_t z = r.start[2] + from; z < r.start[2] + to; ++z) for(uint64_t y = r.start[1]; y < r.end[1]; ++y) for(uint64_t x = r.start[0]; x < r.end[0]; ++x)
            put(v.data() + (size_t)((int64_t)(x - r.start[0])*l.stride[0] + (int64_t)(y - r.start[1])*l.stride[1] + (int64_t)(z - r.start[2])*l.stride[2])*l.bytes, m.voxel(x, y, z), l.bytes);
    });
    return v;
}

#if defined(__linux__)
// Which of n pages are the process's own. (One that was only read is not: it is the system's page of zeros. mincore counts it.)
static std::vector<char> ownPages(const uint8_t* first, size_t n, size_t page){
    std::vector<uint64_t> entries(n);
    const ssize_t size = (ssize_t)(n*sizeof(uint64_t));
    const int fd = open("/proc/self/pagemap", O_RDONLY);
    const bool read = fd >= 0 && pread(fd, entries.data(), (size_t)size, (off_t)((uintptr_t)first/page*sizeof(uint64_t))) == size;
    if(fd >= 0) close(fd);
    std::vector<char> own(read ? n : 0);
    for(size_t i = 0; i < own.size(); ++i) own[i] = ((entries[i] >> 63) && (entries[i] >> 56 & 1)) || (entries[i] >> 62 & 1);   // there and mapped here alone, or swapped out
    return own;
}
#endif

// Which blocks of 2 MiB one chunk's touch gets a page for: each block that a byte of its part of the region lies in, and no
// other page; and that it changes no byte of an output that holds something.
static void touched(const char* what, const Image& m, const Region& r, const int order[3], int gap, int threads, bool some){
    Large l(r, m.bytes(), order, gap, 3*4096 + 4, false);
    const uint64_t origin[3] = {m.chunk[0], m.chunk[1], 0};
    piw::detail::OutputPages pages(l.out, r.start, r.end, l.stride, l.bytes, threads);
    pages.touch(threads - 1, m.chunk, origin);
    pages.touch(0, m.chunk, origin);
    bool ok = l.guards() && std::count(l.out, l.out + l.size, 0xee) == (std::ptrdiff_t)l.size;
    #if defined(__linux__)
    const size_t page = (size_t)sysconf(_SC_PAGESIZE), room = l.size + 2*Large::kBlock;
    void* const memory = mmap(NULL, room, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);   // without a page
    ok = ok && memory != MAP_FAILED;
    if(!ok){ check(false, std::string("pages: ") + what); return; }
    madvise(memory, room, MADV_NOHUGEPAGE);
    uint8_t* const first = (uint8_t*)(((uintptr_t)memory + Large::kBlock - 1)/Large::kBlock*Large::kBlock);   // the output begins l.at bytes behind it
    piw::detail::OutputPages fresh(first + l.at, r.start, r.end, l.stride, l.bytes, threads);
    fresh.touch(threads - 1, m.chunk, origin);
    std::vector<char> want((l.at + l.size + page - 1)/page, 0);
    if(some) for(uint64_t z = r.start[2]; z < m.chunk[2]; ++z) for(uint64_t y = m.chunk[1]; y < 2*m.chunk[1]; ++y) for(uint64_t x = m.chunk[0]; x < 2*m.chunk[0]; ++x){
        const size_t byte = (size_t)((int64_t)(x - r.start[0])*l.stride[0] + (int64_t)(y - r.start[1])*l.stride[1] + (int64_t)(z - r.start[2])*l.stride[2])*l.bytes;
        for(size_t b : {byte, byte + l.bytes - 1}){
            const size_t block = (l.at + b)/Large::kBlock*Large::kBlock;
            want[std::max(block, l.at)/page] = 1;
        }
    }
    ok = ownPages(first, want.size(), page) == want;
    munmap(memory, room);
    #else
    (void)some;
    #endif
    check(ok, std::string("pages: ") + what);
}

#ifndef _WIN32
// Gives the file new times when it was read, so that the call runs again, as long as gRuns is above 0.
static std::string gRunsFile;
static int gRuns = 0, gOpened = 0;
static void runAgain(piw::detail::ReadStep s){
    gOpened += s == piw::detail::ReadStep::Opened;
    if(s != piw::detail::ReadStep::Compared || gRuns-- <= 0) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));   // (the clock of a file's times advances in steps)
    fs::last_write_time(gRunsFile, fs::file_time_type::clock::now());
}
#endif

static void pages(const fs::path& work){
    static const int orders[6][3] = {{0, 1, 2}, {1, 0, 2}, {0, 2, 1}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}};
    static const piw::DataType types[4] = {piw::DataType::UInt8, piw::DataType::UInt16, piw::DataType::UInt32, piw::DataType::Float32};
    static const uint32_t fills[4] = {7, 777, 70001, 0x3fc00001};
    const std::string file = (work/"pages.ims").string();
    const auto start = std::chrono::steady_clock::now();
    #if defined(__linux__)
    mallopt(M_MMAP_THRESHOLD, 1 << 20);                      // else malloc keeps this memory, with its pages, for the next output
    #endif
    std::mt19937 random(11);
    for(int t = 0; t < 4; ++t){
        const uint64_t z = t == 0 ? 216 : t == 1 ? 108 : 54;
        const Image m = {{330, 270, z}, {64, 64, 16}, types[t], 11, t ? 3u : 0u, fills[t]};      // 18.4 MiB
        const Region part = {{5, 3, 1}, {322, 269, z}};                                           // 17.0 MiB and more
        bool ok = writeFile(file, m);
        int reads = 0;
        std::string what;
        for(const Region& r : {whole(m), part}) for(int o = 0; o < 6; ++o) for(int gap = -1; gap < 3; ++gap){
            const bool touches = o < 2 && gap < 0;
            if(o >= 2 && gap > 0) continue;
            std::vector<uint8_t> want;
            for(int i = 0; i < (touches ? 21 : gap < 0 ? 2 : 1); ++i){
                const int threads = touches ? (i == 20 ? 1 : i%2 ? 3 : 8) : i ? 3 : 8;
                // with a gap behind each sample a block begins in one; else anywhere
                Large l(r, m.bytes(), orders[o], gap, gap == 0 ? m.bytes() : random()%Large::kBlock/4*4, touches);
                if(want.empty()) want = expected(m, r, l);
                const piw::Status s = l.read(file, m, r, threads);
                ++reads;
                if(s.ok() && l.holds(want)) continue;
                ok = false;
                what = ": region from " + std::to_string(r.start[0]) + ", order " + std::to_string(o) + ", gap " + std::to_string(gap) + ", " + std::to_string(threads) +
                       " threads: " + (s.ok() ? "wrong bytes" : s.message);
            }
        }
        check(ok, "pages: " + std::to_string(reads) + " outputs above 16 MiB, sample type " + std::to_string(t) + what);
    }

    const Image m = {{330, 270, 120}, {64, 64, 16}, piw::DataType::UInt16, 0, 0};
    const Region all = whole(m), part = {{5, 3, 1}, {322, 269, 120}}, small = {{0, 0, 0}, {330, 270, 90}};   // the last: 15.3 MiB
    touched("the blocks of a chunk, x fastest", m, all, orders[0], -1, 8, true);
    touched("the blocks of a chunk, y fastest", m, all, orders[1], -1, 8, true);
    touched("the blocks of a chunk, a part of the image", m, part, orders[1], -1, 3, true);
    const Image wide = {{1500, 1100, 12}, {600, 512, 8}, piw::DataType::UInt16, 0, 0};       // planes of 3.1 MiB: each has blocks of its own
    touched("the blocks of a chunk, large planes, x fastest", wide, whole(wide), orders[0], -1, 8, true);
    touched("the blocks of a chunk, large planes, y fastest", wide, whole(wide), orders[1], -1, 3, true);
    touched("none for one thread", m, all, orders[0], -1, 1, false);
    touched("none in an output below 16 MiB", m, small, orders[0], -1, 8, false);
    touched("none with a gap behind each sample", m, all, orders[0], 0, 8, false);
    touched("none with a gap behind each row", m, all, orders[0], 1, 8, false);
    touched("none with a gap behind each plane", m, all, orders[0], 2, 8, false);
    touched("none where z is not the slowest axis", m, all, orders[2], -1, 8, false);

    const std::string copy = (work/"pages_bad.ims").string();
    std::string good;
    const bool written = writeFile(file, m) && readBytes(file, good);
    const std::vector<Entry> chunks = entries(good);
    check(written && chunks.size() == 6*5*8, "pages: a file of " + std::to_string(chunks.size()) + " chunks");
    if(chunks.size() != 6*5*8) return;
    int errors = 0;
    for(int i = 0; i < 24; ++i){                             // the stored block's size is wrong: the chunk does not decode
        std::string b = good;
        b[(size_t)chunks[(size_t)i*10].address + 12] ^= 0x40;
        Large l(all, 2, orders[i%2], -1, 0, true);
        errors += writeBytes(copy, b) && !l.read(copy, m, all, i%3 ? 8 : 3).ok() && l.guards();
    }
    check(errors == 24, "pages: a chunk that does not decode: " + std::to_string(errors) + " of 24 reads ended with an error");
    std::vector<uint8_t> want[2];
    for(int o = 0; o < 2; ++o) want[o] = expected(m, all, Large(all, 2, orders[o], -1, 0, true));
    #ifndef _WIN32
    int again = 0;
    piw::detail::gReadWatchTest.step = runAgain;
    piw::detail::gReadWatchTest.otherNetwork = true;
    gRunsFile = file;
    for(int i = 0; i < 12; ++i){                             // all voxels are there when the second and the third try begin
        Large l(all, 2, orders[i%2], -1, 0, true);
        gRuns = 1 + i%3/2; gOpened = 0;
        const int tries = gRuns + 1;
        const piw::Status s = l.read(file, m, all, i%3 ? 8 : 3);
        again += s.ok() && gOpened == tries && l.holds(want[i%2]);
    }
    piw::detail::gReadWatchTest.step = NULL;
    piw::detail::gReadWatchTest.otherNetwork = false;
    check(again == 12, "pages: a call that runs again: " + std::to_string(again) + " of 12 reads right");
    #endif
    #if defined(__linux__)
    int right = 0;
    bool refused = true;
    for(int i = 0; i < 24; ++i){                             // 0 to 3 threads besides the caller's, 7 wanted
        Large l(all, 2, orders[i%2], -1, 0, true);
        gMayStart = i%4; gRefused = 0; gFewer = true;
        const piw::Status s = l.read(file, m, all, 8);
        gFewer = false;
        refused = refused && gRefused > 0;
        right += s.ok() && l.holds(want[i%2]);
    }
    check(right == 24 && refused, "pages: fewer threads than asked for: " + std::to_string(right) + " of 24 reads right");
    #endif

    // A region of less than 1 in 200 of the dataset's chunks is looked up chunk by chunk, up to 4096 at a time. Here one behind
    // those is not stored: all of the region is then read once more into the output that has voxels already.
    Image deep = {{256, 256, 4004*16}, {16, 16, 16}, piw::DataType::UInt8, 9000, 0, 7};   // 1,025,024 chunks, the first 5120 stored but for number 4500
    deep.layers = 20;
    const Region top = {{0, 0, 0}, {256, 256, 320}};         // 20 MiB
    bool twice = writeFile(file, deep);
    for(int i = 0; i < 8; ++i){
        Large l(top, 1, orders[i%2], -1, i < 4 ? 0 : random()%Large::kBlock, true);
        if(i < 2) want[i] = expected(deep, top, l);
        twice = l.read(file, deep, top, i%3 ? 8 : 3).ok() && l.holds(want[i%2]) && twice;
    }
    check(twice, "pages: chunks looked up one by one, and once more");
    std::error_code ec;
    fs::remove(copy, ec);
    fs::remove(file, ec);
    std::printf("  pages: %.1f s\n", std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
}

static void grown(const fs::path& work){
    const std::string file = (work/"grown.ims").string(), same = (work/"same.ims").string();
    for(int grows = 0; grows < 3; ++grows) for(uint64_t gap : {0, 7}){
        const Image m = {{170, 120, 90}, {16, 10, 7}, piw::DataType::UInt16, gap, 1, gap ? 77u : 0u, false, grows};   // 11 x 12 x 13 chunks
        bool ok = writeFile(file, m);
        const Region part = {{20, 30, 40}, {120, 47, 81}}, one = {{33, 33, 33}, {40, 40, 35}};   // `one` lies in one chunk
        std::string what;
        for(const Region& r : {whole(m), part, one}) for(int threads : {1, 6}){
            const Result got = read(file, m, r, threads, threads == 1 ? XYZ : YXZ);
            if(!got.status.ok() || got.wrong){ ok = false; what += ": " + text(got); }
        }
        Image fixed = m;                     // the checksums are those of the same chunks in a dataset that cannot grow
        fixed.grows = -1;
        piw::ImsInfo a, b;
        const bool sums = writeFile(same, fixed) && piw::imsInfo(file, a, true).ok() && piw::imsInfo(same, b, true).ok();
        if(!sums || a.datasets[0].crc != b.datasets[0].crc || a.datasets[0].chunks != b.datasets[0].chunks){ ok = false; what += ": other checksums"; }
        check(ok, std::string("grown: a dataset that can grow along ") + "zyx"[grows] + (gap ? ", with gaps" : "") + what);
    }
}

static void user(const fs::path& work){
    const std::string file = (work/"user.ims").string();
    const Image m = {{170, 120, 90}, {16, 10, 7}, piw::DataType::UInt16, 7, 1, 0, false, -1, 512};
    const Region one = {{33, 33, 33}, {40, 40, 35}};
    bool ok = writeFile(file, m);
    std::string what;
    for(const Region& r : {whole(m), one}){
        const Result got = read(file, m, r, 4, YXZ);
        if(!got.status.ok() || got.wrong){ ok = false; what += ": " + text(got); }
    }
    check(ok, "user: a file with a user block" + what);
}

#ifndef _WIN32
static void driver(const fs::path& work, const char* self){   // HDF5 looks at the variable once, when it starts: another process
    const Image m = {{96, 80, 64}, {16, 16, 8}, piw::DataType::UInt16, 7, 0};
    bool ok = writeFile((work/"driver.ims").string(), m);
    const std::string call = "HDF5_DRIVER=stdio \"" + std::string(self) + "\" - \"" + work.string() + "\" driver";
    ok = ok && std::system(call.c_str()) == 0;
    check(ok, "driver: another process, HDF5_DRIVER=stdio");
}
static int driverChild(const fs::path& work){
    const Image m = {{96, 80, 64}, {16, 16, 8}, piw::DataType::UInt16, 7, 0};
    const Result r = read((work/"driver.ims").string(), m, whole(m), 3, YXZ);
    const hid_t access = H5Pcreate(H5P_FILE_ACCESS);
    const bool other = H5Pget_driver(access) != H5FD_SEC2;
    H5Pclose(access);
    if(!other || !r.status.ok() || r.wrong) std::printf("    %s, %s\n", other ? "another driver" : "HDF5's default driver", text(r).c_str());
    std::fflush(stdout);
    return other && r.status.ok() && !r.wrong ? 0 : 1;
}
#endif

static void damaged(const fs::path& work){
    const Image m = {{96, 80, 64}, {16, 16, 8}, piw::DataType::UInt16, 0, 0};   // 240 chunks: one alone is looked up by HDF5
    const std::string file = (work/"good.ims").string(), bad = (work/"bad.ims").string();
    std::string good;
    check(writeFile(file, m) && readBytes(file, good), "damaged: the file is written");
    const std::vector<Entry> all = entries(good);
    check(all.size() == 240, "damaged: its index has " + std::to_string(all.size()) + " entries");
    if(all.size() != 240) return;

    // reads the damaged file whole and its damaged chunk alone; mustFail: right voxels are not enough
    auto survives = [&](const std::string& b, const Entry& e, bool mustFail, bool dataOnly) -> bool {
        if(!writeBytes(bad, b)) return false;
        bool ok = true;
        const Region one = {{e.origin[0], e.origin[1], e.origin[2]}, {e.origin[0] + 16, e.origin[1] + 16, e.origin[2] + 8}};
        for(int threads : {1, 8}) for(int alone = 0; alone < 2; ++alone){
            const Result r = read(bad, m, alone ? one : whole(m), threads, YXZ, 1, dataOnly ? e.origin : NULL);
            const bool right = r.status.ok() ? !mustFail && !r.wrong : !r.status.message.empty();
            if(!right) std::printf("    entry at %zu, %d thread(s), %s: %s\n", e.at, threads, alone ? "alone" : "whole", text(r).c_str());
            ok = ok && right;
        }
        return ok;
    };
    auto with = [&](size_t at, uint64_t value, int n){
        std::string b = good;
        for(int i = 0; i < n; ++i) b[at + (size_t)i] = (char)(value >> (8*i));
        return b;
    };
    const Entry& e = all[137];
    check(survives(with(e.at, 0xffffffffu, 4), e, true, false), "damaged: a stored size of 4 GB");
    check(survives(with(e.at, 0, 4), e, true, false), "damaged: a stored size of 0");
    check(survives(with(e.at, 20, 4), e, true, false), "damaged: a stored size too small");
    check(survives(with(e.at + 40, good.size() + 4096, 8), e, true, false), "damaged: an address past the end");
    check(survives(with(e.at + 40, good.size() - 10, 8), e, true, false), "damaged: an address just in front of the end");
    check(survives(with(e.at + 40, 0xffffffffffffff00ull, 8), e, true, false), "damaged: an address of nearly 2^64");
    check(survives(with(e.at + 40, 0xffffffffffffffffull, 8), e, true, false), "damaged: no address");
    check(survives(with(e.at + 32, 2, 8), e, true, false), "damaged: a fourth offset other than 0");
    // Records that the checksums could take for a chunk of no bytes, or for one they do not know. And damage that leaves
    // every record with a chunk that decodes. (A chunk alone cannot be told from another one.)
    // said: in the checksums' error; the chunk could not be read either, but nothing may be read at such a record.
    auto refused = [&](const std::string& b, const Image& of, const std::string& what, const std::string& said = ""){
        writeBytes(bad, b);
        const Result r = read(bad, of, whole(of), 4, XYZ);
        piw::ImsInfo info;
        const piw::Status sums = piw::imsInfo(bad, info, true);
        check(!r.status.ok() && !sums.ok() && sums.message.find(said) != std::string::npos,
              "damaged: " + what + ": " + text(r) + "; the checksums: " + (sums.ok() ? "no error" : sums.message));
    };
    auto copy = [&](std::string& b, const Entry& from, const Entry& to, size_t at, size_t n){   // bytes of a record
        std::copy(good.begin() + (std::ptrdiff_t)(from.at + at), good.begin() + (std::ptrdiff_t)(from.at + at + n), b.begin() + (std::ptrdiff_t)(to.at + at));
    };
    refused(with(e.at, 0, 4), m, "only an address", "could not look up");
    refused(with(e.at + 40, 0xffffffffffffffffull, 8), m, "only a size", "could not look up");
    refused(with(e.at + 32, 2, 8), m, "a fourth offset other than 0");
    std::string b = good;
    copy(b, all[20], e, 0, 4);
    copy(b, all[20], e, 40, 8);
    refused(b, m, "the size and the address of another chunk");      // in order: only the overlap shows it
    b = good;
    copy(b, all[136], e, 8, 24);
    copy(b, e, all[136], 8, 24);
    refused(b, m, "two chunks' offsets exchanged");                  // no overlap: only the order shows it
    {   // Above the most that a chunk can take in the file, and all of it there: only the limit shows it. The last chunk,
        // so that it lies on no other one; it would decode, as the bytes behind an LZ4 block are not looked at.
        const Entry last = *std::max_element(all.begin(), all.end(), [](const Entry& x, const Entry& y){ return x.address < y.address; });
        const uint64_t most = 8*(16*16*8*2) + 1024;
        for(uint64_t over = 0; over < 2; ++over){
            std::string longer = with(last.at, most + over, 4);
            longer.resize((size_t)(last.address + most + 4096), '\0');
            check(survives(longer, last, over != 0, false), over ? "damaged: a stored size one byte above the most" : "damaged: the largest stored size");
            if(over) refused(longer, m, "the same");
        }
    }
    {   // A dataset with chunks not stored: one more missing is no damage, unless a record says it is outside.
        const Image holes = {{96, 80, 64}, {16, 16, 8}, piw::DataType::UInt16, 7, 0};
        const std::string sound = good;
        std::vector<Entry> some;
        if(writeFile(file, holes) && readBytes(file, good)) some = entries(good);
        check(some.size() > 200 && some.size() < 240, "damaged: a file with " + std::to_string(some.size()) + " chunks");
        if(some.size() > 200) refused(with(some.back().at + 8, 64, 8), holes, "the last chunk outside the dataset");
        good = sound;
    }
    std::mt19937 random(3);
    int wrong = 0;
    for(int i = 0; i < 400; ++i){
        const Entry& f = all[random()%all.size()];
        static const int fields[4][2] = {{0, 4}, {40, 8}, {8, 32}, {0, 4}};
        const int* field = fields[i%4];
        b = good;
        b[f.at + (size_t)field[0] + random()%(unsigned)field[1]] ^= (char)(1u << random()%8);
        wrong += !survives(b, f, false, false);
    }
    check(!wrong, "damaged: 400 bits flipped in the sizes, addresses and offsets of the index, " + std::to_string(wrong) + " read wrong");
    wrong = 0;
    for(int i = 0; i < 400; ++i){
        const Entry& f = all[random()%all.size()];
        b = good;
        const size_t at = i%2 ? random()%16 : random()%(size_t)f.size;    // half of them in the lz4 filter's header
        b[(size_t)f.address + at] ^= (char)(1u << random()%8);
        wrong += !survives(b, f, false, true);
    }
    check(!wrong, "damaged: 400 bits flipped in the chunks, " + std::to_string(wrong) + " reached other chunks");
    wrong = 0;
    for(int i = 0; i < 40; ++i) wrong += !survives(good.substr(0, 1 + random()%(good.size() - 1)), e, true, false);
    check(!wrong, "damaged: a file cut short in 40 places, " + std::to_string(wrong) + " read without an error");
    for(int i = 0; i < 20; ++i){          // the checksums read the same chunks: an error or not, the call ends
        const Entry& f = all[random()%all.size()];
        writeBytes(bad, with(f.at + (i%2 ? 40 : 0), random()*(uint64_t)4097, i%2 ? 8 : 4));
        piw::ImsInfo info;
        (void)piw::imsInfo(bad, info, true);
    }
    check(true, "damaged: imsInfo with checksums ends");
}

#ifndef _WIN32
static void changed(const fs::path& work){
    const Image m = {{512, 512, 128}, {32, 32, 16}, piw::DataType::UInt16, 0, 0};
    const Image other = {{512, 512, 128}, {64, 16, 16}, piw::DataType::UInt16, 0, 0};
    const std::string file = (work/"stable.ims").string(), copy = (work/"changing.ims").string(), next = (work/"next.ims").string();
    std::string good, second;
    check(writeFile(file, m) && writeFile(next, other) && readBytes(file, good) && readBytes(next, second), "changed: the files are written");
    int wrong = 0, errors = 0;
    std::mt19937 random(5);
    for(int i = 0; i < 60; ++i){
        const int how = i%3;               // cut, replaced by another file, or the other file renamed over it
        writeBytes(copy, good);
        if(how == 2) writeBytes(next, second);
        const uint64_t cut = random()%good.size();
        const int wait = (int)(random()%12000);
        std::atomic<bool> started(false);
        std::thread change([&]{
            started = true;
            std::this_thread::sleep_for(std::chrono::microseconds(wait));
            std::error_code ec;
            if(how == 0) fs::resize_file(copy, cut, ec);
            else if(how == 1) fs::remove(copy, ec);
            else fs::rename(next, copy, ec);
        });
        while(!started) std::this_thread::yield();
        const Region small = {{64, 64, 32}, {96, 96, 48}};
        const Result r = read(copy, m, i%4 == 3 ? small : whole(m), 1 + i%8, YXZ);
        change.join();
        errors += !r.status.ok();
        wrong += r.status.ok() && r.wrong;      // (the other file has the same voxels in chunks of another size)
    }
    check(!wrong, "changed: 60 reads of files cut, removed or replaced meanwhile, " + std::to_string(errors) + " ended with an error, " +
                  std::to_string(wrong) + " wrong");
}
#endif

#ifndef _WIN32
using piw::detail::ReadStep;
static std::vector<ReadStep> gSteps;            // the steps of the call so far
static size_t gAt = 0;                          // the one that runs gChange (1: the first), 0: none
static std::function<void()> gChange;
static void step(ReadStep s){ gSteps.push_back(s); if(gSteps.size() == gAt) gChange(); }

// The clock of a file's times advances in steps of some milliseconds; a read waits for the next one after a change in this one.
static void nextTick(){ std::this_thread::sleep_for(std::chrono::milliseconds(20)); }

static void cut(const fs::path& work){          // by HDF5, which gives zeros behind the end of a file
    const Image m = {{128, 128, 128}, {16, 16, 8}, piw::DataType::UInt16, 0, 3};     // every fifth chunk has no filters
    const std::string file = (work/"cut.ims").string();
    std::string good;
    check(writeFile(file, m) && readBytes(file, good), "cut: the file is written");
    const std::vector<ReadStep> all = {ReadStep::Opened, ReadStep::LookedUp, ReadStep::Compared, ReadStep::Closed};
    Entry plain = {0, 0, {0, 0, 0}, 0};
    for(const Entry& e : entries(good)) if(e.size == 16*16*8*2 && e.address > plain.address) plain = e;
    const Region one = {{plain.origin[0], plain.origin[1], plain.origin[2]}, {plain.origin[0] + 16, plain.origin[1] + 16, plain.origin[2] + 8}};
    piw::detail::gReadWatchTest.step = step;
    gChange = [&]{ std::error_code ec; fs::resize_file(file, plain.address, ec); };
    nextTick();                                  // (or the read has one step more)
    for(size_t at = 0; at < 2; ++at){
        gAt = at ? 2 : 0; gSteps.clear();
        const Result r = read(file, m, one, 1, XYZ);
        const bool looked = gSteps == all;
        check(looked && (at ? !r.status.ok() : r.status.ok() && !r.wrong), std::string("cut: a chunk without filters") + (at ? ", the file cut in front of it, " : ", ") + std::to_string(gSteps.size()) + " steps: " + text(r));
    }
    piw::detail::gReadWatchTest.step = NULL;
}
#endif

#ifndef _WIN32
static bool writeAt(const std::string& path, uint64_t at, const std::string& bytes){
    const int fd = open(path.c_str(), O_WRONLY);
    const bool ok = fd >= 0 && pwrite(fd, bytes.data(), bytes.size(), (off_t)at) == (ssize_t)bytes.size();
    if(fd >= 0) close(fd);
    return ok;
}

// A complete .ims file whose every voxel is value; small enough to be read within a few of the clock's ticks.
static bool imsOf(const std::string& path, uint16_t value, std::string& bytes){
    const std::vector<uint16_t> v(64*64*64, value);
    piw::WriteOptions o;
    o.outputFile = path;
    o.startTime = "2021-03-04 05:06:07";
    o.dataType = piw::DataType::UInt16;
    piw::Volume in;
    in.data = v.data();
    for(int a = 0; a < 3; ++a){ o.size[a] = 64; in.stride[a] = a == 0 ? 1 : a == 1 ? 64 : 64*64; }
    return piw::writeVolumes(o, std::vector<piw::Volume>(1, in)).ok() && readBytes(path, bytes);
}
#if defined(__linux__)
static ReadStep gOn;                            // stepOn runs gChange at each of these steps
static void stepOn(ReadStep s){ gSteps.push_back(s); if(s == gOn) gChange(); }
static std::function<void()> gWhenOpen;         // stepBusy runs it at each opening, and gChange after each wait and closing
static void stepBusy(ReadStep s){ gSteps.push_back(s); if(s == ReadStep::Opened) gWhenOpen(); if(s == ReadStep::Waited || s == ReadStep::Closed) gChange(); }
#endif
#if defined(__linux__)
// Whether a file's times come from this machine's clock: then a read waits for the clock's next step where it has to. A
// server's clock it does not know: two changes within one of its steps look like one.
static bool local(const std::string& path){
    struct statfs on;
    if(statfs(path.c_str(), &on) != 0) return false;
    for(const unsigned long type : {0x01021994UL, 0x0000ef53UL, 0x58465342UL, 0x9123683eUL, 0x2fc12fc1UL, 0xf2f52010UL}) if(((unsigned long)on.f_type & 0xffffffffUL) == type) return true;   // tmpfs, ext, xfs, btrfs, zfs, f2fs
    return false;
}
// A file's state as the server has it: opening asks for it.
static struct stat asked(const std::string& path){
    struct stat s;
    std::memset(&s, 0, sizeof s);
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if(fd >= 0){ if(fstat(fd, &s) != 0) std::memset(&s, 0, sizeof s); close(fd); }
    return s;
}
// Whether a file's last change is in the current tick of the clock: another one may still get the same time.
static bool inThisTick(const std::string& path){
    struct stat s;
    struct timespec now;                         // read after the times, as the library does
    return stat(path.c_str(), &s) == 0 && clock_gettime(CLOCK_REALTIME_COARSE, &now) == 0 && s.st_ctim.tv_sec == now.tv_sec && s.st_ctim.tv_nsec == now.tv_nsec;
}
static bool sameTimes(const struct stat& a, const struct stat& b){
    return a.st_ctim.tv_sec == b.st_ctim.tv_sec && a.st_ctim.tv_nsec == b.st_ctim.tv_nsec && a.st_mtim.tv_sec == b.st_mtim.tv_sec && a.st_mtim.tv_nsec == b.st_mtim.tv_nsec;
}
#endif
static void compared(const fs::path& work){
    piw::detail::ReadWatchTest& t = piw::detail::gReadWatchTest;
    const std::string file = (work/"compared.ims").string();
    std::string v3, v5;
    check(imsOf(file, 5, v5) && imsOf(file, 3, v3) && v3.size() == v5.size(), "compared: two versions of one size");
    const uint64_t start[3] = {0, 0, 0}, end[3] = {64, 64, 64}, few[3] = {8, 8, 8};
    const int64_t stride[3] = {1, 64, 64*64};
    int voxel = 0;                               // of a read: the one value of all voxels, -1: of two versions
    const auto call = [&](int which){            // 0: all voxels, 1: a few, 2: info, 3: info with checksums, 4: the size, 5: verify
        piw::ImsInfo info;
        uint64_t size[3];
        piw::DataType type;
        if(which == 5) return piw::verifyIms(file);
        if(which == 4) return piw::imsDataset(file, 0, 0, 0, size, type);
        if(which > 1) return piw::imsInfo(file, info, which == 3);
        std::vector<uint16_t> out(64*64*64, 7);
        const piw::Status r = piw::readIms(file, 0, 0, 0, start, which ? few : end, piw::DataType::UInt16, out.data(), stride, 2);
        voxel = out[0];
        for(size_t i = 0; i < out.size(); ++i) if(out[i] != voxel && (!which || (i%64 < 8 && i/64%64 < 8 && i/4096 < 8))) voxel = -1;
        return r;
    };
    const auto isChange = [](const piw::Status& r){ return r.message.find("was changed by another program while it was read") != std::string::npos; };
    static const char* const kinds[3] = {"local", "NFS", "another network file system"};
    t.step = step;
    for(int kind = 0; kind < 3; ++kind) for(int which = 0; which < 6; ++which){
#if !defined(__linux__)
        if(kind == 1) continue;
#endif
        t.everyFile = kind == 1;
        t.otherNetwork = kind == 2;
        writeAt(file, 0, v3);
        nextTick();
        gAt = 0; gSteps.clear();
        const piw::Status r = call(which);
        const size_t steps = gSteps.size();
        std::string wrong;
        int tried = 0;
        for(size_t at = 1; at <= steps; ++at) for(int longer = 0; longer < 2; ++longer){
            if(gSteps[0] == ReadStep::Opened && at == steps) continue;           // after the last closing
            writeBytes(file, v3);
            nextTick();
            gAt = at; gSteps.clear();
            gChange = [&]{ if(longer) writeAt(file, v3.size(), "x"); else writeAt(file, 0, v5); };
            const piw::Status c = call(which);
            ++tried;
            const bool again = kind == 2 && !longer;                             // only the times differ: the call runs again
            if(again ? !c.ok() || gSteps.size() <= steps || (which < 2 && voxel != 5) : !isChange(c)) wrong = ", step " + std::to_string(at) + (longer ? ", longer: " : ": ") + (c.ok() ? "ok" : c.message);
        }
        check(r.ok() && tried && wrong.empty(), std::string("compared: ") + kinds[kind] + ", call " + std::to_string(which) + ", " + std::to_string(tried) + " changes" + wrong + (r.ok() ? "" : r.message));
    }
    t.everyFile = t.otherNetwork = false;
#if defined(__linux__)
    // Changed right after it was opened, when the last change was just before: often in the same tick of the clock. On
    // network storage only those may go unnoticed to which the server gave one time.
    const bool here = local(file);
    int unseen = 0, alike = 0;
    t.step = stepOn;
    gChange = [&]{ writeAt(file, 0, v3.substr(0, 1)); };
    for(int i = 0; i < 300; ++i){
        writeAt(file, 0, v3.substr(0, 1));
        struct stat first;
        if(!here) first = asked(file);
        gOn = i%2 ? ReadStep::Opened : ReadStep::Compared;                       // (verify: before its comparison)
        const bool noticed = isChange(call(i%2 ? 1 : 5));
        const bool one = !here && first.st_ino && sameTimes(first, asked(file));
        alike += one;
        unseen += !noticed && !one;
    }
    check(!unseen && alike < 300, "compared: 300 files changed twice in a row, the second time while read, " + std::to_string(unseen) + " not noticed" +
          (here ? "" : ", not counting " + std::to_string(alike) + " whose two changes have one time of the server"));
    // Changed in every tick while the read waits for one without a change, and again after each of the call's three tries:
    // an error too, though nothing changes from the opening to the closing. A try that comes a tick later finds the file
    // at rest and is right, so this goes on until all three had to wait to the end. Where a change after a look at the
    // times always gets a new time (Linux 6.13), a read hardly ever has to wait, and on network storage it never does: there
    // every call must end right. A call that ends right found the file at rest at the last look of its last try: right after it,
    // when the file is open, its last change is not in the current tick any more.
    int looks = 0, shared = 0;
    for(int i = 0; i < 1000; ++i){
        struct stat first, second;
        writeAt(file, 0, v3.substr(0, 1));
        bool looked = stat(file.c_str(), &first) == 0;
        looked = writeAt(file, 0, v3.substr(0, 1)) && stat(file.c_str(), &second) == 0 && looked;
        looks += looked;
        shared += looked && first.st_ctim.tv_sec == second.st_ctim.tv_sec && first.st_ctim.tv_nsec == second.st_ctim.tv_nsec;
    }
    std::printf("  compared: 1000 times two changes with a look at the times in between, %d with the same time%s\n", shared,
                !shared ? ": this file system gives each its own, so a read need not wait for the clock" : here ? "" : ": the server's clock, for which a read does not wait");
    int busy = 0, calls = 0, wrong = 0;
    bool moving = false;                         // at the last opening
    gWhenOpen = [&]{ moving = here && inThisTick(file); };
    t.step = stepBusy;
    const bool waits = here && shared;
    while(calls < 500 && !(busy >= 5 && waits)){   // five, since the first error says nothing of a fault that not every such call has
        writeAt(file, 0, v3.substr(0, 1));
        gSteps.clear();
        const piw::Status r = call(4);
        const bool always = std::count(gSteps.begin(), gSteps.end(), ReadStep::Waited) == 30;      // 10 in each
        ++calls;
        const bool ended = isChange(r);          // else the file was at rest at a last look, if only at that after the last wait: right
        busy += ended;
        wrong += ended ? !always : !r.ok() || moving;
    }
    check(looks == 1000 && (busy || !waits) && !wrong, "compared: a file changed in every tick before it is read, call " + std::to_string(calls) + ": " + std::to_string(busy) + " waited to the end three times, " + std::to_string(wrong) + " wrong");
    // Written all the time, one version after the other.
    t.step = NULL;
    std::atomic<bool> stop(false);
    std::thread writer([&]{ for(int i = 0; !stop; ++i) writeAt(file, 0, i%2 ? v3 : v5); });
    int mixed = 0, errors = 0;
    for(int i = 0; i < 200; ++i){ const piw::Status r = call(0); errors += !r.ok(); mixed += r.ok() && voxel != 3 && voxel != 5; }
    stop = true;
    writer.join();
    check(!mixed && errors, "compared: 200 reads of a file that is written all the time, " + std::to_string(errors) + " errors, " + std::to_string(mixed) + " of two versions");
#endif
    t = {false, 5, NULL, 0, 0, false, NULL, false};
    gAt = 0;
}
#endif

#if defined(__linux__)
// The file's bytes, as if written an hour ago: the clock of a file's times advances in steps of some milliseconds, and the
// next change must be seen.
static bool writeOld(const std::string& path, const std::string& b){
    const bool ok = writeBytes(path, b);
    struct timespec t[2];
    clock_gettime(CLOCK_REALTIME, &t[0]);
    t[0].tv_sec -= 3600;
    t[1] = t[0];
    return ok && utimensat(AT_FDCWD, path.c_str(), t, 0) == 0;
}
// Writes into a file and sets its times back.
static bool writeUnseen(const std::string& path, uint64_t at, const std::string& bytes){
    struct stat was;
    nextTick();
    if(stat(path.c_str(), &was) != 0 || !writeAt(path, at, bytes)) return false;
    const struct timespec t[2] = {was.st_atim, was.st_mtim};
    return utimensat(AT_FDCWD, path.c_str(), t, 0) == 0;
}

// The settled time (see readwatch.h) for a file that was changed just now and counts as left alone, in place of waiting. Not 0:
// a file's times may be a tick ahead of time(), and so in the next second already (Linux 6.13 and later).
static const long kNow = -1;

// The mount options that let a lock be asked for, as systems show them, and the ones that do not.
static void mounts(){
    const std::string plain = "rw,vers=3,rsize=1048576,wsize=1048576,namlen=255,hard,proto=tcp,timeo=600,retrans=2,sec=sys,mountaddr=192.0.2.1,"
                              "mountvers=3,mountport=300,mountproto=udp,local_lock=none,addr=192.0.2.1";
    const std::string many = "ro,vers=3,rsize=1048576,wsize=1048576,namlen=255,hard,forcerdirplus,proto=rdma,nconnect=16,port=20049,timeo=600,retrans=2,"
                             "sec=sys,mountaddr=192.0.2.1,mountvers=3,mountproto=tcp,local_lock=none,localports_failover,remoteports=192.0.2.1-192.0.2.8,addr=192.0.2.1";
    int wrong = 0;
    std::string which;
    const auto expect = [&](bool asks, const std::string& type, const std::string& options){
        if(piw::detail::asksForLocks(type, options) != asks){ ++wrong; which = " " + type + " " + options; } };
    expect(true, "nfs", plain);
    expect(true, "nfs", many);
    for(const char* more : {"relmtime", "nocto", "noac", "actimeo=60", "acregmin=1", "acregmax=600", "acdirmin=1", "acdirmax=600", "lookupcache=none",
                            "lookupcache=positive", "fsc", "nolock", "optlockflush", "softreval", "write=eager", "local_lock=flock", "vers=4.1", "something", "something=1"}){
        expect(false, "nfs", plain + "," + more);
        expect(false, "nfs", std::string(more) + "," + many);
    }
    const auto without = [&](const std::string& option, const std::string& instead){ std::string o = plain; return o.replace(o.find(option), option.size(), instead); };
    for(const char* lock : {"local_lock=all", "local_lock=flock", "local_lock=posix", "hard"}) expect(false, "nfs", without("local_lock=none", lock));
    for(const char* version : {"vers=4.2", "vers=2", "hard"}) expect(false, "nfs", without("vers=3", version));
    expect(false, "nfs4", plain);
    expect(false, "ext4", "rw");
    expect(false, "nfs", "");
    check(!wrong, "watched: the mount options with which a lock is only asked for, " + std::to_string(wrong) + " wrong" + which);
}

// When the lock is taken: with the 5 s that a file must have been left alone.
static void firstReads(const fs::path& work, const std::string& good, const Image& m){
    piw::detail::ReadWatchTest& t = piw::detail::gReadWatchTest;
    const std::string file = (work/"first.ims").string(), next = (work/"first_next.ims").string();
    const auto locks = [&](bool taken, const std::string& what){        // one read, and whether its locks were all taken or all asked for
        const long a = t.asked, b = t.taken;
        const Result r = read(file, m, whole(m), 2, XYZ);
        check(r.status.ok() && !r.wrong && (taken ? t.asked == a && t.taken > b : t.asked > a && t.taken == b),
              "watched: the lock is " + std::string(taken ? "taken" : "asked for") + ", " + what + ": " + std::to_string(t.asked - a) + " asked for, " + std::to_string(t.taken - b) + " taken, " + text(r));
    };
    check(t.settled == 5, "watched: a file must have been left alone for 5 s");
    writeBytes(file, good);
    locks(true, "a file just written");
    locks(true, "the same again");
    std::this_thread::sleep_for(std::chrono::milliseconds(6500));
    locks(true, "the first read once it is left alone");
    locks(false, "the second");
    locks(false, "the third");
    const auto changed = [&](const std::string& what, const std::function<void()>& how){
        nextTick();
        how();
        t.settled = kNow;
        locks(true, what);
        locks(false, "again");
        t.settled = 5;
    };
    changed("the same bytes written again", [&]{ writeAt(file, 0, good.substr(0, 1)); });
    changed("and with the times set back", [&]{ writeUnseen(file, 0, good.substr(0, 1)); });
    changed("after a chmod", [&]{ chmod(file.c_str(), 0600); });
    changed("another file of this name", [&]{ writeBytes(next, good); std::error_code ec; fs::rename(next, file, ec); });
    changed("a longer file", [&]{ writeAt(file, good.size(), "x"); });
}

// What the library asks the system for: every fsync of a file that is only open for reading, every return of a lock that
// nobody holds, and what to do right before a lock is taken (flock); noLocks: as a file system without locks. (The library's calls come here, since the program's own functions go first.)
static struct { long syncs, returns; bool noLocks; std::function<void()> beforeLock; } gCalls;
static bool onlyRead(int fd){ return (syscall(SYS_fcntl, fd, F_GETFL) & O_ACCMODE) == O_RDONLY; }
extern "C" int fsync(int fd){
    gCalls.syncs += onlyRead(fd);
    return (int)syscall(SYS_fsync, fd);
}
extern "C" int fcntl(int fd, int command, ...){
    va_list list;
    va_start(list, command);
    void* const value = va_arg(list, void*);
    va_end(list);
    gCalls.returns += command == F_OFD_SETLK && ((const struct flock*)value)->l_type == F_UNLCK;
    return (int)syscall(SYS_fcntl, fd, command, value);
}
extern "C" int flock(int fd, int how) noexcept {
    if(gCalls.noLocks){ errno = ENOSYS; return -1; }
    if(!(how & LOCK_UN) && gCalls.beforeLock) gCalls.beforeLock();
    return (int)syscall(SYS_flock, fd, how);
}

// Where the lock is taken: a writer right before it, and what is asked of the system.
static void borders(const fs::path& work, const std::string& good, const Image& m){
    piw::detail::ReadWatchTest& t = piw::detail::gReadWatchTest;
    const std::string file = (work/"borders.ims").string();
    for(int longer = 0; longer < 2; ++longer){
        writeOld(file, good);
        int calls = 0;
        gCalls.beforeLock = [&]{ ++calls; nextTick(); writeAt(file, longer ? good.size() : good.size()/2, longer ? "x" : good.substr(good.size()/2, 1)); };
        const Result r = read(file, m, whole(m), 2, XYZ);
        gCalls.beforeLock = nullptr;
        check(r.status.ok() && !r.wrong && calls == 1, "watched: a writer that is done just before the lock is taken, " + std::to_string(calls) + " locks: " + text(r));
    }
    writeOld(file, good);
    const long syncs = gCalls.syncs, returns = gCalls.returns;
    const Result r = read(file, m, whole(m), 2, XYZ);
    check(r.status.ok() && !r.wrong && gCalls.syncs == syncs && gCalls.returns >= returns + 2,
          "watched: a read calls fsync " + std::to_string(gCalls.syncs - syncs) + " times and gives a lock that nobody holds back " + std::to_string(gCalls.returns - returns) + " times: " + text(r));
    // Only a read that took the lock, and saw no change, lets the next one do without it.
    const auto next = [&](const std::string& what){
        const long a = t.asked, b = t.taken;
        const Result after = read(file, m, whole(m), 2, XYZ);
        check(after.status.ok() && !after.wrong && t.asked == a && t.taken > b, "watched: the lock is taken after " + what + ": " + text(after));
    };
    t.settled = kNow;
    writeOld(file, good);
    gCalls.noLocks = true;
    const Result without = read(file, m, whole(m), 2, XYZ);
    gCalls.noLocks = false;
    check(without.status.ok() && !without.wrong, "watched: a file system without locks: " + text(without));
    next("a read without locks");
    writeOld(file, good);
    t.step = step;
    gSteps.clear();
    gAt = 2;                                                    // (the comparison)
    gChange = [&]{ writeAt(file, 0, good.substr(0, 1)); };
    const Result changing = read(file, m, whole(m), 2, XYZ);
    t.step = NULL;
    gAt = 0;
    check(!changing.status.ok() && gSteps.size() == 3, "watched: a change before the comparison: " + text(changing));
    next("a read in which the file changed");
    t.settled = 5;
}

static void watched(const fs::path& work){
    const Image m = {{128, 128, 64}, {32, 32, 16}, piw::DataType::UInt16, 0, 3};      // chunk 3 has no filters
    const std::string file = (work/"watched.ims").string(), next = (work/"next.ims").string(), link = (work/"link.ims").string();
    std::string good;
    bool ok = writeFile(file, m) && readBytes(file, good) && writeOld(file, good);
    const hid_t f = H5Fcreate(link.c_str(), H5F_ACC_TRUNC, H5P_DEFAULT, H5P_DEFAULT), links = H5Pcreate(H5P_LINK_CREATE);
    H5Pset_create_intermediate_group(links, 1);
    ok = ok && H5Lcreate_external("watched.ims", GROUP, f, GROUP, links, H5P_DEFAULT) >= 0;
    H5Pclose(links);
    ok = H5Fclose(f) >= 0 && ok;
    uint64_t plain = 0;                                       // the address of a chunk without filters
    for(const Entry& e : entries(good)) if(e.size == 32*32*16*2) plain = e.address;
    check(ok && plain, "watched: a file and a link file");
    const std::string said = "was changed by another program while it was read";
    mounts();
    piw::detail::ReadWatchTest& t = piw::detail::gReadWatchTest;
    t.everyFile = true;
    firstReads(work, good, m);
    borders(work, good, m);
    t.step = step;
    const Region small = {{40, 40, 20}, {50, 50, 30}};
    for(int linked = 0; linked < 2; ++linked){
        const std::string path = linked ? link : file, name = linked ? "watched, a linked part: " : "watched: ";
        const auto call = [&](int which){      // 0: all voxels, 1: a small region, 2: info, 3: info with checksums, 4: the size
            Result r;
            if(which < 2) return read(path, m, which ? small : whole(m), which ? 1 : 4, YXZ);
            piw::ImsInfo info;
            uint64_t size[3] = {7, 7, 7};
            piw::DataType type;
            r.status = which < 4 ? piw::imsInfo(path, info, which == 3) : piw::imsDataset(path, 0, 0, 0, size, type);
            if(!r.status.ok()) r.wrong = !info.datasets.empty() || size[0] != 7;      // an error leaves the outputs alone
            return r;
        };
        // The same with the lock taken (0: every state is new to the process; 2: on a mount where none may be asked for)
        // and asked for (1: after a read in this state).
        const auto begin = [&](int asks){
            t.settled = asks ? kNow : 3600;
            t.neverAsk = asks == 2;
            gAt = 0;
            if(asks) call(0);
            gSteps.clear();
        };
        for(int which = 0; which < 5; ++which) for(int asks = 0; asks < 3; ++asks){
            const std::string what = name + "call " + std::to_string(which) + (asks == 0 ? ", locked: " : asks == 1 ? ", asked: " : ", never asked: ");
            begin(asks);
            const long a = t.asked, b = t.taken;
            Result r = call(which);
            const std::vector<ReadStep> steps = gSteps;
            check(r.status.ok() && !r.wrong && steps.size() >= 3 && (asks == 1 ? t.asked > a && t.taken == b : t.asked == a && t.taken > b),
                  what + std::to_string(steps.size()) + " steps: " + text(r));
            // a change of the file right after every opening, before every comparison and after every closing
            int unseen = 0, tried = 0, between = 0;
            std::string unlike;
            for(size_t at = 1; at <= steps.size(); ++at) for(int how = 0; how < 2; ++how){
                begin(asks);
                gAt = at;
                gChange = [&]{ writeAt(file, how ? good.size() : good.size()/2, how ? "x" : good.substr(good.size()/2, 1)); };   // the same byte again; a longer file
                r = call(which);
                ++tried;
                // A link file is opened first and closed last: a change before the part's first opening and one after its
                // last closing are none. After a closing in between, only the next opening shows it.
                const bool outside = linked ? at == 1 || at + 2 >= steps.size() : at == steps.size();
                between += !outside && steps[at - 1] == ReadStep::Closed;
                if(r.status.ok() ? !outside : r.status.message.find(said) == std::string::npos || r.wrong){ ++unseen; unlike = std::to_string(at) + ": " + text(r); }
                writeOld(file, good);
            }
            check(!unseen && (!linked || which == 4 || between), what + std::to_string(tried) + " changes, " + std::to_string(between) + " of them between two openings, " +
                                                                 std::to_string(unseen) + " not reported " + unlike);
        }
        static const char* const names[5] = {"chmod", "a new hard link", "another file renamed over it", "removed", "renamed"};
        for(int how = 0; how < 5; ++how){
            if(linked && how >= 2) continue;            // (a link file opens its part many times: it must stay there)
            writeBytes(next, "another file");
            begin(1);
            gAt = linked || how >= 3 ? 2 : 1;           // (HDF5 looks at the name once more at the end of its opening)
            gChange = [&]{
                std::error_code ec;
                if(how == 0) chmod(file.c_str(), 0600);
                else if(how == 1) fs::create_hard_link(file, file + ".2", ec);
                else if(how == 2) fs::rename(next, file, ec);
                else if(how == 3) fs::remove(file, ec);
                else fs::rename(file, next, ec);
            };
            const Result r = call(0);
            check(r.status.ok() && !r.wrong, name + names[how] + ": " + text(r));
            fs::remove(file + ".2");
            fs::remove(file);
            writeOld(file, good);
        }
        {   // A writer that sets the times back when it is done: zeros in a chunk without filters, and its bytes again.
            // The first try of the call reads the zeros, and only the status tells.
            begin(1);
            call(0);
            const size_t last = gSteps.size();
            begin(1);
            gAt = linked ? 2 : 1;
            bool damaged = false;
            gChange = [&]{
                damaged = !damaged;
                writeUnseen(file, plain, damaged ? std::string(32*32*16*2, '\0') : good.substr((size_t)plain, 32*32*16*2));
                gAt = damaged ? last : 0;
            };
            const Result r = call(0);
            check(!damaged && r.status.ok() && !r.wrong, name + "a chunk overwritten and written again, the times set back: " + text(r));
            writeOld(file, good);
            begin(1);
            gAt = 1;
            gChange = [&]{ nextTick(); chmod(file.c_str(), gAt%2 ? 0600 : 0644); ++gAt; };
            const Result r2 = call(0);
            check(!r2.status.ok() && r2.status.message.find(said) != std::string::npos, name + "a status that changes all the time: " + text(r2));
        }
        for(int fresh = 0; fresh < 2; ++fresh){         // the lock is asked for, or taken: flock here, as HDF5's writers do
            writeOld(file, good);
            begin(!fresh);
            int ready[2], done[2];
            const bool pipes = pipe(ready) == 0 && pipe(done) == 0;
            const pid_t child = pipes ? fork() : -1;
            if(child == 0){                                 // a writer: a lock on the whole file, until the parent is through
                struct flock lock;
                std::memset(&lock, 0, sizeof lock);
                lock.l_type = F_WRLCK;
                const int fd = open(file.c_str(), O_RDWR);
                char c = fd >= 0 && (fresh ? flock(fd, LOCK_EX) : fcntl(fd, F_SETLK, &lock)) == 0 ? 'y' : 'n';
                close(done[1]);
                if(write(ready[1], &c, 1) != 1 || ::read(done[0], &c, 1) < 0) _exit(1);
                _exit(0);
            }
            char c = 'n';
            const bool held = child > 0 && ::read(ready[0], &c, 1) == 1 && c == 'y';
            const Result refused = call(0);
            close(done[1]);
            int status = 0;
            if(child > 0) waitpid(child, &status, 0);
            close(done[0]); close(ready[0]); close(ready[1]);
            const Result after = call(0);
            check(held && !refused.status.ok() && refused.status.message.find(said) == std::string::npos, name + (fresh ? "a writer's lock, a file changed just now: " : "a writer's lock: ") + text(refused));
            check(after.status.ok() && !after.wrong, name + "once it is gone: " + text(after));
        }
    }
    // Only the part is on network storage: the link file's driver is the one that sees its changes.
    t.only = "watched.ims";
    gAt = 0; gSteps.clear();
    const Result part = read(link, m, whole(m), 4, YXZ);
    gAt = gSteps.size() - 3;                                  // (the link file is compared after its part)
    gSteps.clear();
    gChange = [&]{ writeAt(file, good.size()/2, good.substr(good.size()/2, 1)); };
    const Result seen = read(link, m, whole(m), 4, YXZ);
    check(part.status.ok() && !part.wrong && gSteps.size() >= 3 && seen.status.message.find(said) != std::string::npos, "watched, a linked part on network storage and a link file that is not: " + text(part) + ", then changed: " + text(seen));
    gAt = 0;
    t = {false, 5, NULL, 0, 0, false, NULL, false};
}

// With HDF5_USE_FILE_LOCKING set, which HDF5 reads when it starts: FALSE: no lock, and a writer's is no error; TRUE: the
// lock is taken by every read. A change is an error all the same.
static int lockingChild(const fs::path& work, const std::string& setting){
    const Image m = {{128, 128, 64}, {32, 32, 16}, piw::DataType::UInt16, 0, 3};
    const std::string file = (work/"locking.ims").string(), as = "watched, HDF5_USE_FILE_LOCKING=" + setting + ": ";
    std::string good;
    piw::detail::ReadWatchTest& t = piw::detail::gReadWatchTest;
    t = {true, 0, step, 0, 0, false, NULL, false};
    check(writeFile(file, m) && readBytes(file, good) && writeOld(file, good), as + "the file");
    const bool none = setting == "FALSE";
    for(int i = 0; i < 3; ++i){
        gSteps.clear();
        const Result r = read(file, m, whole(m), 2, YXZ);
        check(r.status.ok() && !r.wrong && gSteps.size() == (none ? 2 : 3) && !t.asked && t.taken == (none ? 0 : i + 1),
              as + std::to_string(gSteps.size()) + " steps, " + std::to_string(t.asked) + " asked for, " + std::to_string(t.taken) + " taken, " + text(r));
    }
    gAt = gSteps.size() - 1;
    gSteps.clear();
    gChange = [&]{ writeAt(file, good.size()/2, good.substr(good.size()/2, 1)); };
    const Result r = read(file, m, whole(m), 2, YXZ);
    check(r.status.message.find("was changed by another program") != std::string::npos, as + "a change: " + text(r));
    gAt = 0;
    const int fd = open(file.c_str(), O_RDWR);
    check(fd >= 0 && flock(fd, LOCK_EX) == 0 && read(file, m, whole(m), 2, YXZ).status.ok() == none, as + "a writer's lock");
    close(fd);
    return gFailures ? 1 : 0;
}
static void locking(const fs::path& work, const char* self){
    for(const char* setting : {"FALSE", "TRUE"}){
        const pid_t child = fork();
        if(child == 0){
            setenv("HDF5_USE_FILE_LOCKING", setting, 1);
            execl("/proc/self/exe", self, "-", work.string().c_str(), "locking", setting, (char*)NULL);
            _exit(127);
        }
        int status = 1;
        check(child > 0 && waitpid(child, &status, 0) == child && status == 0, std::string("watched: with HDF5_USE_FILE_LOCKING=") + setting + ", another process");
    }
}
#endif

int main(int argc, char** argv){
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::path("chunkread_work");
    #ifndef _WIN32
    if(argc > 3 && std::string(argv[3]) == "driver") return driverChild(work);
    #endif
    #if defined(__linux__)
    if(argc > 4 && std::string(argv[3]) == "locking") return lockingChild(work, argv[4]);
    #endif
    std::error_code ec;
    fs::remove_all(work, ec);
    fs::create_directories(work);
    many(work);
    filters(work);
    foreign(work);
    layouts(work);
    pages(work);
    grown(work);
    user(work);
    damaged(work);
    #ifndef _WIN32
    driver(work, argv[0]);
    cut(work);
    changed(work);
    compared(work);
    #endif
    #if defined(__linux__)
    watched(work);
    locking(work, argv[0]);
    #endif
    fs::remove_all(work, ec);
    std::printf(gFailures ? "%d CHECKS FAILED\n" : "all checks passed\n", gFailures);
    return gFailures ? 1 : 0;
}
