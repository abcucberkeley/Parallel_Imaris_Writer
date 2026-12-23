// Reads of a file whose chunk index is damaged, and of one with chunks that were never written (piw::readIms).
// Every image here has thousands of tiny chunks, so that its index (a version-1 B-tree) has many leaf nodes:
//   whole   : the voxels written;
//   damaged : the signature of one leaf overwritten: a region whose chunks that leaf lists is an error that names the
//             dataset and the chunk (it was zeros without an error), a region of the chunks in front of it has the right
//             voxels, and one of the chunks behind it is an error or has the right voxels (HDF5 looks a chunk up by
//             walking the leaves from the first);
//   record  : one chunk's record in the index with a stored size of 0, and one without an address (all bits set): that
//             chunk is an error, the others have the right voxels;
//   half    : the second half of one leaf's records overwritten with zeros: HDF5 finds no error, but counts as many chunks
//             as the image has: every chunk that was listed there, read by itself, is an error;
//   sparse  : every second chunk written, the others read as zeros; and an image without any chunk, all zeros.
//   usage: readErrorTest <path-to-parallelimariswriter (not used)> [workdir]
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <string>
#include <vector>

#include "hdf5.h"
#include "parallelimariswriter.h"

namespace fs = std::filesystem;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    std::printf("  %s: %s\n", ok ? "ok" : "FAIL", what.c_str());
    std::fflush(stdout);
    gFailures += !ok;
}

static const uint64_t X = 64, Y = 64, Z = 32, CHUNK = 4;   // 16 x 16 x 8 = 2048 chunks, at most 64 a leaf
static const char* const DATA = "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0/Data";
static uint16_t voxel(uint64_t x, uint64_t y, uint64_t z){ return (uint16_t)(1 + x + X*(y + Y*z)%60000); }   // never 0
enum Written { All, EverySecond, None };
static bool written(Written w, uint64_t x, uint64_t y, uint64_t z){
    return w == All || (w == EverySecond && (x/CHUNK + y/CHUNK + z/CHUNK)%2 == 0);
}

static bool textAttribute(hid_t object, const std::string& name, const std::string& text){
    const hsize_t n = text.size();
    const hid_t space = H5Screate_simple(1, &n, NULL);
    const hid_t a = H5Acreate2(object, name.c_str(), H5T_C_S1, space, H5P_DEFAULT, H5P_DEFAULT);
    const bool ok = a >= 0 && H5Awrite(a, H5T_C_S1, text.data()) >= 0;
    if(a >= 0) H5Aclose(a);
    H5Sclose(space);
    return ok;
}
// An .ims file as far as readIms looks at it: the level's group with its ImageSize and its Data, without filters.
static bool writeFile(const std::string& path, Written w){
    const hid_t access = H5Pcreate(H5P_FILE_ACCESS);
    H5Pset_libver_bounds(access, H5F_LIBVER_V18, H5F_LIBVER_V18);   // as the converter: a version-1 B-tree
    const hid_t file = H5Fcreate(path.c_str(), H5F_ACC_TRUNC, H5P_DEFAULT, access);
    H5Pclose(access);
    if(file < 0) return false;
    const hid_t links = H5Pcreate(H5P_LINK_CREATE), create = H5Pcreate(H5P_DATASET_CREATE);
    H5Pset_create_intermediate_group(links, 1);
    const hsize_t size[3] = {Z, Y, X}, chunk[3] = {CHUNK, CHUNK, CHUNK};
    H5Pset_chunk(create, 3, chunk);
    const hid_t space = H5Screate_simple(3, size, NULL), memory = H5Screate_simple(3, chunk, NULL);
    const hid_t data = H5Dcreate2(file, DATA, H5T_STD_U16LE, space, links, create, H5P_DEFAULT);
    bool ok = data >= 0;
    std::vector<uint16_t> v(CHUNK*CHUNK*CHUNK);
    for(uint64_t z = 0; ok && z < Z; z += CHUNK) for(uint64_t y = 0; ok && y < Y; y += CHUNK) for(uint64_t x = 0; ok && x < X; x += CHUNK){
        if(!written(w, x, y, z)) continue;
        size_t i = 0;
        for(uint64_t c = 0; c < CHUNK; ++c) for(uint64_t b = 0; b < CHUNK; ++b) for(uint64_t a = 0; a < CHUNK; ++a) v[i++] = voxel(x + a, y + b, z + c);
        const hsize_t start[3] = {z, y, x};
        ok = H5Sselect_hyperslab(space, H5S_SELECT_SET, start, NULL, chunk, NULL) >= 0 &&
             H5Dwrite(data, H5T_NATIVE_UINT16, memory, space, H5P_DEFAULT, v.data()) >= 0;
    }
    const std::string group = std::string(DATA).substr(0, std::strlen(DATA) - 5);
    const hid_t g = H5Gopen2(file, group.c_str(), H5P_DEFAULT);
    ok = ok && g >= 0 && textAttribute(g, "ImageSizeX", std::to_string(X)) && textAttribute(g, "ImageSizeY", std::to_string(Y)) &&
         textAttribute(g, "ImageSizeZ", std::to_string(Z));
    if(g >= 0) H5Gclose(g);
    if(data >= 0) H5Dclose(data);
    H5Sclose(memory); H5Sclose(space); H5Pclose(create); H5Pclose(links);
    return H5Fclose(file) >= 0 && ok;
}

// A region read, and whether its voxels are the written ones, with zeros where nothing was written.
struct Region { uint64_t start[3], end[3]; };
static piw::Status read(const std::string& path, const Region& r, Written w, bool& right){
    const uint64_t n[3] = {r.end[0] - r.start[0], r.end[1] - r.start[1], r.end[2] - r.start[2]};
    std::vector<uint16_t> v((size_t)(n[0]*n[1]*n[2]), 0xffff);
    const int64_t stride[3] = {1, (int64_t)n[0], (int64_t)(n[0]*n[1])};
    const piw::Status s = piw::readIms(path, 0, 0, 0, r.start, r.end, piw::DataType::UInt16, v.data(), stride, 2);
    right = true;
    size_t i = 0;
    for(uint64_t z = r.start[2]; z < r.end[2]; ++z) for(uint64_t y = r.start[1]; y < r.end[1]; ++y) for(uint64_t x = r.start[0]; x < r.end[0]; ++x)
        right = v[i++] == (written(w, x, y, z) ? voxel(x, y, z) : 0) && right;
    return s;
}
static Region chunkAt(uint64_t x, uint64_t y, uint64_t z){ return Region{{x, y, z}, {x + CHUNK, y + CHUNK, z + CHUNK}}; }

// The leaves of the chunk index: "TREE", 1 (chunks), 0 (a leaf), the entries (2 bytes), two siblings (8 bytes each); then
// the first chunk's key: its stored size and filter mask (4 bytes each) and its offsets z, y, x (8 bytes each).
struct Leaf { size_t address; uint64_t x, y, z; };
static uint64_t littleEndian(const std::string& b, size_t at, int n){
    uint64_t v = 0;
    for(int i = n - 1; i >= 0; --i) v = (v << 8) | (uint8_t)b[at + (size_t)i];
    return v;
}
static std::vector<Leaf> leaves(const std::string& b){
    std::vector<Leaf> v;
    for(size_t p = b.find("TREE"); p != std::string::npos; p = b.find("TREE", p + 4)){
        if(p + 56 > b.size() || b[p + 4] != 1 || b[p + 5] != 0) continue;
        const Leaf l = {p, littleEndian(b, p + 48, 8), littleEndian(b, p + 40, 8), littleEndian(b, p + 32, 8)};
        if(l.x < X && l.y < Y && l.z < Z) v.push_back(l);
    }
    return v;
}
static bool readBytes(const std::string& path, std::string& b){
    FILE* f = std::fopen(path.c_str(), "rb");
    if(!f) return false;
    b.clear();
    char part[1 << 16];
    for(size_t n; (n = std::fread(part, 1, sizeof part, f)) > 0;) b.append(part, n);
    return std::fclose(f) == 0;
}
static bool overwrite(const std::string& path, size_t at, const char* bytes, size_t n){
    FILE* f = std::fopen(path.c_str(), "r+b");
    if(!f) return false;
    const bool ok = std::fseek(f, (long)at, SEEK_SET) == 0 && std::fwrite(bytes, 1, n, f) == n;
    return std::fclose(f) == 0 && ok;
}

int main(int argc, char** argv){
    const fs::path work = argc > 2 ? fs::path(argv[2]) : fs::path("readerror_work");
    std::error_code ec;
    fs::remove_all(work, ec);
    fs::create_directories(work);
    const Region all = {{0, 0, 0}, {X, Y, Z}};
    bool right = false;

    const std::string file = (work/"damaged.ims").string();
    check(writeFile(file, All), "the file with every chunk is written");
    piw::Status s = read(file, all, All, right);
    check(s.ok() && right, "whole: the voxels written " + s.message);

    std::string bytes;
    readBytes(file, bytes);
    Leaf leaf = {0, 0, 0, 0};
    const std::vector<Leaf> found = leaves(bytes);
    for(const Leaf& l : found) if(l.z >= Z/2 && (!leaf.address || l.z < leaf.z || (l.z == leaf.z && l.y < leaf.y))) leaf = l;
    check(found.size() > 8 && leaf.address, "the chunk index has " + std::to_string(found.size()) + " leaves");
    if(!leaf.address) return 1;
    check(overwrite(file, leaf.address, "XXXX", 4), "one leaf's signature is overwritten");
    s = read(file, chunkAt(leaf.x, leaf.y, leaf.z), All, right);
    const std::string where = std::to_string(leaf.x) + "," + std::to_string(leaf.y) + "," + std::to_string(leaf.z);
    check(s.code == piw::Code::ReadFailed && s.message.find(DATA) != std::string::npos && s.message.find(where) != std::string::npos,
          "damaged: a chunk of that leaf is an error that names it: " + (s.ok() ? std::string(right ? "no error" : "no error, and other voxels") : s.message));
    s = read(file, all, All, right);
    check(s.code == piw::Code::ReadFailed, "damaged: the whole image is an error " + s.message);
    s = read(file, Region{{0, 0, 0}, {X, Y, leaf.z}}, All, right);
    check(s.ok() && right, "damaged: the chunks in front of that leaf have the right voxels " + s.message);
    s = read(file, chunkAt(X - CHUNK, Y - CHUNK, Z - CHUNK), All, right);
    check(!s.ok() || right, "damaged: the last chunk is an error or has the right voxels " + s.message);

    // The key of entry i is at 24 + 48 i, its chunk's address (8 bytes) after the 40 bytes of the key.
    const std::string record = (work/"record.ims").string();
    const size_t entry = littleEndian(bytes, leaf.address + 6, 2)/2, key = leaf.address + 24 + 48*entry;
    const Region chunk = chunkAt(littleEndian(bytes, key + 24, 8), littleEndian(bytes, key + 16, 8), littleEndian(bytes, key + 8, 8));
    const Region next = chunkAt(littleEndian(bytes, key + 72, 8), littleEndian(bytes, key + 64, 8), littleEndian(bytes, key + 56, 8));
    for(const bool size : {true, false}){
        const std::string what = size ? "a record with a stored size of 0: " : "a record without an address: ";
        FILE* f = std::fopen(record.c_str(), "wb");
        const bool copied = f && std::fwrite(bytes.data(), 1, bytes.size(), f) == bytes.size();
        check(f && std::fclose(f) == 0 && copied &&
              (size ? overwrite(record, key, "\0\0\0\0", 4) : overwrite(record, key + 40, "\xff\xff\xff\xff\xff\xff\xff\xff", 8)), what + "written");
        s = read(record, chunk, All, right);
        check(s.code == piw::Code::ReadFailed, what + "its chunk is an error: " + (s.ok() ? std::string(right ? "no error" : "no error, and other voxels") : s.message));
        s = read(record, all, All, right);
        check(s.code == piw::Code::ReadFailed, what + "the whole image is an error " + s.message);
        s = read(record, next, All, right);
        check(s.ok() && right, what + "the next chunk has the right voxels " + s.message);
    }

    const std::string half = (work/"half.ims").string();
    const size_t entries = littleEndian(bytes, leaf.address + 6, 2);
    std::string damaged = bytes;
    damaged.replace(leaf.address + 24 + 48*entry, 48*(entries - entry), 48*(entries - entry), '\0');
    FILE* f = std::fopen(half.c_str(), "wb");
    const bool copied = f && std::fwrite(damaged.data(), 1, damaged.size(), f) == damaged.size();
    check(f && std::fclose(f) == 0 && copied, "half: written");
    size_t errors = 0;
    std::string text;
    for(size_t i = entry; i < entries; ++i){
        const size_t at = leaf.address + 24 + 48*i;
        s = read(half, chunkAt(littleEndian(bytes, at + 24, 8), littleEndian(bytes, at + 16, 8), littleEndian(bytes, at + 8, 8)), All, right);
        if(s.code == piw::Code::ReadFailed) ++errors;
        text = s.message;
    }
    check(errors == entries - entry, "half: " + std::to_string(errors) + " of " + std::to_string(entries - entry) + " chunks are errors: " + text);
    s = read(half, Region{{0, 0, 0}, {X, Y, leaf.z}}, All, right);
    check(s.ok() && right, "half: the chunks in front of that leaf have the right voxels " + s.message);

    const std::string sparse = (work/"sparse.ims").string(), empty = (work/"empty.ims").string();
    check(writeFile(sparse, EverySecond) && writeFile(empty, None), "the files with chunks missing are written");
    s = read(sparse, all, EverySecond, right);
    check(s.ok() && right, "sparse: the voxels written, and zeros for the chunks never written " + s.message);
    s = read(empty, all, None, right);
    check(s.ok() && right, "an image without any chunk: zeros " + s.message);

    fs::remove_all(work, ec);
    std::printf(gFailures ? "%d CHECKS FAILED\n" : "all checks passed\n", gFailures);
    return gFailures ? 1 : 0;
}
