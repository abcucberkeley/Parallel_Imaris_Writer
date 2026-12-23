// Files in which HDF5 cannot look something up (a link or an attribute that is damaged, a link into a damaged file):
// a failure must be an error that names the place, where it was taken for "not there": fewer levels or channels, empty
// names, another checksum, a missing histogram, another channel's range. What is really absent stays as it was.
// The files are the converter's, some of them written again with groups of the oldest format (the default of HDF5 1),
// whose link and attribute entries have no checksum, so that one of them alone can be damaged.
//   imsInfo and verifyIms: a level's link, an attribute, a group's header, the thumbnail, links to another file that is
//     whole, damaged and gone, a soft link that leads nowhere, and links that are no part of the image (left out);
//   linkparts: a part's level, a root attribute, a channel's ColorRange;
//   monoPlace (not on Windows): a part's level, its Histogram and Histogram1024, its ColorRange.
//   usage: lookupErrorTest <path-to-parallelimariswriter (not used)> [workdir]
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "hdf5.h"
#include "H5Ldevelop.h"
#include "imscore.h"
#include "mono.h"
#include "parallelimariswriter.h"

namespace fs = std::filesystem;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    std::printf("  %s: %s\n", ok ? "ok" : "FAIL", what.c_str());
    std::fflush(stdout);
    gFailures += !ok;
}
static bool has(const std::string& text, const std::string& part){ return text.find(part) != std::string::npos; }

static const uint64_t X = 256, Y = 256, Z = 64;
static const std::string ROOT = "/DataSet/ResolutionLevel ", FIRST = "/TimePoint 0/Channel 0";

static bool writePart(const std::string& path, float scale){
    std::vector<float> v((size_t)(X*Y*Z));
    for(size_t i = 0; i < v.size(); ++i) v[i] = scale*(float)((i*2654435761u >> 7)%5000);
    piw::WriteOptions o;
    o.outputFile = path; o.dataType = piw::DataType::Float32; o.numThreads = 4; o.startTime = "2026-01-01";
    o.size[0] = X; o.size[1] = Y; o.size[2] = Z;
    piw::Volume volume;
    volume.data = v.data(); volume.stride[0] = 1; volume.stride[1] = (int64_t)X; volume.stride[2] = (int64_t)(X*Y);
    const piw::Status s = piw::writeVolumes(o, {volume});
    if(!s.ok()) std::printf("  writeVolumes: %s\n", s.message.c_str());
    return s.ok();
}

// ---- the same file with groups of the oldest format
struct Copy { hid_t to; bool ok; };
static herr_t copyAttribute(hid_t from, const char* name, const H5A_info_t*, void* user){
    Copy& c = *(Copy*)user;
    const hid_t a = H5Aopen(from, name, H5P_DEFAULT), type = H5Aget_type(a), space = H5Aget_space(a);
    std::vector<char> v((size_t)H5Sget_simple_extent_npoints(space)*H5Tget_size(type) + 1);
    const hid_t b = H5Acreate2(c.to, name, type, space, H5P_DEFAULT, H5P_DEFAULT);
    c.ok = c.ok && b >= 0 && H5Aread(a, type, v.data()) >= 0 && H5Awrite(b, type, v.data()) >= 0;
    if(b >= 0) H5Aclose(b);
    H5Sclose(space); H5Tclose(type); H5Aclose(a);
    return 0;
}
static bool copyGroup(hid_t from, hid_t to);
static herr_t copyLink(hid_t from, const char* name, const H5L_info2_t*, void* user){
    Copy& c = *(Copy*)user;
    const hid_t object = H5Oopen(from, name, H5P_DEFAULT);
    if(H5Iget_type(object) == H5I_GROUP){
        const hid_t g = H5Gcreate2(c.to, name, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
        c.ok = c.ok && g >= 0 && copyGroup(object, g);
        if(g >= 0) H5Gclose(g);
    }
    else c.ok = c.ok && H5Ocopy(from, name, c.to, name, H5P_DEFAULT, H5P_DEFAULT) >= 0;
    if(object >= 0) H5Oclose(object);
    return 0;
}
static bool copyGroup(hid_t from, hid_t to){
    Copy c = {to, true};
    return H5Aiterate2(from, H5_INDEX_NAME, H5_ITER_INC, NULL, copyAttribute, &c) >= 0 &&
           H5Literate2(from, H5_INDEX_NAME, H5_ITER_INC, NULL, copyLink, &c) >= 0 && c.ok;
}
static bool oldFormat(const std::string& from, const std::string& to){
    const hid_t a = H5Fopen(from.c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    const hid_t access = H5Pcreate(H5P_FILE_ACCESS);
    H5Pset_libver_bounds(access, H5F_LIBVER_EARLIEST, H5F_LIBVER_LATEST);
    const hid_t b = H5Fcreate(to.c_str(), H5F_ACC_TRUNC, H5P_DEFAULT, access);
    H5Pclose(access);
    const bool ok = a >= 0 && b >= 0 && copyGroup(a, b);
    if(a >= 0) H5Fclose(a);
    return b >= 0 && H5Fclose(b) >= 0 && ok;
}

// ---- damage
static bool readBytes(const std::string& path, std::string& b){
    FILE* f = std::fopen(path.c_str(), "rb");
    if(!f) return false;
    b.clear();
    std::vector<char> part(1 << 20);
    for(size_t n; (n = std::fread(part.data(), 1, part.size(), f)) > 0;) b.append(part.data(), n);
    return std::fclose(f) == 0;
}
static bool overwrite(const std::string& path, size_t at, const char* bytes, size_t n){
    FILE* f = std::fopen(path.c_str(), "r+b");
    if(!f) return false;
    const bool ok = std::fseek(f, (long)at, SEEK_SET) == 0 && std::fwrite(bytes, 1, n, f) == n;
    return std::fclose(f) == 0 && ok;
}
static uint64_t littleEndian(const std::string& b, size_t at, int n){
    uint64_t v = 0;
    for(int i = n - 1; i >= 0; --i) v = (v << 8) | (uint8_t)b[at + (size_t)i];
    return v;
}
static uint64_t headerOf(const std::string& path, const std::string& object){
    const hid_t f = H5Fopen(path.c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    H5O_info2_t info;
    haddr_t address = 0;
    if(f < 0 || H5Oget_info_by_name3(f, object.c_str(), &info, H5O_INFO_BASIC, H5P_DEFAULT) < 0 ||
       H5VLnative_token_to_addr(f, info.token, &address) < 0) address = 0;
    if(f >= 0) H5Fclose(f);
    return address;
}
static bool breakHeader(const std::string& path, const std::string& object){
    const uint64_t at = headerOf(path, object);
    return at && overwrite(path, (size_t)at, "XXXX", 4);
}
// The link to `object` in its group's symbol table ("SNOD", version, entries (2 bytes at 6), then per entry 40 bytes:
// the name's place in the group's heap, the object's header, ...): a place outside the heap. HDF5 searches the names by
// halves, so with three links the last one's damage leaves the other two readable.
static bool breakLink(const std::string& path, const std::string& object){
    const uint64_t header = headerOf(path, object);
    std::string b;
    if(!header || !readBytes(path, b)) return false;
    for(size_t p = b.find("SNOD"); p != std::string::npos; p = b.find("SNOD", p + 4)){
        if(p + 8 > b.size() || b[p + 4] != 1) continue;
        for(size_t i = 0, n = (size_t)littleEndian(b, p + 6, 2), e = p + 8; i < n && e + 40 <= b.size(); ++i, e += 40)
            if(littleEndian(b, e + 8, 8) == header) return overwrite(path, e, "\xff\xff\xff\x7f\0\0\0\0", 8);
    }
    return false;
}
// The first attribute of that name: its message is version 1, 0, the name's size (2 bytes), two more sizes, the name.
static bool breakAttribute(const std::string& path, const std::string& name){
    std::string b;
    if(!readBytes(path, b)) return false;
    const std::string text(name.c_str(), name.size() + 1);
    for(size_t p = b.find(text); p != std::string::npos; p = b.find(text, p + 1))
        if(p >= 8 && b[p - 8] == 1 && b[p - 7] == 0 && littleEndian(b, p - 6, 2) == text.size()) return overwrite(path, p - 8, "\x7f", 1);
    return false;
}
// Changes a file through HDF5.
template<typename F> static bool edit(const std::string& path, F change){
    const hid_t f = H5Fopen(path.c_str(), H5F_ACC_RDWR, H5P_DEFAULT);
    const bool ok = f >= 0 && change(f);
    return f >= 0 && H5Fclose(f) >= 0 && ok;
}
// Writes a string as h5py does: of variable length, in UTF-8, in the file's heap ("GCOL").
static bool putString(const std::string& path, const char* object, const char* name, const char* text){
    return edit(path, [&](hid_t f){
        const hid_t o = H5Oopen(f, object, H5P_DEFAULT), type = H5Tcopy(H5T_C_S1), space = H5Screate(H5S_SCALAR);
        bool ok = H5Tset_size(type, H5T_VARIABLE) >= 0 && H5Tset_cset(type, H5T_CSET_UTF8) >= 0 &&
                  (H5Aexists(o, name) == 0 || H5Adelete(o, name) >= 0);
        const hid_t a = H5Acreate2(o, name, type, space, H5P_DEFAULT, H5P_DEFAULT);
        ok = ok && a >= 0 && H5Awrite(a, type, &text) >= 0;
        if(a >= 0) H5Aclose(a);
        H5Sclose(space); H5Tclose(type);
        if(o >= 0) H5Oclose(o);
        return ok; });
}
// Writes a string as h5py does an np.bytes_: one value of its length, where the converter writes an array of characters.
static bool putFixedString(const std::string& path, const char* name, const std::string& text){
    return edit(path, [&](hid_t f){
        const hid_t type = H5Tcopy(H5T_C_S1), space = H5Screate(H5S_SCALAR);
        bool ok = H5Tset_size(type, text.size()) >= 0 && H5Adelete(f, name) >= 0;
        const hid_t a = H5Acreate2(f, name, type, space, H5P_DEFAULT, H5P_DEFAULT);
        ok = ok && a >= 0 && H5Awrite(a, type, text.data()) >= 0;
        if(a >= 0) H5Aclose(a);
        H5Sclose(space); H5Tclose(type);
        return ok; });
}
static bool breakHeap(const std::string& path){
    std::string b;
    const size_t at = readBytes(path, b) ? b.find("GCOL") : std::string::npos;
    return at != std::string::npos && overwrite(path, at, "XXXX", 4);
}
static std::string copyOf(const std::string& from, const fs::path& to){
    // (a stream copy: with MinGW's library fs::copy_file fails with "File exists" although it may overwrite)
    std::ifstream in(from, std::ios::binary); std::ofstream out(to, std::ios::binary | std::ios::trunc);
    if(!(out << in.rdbuf()).flush()) check(false, "a copy of " + from + " as " + to.string());
    return to.string();
}

// ---- what the calls say
static std::string infoText(const std::string& path, bool checksums = true){
    piw::ImsInfo i;
    const piw::Status s = piw::imsInfo(path, i, checksums);
    if(!s.ok()) return "ERROR " + std::to_string((int)s.code) + " " + s.message;
    std::string t = std::to_string(i.levels) + " levels, " + std::to_string(i.timepoints) + " time points, " + std::to_string(i.channels) +
                    " channels, thumbnail " + std::to_string(i.thumbnailCrc) + "\n";
    for(const std::string& n : i.channelNames) t += "name '" + n + "'\n";
    for(const std::string& n : i.channelColors) t += "color '" + n + "'\n";
    for(const piw::ImsDataset& d : i.datasets) t += std::to_string(d.crc) + " " + std::to_string(d.histogramCrc) + " " + std::to_string(d.chunks) + "\n";
    for(const auto& a : i.attributes) t += a.first + "=" + a.second + "\n";
    return t;
}
static std::string verifyText(const std::string& path){
    piw::ImsVerifyResult r;
    const piw::Status s = piw::verifyIms(path, &r);
    return s.ok() ? "complete: " + std::to_string(r.levels) + " levels, " + std::to_string(r.chunks) + " chunks"
                  : "ERROR " + std::to_string((int)s.code) + " " + s.message;
}
static std::string line(const std::string& t){ return t.substr(0, t.find('\n')); }
static const std::string FAILED = "ERROR " + std::to_string((int)piw::Code::ReadFailed) + " ";
static void isError(const std::string& text, const std::string& place, const std::string& what){
    check(text.compare(0, FAILED.size(), FAILED) == 0 && has(text, place), what + ": " + line(text));
}

static bool addLink(const std::string& path, const std::string& link, const char* file, const std::string& target){
    return edit(path, [&](hid_t f){
        return (file ? H5Lcreate_external(file, target.c_str(), f, link.c_str(), H5P_DEFAULT, H5P_DEFAULT)
                     : H5Lcreate_soft(target.c_str(), f, link.c_str(), H5P_DEFAULT, H5P_DEFAULT)) >= 0; });
}
static hid_t followNothing(const char*, hid_t, const void*, size_t, hid_t, hid_t){ return -1; }

// Sound files with links that are no part of the image: imsInfo answers, without what HDF5 cannot open there; but what
// it cannot read in the file itself is an error, also where only the list of attributes looks.
static void otherLinks(const fs::path& work, const std::string& part, const std::string& old, unsigned levels){
    std::printf("[links that are no part of the image]\n");
    const std::string whole = infoText(part), next = ROOT + std::to_string(levels);
    std::string f = copyOf(part, work/"circle.ims"), g = copyOf(part, work/"circle2.ims");
    bool linked = addLink(f, "/me", "circle.ims", "/");
    check(linked && has(infoText(f), line(whole)) && has(infoText(f), "/me/me/DataSetInfo/Image/X="), "a link to the file itself: " + line(infoText(f)));
    f = copyOf(part, work/"circle1.ims");
    linked = addLink(f, "/other", "circle2.ims", "/") && addLink(g, "/other", "circle1.ims", "/");
    check(linked && has(infoText(f), line(whole)) &&
          has(infoText(f), "/other/other/DataSetInfo/Image/X="), "two files with links to each other: " + line(infoText(f)));

    f = copyOf(part, work/"user.ims");
    H5L_class_t type = {};
    type.version = H5L_LINK_CLASS_T_VERS; type.id = (H5L_type_t)100; type.trav_func = followNothing;
    const bool made = H5Lregister(&type) >= 0 && edit(f, [&](hid_t h){ return H5Lcreate_ud(h, "/user", type.id, NULL, 0, H5P_DEFAULT, H5P_DEFAULT) >= 0; }) &&
                      H5Lunregister(type.id) >= 0;
    check(made && infoText(f) == whole, "a link of a type of the user's own is left out: " + line(infoText(f)));

    const std::string text = (work/"text.ims").string(), damaged = copyOf(part, work/"damaged.ims");
    check(imscore::writeFileAtomic(text, "no HDF5\n", 8).ok() && breakHeader(damaged, "/Thumbnail"), "a file that is not HDF5, and one with a damaged /Thumbnail");
    f = copyOf(part, work/"extra.ims");
    linked = addLink(f, "/extra", "text.ims", "/DataSet") && addLink(f, "/extra2", "damaged.ims", "/Thumbnail") && addLink(f, "/extra3", "gone.ims", "/");
    check(linked && infoText(f) == whole, "links to them and to a file that is gone are left out: " + line(infoText(f)));
    f = copyOf(part, work/"extralevel.ims");
    check(addLink(f, next, "text.ims", "/DataSet"), "such a link in the place of a level");
    isError(infoText(f), next, "imsInfo");
    check(has(infoText(f), "in the file text.ims"), "the error names that file");

    f = copyOf(part, work/"group.ims");
    check(edit(f, [](hid_t h){ const hid_t o = H5Gcreate2(h, "/Extra", H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT); return o >= 0 && H5Gclose(o) >= 0; }) &&
          infoText(f) == whole && breakHeader(f, "/Extra"), "a group of the file's own that is damaged");
    isError(infoText(f), "/Extra", "imsInfo");
    f = copyOf(part, work/"note.ims");
    check(putString(f, "/", "Note", "text") && has(infoText(f), "/Note=text\n") && breakHeap(f), "the text of an attribute of / is damaged");
    isError(infoText(f), "the attribute Note of /", "imsInfo");
    f = copyOf(old, work/"names.ims");
    check(breakAttribute(f, "ImarisVersion"), "the attribute ImarisVersion of / is damaged");
    isError(infoText(f), "the attributes of /", "imsInfo");
}

static void infoAndVerify(const fs::path& work, const std::string& part, const std::string& old, unsigned levels){
    std::printf("[imsInfo and verifyIms]\n");
    const std::string whole = infoText(part), complete = verifyText(part);
    check(has(whole, std::to_string(levels) + " levels, 1 time points, 1 channels") && has(complete, "complete"), "the converter's file: " + line(whole));
    check(infoText(old) == whole && verifyText(old) == complete, "the same file with groups of the oldest format: the same answers");

    const std::string lastLevel = ROOT + std::to_string(levels - 1);
    std::string f = copyOf(old, work/"level.ims");
    check(breakLink(f, lastLevel), "a level's link is damaged");
    isError(infoText(f, false), lastLevel, "imsInfo (it was a file with fewer levels)");
    isError(verifyText(f), lastLevel, "verifyIms");

    f = copyOf(old, work/"attribute.ims");
    check(breakAttribute(f, "Color"), "the attribute Color of the channel is damaged");
    isError(infoText(f, false), "/DataSetInfo/Channel 0", "imsInfo (the attributes were left out)");
    f = copyOf(old, work/"histogram.ims");
    check(breakAttribute(f, "HistogramMax1024"), "the attribute HistogramMax1024 of a level is damaged");
    isError(infoText(f), ROOT, "imsInfo with checksums (it was another checksum)");
    f = copyOf(part, work/"channel.ims");
    check(breakHeader(f, "/DataSetInfo/Channel 0"), "the header of /DataSetInfo/Channel 0 is damaged");
    isError(infoText(f, false), "/DataSetInfo/Channel 0", "imsInfo (the name and the color were empty)");
    f = copyOf(part, work/"thumbnail.ims");
    check(breakHeader(f, "/Thumbnail"), "the header of /Thumbnail is damaged");
    isError(infoText(f), "/Thumbnail", "imsInfo with checksums (the thumbnail's was 0)");

    // a sound file whose channel h5py has renamed: a string of variable length, in UTF-8
    f = copyOf(part, work/"renamed.ims");
    check(putString(f, "/DataSetInfo/Channel 0", "Name", "\xc3\xb6l GFP") && has(infoText(f), "name '\xc3\xb6l GFP'\n"), "a name in UTF-8, of variable length, is read: " + line(infoText(f)));

    // links to another file
    const fs::path other = work/"other.ims";
    const std::string next = ROOT + std::to_string(levels);
    copyOf(part, other);
    const std::string two = copyOf(part, work/"two.ims"), more = copyOf(part, work/"more.ims"), later = copyOf(part, work/"later.ims"), nowhere = copyOf(part, work/"nowhere.ims");
    bool made = true;
    for(unsigned l = 0; l < levels; ++l)
        made = addLink(two, ROOT + std::to_string(l) + "/TimePoint 0/Channel 1", "other.ims", ROOT + std::to_string(l) + FIRST) && made;
    made = addLink(more, next, "other.ims", ROOT + "0") && made;
    made = addLink(later, ROOT + "0/TimePoint 1", "other.ims", ROOT + "0/TimePoint 0") && made;
    made = addLink(nowhere, next, NULL, "/DataSet/nothing") && made;
    check(made, "links are added");
    check(has(infoText(two), " 1 time points, 2 channels") && has(infoText(two), "name ''"), "a second channel in another file: " + line(infoText(two)));
    check(has(verifyText(more), "more resolution levels"), "a level too many, in another file: " + verifyText(more));
    check(has(verifyText(later), "more time points"), "a time point too many, in another file: " + verifyText(later));
    check(has(verifyText(two), "more channels"), "a channel too many, in another file: " + verifyText(two));
    isError(infoText(nowhere), next, "a soft link that leads nowhere: imsInfo");
    check(verifyText(nowhere) == complete, "a soft link that leads nowhere: verifyIms gives the answer it gives without it");
    copyOf(old, other);
    check(breakAttribute(other.string(), "ImageSizeX"), "the attribute ImageSizeX of the linked channel is damaged");
    isError(infoText(two), "/TimePoint 0/Channel 1 in the file ", "imsInfo");
    check(has(infoText(two), "two.ims") && has(infoText(two), "other.ims"), "the error names both files");
    fs::resize_file(other, 1000);
    isError(infoText(two, false), ROOT + "0/TimePoint 0/Channel 1", "that file is cut off: imsInfo (it was one channel)");
    isError(infoText(more), next, "that file is cut off: imsInfo, a level too many");
    check(verifyText(more) == complete && verifyText(later) == complete && verifyText(two) == complete,
          "that file is cut off: verifyIms does not see the level, time point or channel too many, as before");
    fs::remove(other);
    isError(infoText(two), ROOT + "0/TimePoint 0/Channel 1", "that file is gone: imsInfo");
    isError(infoText(more), next, "that file is gone: imsInfo, a level too many");
    check(verifyText(more) == complete && verifyText(later) == complete && verifyText(two) == complete,
          "that file is gone: verifyIms does not see the level, time point or channel too many, as before");

    uint64_t size[3];
    piw::DataType type;
    const piw::Status s = piw::imsDataset(part, 0, 0, 5, size, type);
    check(s.code == piw::Code::InvalidArgument, "a channel that is not there: " + s.message);
}

// The text of an attribute, "" if it cannot be read.
static std::string attribute(const std::string& path, const std::string& object, const std::string& name){
    piw::ImsInfo i;
    if(piw::imsInfo(path, i).ok()) for(const auto& a : i.attributes) if(a.first == object + "/" + name) return a.second;
    return "";
}

static void linkParts(const fs::path& work, const std::string& part0, const std::string& part1, unsigned levels){
    std::printf("[linkparts]\n");
    const fs::path wd = work/"link", parts = wd/"parts";
    fs::create_directories(parts);
    imscore::Manifest m;
    m.nC = 2; m.nT = 1; m.elem = 4; m.dtype = "float32"; m.X = X; m.Y = Y; m.Z = Z;
    for(int a = 0; a < 3; ++a){ m.vox[a] = 1.f; m.cap[a] = 256; }
    m.lev = imscore::makeLevels(X, Y, Z, 4, m.cap, 1u << 20);
    m.zarrs = {"a.zarr", "b.zarr"};
    piw::ConvertOptions o;
    o.files = {{"a.zarr"}, {"b.zarr"}};
    o.startTime = "2026-01-01";
    const std::string problem = imsmeta::resolveMetadata(o, m.meta), text = imscore::manifestText(m);
    check(problem.empty() && imscore::writeFileAtomic((wd/"manifest.json").string(), text.data(), text.size()).ok(), "the manifest is written " + problem);
    const std::string out = (wd/"out.ims").string(), p0 = (parts/"part_t0_c0.ims").string(), p1 = (parts/"part_t0_c1.ims").string();
    auto run = [&]{
        fs::remove(out);
        std::vector<std::string> words = {"parallelimariswriter", "linkparts", wd.string(), out, "parts"};
        std::vector<char*> argv;
        for(std::string& w : words) argv.push_back(&w[0]);
        argv.push_back(NULL);
        return piw::runCli((int)words.size(), argv.data());
    };
    auto fails = [&](const std::string& what){
        const int code = run();
        check(code == 1 && !fs::exists(out), what + ": exit status " + std::to_string(code) + (fs::exists(out) ? ", a file is written: " + line(infoText(out)) +
              ", channel 1's ColorRange " + attribute(out, "/DataSetInfo/Channel 1", "ColorRange") : ", no file"));
    };
    copyOf(part0, p0); copyOf(part1, p1);
    const std::string range = attribute(p1, "/DataSetInfo/Channel 0", "ColorRange");
    check(run() == 0 && !range.empty() && range != attribute(p0, "/DataSetInfo/Channel 0", "ColorRange") &&
          attribute(out, "/DataSetInfo/Channel 1", "ColorRange") == range, "two whole parts: channel 1 has its part's ColorRange " + range);
    #ifndef _WIN32
    fs::create_directories(work/"elsewhere");
    const std::string there = (work/"elsewhere"/"link.ims").string();
    fs::create_symlink(out, there);
    check(has(verifyText(out), "complete") && verifyText(there) == verifyText(out) && infoText(there) == infoText(out), "the link file through a symbolic link in another folder: " + verifyText(there));
    #endif
    const std::string version(5000, '5');   // (its bytes went past a buffer of 2)
    check(putFixedString(p0, "ImarisVersion", version) && run() == 0 && attribute(out, "", "ImarisVersion") == version, "a first part whose ImarisVersion is one string of 5000 characters");
    check(putString(p0, "/", "ImarisVersion", "5.5.0") && run() == 0 && attribute(out, "", "ImarisVersion") == "5.5.0", "and one of variable length");
    copyOf(part0, p0);
    check(breakAttribute(p1, "ColorRange"), "the second part's ColorRange is damaged");
    fails("linkparts (the channel got the first one's)");
    copyOf(part1, p1);
    check(breakAttribute(p0, "ImarisVersion"), "the first part's ImarisVersion is damaged");
    fails("linkparts (it was left out)");
    copyOf(part0, p0);
    check(breakLink(p0, ROOT + std::to_string(levels - 1)) && breakLink(p1, ROOT + std::to_string(levels - 1)), "the last level's link is damaged in both parts");
    fails("linkparts (the file had fewer levels)");
}

#ifndef _WIN32
static void place(const fs::path& work, const std::string& part, unsigned levels){
    std::printf("[monoPlace]\n");
    int n = 0;
    auto put = [&](const std::string& file){
        piw::MonoInitOptions i;
        i.workdir = (work/("place" + std::to_string(n++))).string(); i.timepoints = i.channels = 1;
        piw::MonoPlaceOptions o;
        o.workdir = i.workdir; o.timepoint = o.channel = 0; o.partFile = file; o.numThreads = 2;
        piw::MonoPlaceResult r;
        piw::Status s = piw::monoInit(i);
        if(s.ok()) s = piw::monoPlace(o, &r);
        return s.ok() ? "placed, " + std::to_string(r.levels) + " levels" : "ERROR " + std::to_string((int)s.code) + " " + s.message;
    };
    const std::string whole = put(part);
    check(whole == "placed, " + std::to_string(levels) + " levels", "a whole part: " + whole);
    const std::string lastLevel = ROOT + std::to_string(levels - 1);
    std::string f = copyOf(part, work/"part.ims");
    check(breakLink(f, lastLevel), "the last level's link is damaged");
    isError(put(f), lastLevel, "monoPlace (it was placed with fewer levels)");
    // (two more names before "Data", so that HDF5's search by halves finds the others without the damaged one)
    f = copyOf(part, work/"part.ims");
    check(addLink(f, ROOT + "0" + FIRST + "/A", NULL, "/") && addLink(f, ROOT + "0" + FIRST + "/B", NULL, "/") &&
          put(f) == whole && breakLink(f, ROOT + "0" + FIRST + "/Histogram"), "the link to a Histogram is damaged");
    isError(put(f), "cannot read its Histogram", "monoPlace");
    f = copyOf(part, work/"part.ims");
    check(breakLink(f, ROOT + "0" + FIRST + "/Histogram1024"), "the link to a Histogram1024 is damaged");
    isError(put(f), "Histogram1024", "monoPlace (it was placed without it)");
    f = copyOf(part, work/"part.ims");
    check(breakAttribute(f, "ColorRange"), "the ColorRange is damaged");
    isError(put(f), "ColorRange", "monoPlace");
}
#endif

int main(int argc, char** argv){
    const fs::path work = fs::absolute(argc > 2 ? fs::path(argv[2]) : fs::path("lookuperror_work"));
    std::error_code ec;
    fs::remove_all(work, ec);
    fs::create_directories(work);
    H5Eset_auto2(H5E_DEFAULT, NULL, NULL);
    const std::string p0 = (work/"p0.ims").string(), p1 = (work/"p1.ims").string(), old0 = (work/"old0.ims").string(), old1 = (work/"old1.ims").string();
    const bool written = writePart(p0, 1.f) && writePart(p1, 3.f) && oldFormat(p0, old0) && oldFormat(p1, old1);
    piw::ImsInfo i;
    const piw::Status s = piw::imsInfo(p0, i);
    check(written && s.ok() && i.levels == 3, "the files are written, with 3 levels " + s.message);
    if(written && i.levels == 3){
        infoAndVerify(work, p0, old0, i.levels);
        otherLinks(work, p0, old0, i.levels);
        linkParts(work, old0, old1, i.levels);
        #ifndef _WIN32
        place(work, old0, i.levels);
        #endif
    }
    fs::remove_all(work, ec);
    std::printf(gFailures ? "%d CHECKS FAILED\n" : "all checks passed\n", gFailures);
    return gFailures ? 1 : 0;
}
