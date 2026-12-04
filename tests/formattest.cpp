// File-format test: the on-disk structures of every kind of output, read through HDF5's API.
//
// Every output is written with the library-version bounds (V18, V18): ImarisWriter's create and its reopen
// (third_party/imariswriter/README.md), PIW's own imsCreate (packs, link files) and the single-file finisher's
// placement driver (src/monovfd.cpp). The format those bounds give is the one PIW has always written and Imaris
// reads; this test fails if a later HDF5, or a change of the bounds, writes anything else:
//   - superblock version 2, no shared-message table;
//   - every object header version 2 (no version-1 headers), none with a symbol-table message;
//   - every group stored as link messages or, above 8 links, densely (fractal heap + v2 B-tree): never a
//     symbol table (v1 B-tree + local heap); and compact up to 8 links, dense above;
//   - attributes in the object header up to 8 per object, dense above;
//   - every chunked dataset indexed by a version-1 B-tree, and every /DataSet .../Data dataset chunked.
// Outputs, from 2 channels x 10 time points (more than 8 links per time-point group) of small uint16 volumes:
//   converter : the single-node conversion (ImarisWriter);
//   series    : a series plan's single file (plan, a task per (time point, channel), finish: the parts are
//               ImarisWriter files, the file is the finisher's; not on Windows);
//   tiles     : a tile plan's single file, mono store (not on Windows);
//   packs     : setup --store packs, the workers and monitor's merge (imsCreate);
//   link      : link over combineone's part of every (time point, channel), and each part.
//   usage: fileFormatTest <parallelimariswriter> <workdir> [keep]   (keep: leave the inputs and outputs in <workdir>)
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <set>
#include <string>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "zarr.h"                // cpp-zarr (also pulls in nlohmann::json)
#include "parallelwritezarr.h"
#include "hdf5.h"

namespace fs = std::filesystem;

static int gFail = 0;
#define CHECK(cond, ...) do{ if(!(cond)){ gFail++; std::printf("  FAIL (line %d): ", __LINE__); std::printf(__VA_ARGS__); std::printf("\n"); } }while(0)

static const uint64_t X = 140, Y = 120, Z = 80;   // above 1 Mi voxels: two resolution levels
static const int nT = 10, nC = 2;
static const char* VOXEL = "0.5,0.5,2";
// Fixed times, so that two runs write the same metadata (the default is the inputs' modification times).
static const char* TIMES = " --start-time \"2024-05-06 07:08:09\" --time-interval 1.5";
// HDF5's defaults for new groups and objects, which the writers keep: compact up to 8 links or attributes; once
// dense, storage stays dense until the count drops below 6 (PIW deletes attributes, so a dense object may hold 6 to 8).
static const unsigned MAX_COMPACT = 8, MIN_DENSE = 6;

static std::string q(const fs::path& p){ return "\"" + fs::path(p).make_preferred().string() + "\""; }
static int runCmd(std::string cmd){
#ifdef _WIN32
    cmd = "\"" + cmd + "\"";   // cmd.exe needs the whole thing re-quoted (see roundtrip.cpp)
#endif
    std::printf("  $ %s\n", cmd.c_str()); std::fflush(stdout);
    int rc = std::system(cmd.c_str());
#ifdef _WIN32
    return rc;
#else
    return WIFEXITED(rc) ? WEXITSTATUS(rc) : -1;
#endif
}
// C stdio, not iostreams (macOS: see tests/paralleltest.cpp).
static bool readBytes(const fs::path& p, std::string& b){
    FILE* f = std::fopen(p.string().c_str(), "rb"); if(!f) return false;
    b.clear(); char buf[1 << 16]; size_t n;
    while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
    const bool ok = !std::ferror(f); std::fclose(f); return ok;
}
static void writeZarr(const fs::path& path, int t, int c){
    std::vector<uint16_t> buf(X * Y * Z);
    for(uint64_t z = 0; z < Z; z++) for(uint64_t y = 0; y < Y; y++) for(uint64_t x = 0; x < X; x++)
        buf[x + y * X + z * X * Y] = (uint16_t)((x * 7 + y * 13 + z * 17 + (uint64_t)(t * 31 + c * 137)) % (900 + 300 * t + 700 * c) + 1);
    std::vector<uint64_t> shape = {X, Y, Z}, chunks = {32, 32, 32};
    zarr Zw;
    Zw.set_fileName(path.string());
    Zw.set_cname("zstd"); Zw.set_clevel(1); Zw.set_order("F");
    Zw.set_chunks(chunks); Zw.set_dimension_separator("."); Zw.set_dtype("<u2"); Zw.set_shape(shape);
    Zw.write_zarray();
    Zw.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(Zw, (void*)buf.data(), {0, 0, 0}, shape, shape, 16, false, false, false)){
        std::fprintf(stderr, "Zarr write failed: %s\n", Zw.get_errString().c_str()); std::exit(1); }
}
// A manifest's per-stage (plan) or per-level (setup) task counts.
static bool readCounts(const fs::path& mf, const char* key, std::vector<std::pair<std::string, long> >& out){
    std::string b; out.clear();
    if(!readBytes(mf, b)) return false;
    try{
        nlohmann::json j = nlohmann::json::parse(b);
        if(!std::strcmp(key, "stages")) for(auto& s : j.at("stages")) out.push_back(std::make_pair(s.at("name").get<std::string>(), s.at("tasks").get<long>()));
        else{ long r = 0; for(auto& n : j.at("jobsPerLevel")) out.push_back(std::make_pair(std::to_string(r++), n.get<long>())); }
    }catch(const std::exception&){ return false; }
    return !out.empty();
}

// ---------------- the structure checks ----------------
struct Tally { long objects = 0, groups = 0, denseGroups = 0, denseAttrs = 0, chunked = 0, dataDatasets = 0; std::set<std::string> parts; };
struct Visit { hid_t file; std::string label; Tally* t; };

static herr_t objectCb(hid_t loc, const char* name, const H5O_info2_t* info, void* ud){
    Visit& v = *(Visit*)ud; Tally& t = *v.t;
    const std::string path = std::strcmp(name, ".") ? "/" + std::string(name) : "/";
    hid_t o = H5Oopen(loc, name, H5P_DEFAULT);
    if(o < 0){ CHECK(false, "%s: cannot open %s", v.label.c_str(), path.c_str()); return 0; }
    t.objects++;
    H5O_native_info_t ni;
    if(H5Oget_native_info(o, &ni, H5O_NATIVE_INFO_HDR | H5O_NATIVE_INFO_META_SIZE) < 0){ CHECK(false, "%s: no header info for %s", v.label.c_str(), path.c_str()); H5Oclose(o); return 0; }
    CHECK(ni.hdr.version == 2, "%s: %s has object header version %u, not 2", v.label.c_str(), path.c_str(), ni.hdr.version);
    CHECK(!(ni.hdr.mesg.present & (1ull << 0x11)), "%s: %s has a symbol-table message", v.label.c_str(), path.c_str());
    // Attributes: in the header up to MAX_COMPACT, then dense (fractal heap + v2 B-tree name index) down to MIN_DENSE.
    const bool attrDense = ni.meta_size.attr.index_size || ni.meta_size.attr.heap_size;
    if(attrDense) t.denseAttrs++;
    CHECK(attrDense ? info->num_attrs >= MIN_DENSE : info->num_attrs <= MAX_COMPACT, "%s: %s has %llu attributes stored %s", v.label.c_str(), path.c_str(),
          (unsigned long long)info->num_attrs, attrDense ? "densely" : "in the object header");
    if(info->type == H5O_TYPE_GROUP){
        t.groups++;
        H5G_info_t gi;
        if(H5Gget_info(o, &gi) < 0) CHECK(false, "%s: no group info for %s", v.label.c_str(), path.c_str());
        else{
            CHECK(gi.storage_type != H5G_STORAGE_TYPE_SYMBOL_TABLE, "%s: group %s is a symbol table", v.label.c_str(), path.c_str());
            const bool dense = gi.storage_type == H5G_STORAGE_TYPE_DENSE;
            if(dense) t.denseGroups++;
            CHECK(dense ? gi.nlinks >= MIN_DENSE : (gi.storage_type == H5G_STORAGE_TYPE_COMPACT && gi.nlinks <= MAX_COMPACT),
                  "%s: group %s with %llu links has storage type %d", v.label.c_str(), path.c_str(), (unsigned long long)gi.nlinks, (int)gi.storage_type);
        }
    }else if(info->type == H5O_TYPE_DATASET){
        hid_t dcpl = H5Dget_create_plist(o);
        const H5D_layout_t lay = dcpl >= 0 ? H5Pget_layout(dcpl) : H5D_LAYOUT_ERROR;
        if(dcpl >= 0) H5Pclose(dcpl);
        const bool data = path.rfind("/DataSet/", 0) == 0 && path.size() >= 5 && path.compare(path.size() - 5, 5, "/Data") == 0;
        if(data){ t.dataDatasets++; CHECK(lay == H5D_CHUNKED, "%s: %s is not chunked (layout %d)", v.label.c_str(), path.c_str(), (int)lay); }
        if(lay == H5D_CHUNKED){
            t.chunked++;
            H5D_chunk_index_t idx;
            CHECK(H5Dget_chunk_index_type(o, &idx) >= 0 && idx == H5D_CHUNK_IDX_BTREE, "%s: %s's chunks are not indexed by a version-1 B-tree", v.label.c_str(), path.c_str());
        }
    }
    H5Oclose(o);
    return 0;
}
// External links (a link file's parts), with their file names as stored.
static herr_t linkCb(hid_t g, const char* name, const H5L_info2_t* li, void* ud){
    if(li->type != H5L_TYPE_EXTERNAL) return 0;
    std::vector<char> buf(li->u.val_size + 1);
    const char* file = nullptr; const char* obj = nullptr; unsigned flags = 0;
    if(H5Lget_val(g, name, buf.data(), buf.size(), H5P_DEFAULT) >= 0 && H5Lunpack_elink_val(buf.data(), li->u.val_size, &flags, &file, &obj) >= 0)
        ((Tally*)ud)->parts.insert(file);
    return 0;
}
// Checks one file; returns its tally (parts: the files its external links name).
static Tally checkFile(const fs::path& file, const std::string& label){
    Tally t;
    std::printf("[%s] %s\n", label.c_str(), file.string().c_str());
    hid_t f = H5Fopen(file.string().c_str(), H5F_ACC_RDONLY, H5P_DEFAULT);
    if(f < 0){ CHECK(false, "%s: cannot open %s", label.c_str(), file.string().c_str()); return t; }
    H5F_info2_t fi;
    if(H5Fget_info2(f, &fi) < 0) CHECK(false, "%s: no file info", label.c_str());
    else{
        CHECK(fi.super.version == 2, "%s: superblock version %u, not 2", label.c_str(), fi.super.version);
        CHECK(fi.sohm.hdr_size == 0, "%s: the file has a shared-message table", label.c_str());
        CHECK(fi.super.super_ext_size == 0, "%s: the superblock has an extension (%llu bytes)", label.c_str(), (unsigned long long)fi.super.super_ext_size);
    }
    // The file-creation settings: HDF5's defaults, which every writer keeps.
    hid_t fcpl = H5Fget_create_plist(f);
    if(fcpl < 0) CHECK(false, "%s: no file-creation list", label.c_str());
    else{
        hsize_t ub = 1; size_t sa = 0, ss = 0; unsigned ik = 0, gk = 0, lk = 0, nidx = 1;
        H5F_fspace_strategy_t strat = H5F_FSPACE_STRATEGY_NTYPES; hbool_t persist = 1; hsize_t thresh = 0;
        CHECK(H5Pget_userblock(fcpl, &ub) >= 0 && ub == 0, "%s: user block of %llu bytes", label.c_str(), (unsigned long long)ub);
        CHECK(H5Pget_sizes(fcpl, &sa, &ss) >= 0 && sa == 8 && ss == 8, "%s: address and length sizes %zu/%zu, not 8/8", label.c_str(), sa, ss);
        CHECK(H5Pget_istore_k(fcpl, &ik) >= 0 && ik == 32, "%s: chunk B-tree rank %u, not 32", label.c_str(), ik);
        CHECK(H5Pget_sym_k(fcpl, &gk, &lk) >= 0 && gk == 16 && lk == 4, "%s: symbol-table ranks %u/%u, not 16/4", label.c_str(), gk, lk);
        CHECK(H5Pget_file_space_strategy(fcpl, &strat, &persist, &thresh) >= 0 && strat == H5F_FSPACE_STRATEGY_FSM_AGGR && !persist && thresh == 1,
              "%s: file-space strategy %d, persist %d, threshold %llu (not FSM_AGGR, 0, 1)", label.c_str(), (int)strat, (int)persist, (unsigned long long)thresh);
        CHECK(H5Pget_shared_mesg_nindexes(fcpl, &nidx) >= 0 && nidx == 0, "%s: %u shared-message indexes", label.c_str(), nidx);
        H5Pclose(fcpl);
    }
    Visit v{f, label, &t};
    CHECK(H5Ovisit3(f, H5_INDEX_NAME, H5_ITER_INC, objectCb, &v, H5O_INFO_BASIC | H5O_INFO_NUM_ATTRS) >= 0, "%s: cannot visit the objects", label.c_str());
    CHECK(H5Lvisit2(f, H5_INDEX_NAME, H5_ITER_INC, linkCb, &t) >= 0, "%s: cannot visit the links", label.c_str());
    H5Fclose(f);
    CHECK(t.objects > 0 && (t.dataDatasets > 0 || !t.parts.empty()), "%s: no Data dataset and no external link", label.c_str());
    std::printf("  superblock 2, %ld objects (headers v2), %ld groups (%ld dense, no symbol table), %ld with dense attributes, "
                "%ld chunked datasets (v1 B-tree), %ld Data datasets, %zu external files\n",
                t.objects, t.groups, t.denseGroups, t.denseAttrs, t.chunked, t.dataDatasets, t.parts.size());
    return t;
}

int main(int argc, char** argv){
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    if(argc < 3){ std::fprintf(stderr, "usage: %s <parallelimariswriter> <workdir>\n", argv[0]); return 2; }
    const std::string E = q(argv[1]);
    const fs::path work = argv[2];
    std::error_code ec;
    fs::remove_all(work, ec); fs::create_directories(work);
    unsigned maj = 0, min = 0, rel = 0; H5get_libversion(&maj, &min, &rel);
    std::printf("HDF5 %u.%u.%u\n", maj, min, rel);

    const char* cam[2] = {"CamA", "CamB"};
    const fs::path zdir = work / "zarr"; fs::create_directories(zdir);
    for(int c = 0; c < nC; c++) for(int t = 0; t < nT; t++){
        char n[64]; std::snprintf(n, sizeof n, "%s_t%04d.zarr", cam[c], t);
        writeZarr(zdir / n, t, c);
    }
    const std::string conv = std::string(" -r zarr -v ") + VOXEL + TIMES;

    // converter
    const fs::path refDir = work / "ref";
    CHECK(runCmd(E + " -P CamA,CamB -F " + q(zdir) + " -o " + q(refDir) + conv) == 0, "the converter");
    Tally ref = checkFile(refDir / "output.ims", "converter");
    CHECK(ref.denseGroups > 0, "converter: no group with more than %u links", MAX_COMPACT);
    CHECK(ref.parts.empty(), "converter: external links");

    std::vector<std::pair<std::string, long> > st;
#ifndef _WIN32
    // series plan: ImarisWriter parts, the finisher's single file
    const fs::path wd = work / "wd_series";
    bool ok = runCmd(E + " plan " + q(wd) + " -F " + q(zdir) + " -P CamA,CamB" + conv) == 0 && readCounts(wd / "manifest.json", "stages", st);
    for(const auto& s : st) for(long i = 0; ok && i < s.second; i++)
        ok = runCmd(E + " task " + q(wd) + " " + s.first + " " + std::to_string(i) + " --threads 2") == 0;
    ok = ok && runCmd(E + " finish " + q(wd)) == 0;
    CHECK(ok, "the series plan");
    Tally series = checkFile(wd / "output.ims", "series");
    CHECK(series.parts.empty(), "series: external links");

    // tile plan, mono store
    const fs::path wdt = work / "wd_tiles";
    ok = runCmd(E + " plan " + q(wdt) + " -F " + q(zdir) + " -P CamA,CamB --tiles 64,64,64 --tiles-per-task 8 -o " + q(work) + " -n tiles" + conv) == 0 &&
         readCounts(wdt / "manifest.json", "stages", st);
    for(const auto& s : st) for(long i = 0; ok && i < s.second; i++)
        ok = runCmd(E + " task " + q(wdt) + " " + s.first + " " + std::to_string(i) + " --threads 2") == 0;
    ok = ok && runCmd(E + " finish " + q(wdt)) == 0;
    CHECK(ok, "the tile plan");
    checkFile(work / "tiles.ims", "tiles");
#endif

    // packs store: monitor's merge, combineone's parts and the link file over them
    const fs::path wdp = work / "wd_packs";
    bool okp = runCmd(E + " setup " + q(zdir) + " CamA,CamB " + q(wdp) + " 128,128,128 " + VOXEL + " --store packs" + TIMES) == 0 &&
               readCounts(wdp / "manifest.json", "jobsPerLevel", st);
    for(const auto& s : st) for(long i = 0; okp && i < s.second; i++)
        okp = runCmd(E + " worker " + q(wdp) + " " + s.first + " " + std::to_string(i)) == 0;
    okp = okp && runCmd(E + " monitor " + q(wdp) + " " + q(work / "packs.ims")) == 0;
    CHECK(okp, "the packs store");
    checkFile(work / "packs.ims", "packs");
    const fs::path lk = work / "link"; fs::create_directories(lk / "parts");
    for(int t = 0; okp && t < nT; t++) for(int c = 0; okp && c < nC; c++)
        okp = runCmd(E + " combineone " + q(wdp) + " " + std::to_string(t) + " " + std::to_string(c) + " " +
                     q(lk / "parts" / ("part_t" + std::to_string(t) + "_c" + std::to_string(c) + ".ims"))) == 0;
    okp = okp && runCmd(E + " link " + q(wdp) + " " + q(lk / "link.ims") + " parts") == 0;
    CHECK(okp, "combineone and link");
    Tally link = checkFile(lk / "link.ims", "link");
    CHECK(link.parts.size() == (size_t)(nT * nC) && link.dataDatasets == 0, "link: %zu parts, not %d, and %ld Data datasets of its own",
          link.parts.size(), nT * nC, link.dataDatasets);
    for(const auto& p : link.parts) checkFile(lk / p, "link part " + p);

    if(gFail){ std::printf("fileFormat FAILED (%d checks)\n", gFail); return 1; }
    if(!(argc > 3 && !std::strcmp(argv[3], "keep"))) fs::remove_all(work, ec);
    std::printf("fileFormat PASSED\n");
    return 0;
}
