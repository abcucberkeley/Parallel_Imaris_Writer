// The cluster steps when something else happens meanwhile: "exit status 0" must mean "the file is complete and right".
//
//   races  : two finishes of one workdir, both stores: the second is held up at each of its opens of the file, and at its
//            rename, while the first runs to its end; and the second is killed after some of its writes while the first,
//            with --verify, is held up: with file locks, and without them (as on a file system that has none). Whatever
//            each of them returns, one that returns 0 left a right file, a finish afterwards ends with a right file, and
//            a second finish that is refused says so. A merge that is killed leaves nothing under the file's name.
//   late   : a second copy of a series task that is held at its first write until the finish is through: it does not change
//            the finished file's data. A task that is killed at its writes leaves no sidecar and runs again.
//   inputs : an input that is written again after the plan: plan, its task (also when it is done already) and worker
//            refuse it, naming it; the other tasks run. Plans without the inputs' stamps (1.4.0's) work, also with plan
//            again. setup keeps a workdir's tiles from another setup's; the same setup again goes on.
//   types  : a zarr of another sample type or shape than the manifest's: every tile task fails and names both.
//   probe  : a duplicate of a finished task that is killed right after its first write leaves the file right; a file
//            system that takes O_DIRECT at open and refuses the writes; a blob that is missing can be written again.
//   packs  : finish --verify finds a changed byte of a pack and a chunk that is not in the merged file; two runs of one task, one of them killed; a write of the
//            merge that fails, each in turn: never 0 with a wrong file.
//   ended  : finish of a finished workdir whose file is gone, or with another output: fails and names the file it wrote.
//   outputs: every command that writes a file refuses <workdir>/output.ims while that workdir's single file, which is
//            written under the same name, holds parts, and leaves it as it is; replaces a symbolic link and not what it
//            points to; and refuses a folder.
//   planned: the same before the first part is placed; the first task refuses a file of the single file's name that no
//            task made, and neither a killed first task nor several at once lock one out; the single file itself as an
//            output is refused, by the finish of another workdir too.
//
//   usage: finishTest <parallelimariswriter (not used)> <workdir> [part ...]
// The program runs itself for each step (piw::runCli), on Linux with a hook in the calls that touch files. Exit 0 = pass,
// 1 = fail, 77 = skipped (Windows: the single-file path is not supported there).
#ifdef _WIN32
#include <cstdio>
int main(){ std::printf("finishTest: skipped (the single-file cluster output is not supported on Windows)\n"); return 77; }
#else
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <utime.h>

#include "engine.h"
#include "parallelimariswriter.h"
#include "zarr.h"                // cpp-zarr (also pulls in nlohmann::json)
#include "parallelwritezarr.h"
#include "imsutil.h"             // .ims comparison (HDF5 + lz4)

namespace fs = std::filesystem;

// ---------------- the hook (Linux) ----------------
// HOOK=<call>:<part of the path>:<n>:<action>: at the n-th such call: pause (makes the file HOOK_DIR/at, waits for
// HOOK_DIR/go), pauseafter (the call), kill (before the call), killafter, eio (the call fails; a read with ESTALE), einval (every O_DIRECT write fails). With a hook, an
// open with O_DIRECT works on a file system that has none (tmpfs) too: without it, but the program does not know.
#ifdef __linux__
#include <dlfcn.h>
namespace {
// HOOK_STALE=<path>=<other>: after the pause an open of path opens other, as where a network file system has the old name
// of a renamed file in its cache.
// HOOK_OLDER=<path>=<other>: likewise a stat of path gives other's numbers.
struct Hook { std::string stale, instead, path, older; std::atomic<bool> old{false}; bool on = false; std::string call, part, action, dir; int nth = 0; std::atomic<int> seen{0}; };
Hook& hook(){ static Hook h; return h; }
template<class F> F next(const char* name){ return (F)dlsym(RTLD_NEXT, name); }
void pauseHere(const std::string& dir){
    static const auto realOpen = next<int (*)(const char*, int, ...)>("open");
    const int fd = realOpen((dir + "/at").c_str(), O_CREAT | O_WRONLY, 0666); if(fd >= 0) close(fd);
    for(int i = 0; i < 6000; i++){ if(access((dir + "/go").c_str(), F_OK) == 0) return; usleep(10000); }
    _exit(99);
}
std::atomic<bool> gDirect[4096];   // descriptors opened so
template<class F> int openAs(F f, const char* p, int flags, mode_t m){
    int fd = f(p, flags, m);
    if(fd < 0 && errno == EINVAL && (flags & O_DIRECT) && hook().on){ fd = f(p, flags & ~O_DIRECT, m); if(fd >= 0 && fd < 4096) gDirect[fd] = true; }
    else if(fd >= 0 && fd < 4096) gDirect[fd] = false;
    return fd;
}
enum { Go, Fail, KillAfter, PauseAfter };
int reached(const char* call, const char* path, bool direct = false){
    Hook& h = hook();
    if(!h.on || h.call != call || !path || !std::strstr(path, h.part.c_str())) return Go;
    if(h.action == "einval") return direct ? Fail : Go;
    const int now = ++h.seen; if(h.action == "eioon" ? now < h.nth : now != h.nth) return Go;   // eioon: from then on, as on a full disk
    if(h.action == "pause"){ pauseHere(h.dir); h.old = true; }
    else if(h.action == "kill") kill(getpid(), SIGKILL);
    else if(h.action == "killafter") return KillAfter;
    else if(h.action == "pauseafter") return PauseAfter;
    else return Fail;
    return Go;
}
int reachedFd(const char* call, int fd){
    Hook& h = hook(); if(!h.on || h.call != call) return Go;
    char link[64], path[4096]; std::snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    const ssize_t n = readlink(link, path, sizeof path - 1); if(n < 0) return Go;
    path[n] = 0; return reached(call, path, (fd < 4096 && gDirect[fd]) || (fcntl(fd, F_GETFL) & O_DIRECT));
}
template<class R> R after(int what, R r){ const int e = errno; if(what == KillAfter) kill(getpid(), SIGKILL); if(what == PauseAfter) pauseHere(hook().dir); errno = e; return r; }
}
static const char* asCached(const char* p){ const Hook& h = hook(); return h.old && !h.stale.empty() && h.stale == p ? h.instead.c_str() : p; }
static const char* olderOf(const char* p){ const Hook& h = hook(); return h.old && !h.path.empty() && p && h.path == p ? h.older.c_str() : p; }
extern "C" {
// (glibc before 2.33 has __xstat behind stat; the 64-bit names have the same struct on 64-bit machines)
int hookStat(const char* p, struct stat* st) __asm__("stat");
int hookStat(const char* p, struct stat* st){ return fstatat(AT_FDCWD, olderOf(p), st, 0); }
int hookXstat(int v, const char* p, struct stat* st) __asm__("__xstat");
int hookXstat(int v, const char* p, struct stat* st){ static const auto f = next<int (*)(int, const char*, struct stat*)>("__xstat"); return f(v, olderOf(p), st); }
int hookStat64(const char* p, struct stat* st) __asm__("stat64");
int hookStat64(const char* p, struct stat* st){ return hookStat(p, st); }
int hookXstat64(int v, const char* p, struct stat* st) __asm__("__xstat64");
int hookXstat64(int v, const char* p, struct stat* st){ return hookXstat(v, p, st); }
int hookOpen(const char* p, int flags, ...) __asm__("open");
int hookOpen(const char* p, int flags, ...){ va_list a; va_start(a, flags); const mode_t m = (flags & O_CREAT) ? va_arg(a, mode_t) : 0; va_end(a);
    static const auto f = next<int (*)(const char*, int, ...)>("open"); const int w = reached("open", p); return after(w, openAs(f, asCached(p), flags, m)); }
int hookOpen64(const char* p, int flags, ...) __asm__("open64");
int hookOpen64(const char* p, int flags, ...){ va_list a; va_start(a, flags); const mode_t m = (flags & O_CREAT) ? va_arg(a, mode_t) : 0; va_end(a);
    static const auto f = next<int (*)(const char*, int, ...)>("open64"); const int w = reached("open", p); return after(w, openAs(f, asCached(p), flags, m)); }
int hookFcntl(int fd, int cmd, ...) __asm__("fcntl");
int hookFcntl(int fd, int cmd, ...){ va_list a; va_start(a, cmd); void* v = va_arg(a, void*); va_end(a);
    static const auto f = next<int (*)(int, int, ...)>("fcntl"); if(cmd == F_SETFL && fd >= 0 && fd < 4096) gDirect[fd] = false; return f(fd, cmd, v); }
int hookFcntl64(int fd, int cmd, ...) __asm__("fcntl64");
int hookFcntl64(int fd, int cmd, ...){ va_list a; va_start(a, cmd); void* v = va_arg(a, void*); va_end(a); return hookFcntl(fd, cmd, v); }
FILE* hookFopen(const char* p, const char* m) __asm__("fopen");
FILE* hookFopen(const char* p, const char* m){ static const auto f = next<FILE* (*)(const char*, const char*)>("fopen"); const int w = reached("fopen", p); return after(w, f(p, m)); }
FILE* hookFopen64(const char* p, const char* m) __asm__("fopen64");
FILE* hookFopen64(const char* p, const char* m){ static const auto f = next<FILE* (*)(const char*, const char*)>("fopen64"); const int w = reached("fopen", p); return after(w, f(p, m)); }
int hookRename(const char* a, const char* b) __asm__("rename");
int hookRename(const char* a, const char* b){ static const auto f = next<int (*)(const char*, const char*)>("rename"); const int w = reached("rename", a); return after(w, f(a, b)); }
ssize_t hookPwrite(int fd, const void* d, size_t n, off_t o) __asm__("pwrite");
ssize_t hookPwrite(int fd, const void* d, size_t n, off_t o){ static const auto f = next<ssize_t (*)(int, const void*, size_t, off_t)>("pwrite");
    const int w = reachedFd("pwrite", fd); if(w == Fail){ errno = hook().action == "einval" ? EINVAL : EIO; return -1; } return after(w, f(fd, d, n, o)); }
ssize_t hookPwrite64(int fd, const void* d, size_t n, off_t o) __asm__("pwrite64");
ssize_t hookPwrite64(int fd, const void* d, size_t n, off_t o){ return hookPwrite(fd, d, n, o); }
ssize_t hookPread(int fd, void* d, size_t n, off_t o) __asm__("pread");
ssize_t hookPread(int fd, void* d, size_t n, off_t o){ static const auto f = next<ssize_t (*)(int, void*, size_t, off_t)>("pread");
    const int w = reachedFd("pread", fd); if(w == Fail){ errno = ESTALE; return -1; } return after(w, f(fd, d, n, o)); }
ssize_t hookPread64(int fd, void* d, size_t n, off_t o) __asm__("pread64");
ssize_t hookPread64(int fd, void* d, size_t n, off_t o){ return hookPread(fd, d, n, o); }
int hookFlock(int fd, int kind) __asm__("flock");
int hookFlock(int fd, int kind){ static const auto f = next<int (*)(int, int)>("flock"); const int w = reachedFd("flock", fd); return after(w, f(fd, kind)); }
int hookSync(int fd, off64_t o, off64_t n, unsigned flags) __asm__("sync_file_range");   // the question for lost writes (piwfile.h)
int hookSync(int fd, off64_t o, off64_t n, unsigned flags){ static const auto f = next<int (*)(int, off64_t, off64_t, unsigned)>("sync_file_range"); const int w = reachedFd("sync", fd); return after(w, f(fd, o, n, flags)); }
}
static void readHook(){
    const char* s = getenv("HOOK"); if(!s) return;
    Hook& h = hook(); const std::string t = s; size_t p = 0; std::vector<std::string> v;
    for(;;){ const size_t e = t.find(':', p); v.push_back(t.substr(p, e == std::string::npos ? e : e - p)); if(e == std::string::npos) break; p = e + 1; }
    if(v.size() != 4) _exit(98);
    h.call = v[0]; h.part = v[1]; h.nth = std::atoi(v[2].c_str()); h.action = v[3];
    if(const char* old = getenv("HOOK_STALE")){ const std::string o = old; const size_t e = o.find('='); h.stale = o.substr(0, e); h.instead = o.substr(e + 1); }
    if(const char* old = getenv("HOOK_OLDER")){ const std::string o = old; const size_t e = o.find('='); h.path = o.substr(0, e); h.older = o.substr(e + 1); }
    const char* d = getenv("HOOK_DIR"); h.dir = d ? d : "."; h.on = true;
}
#else
static void readHook(){}
#endif

static int gFail = 0, gChecks = 0;
static void check(bool ok, const std::string& what){ ++gChecks; if(!ok){ ++gFail; std::printf("  FAIL: %s\n", what.c_str()); } }
static bool has(const std::string& s, const std::string& what){ return s.find(what) != std::string::npos; }
static std::string gSelf; static fs::path gWork;
typedef std::vector<std::string> Args;

static bool readBytes(const fs::path& p, std::string& b){
    FILE* f = std::fopen(p.string().c_str(), "rb"); b.clear(); if(!f) return false;
    char buf[1 << 16]; size_t n; while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
    std::fclose(f); return true;
}
static void writeBytes(const fs::path& p, const std::string& b){
    FILE* f = std::fopen(p.string().c_str(), "wb"); if(!f || std::fwrite(b.data(), 1, b.size(), f) != b.size() || std::fclose(f)){ std::printf("cannot write %s\n", p.string().c_str()); std::exit(1); }
}
// A step in a process of its own.
struct Step {
    pid_t pid = -1; int rc = -1; std::string out; fs::path log;
    void start(const Args& a, const std::string& hookSpec = "", bool locks = true){
        static int n = 0; log = gWork / ("log" + std::to_string(n++)); std::fflush(nullptr);
        pid = fork(); if(pid < 0){ std::perror("fork"); std::exit(1); }
        if(pid) return;
        if(!hookSpec.empty()) setenv("HOOK", hookSpec.c_str(), 1);
        setenv("HOOK_DIR", gWork.string().c_str(), 1); if(!locks) setenv("HOOK_NOLOCKS", "1", 1);
        const int fd = open(log.string().c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0666); dup2(fd, 1); dup2(fd, 2);
        std::vector<char*> v; v.push_back(&gSelf[0]); std::string c = "--step"; v.push_back(&c[0]);
        for(const std::string& s : a) v.push_back(const_cast<char*>(s.c_str()));
        v.push_back(nullptr); execv(gSelf.c_str(), v.data()); _exit(97);
    }
    // until it is held up by its hook (true) or has ended
    bool held(){
        for(int i = 0; i < 6000; i++){ if(fs::exists(gWork / "at")) return true; if(ended(WNOHANG)) return false; usleep(5000); }
        return false;
    }
    bool ended(int how){ if(pid < 0) return true; int st = 0; const pid_t r = waitpid(pid, &st, how); if(r != pid) return false;
        pid = -1; rc = WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st); readBytes(log, out); fs::remove(log); return true; }
    int end(){ ended(0); return rc; }
};
static int step(const Args& a, std::string* out = nullptr, const std::string& hookSpec = "", bool locks = true){
    Step s; s.start(a, hookSpec, locks); s.end(); if(out) *out = s.out; return s.rc; }
static void must(const Args& a){ std::string o; if(step(a, &o)){ std::string c; for(const std::string& s : a) c += " " + s; std::printf("a step that must succeed failed:%s\n%s\n", c.c_str(), o.c_str()); std::exit(1); } }
[[maybe_unused]] static void release(){ writeBytes(gWork / "go", ""); }
[[maybe_unused]] static void reset(){ fs::remove(gWork / "go"); fs::remove(gWork / "at"); }
static void copyTree(const fs::path& a, const fs::path& b){
    fs::remove_all(b); const std::string c = "cp -Rp '" + a.string() + "' '" + b.string() + "'"; if(std::system(c.c_str())) std::exit(1); }
static bool same(const fs::path& ref, const fs::path& file, std::string* why = nullptr){
    ImsCompareOptions o; ImsCompareReport r; if(!fs::exists(file)){ if(why) *why = "there is no file"; return false; }
    H5E_auto2_t f; void* d; H5Eget_auto2(H5E_DEFAULT, &f, &d); H5Eset_auto2(H5E_DEFAULT, nullptr, nullptr);
    imsCompare(ref, file, r, o); H5Eset_auto2(H5E_DEFAULT, f, d);
    if(why) *why = !r.error.empty() ? r.error : r.differences.empty() ? (r.thumbnail.empty() ? (r.datasets ? "" : "it holds no datasets") : r.thumbnail[0]) : r.differences[0];
    return r.identical();
}

// ---------------- the data and the plans ----------------
static const uint64_t X = 150, Y = 140, Z = 56;   // two levels
template<class T> static void writeZarr(const fs::path& path, int seed, const char* dtype, uint64_t nx = X, uint64_t ny = Y, uint64_t nz = Z){
    std::vector<T> v(nx * ny * nz);
    for(size_t i = 0; i < v.size(); i++) v[i] = (T)((i * 7 + i / nx * 13 + (size_t)seed * 31) % (sizeof(T) == 1 ? 250 : 900 + 500 * (size_t)seed) + 1);
    fs::remove_all(path); std::vector<uint64_t> shape = {nx, ny, nz}; zarr Zw;
    Zw.set_fileName(path.string()); Zw.set_cname("zstd"); Zw.set_clevel(1); Zw.set_order("F"); Zw.set_chunks({64, 64, 64});
    Zw.set_dimension_separator("."); Zw.set_dtype(dtype); Zw.set_shape(shape); Zw.write_zarray(); Zw.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(Zw, (void*)v.data(), {0, 0, 0}, shape, shape, sizeof(T) * 8, false, false, false)){ std::printf("Zarr write failed: %s\n", Zw.get_errString().c_str()); std::exit(1); }
}
static fs::path gIn, gFloat, gUint32;   // A_t0, A_t1, A_t2, each folder of one type
template<class T = uint16_t> static void writeInputs(const fs::path& dir, const char* dtype = "<u2"){ fs::create_directories(dir); for(int t = 0; t < 3; t++) writeZarr<T>(dir / ("A_t" + std::to_string(t) + ".zarr"), t, dtype); }
static Args planArgs(const std::string& kind, const fs::path& wd, const fs::path& in){
    Args a = {"plan", wd.string(), "-r", "zarr", "-F", in.string(), "-P", "A_", "-v", "0.1,0.1,0.3", "--start-time", "2024-05-06 07:08:09"};
    if(kind != "series" && kind != "float32"){ a.insert(a.end(), {"--tiles", "128,140,56", "--chunk-bytes", "65536", "--store", kind == "packs" ? "packs" : "mono"}); }
    return a;
}
struct Task { std::string stage; long index; };
static std::vector<Task> tasksOf(const fs::path& wd){
    std::string b; readBytes(wd / "manifest.json", b); std::vector<Task> v; nlohmann::json j = nlohmann::json::parse(b);
    for(auto& s : j.at("stages")) for(long i = 0; i < s.at("tasks").get<long>(); i++) v.push_back({s.at("name").get<std::string>(), i});
    return v;
}
static Args taskArgs(const fs::path& wd, const Task& t){ return {"task", wd.string(), t.stage, std::to_string(t.index), "--threads", "2"}; }
// (the output is named: a copied workdir's plan names the original's)
static Args finishArgs(const fs::path& wd, bool verify = false, const fs::path& out = fs::path()){ Args a = {"finish", wd.string(), (out.empty() ? wd / "output.ims" : out).string(), "--threads", "2"}; if(verify) a.push_back("--verify"); return a; }
static void changeManifest(const fs::path& wd, const std::function<void(nlohmann::ordered_json&)>& f){
    std::string b; readBytes(wd / "manifest.json", b); nlohmann::ordered_json j = nlohmann::ordered_json::parse(b); f(j); writeBytes(wd / "manifest.json", j.dump(1) + "\n"); }
static void dropStamps(const fs::path& wd){ changeManifest(wd, [](nlohmann::ordered_json& j){ j.erase("inputStamps"); }); }
// A workdir of each kind with every task done, and its file. (float32: a series; there are no tiles of it, and no uint32.)
struct Kind { std::string name; fs::path done, ref; };
static std::vector<fs::path> sidecars(const fs::path& wd){ std::vector<fs::path> v; for(const auto& e : fs::recursive_directory_iterator(wd)) if(e.path().extension() == ".idx") v.push_back(e.path()); return v; }
static uint32_t sidecarVersion(const fs::path& idx){ std::string b; uint32_t v = 0; readBytes(idx, b); if(b.size() >= 12) std::memcpy(&v, b.data() + 8, 4); return v; }
static bool straight(){ const char* const e = std::getenv("PIW_ENGINE"); return !(e && !std::strcmp(e, "iw")); }   // with ImarisWriter for every type every task stages its part
static Kind makeKind(const std::string& name){
    Kind k{name, gWork / ("done_" + name), gWork / ("ref_" + name + ".ims")};
    must(planArgs(name, k.done, name == "float32" ? gFloat : gIn)); for(const Task& t : tasksOf(k.done)) must(taskArgs(k.done, t));
    // the tasks of a uint16 series write straight into the single file, those of the others do not
    if(name != "packs") for(const fs::path& idx : sidecars(k.done)) check(sidecarVersion(idx) == (name == "series" && straight() ? 2u : 1u), name + ": " + idx.filename().string() + " has version " + std::to_string(sidecarVersion(idx)));
    const fs::path wd = gWork / "wd"; copyTree(k.done, wd); must(finishArgs(wd)); fs::rename(wd / "output.ims", k.ref);
    std::string why; piw::Status s = piw::verifyIms(k.ref.string()); if(!s.ok()){ std::printf("the reference is not right: %s\n", s.message.c_str()); std::exit(1); }
    return k;
}

// ---------------- races ----------------
#ifdef __linux__
static void raceCase(const Kind& k, const std::string& what, const std::string& hookB, bool verifyA, bool locks, int& reachedIt){
    const fs::path wd = gWork / "wd", out = wd / "output.ims"; copyTree(k.done, wd); reset();
    Step a, b; b.start(finishArgs(wd), hookB, locks); const bool held = b.held(); if(held) reachedIt++;
    a.start(finishArgs(wd, verifyA), "", locks); a.end(); release(); b.end();
    const std::string label = k.name + ", " + what + (locks ? "" : ", no locks"); std::string why;
    check(a.rc == 0 || b.rc == 0, label + ": neither finish succeeded\n" + a.out + b.out);
    check(same(k.ref, out, &why), label + ": exit statuses " + std::to_string(a.rc) + " and " + std::to_string(b.rc) + ", and the file is wrong: " + why);
    if(hookB == "open:output.ims:1:pause" && k.name != "packs")   // it finds the file renamed before it wrote to it: no error
        check(held && b.rc == 0 && has(b.out, "already finished"), label + ": the late finish returns " + std::to_string(b.rc) + ": " + b.out);
    for(const Step* s : {&a, &b}) if(locks && s->rc) check(has(s->out, "another") || has(s->out, "is finished"), label + ": the refused finish says: " + s->out);
    std::string o; const int rc = step(finishArgs(wd), &o); check(rc == 0 && same(k.ref, out, &why), label + ": a finish afterwards returns " + std::to_string(rc) + ": " + o + why);
}
static void killCase(const Kind& k, const std::string& hookA, int writes, bool locks, bool& reachedIt){
    const fs::path wd = gWork / "wd", out = wd / "output.ims"; copyTree(k.done, wd); reset();
    Step a, b; a.start(finishArgs(wd, true), hookA, locks); reachedIt = a.held();
    b.start(finishArgs(wd), "pwrite:output.ims:" + std::to_string(writes) + ":killafter", locks); b.end(); release(); a.end();
    const std::string label = k.name + ", the first held at " + hookA + ", the second killed at write " + std::to_string(writes) + (locks ? "" : ", no locks"); std::string why;
    if(locks && reachedIt && hookA.compare(0, 6, "rename") == 0) check(b.rc == 1 && has(b.out, "another"), label + ": the second one is not refused: " + std::to_string(b.rc) + " " + b.out);
    const bool right = same(k.ref, out, &why); if(a.rc == 0) check(right, label + ": exit status 0, and the file is wrong: " + why);
    check(right || !fs::exists(out), label + ": a file that is not right has the output's name");
    std::string o; const int rc = step(finishArgs(wd), &o); check(rc == 0 && same(k.ref, out, &why), label + ": a finish afterwards returns " + std::to_string(rc) + ": " + o + why);
}
// Without locks: the first finish is held right after its n-th open of the file while a second one, to another output, runs
// to its end. The workdir's record names the output of the one that succeeded.
static bool recordCase(const Kind& k, int n){
    const fs::path wd = gWork / "wd", one = wd / "one.ims", two = wd / "two.ims"; copyTree(k.done, wd); reset(); std::string why, o;
    Step a, b; a.start({"finish", wd.string(), one.string(), "--threads", "2"}, "open:output.ims.partial:" + std::to_string(n) + ":pauseafter", false); if(!a.held()) return false;
    b.start({"finish", wd.string(), two.string(), "--threads", "2"}, "", false); b.end(); release(); a.end();
    const std::string label = k.name + ", another finish after open " + std::to_string(n) + ", no locks"; int ended = 0;
    for(const auto& x : {std::make_pair(&a, one), std::make_pair(&b, two)}){
        check(x.first->rc != 0 || same(k.ref, x.second, &why), label + ": exit status 0, and " + x.second.filename().string() + " is wrong: " + why);
        if(x.first->rc) continue;
        ended++; const int rc = step({"finish", wd.string(), x.second.string()}, &o); check(rc == 0 && has(o, "already finished"), label + ": finish again, to the output that was written, returns " + std::to_string(rc) + ": " + o); }
    check(ended == 1, label + ": " + std::to_string(ended) + " finishes succeeded\n" + a.out + b.out);
    return true;
}
// Another file takes the partial file's name while a finish is held there: never an exit status 0 for it, and it is not
// removed. asItWas: nor changed (it may be until the merge has made its own file).
static bool replacedCase(const Kind& k, const std::string& where, bool& asItWas){
    const fs::path wd = gWork / "wd", out = wd / "output.ims", partial = wd / "output.ims.partial", kept = gWork / "kept"; copyTree(k.done, wd); reset(); std::string why, b;
    Step a; a.start(finishArgs(wd), where); if(!a.held()) return false;
    const std::string other(5000, 'x'); fs::remove(kept); if(fs::exists(partial)) fs::rename(partial, kept);
    writeBytes(partial, other); release(); a.end();
    const std::string label = k.name + ", another file takes the name at " + where;
    if(a.rc == 0) check(same(k.ref, out, &why), label + ": exit status 0, and the file is wrong: " + why);   // packs: a leftover, replaced
    else check(!fs::exists(out) && fs::exists(partial), label + ": exit status " + std::to_string(a.rc) + ", and the other file was " + (fs::exists(out) ? "given the output's name" : "removed"));
    asItWas = readBytes(partial, b) && b == other;
    return true;
}
// A finish that has opened the partial file and has not locked it yet when another one runs to its end, and that goes on
// finding the renamed file under its old name: it must not write to the finished file. how: "cached": only its opens find
// the name; "older output": everything finds it, and a stat of the output, in another folder, gives the file it replaced;
// "record gone": the same without the record of the first; "name there": everything finds it.
static void staleCase(const Kind& k, const std::string& how){
    const bool older = how == "older output"; const fs::path wd = gWork / "wd", other = gWork / "other", out = (older ? other : wd) / "output.ims", partial = wd / "output.ims.partial"; copyTree(k.done, wd); reset(); std::string before, after; fs::remove_all(other); fs::create_directories(other);
    if(older){ writeBytes(out, "old"); fs::create_hard_link(out, other / "replaced"); setenv("HOOK_OLDER", (out.string() + "=" + (other / "replaced").string()).c_str(), 1); }
    else if(how != "name there") setenv("HOOK_STALE", (partial.string() + "=" + out.string()).c_str(), 1);
    Step a, b; a.start(finishArgs(wd, false, out), "flock:output.ims.partial:1:pause"); unsetenv("HOOK_STALE"); unsetenv("HOOK_OLDER");
    const std::string label = k.name + ", a stale name, " + how + ": the late finish "; check(a.held(), label + "is not held before its lock");
    b.start(finishArgs(wd, false, out)); check(b.end() == 0, label + ", the first one: " + b.out);
    if(how == "record gone") fs::remove(wd / "mono" / "finished");
    if(how == "name there" || older) fs::create_hard_link(out, partial);
    struct stat x, y; readBytes(out, before); stat(out.c_str(), &x); release(); a.end(); readBytes(out, after); stat(out.c_str(), &y);
    check(before == after && x.st_mtim.tv_sec == y.st_mtim.tv_sec && x.st_mtim.tv_nsec == y.st_mtim.tv_nsec, label + "wrote to the finished file: " + std::to_string(a.rc) + ": " + a.out);
    if(how == "cached" || older) check(a.rc == 0 && has(a.out, "already finished"), label + "returns " + std::to_string(a.rc) + ": " + a.out);
    if(how == "record gone") check(a.rc == 1 && has(a.out, "another finish"), label + "returns " + std::to_string(a.rc) + ": " + a.out);
}
static void races(){
    for(const std::string& name : {std::string("series"), std::string("float32"), std::string("tiles"), std::string("packs")}){
        const Kind k = makeKind(name); int held = 0;
        for(bool locks : {true, false}){
            if((name == "tiles" || name == "float32") && !locks) continue;   // as the series'
            for(int n = 1; n <= 12; n++){ const int before = held; raceCase(k, "the second held at open " + std::to_string(n), "open:output.ims:" + std::to_string(n) + ":pause", false, locks, held); if(held == before) break; }
            raceCase(k, "the second held at its rename", "rename:output.ims:1:pause", true, locks, held);
            bool r = true; int points = 0;
            for(int w : {1, 8}) if(locks) killCase(k, "rename:output.ims:1:pause", w, true, r);
            for(int n = 1; n <= 12 && !locks; n++){ killCase(k, "open:output.ims:" + std::to_string(n) + ":pause", n % 2 ? 1 : 8, false, r); if(!r) break; points++; }
            check(locks || points >= 3, name + ": the first finish was held at " + std::to_string(points) + " opens only");
        }
        check(held >= 4, name + ": the second finish was held at " + std::to_string(held) + " points only");
        int n = 1; if(name != "packs"){ while(n < 30 && recordCase(k, n)) n++; check(n > 3, name + ": held after " + std::to_string(n - 1) + " opens only"); }
        if(name != "packs") for(const char* how : {"cached", "record gone", "name there", "older output"}) staleCase(k, how);
        // (the last lock, and the packs' question for lost writes, come after everything but the last look at the name)
        for(const std::string& at : {std::string("open:output.ims.partial:N:pause"), std::string(name == "packs" ? "sync:output.ims.partial:N:pauseafter" : "flock:output.ims.partial:N:pauseafter")}){
            bool asItWas = false; for(n = 1; n < 30; n++){ std::string where = at; where.replace(where.find(":N:"), 3, ":" + std::to_string(n) + ":"); if(!replacedCase(k, where, asItWas)) break; }
            check(n > 1 && asItWas, name + ", " + at + ": held " + std::to_string(n - 1) + " times, and another file that took the name at the last was " + (asItWas ? "kept" : "changed or renamed")); }
        // killed alone: nothing under the file's name, and it can run again
        for(int w : {1, 5, 20}){ const fs::path wd = gWork / "wd"; copyTree(k.done, wd);
            const int rc = step(finishArgs(wd), nullptr, "pwrite:output.ims:" + std::to_string(w) + ":kill"); std::string why;
            if(rc) check(!fs::exists(wd / "output.ims"), name + ": killed at write " + std::to_string(w) + ", it leaves an output.ims");
            check(step(finishArgs(wd)) == 0 && same(k.ref, wd / "output.ims", &why), name + ": killed at write " + std::to_string(w) + ", then again: " + why); }
    }
}
// A second copy of a series task (with the same blocks, and with others) that began before the first was done and is held at its first
// write into the single file, until the first copy, the other tasks and the finish are through: it then writes only where it had claimed
// before the finish, and changes nothing in the finished file's data.
static void late(){
    const Kind k = makeKind("series"); const fs::path wd = gWork / "wd", out = wd / "output.ims"; std::string o, why;
    for(const bool others : {false, true}){
        const std::string label = std::string("a second copy of a task") + (others ? ", with other blocks," : "") + " that writes after the finish";
        fs::remove_all(wd); must(planArgs("series", wd, gIn)); reset(); const std::vector<Task> all = tasksOf(wd);
        Args copy = taskArgs(wd, all[0]); if(others) copy.insert(copy.end(), {"-C", "64,64,64"});
        Step a; a.start(copy, "pwrite:output.ims.partial:1:pause"); check(a.held(), label + ": it is not held at its first write: " + a.out);
        for(const Task& t : all) must(taskArgs(wd, t));
        int rc = step(finishArgs(wd, true), &o); check(rc == 0 && same(k.ref, out, &why), label + ": finish returns " + std::to_string(rc) + ": " + o + why);
        release(); a.end(); check(a.rc == 0 || (a.rc == 1 && has(a.out, "finished")), label + " returns " + std::to_string(a.rc) + ": " + a.out);
        check(same(k.ref, out, &why) && piw::verifyIms(out.string()).ok(), label + ": the finished file is wrong afterwards: " + why);
        rc = step(finishArgs(wd), &o); check(rc == 0 && has(o, "already finished"), label + ": finish again returns " + std::to_string(rc) + ": " + o);
    }
    // killed with ranges claimed and some of them written: no sidecar, and the task runs again
    fs::remove_all(wd); must(planArgs("series", wd, gIn)); const std::vector<Task> all = tasksOf(wd);
    for(const Task& t : all){
        for(const char* how : {"1:kill", "1:killafter", "2:killafter"}){
            if(!straight() && how[0] == '2') continue;   // a staged part is placed with one write
            check(step(taskArgs(wd, t), &o, std::string("pwrite:output.ims.partial:") + how) == 128 + SIGKILL && sidecars(wd).size() == (size_t)(&t - &all[0]), std::string("a task that is killed at its write ") + how + ": " + o + std::to_string(sidecars(wd).size()) + " sidecars"); }
        must(taskArgs(wd, t));
    }
    const int rc = step(finishArgs(wd, true), &o); check(rc == 0 && same(k.ref, out, &why), "after killed tasks: finish returns " + std::to_string(rc) + ": " + o + why);
}
static void probe(){
    const Kind k = makeKind("tiles"); std::string o, why; const fs::path wd = gWork / "wd";
    // a duplicate that began before the task was done: it does not see the task's sidecar, which is put aside meanwhile
    copyTree(k.done, wd);
    fs::path idx; for(const auto& e : fs::directory_iterator(wd / "chunks")) if(e.path().extension() == ".idx" && (idx.empty() || e.path() < idx)) idx = e.path();
    const fs::path aside = gWork / "aside.idx"; fs::rename(idx, aside);
    int killed = 0; for(const Task& x : tasksOf(wd)){ Step d; d.start(taskArgs(wd, x), "pwrite:output.ims.partial:1:killafter"); if(d.end() == 128 + SIGKILL) killed++; }
    // it reads the task's receipt, which another machine's run replaces at that moment
    int read = 0;
    for(const Task& x : tasksOf(wd)){
        if(step(taskArgs(wd, x), nullptr, "pread:/owners/:1:kill") != 128 + SIGKILL) continue;
        read++; check(step(taskArgs(wd, x), &o, "pread:/owners/:1:estale") == 0, "a receipt that is replaced while it is read: " + o); fs::remove(idx); }
    check(read == 1, "one duplicate reads its receipt, not " + std::to_string(read));
    fs::rename(aside, idx); check(killed == 1, "one duplicate is killed after its first write, not " + std::to_string(killed));
    int rc = step(finishArgs(wd, true), &o); check(rc == 0 && same(k.ref, wd / "output.ims", &why), "a duplicate killed at its first write: finish returns " + std::to_string(rc) + ": " + o + why);
    // O_DIRECT refused by the writes
    fs::remove_all(wd); must(planArgs("tiles", wd, gIn));
    for(const Task& x : tasksOf(wd)){ rc = step(taskArgs(wd, x), &o, "pwrite:output.ims.partial:1:einval"); check(rc == 0, "a task whose O_DIRECT writes are refused: " + o); }
    check(step(finishArgs(wd, true), &o) == 0 && same(k.ref, wd / "output.ims", &why), "O_DIRECT writes refused: " + o + why);
}
#endif
static std::string firstBlob(const fs::path& idx, uint64_t& offset, uint64_t& size){
    std::string b; readBytes(idx, b); uint32_t version = 0, owner = 0; if(b.size() < 64) return b;
    std::memcpy(&version, b.data() + 8, 4); std::memcpy(&owner, b.data() + 56, 4);
    const size_t at = version == 2 ? 64 + (owner + 7)/8*8 : 24;   // the first of its ranges, or its one (src/monoidx.h)
    std::memcpy(&offset, b.data() + at, 8); std::memcpy(&size, b.data() + at + 8, 8); return b; }
static void missing(){
    for(const std::string& name : {std::string("series"), std::string("float32"), std::string("tiles")}){
        const Kind k = makeKind(name); const fs::path wd = gWork / "wd"; std::string o, why; copyTree(k.done, wd);
        fs::path idx; for(const auto& e : fs::recursive_directory_iterator(wd)) if(e.path().extension() == ".idx" && (idx.empty() || e.path() < idx)) idx = e.path();
        uint64_t off = 0, size = 0; firstBlob(idx, off, size); check(size > 0 && off + size <= fs::file_size(wd / "output.ims.partial"), name + ": the first blob's place");
        FILE* f = std::fopen((wd / "output.ims.partial").string().c_str(), "r+b"); std::fseek(f, (long)off, SEEK_SET); const std::string zero((size_t)size, '\0'); std::fwrite(zero.data(), 1, zero.size(), f); std::fclose(f);
        int rc = step(finishArgs(wd), &o); check(rc == 1 && has(o, "delete ") && has(o, idx.filename().string()), name + ": a missing blob: finish returns " + std::to_string(rc) + ": " + o);
        fs::remove(idx); for(const Task& t : tasksOf(wd)){ rc = step(taskArgs(wd, t), &o); check(rc == 0, name + ": the task of a missing blob again: " + o); }
        rc = step(finishArgs(wd, true), &o); check(rc == 0 && same(k.ref, wd / "output.ims", &why), name + ": a missing blob written again: " + o + why);
    }
}

// ---------------- inputs ----------------
static void rewrite(const fs::path& zarrPath, int seed){   // the same shape and type; its time as one minute later
    writeZarr<uint16_t>(zarrPath, seed, "<u2"); struct stat s; const std::string f = (zarrPath / ".zarray").string();
    stat(f.c_str(), &s); struct utimbuf t; t.actime = s.st_atime; t.modtime = s.st_mtime + 60; utime(f.c_str(), &t); }
static void inputs(){
    for(const std::string& name : {std::string("series"), std::string("tiles"), std::string("packs")}){
        const Kind k = makeKind(name); const fs::path in = gWork / "in2", wd = gWork / "wd"; std::string o, why; fs::remove_all(in); writeInputs(in); fs::remove_all(wd);
        must(planArgs(name, wd, in)); const std::vector<Task> all = tasksOf(wd);
        must(taskArgs(wd, all[0])); must(planArgs(name, wd, in));   // the same plan again
        rewrite(in / "A_t1.zarr", 5);
        int rc = step(planArgs(name, wd, in), &o); check(rc == 1 && has(o, "A_t1.zarr") && has(o, "new workdir"), name + ": plan again after an input was changed returns " + std::to_string(rc) + ": " + o);
        int refused = 0, done = 0;
        for(const Task& t : all) if(t.stage == all[0].stage){ rc = step(taskArgs(wd, t), &o); if(rc == 0) done++; else { check(rc == 1 && has(o, "A_t1.zarr") && has(o, "new workdir"), name + ": the task of a changed input says: " + o); refused++; } }
        check(refused * 3 == refused + done && refused > 0, name + ": of the first stage's tasks " + std::to_string(refused) + " refused a changed input and " + std::to_string(done) + " ran");
#ifdef __linux__
        // changed while its task reads it: the last look at its metadata file is after that (a tile task has two before)
        { const fs::path in3 = gWork / "in3", w = gWork / "wd_read"; fs::remove_all(in3); writeInputs(in3); fs::remove_all(w); must(planArgs(name, w, in3)); reset();
          Step a; a.start(taskArgs(w, all[0]), std::string("open:A_t0.zarr/.zarray:") + (name == "series" ? "2" : "3") + ":pause"); check(a.held(), name + ": the task is held after it has read its input");
          rewrite(in3 / "A_t0.zarr", 8); release(); a.end(); check(a.rc == 1 && has(a.out, "A_t0.zarr") && has(a.out, "changed"), name + ": a task whose input was changed while it read returns " + std::to_string(a.rc) + ": " + a.out);
          if(name == "series") check(sidecars(w).empty(), "series: a task whose input was changed while it read left a sidecar"); }
#endif
        // changed after its task: the task that is done says so too
        rewrite(in / "A_t0.zarr", 6); rc = step(taskArgs(wd, all[0]), &o); check(rc == 1 && has(o, "A_t0.zarr"), name + ": a done task whose input was changed returns " + std::to_string(rc) + ": " + o);
        // another size, the same time
        { const fs::path in3 = gWork / "in3", w = gWork / "wd_size", meta = in3 / "A_t0.zarr" / ".zarray"; fs::remove_all(in3); writeInputs(in3); fs::remove_all(w); must(planArgs(name, w, in3));
          const auto time = fs::last_write_time(meta); std::string b; readBytes(meta, b); writeBytes(meta, b + "\n"); fs::last_write_time(meta, time);
          rc = step(taskArgs(w, all[0]), &o); check(rc == 1 && has(o, "A_t0.zarr") && has(o, "changed"), name + ": a task whose input has another size returns " + std::to_string(rc) + ": " + o); }
        // a plan without stamps
        fs::remove_all(wd); must(planArgs(name, wd, gIn)); dropStamps(wd); rc = step(planArgs(name, wd, gIn), &o); check(rc == 0, name + ": plan again on a plan without stamps: " + o);
        for(const Task& t : all) must(taskArgs(wd, t));
        rc = step(finishArgs(wd), &o); check(rc == 0 && same(k.ref, wd / "output.ims", &why), name + ": a plan without stamps: " + o + why);
        if(name == "series") continue;
        // setup and worker
        fs::remove_all(in); writeInputs(in); fs::remove_all(wd); const fs::path other = gWork / "in3"; fs::remove_all(other); writeInputs(other);
        const auto setup = [&](const fs::path& from){ return Args{"setup", from.string(), "A_", wd.string(), "128,140,56", "0.1,0.1,0.3", "--store", name == "packs" ? "packs" : "mono", "--start-time", "2024-05-06 07:08:09"}; };
        must(setup(other)); must(setup(in)); must({"worker", wd.string(), "0", "0"});   // nothing placed yet: another one may take the workdir
        std::string before, now; readBytes(wd / "manifest.json", before);
        rc = step(setup(in), &o); readBytes(wd / "manifest.json", now); check(rc == 0 && now == before, name + ": the same setup again: " + o);
        rc = step(setup(other), &o); readBytes(wd / "manifest.json", now); check(rc == 1 && has(o, "holds tiles") && now == before, name + ": setup of another folder in a used workdir returns " + std::to_string(rc) + ": " + o);
        rewrite(in / "A_t1.zarr", 7); rc = step(setup(in), &o); check(rc == 1 && has(o, "A_t1.zarr"), name + ": setup after an input was changed: " + o);
        rc = step({"worker", wd.string(), "0", "0", "1000"}, &o); check(rc == 1 && has(o, "A_t1.zarr"), name + ": worker of a changed input returns " + std::to_string(rc) + ": " + o);
    }
}
static void types(){
    struct Case { const char* what; std::function<void(const fs::path&)> make; const char* is; const char* says; };
    const std::vector<Case> cases = {
        {"uint8", [](const fs::path& p){ writeZarr<uint8_t>(p, 1, "|u1"); }, "uint8", "uint16"},
        {"float32", [](const fs::path& p){ writeZarr<float>(p, 1, "<f4"); }, "float32", "uint16"},
        {"smaller", [](const fs::path& p){ writeZarr<uint16_t>(p, 1, "<u2", X - 30, Y, Z); }, "120x140x56", "150x140x56"},
        {"fewer slices", [](const fs::path& p){ writeZarr<uint16_t>(p, 1, "<u2", X, Y, Z - 16); }, "150x140x40", "150x140x56"},
        {"transposed", [](const fs::path& p){ writeZarr<uint16_t>(p, 1, "<u2", Z, Y, X); }, "56x140x150", "150x140x56"},
        {"larger", [](const fs::path& p){ writeZarr<uint16_t>(p, 1, "<u2", X + 30, Y, Z); }, "180x140x56", "150x140x56"},
    };
    for(const std::string& store : {std::string("mono"), std::string("packs")}) for(const bool plan : {true, false}) for(const Case& c : cases){
        const fs::path in = gWork / "in2", wd = gWork / "wd"; std::string o; fs::remove_all(in); writeInputs(in); fs::remove_all(wd);
        must(plan ? planArgs(store, wd, in) : Args{"setup", in.string(), "A_", wd.string(), "128,140,56", "--store", store}); dropStamps(wd);
        c.make(in / "A_t0.zarr");
        const int rc = step(plan ? taskArgs(wd, tasksOf(wd)[0]) : Args{"worker", wd.string(), "0", "0"}, &o);
        if(plan && !std::strcmp(c.what, "larger")){ check(rc == 0, store + ": a plan may be a box of a larger input: " + o); continue; }
        check(rc == 1 && has(o, "A_t0.zarr") && has(o, c.is) && has(o, c.says), store + (plan ? ", plan, " : ", setup, ") + c.what + ": the task returns " + std::to_string(rc) + ": " + o);
    }
}

// ---------------- packs, and a finished workdir ----------------
// The data of time point 0 again without its first chunk; false while the file does not have it yet.
[[maybe_unused]] static bool dropChunk(const fs::path& file){
    H5E_auto2_t f; void* e; H5Eget_auto2(H5E_DEFAULT, &f, &e); H5Eset_auto2(H5E_DEFAULT, nullptr, nullptr);
    const hid_t fapl = H5Pcreate(H5P_FILE_ACCESS); H5Pset_file_locking(fapl, false, true); H5Pset_libver_bounds(fapl, H5F_LIBVER_V18, H5F_LIBVER_V18);
    const hid_t h = H5Fopen(file.string().c_str(), H5F_ACC_RDWR, fapl); H5Pclose(fapl);
    const char* name = "/DataSet/ResolutionLevel 0/TimePoint 0/Channel 0/Data"; const hid_t d = h < 0 ? -1 : H5Dopen2(h, name, H5P_DEFAULT);
    if(d < 0 && h >= 0) H5Fclose(h);
    H5Eset_auto2(H5E_DEFAULT, f, e); if(d < 0) return false;
    const hid_t space = H5Dget_space(d), type = H5Dget_type(d), dcpl = H5Dget_create_plist(d);
    imsutil::registerLz4CopyOnly();   // (to create the dataset; the chunks are copied as they are)
    hsize_t n = 0; H5Dget_num_chunks(d, H5S_ALL, &n); H5Ldelete(h, name, H5P_DEFAULT); const hid_t w = H5Dcreate2(h, name, type, space, H5P_DEFAULT, dcpl, H5P_DEFAULT);
    bool ok = n > 1 && w >= 0;
    for(hsize_t i = 1; i < n && ok; i++){ hsize_t at[3], size = 0; unsigned mask = 0; haddr_t addr; ok = H5Dget_chunk_info(d, H5S_ALL, i, at, &mask, &addr, &size) >= 0; std::vector<char> b((size_t)size);
        uint32_t filters = 0; ok = ok && piwReadRawChunk(d, at, &filters, b.data(), b.size()) >= 0 && H5Dwrite_chunk(w, H5P_DEFAULT, filters, at, b.size(), b.data()) >= 0; }
    H5Dclose(w); H5Dclose(d); H5Sclose(space); H5Tclose(type); H5Pclose(dcpl); ok = H5Fclose(h) >= 0 && ok;
    if(!ok){ std::printf("cannot take a chunk out of %s\n", file.string().c_str()); std::exit(1); }
    return true;
}
static void packs(){
    const Kind k_ = makeKind("packs"); const Kind& k = k_; const fs::path wd = gWork / "wd", out = wd / "output.ims"; std::string o, why;
    copyTree(k.done, wd); int rc = step(finishArgs(wd, true), &o); check(rc == 0 && has(o, "--verify") && same(k.ref, out, &why), "packs: finish --verify: " + o + why);
    for(const char* cmd : {"finish", "monitor"}){
        copyTree(k.done, wd); fs::path pack; for(const auto& e : fs::directory_iterator(wd / "chunks")) if(e.path().extension() == ".pack" && (pack.empty() || e.path() < pack)) pack = e.path();
        std::string b; readBytes(pack, b); b[b.size() / 3] ^= 0x10; writeBytes(pack, b);
        rc = step({cmd, wd.string(), out.string(), "--verify", "--threads", "2"}, &o); check(rc == 1 && has(o, "--verify: ") && !fs::exists(out), std::string("packs: ") + cmd + " --verify with a changed byte in a pack returns " + std::to_string(rc) + ": " + o);
    }
#ifdef __linux__
    // a chunk goes missing after the merge, before --verify opens the file
    { bool opened = false; for(int n = 1; n < 12 && !opened; n++){ copyTree(k.done, wd); reset();
          Step a; a.start(finishArgs(wd, true), "open:output.ims.partial:" + std::to_string(n) + ":pause"); if(!a.held()) break;
          opened = dropChunk(wd / "output.ims.partial"); release(); a.end();
          if(opened) check(a.rc == 1 && has(a.out, "does not have all of its chunks") && !fs::exists(out), "packs: finish --verify of a file without one of its chunks returns " + std::to_string(a.rc) + ": " + a.out); }
      check(opened, "packs: the merged file was never held before --verify opened it"); }
    // two runs of one task: the first is held before it renames its pack, the second is killed as it begins to write
    fs::remove_all(wd); must(planArgs("packs", wd, gIn)); const std::vector<Task> all = tasksOf(wd); reset();
    Step a, b; a.start(taskArgs(wd, all[0]), "rename:.pack.tmp:1:pause"); check(a.held(), "packs: the first run of a task is held");
    b.start(taskArgs(wd, all[0]), "fopen:.pack.tmp:1:killafter"); check(b.end() == 128 + SIGKILL, "packs: the second run is killed"); release(); check(a.end() == 0, "packs: the first run of the task: " + a.out);
    reset(); for(const Task& t : all){ rc = step(taskArgs(wd, t), &o); check(rc == 0, "packs: after two runs of one task, a task: " + o); }
    rc = step(finishArgs(wd), &o); check(rc == 0 && same(k.ref, out, &why), "packs: two runs of one task: finish returns " + std::to_string(rc) + ": " + o + why);
    int left = 0; for(const auto& e : fs::directory_iterator(wd / "chunks")) if(has(e.path().filename().string(), ".tmp")) left++;
    check(left == 0, "packs: finish leaves " + std::to_string(left) + " temporary files");
    // each write of the merge fails once
    int failed = 0, n = 1, from = 1 << 30;
    const auto failWrite = [&](int k){ copyTree(k_.done, wd);
        rc = step(finishArgs(wd), &o, "pwrite:output.ims:" + std::to_string(k) + (k < from ? ":eio" : ":eioon")); if(rc) failed++;
        check(rc ? !fs::exists(out) : same(k_.ref, out, &why), "packs: write " + std::to_string(k) + " of the merge failed: exit status " + std::to_string(rc) + ", the file: " + why); return rc != 0; };
    for(; n <= 4000; n += n < 40 ? 1 : 16) if(!failWrite(n) && n > 40) break;
    // and from each of the last ones on, which closing the file makes: after one failure HDF5 writes them again as the program ends
    from = 0; int last = 0; for(int k = n - 1; k > 40 && last < 12; k--) if(failWrite(k)) last++;
    check(last == 12, "packs: only " + std::to_string(last) + " of the last writes failed");
    check(failed >= 10, "packs: only " + std::to_string(failed) + " failed writes");
#endif
}
static void ended(){
    const Kind k = makeKind("series"); const fs::path wd = gWork / "wd"; std::string o; copyTree(k.done, wd); must(finishArgs(wd));
    int rc = step(finishArgs(wd), &o); check(rc == 0 && has(o, "already finished"), "finish again: " + o);
    rc = step({"finish", wd.string(), (wd / "output.ims").string()}, &o); check(rc == 0 && has(o, "already finished"), "finish again with the same output: " + o);
    for(const char* cmd : {"finish", "monofinish"}){
        rc = step({cmd, wd.string(), (wd / "other.ims").string()}, &o); check(rc == 1 && has(o, "output.ims") && has(o, "other.ims"), std::string(cmd) + " to another output of a finished workdir returns " + std::to_string(rc) + ": " + o);
    }
    fs::rename(wd / "output.ims", gWork / "moved.ims");
    for(const char* cmd : {"finish", "monofinish"}){ rc = step({cmd, wd.string()}, &o); check(rc == 1 && has(o, (wd / "output.ims").string()), std::string(cmd) + " after its file was moved returns " + std::to_string(rc) + ": " + o); }
    fs::rename(gWork / "moved.ims", wd / "output.ims"); writeBytes(wd / "mono" / "finished", "relative.ims");   // 1.4.0 recorded a relative output as it was given
    rc = step(finishArgs(wd), &o); check(rc == 1 && has(o, "relative.ims") && has(o, "folder"), "a record of 1.4.0 that is relative to another folder: " + o);
    // a relative output is recorded with its folder
    { copyTree(k.done, wd); const fs::path here = fs::current_path(); fs::current_path(wd); rc = step({"finish", wd.string(), "rel.ims"}, &o); fs::current_path(here);
      check(rc == 0 && fs::exists(wd / "rel.ims"), "finish to a relative output: " + o);
      rc = step({"finish", wd.string(), (wd / "rel.ims").string()}, &o); check(rc == 0 && has(o, "already finished"), "finish again from another folder: " + o); }
    // HDF5 locks the files it opens when this tells it to: not against the finish's own lock
    for(const std::string& name : {std::string("series"), std::string("float32"), std::string("tiles"), std::string("packs")}){ const Kind q = makeKind(name);
        for(const char* e : {"TRUE", "BEST_EFFORT"}) for(const bool verify : {false, true}){
            const fs::path w = gWork / "wd_env"; std::string why; copyTree(q.done, w); setenv("HDF5_USE_FILE_LOCKING", e, 1);
            rc = step(finishArgs(w, verify), &o); unsetenv("HDF5_USE_FILE_LOCKING");
            check(rc == 0 && same(q.ref, w / "output.ims", &why), name + ": finish" + (verify ? " --verify" : "") + " with HDF5_USE_FILE_LOCKING=" + e + " returns " + std::to_string(rc) + ": " + o + why); } }
}

// ---------------- outputs ----------------
static void outputs(){
    const Kind single = makeKind("series"), packed = makeKind("packs"); const fs::path wd = gWork / "wd", dir = gWork / "out", pk = gWork / "wd_packs"; std::string o, why;
    fs::remove_all(dir); fs::create_directories(dir / "parts"); copyTree(packed.done, pk);
    for(int t = 0; t < 3; t++) must({"combineone", packed.done.string(), std::to_string(t), "0", (dir / "parts" / ("part_t" + std::to_string(t) + "_c0.ims")).string()});
    struct Command { const char* name; std::function<Args(const fs::path&)> args; };
    const auto convertArgs = [](const fs::path& in, const fs::path& f){ const std::string p = f.parent_path().string();
        return Args{"-r", "zarr", "-F", in.string(), "-P", "A_", "-o", p.empty() ? "." : p, "-n", f.stem().string()}; };
    const std::vector<Command> commands = {
        {"finish of the packs store", [&](const fs::path& f){ return Args{"finish", pk.string(), f.string()}; }},
        {"monitor of the packs store", [&](const fs::path& f){ return Args{"monitor", pk.string(), f.string()}; }},
        {"combineone", [&](const fs::path& f){ return Args{"combineone", pk.string(), "0", "0", f.string()}; }},
        {"link", [&](const fs::path& f){ return Args{"link", pk.string(), f.string(), "parts"}; }},
        {"linkparts", [&](const fs::path& f){ return Args{"linkparts", pk.string(), f.string(), "parts"}; }},
        {"the conversion of uint16", [&](const fs::path& f){ return convertArgs(gIn, f); }},
        {"the conversion of float32", [&](const fs::path& f){ return convertArgs(gFloat, f); }},
        {"the conversion of uint32", [&](const fs::path& f){ return convertArgs(gUint32, f); }},
        {"finish of the single file", [&](const fs::path& f){ return Args{"finish", (gWork / "wd_single").string(), f.string()}; }},
    };
#ifdef __linux__
    // Another conversion has just made the partial file, as NFS 3 does, without permissions, and sets them between this
    // one's open and its look at them, whether that is the first open or a later one (engineTest has it without the hook).
    // With the direct engine: a conversion that ImarisWriter writes (PIW_ENGINE=iw) is not kept apart from another.
    const char* set = getenv("PIW_ENGINE"); const std::string engine = set ? set : ""; unsetenv("PIW_ENGINE");
    if(geteuid() != 0) for(const char* nth : {"1", "2", "3"}){
        reset(); const fs::path file = dir / "x.ims.partial"; const int fd = open(file.string().c_str(), O_RDWR | O_CREAT | O_EXCL, 0); struct stat x{}, y{};
        check(fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0 && fstat(fd, &x) == 0, "a file without permissions");
        Step a; a.start(commands[5].args(dir / "x.ims"), std::string("open:x.ims.partial:") + nth + ":pauseafter"); const std::string label = std::string("a conversion over the file of one that sets its permissions after open ") + nth;
        check(a.held(), label + ": not held"); fchmod(fd, 0640); release(); a.end();
        check(a.rc == 1 && has(a.out, "another conversion is writing it"), label + ", returns " + std::to_string(a.rc) + ": " + a.out);
        check(stat(file.string().c_str(), &y) == 0 && x.st_ino == y.st_ino && (y.st_mode & 0777) == 0640, label + ": it was replaced or its permissions changed");
        close(fd); fs::remove(file);
    }
    reset(); if(set) setenv("PIW_ENGINE", engine.c_str(), 1);
#endif
    for(const Command& c : commands){
        const std::string name = c.name; const bool own = name == "finish of the single file"; const fs::path mine = gWork / "wd_single";
        // (link and linkparts look for the parts beside the output)
        const auto withParts = [&]{ if(has(name, "link")){ fs::remove_all(wd / "parts"); copyTree(dir / "parts", wd / "parts"); } };
        if(!own) for(const std::string& how : {std::string("absolute"), std::string("relative"), std::string("through a link"), std::string("without locks")}){
            copyTree(single.done, wd); withParts(); const fs::path file = wd / "output.ims.partial"; std::string before, after; readBytes(file, before); struct stat x, y; stat(file.c_str(), &x);
            const fs::path here = fs::current_path(), alias = gWork / "alias"; fs::remove(alias); fs::create_directory_symlink(wd, alias); if(how == "relative") fs::current_path(wd);
            const int rc = step(c.args(how == "relative" ? fs::path("output.ims") : (how == "through a link" ? alias : wd) / "output.ims"), &o, "", how != "without locks"); fs::current_path(here);
            const std::string label = name + " to a workdir's output.ims, " + how;
            check(rc == 1 && has(o, "holds the parts"), label + ", returns " + std::to_string(rc) + ": " + o);
            check(fs::exists(file) && readBytes(file, after) && stat(file.c_str(), &y) == 0 && x.st_ino == y.st_ino && before == after && !fs::exists(wd / "output.ims"), label + ": the placed parts are not as they were");
            if(how != "absolute") continue;
            check(step(finishArgs(wd, true), &o) == 0 && same(single.ref, wd / "output.ims", &why), label + ", then the workdir's finish: " + o + why);
            withParts(); check(step(c.args(wd / "output.ims"), &o) == 0, name + " to a finished workdir's output.ims: " + o);   // a file as any other
        }
        // a symbolic link: replaced, and the file it points to stays
        const fs::path out = dir / "x.ims", real = dir / "real.ims"; std::string b;
        for(const bool there : {true, false}){ copyTree(single.done, mine); fs::remove(out); fs::remove(real); if(there) writeBytes(real, "old"); fs::create_symlink(real, out);
            const int rc = step(c.args(out), &o); check(rc == 0 && !fs::is_symlink(fs::symlink_status(out)) && fs::is_regular_file(out), name + " to a symbolic link returns " + std::to_string(rc) + ", the link is " + (fs::is_symlink(fs::symlink_status(out)) ? "still there: " : "gone: ") + o);
            check(there ? readBytes(real, b) && b == "old" : !fs::exists(real), name + " to a symbolic link wrote to the file it points to"); }
        // a folder
        copyTree(single.done, mine); fs::remove(out); fs::create_directory(out); const int rc = step(c.args(out), &o);
        check(rc == 1 && has(o, own ? "irectory" : "folder") && fs::is_directory(out) && fs::is_empty(out) && !fs::exists(dir / "x.ims.partial"), name + " to a folder returns " + std::to_string(rc) + ": " + o); fs::remove(out);
        if(own) check(step(c.args(out), &o) == 0 && same(single.ref, out, &why), name + " after that, to a file: " + o + why);
    }
}

// ---------------- a planned workdir's output.ims before its first part, and its single file as an output ----------------
// (without timepoints.txt, which a conversion writes before its output)
static std::string listing(const fs::path& dir){ std::string s; std::vector<std::string> v; for(const auto& e : fs::recursive_directory_iterator(dir)) if(e.path().filename() != "timepoints.txt") v.push_back(e.path().string()); std::sort(v.begin(), v.end()); for(const auto& x : v) s += x + "\n"; return s; }
static Args convertArgs(const fs::path& in, const fs::path& f){ const std::string p = f.parent_path().string(); return Args{"-r", "zarr", "-F", in.string(), "-P", "A_", "-o", p.empty() ? "." : p, "-n", f.stem().string()}; }
static void planned(){
    const Kind packed = makeKind("packs"); const fs::path wd = gWork / "wd", dir = gWork / "planned", pk = gWork / "wd_packs", conv = gWork / "conv" / "output.ims"; std::string o, why;
    fs::remove_all(dir); fs::create_directories(dir / "parts"); copyTree(packed.done, pk); fs::create_directories(conv.parent_path()); must(convertArgs(gIn, conv));
    for(int t = 0; t < 3; t++) must({"combineone", packed.done.string(), std::to_string(t), "0", (dir / "parts" / ("part_t" + std::to_string(t) + "_c0.ims")).string()});
    struct Command { std::string name; std::function<Args(const fs::path&)> args; };
    const std::vector<Command> raw = {
        {"finish of the packs store", [&](const fs::path& f){ return Args{"finish", pk.string(), f.string()}; }}, {"monitor of the packs store", [&](const fs::path& f){ return Args{"monitor", pk.string(), f.string()}; }},
        {"combineone", [&](const fs::path& f){ return Args{"combineone", pk.string(), "0", "0", f.string()}; }}, {"link", [&](const fs::path& f){ return Args{"link", pk.string(), f.string(), "parts"}; }},
        {"linkparts", [&](const fs::path& f){ return Args{"linkparts", pk.string(), f.string(), "parts"}; }}};
    std::vector<Command> all = raw; for(const auto& t : {std::make_pair("uint16", gIn), std::make_pair("float32", gFloat), std::make_pair("uint32", gUint32)}){ const fs::path in = t.second; all.push_back({std::string("the conversion of ") + t.first, [in](const fs::path& f){ return convertArgs(in, f); }}); }

    for(const std::string kind : {"series", "tiles"}){
        const Kind k = makeKind(kind); const auto plan = [&]{ fs::remove_all(wd); must(planArgs(kind, wd, gIn)); }; const std::string of = " of a planned workdir (" + kind + ")";
        const auto finishes = [&](const std::string& what){ for(const Task& t : tasksOf(wd)){ const int rc = step(taskArgs(wd, t), &o); check(rc == 0, what + ": a task returns " + std::to_string(rc) + ": " + o); }
            const int rc = step(finishArgs(wd, true), &o); check(rc == 0 && same(k.ref, wd / "output.ims", &why), what + ": finish returns " + std::to_string(rc) + ": " + o + why); };
        // no part is there yet: refused, and nothing is touched
        // (link and linkparts look for the parts beside the output)
        plan(); copyTree(dir / "parts", wd / "parts"); const std::string before = listing(wd);
        for(const Command& c : all){ const int rc = step(c.args(wd / "output.ims"), &o); check(rc == 1 && has(o, "planned and not finished") && !has(o, "is gone") && listing(wd) == before, c.name + " to the output.ims" + of + " returns " + std::to_string(rc) + ": " + o); }
        // the single file itself, before and after the parts are there
        for(const Command& c : raw){ const int rc = step(c.args(wd / "output.ims.partial"), &o); check(rc == 1 && has(o, "planned and not finished") && listing(wd) == before, c.name + " to the output.ims.partial" + of + " returns " + std::to_string(rc) + ": " + o); }
        finishes("after the refused outputs" + of);
        copyTree(k.done, wd); copyTree(dir / "parts", wd / "parts"); const fs::path mine = gWork / "wd_single", file = wd / "output.ims.partial", link = gWork / "alias"; copyTree(k.done, mine); fs::remove(link); fs::create_directory_symlink(wd, link);
        std::vector<Command> single = raw; single.push_back({"finish of another single file", [&](const fs::path& f){ return finishArgs(mine, false, f); }}); single.push_back({"finish of the same single file", [&](const fs::path& f){ return finishArgs(wd, false, f); }});
        std::string bytes, now; readBytes(file, bytes); struct stat x{}, y{}; stat(file.string().c_str(), &x);
        for(const Command& c : single) for(const fs::path& folder : {wd, link}){ const int rc = step(c.args(folder / "output.ims.partial"), &o);
            check(rc == 1 && has(o, "holds the parts") && readBytes(file, now) && now == bytes && stat(file.string().c_str(), &y) == 0 && x.st_ino == y.st_ino, c.name + " to the output.ims.partial" + of + ", with its parts, returns " + std::to_string(rc) + ": " + o); }
        check(step(finishArgs(mine), &o) == 0 && same(k.ref, mine / "output.ims", &why), "the other single file's finish after that: " + o + why);
        // the parts were placed, and their file is gone: the error does not say that it holds them
        fs::remove(file); for(const Command& c : all){ const int rc = step(c.args(wd / "output.ims"), &o); check(rc == 1 && has(o, "is gone") && !has(o, "holds the parts") && !fs::exists(file) && !fs::exists(wd / "output.ims"), c.name + " to the output.ims" + of + " whose single file is gone returns " + std::to_string(rc) + ": " + o); }

        // what another program left or writes under the single file's name before the first part
        plan(); writeBytes(file, "another program's"); int rc = step(taskArgs(wd, tasksOf(wd)[0]), &o);
        check(rc == 1 && has(o, "not from a task") && readBytes(file, now) && now == "another program's", "the first task" + of + " with another program's file returns " + std::to_string(rc) + ": " + o);
        fs::remove(file); finishes("with that file deleted" + of);
        // seen before the record of the task that made it, as on a network file system
        plan(); fs::create_directories(wd / "mono"); writeBytes(file, ""); { Step a; a.start(taskArgs(wd, tasksOf(wd)[0])); usleep(700000); writeBytes(wd / "mono" / "mode.tmp", "link\n"); fs::rename(wd / "mono" / "mode.tmp", wd / "mono" / "claims.mode"); a.end(); check(a.rc == 0, "a first task" + of + " that sees another one's file before its record returns " + std::to_string(a.rc) + ": " + a.out); }
        finishes("after that" + of);
        // several first tasks at once
        for(int i = 0; i < 5; i++){ plan(); const std::vector<Task> t = tasksOf(wd); Step a[3]; for(int n = 0; n < 3; n++) a[n].start(taskArgs(wd, kind == "tiles" ? t[n % 2] : t[n])); for(Step& b : a){ b.end(); check(b.rc == 0, "one of three first tasks at once" + of + " returns " + std::to_string(b.rc) + ": " + b.out); } if(!i) finishes("after three first tasks at once" + of); }
#ifdef __linux__
        // the conversion began before the plan, and the first task comes while it writes
        fs::remove_all(wd); fs::create_directories(wd); reset(); { Step a; a.start(convertArgs(gIn, wd / "output.ims"), "rename:output.ims.partial:1:pause"); check(a.held(), "a conversion is not held before its rename: " + a.out);
          must(planArgs(kind, wd, gIn)); rc = step(taskArgs(wd, tasksOf(wd)[0]), &o); check(rc == 1 && has(o, "not from a task"), "the first task" + of + " while a conversion to its output.ims runs returns " + std::to_string(rc) + ": " + o);
          release(); a.end(); check(a.rc == 0 && same(conv, wd / "output.ims", &why), "the conversion that ran: " + a.out + why); }
        finishes("after a conversion that began before the plan" + of);
        // a first task that is killed before or after it makes the single file does not lock the others out
        for(const char* how : {"kill", "killafter"}){ plan(); check(step(taskArgs(wd, tasksOf(wd)[0]), &o, std::string("open:output.ims.partial:1:") + how) == 128 + SIGKILL, "a first task is killed"); finishes(std::string("after a first task that was killed (") + how + ")" + of); }
#endif
    }
    // the packs store has no single file: a planned workdir's output.ims is an output as any other
    fs::remove_all(wd); must(planArgs("packs", wd, gIn)); int rc = step(convertArgs(gIn, wd / "output.ims"), &o); check(rc == 0 && same(conv, wd / "output.ims", &why), "a conversion to a planned packs workdir's output.ims: " + o + why);
    // nor has a folder with another program's manifest.json
    for(const char* text : {"{\"timepoints\": 3}", "[1, 2]", "{\"kind\": 4, \"voxel\": 1}", "{\"name\": \"x\"}", "no JSON", ""}){ fs::remove_all(wd); fs::create_directories(wd); writeBytes(wd / "manifest.json", text);
        rc = step(convertArgs(gIn, wd / "output.ims"), &o); check(rc == 0, std::string("a conversion beside another manifest.json (") + text + "): " + o); }
}

int main(int argc, char** argv){
    if(argc > 1 && !std::strcmp(argv[1], "--step")){
        readHook(); if(getenv("HOOK_NOLOCKS")) piw::detail::engineProbe().noLocks = true;
        std::vector<char*> v; v.push_back(argv[0]); for(int i = 2; i < argc; i++) v.push_back(argv[i]);
        v.push_back(nullptr); return piw::runCli((int)v.size() - 1, v.data());
    }
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    if(argc < 3){ std::fprintf(stderr, "usage: %s <parallelimariswriter> <workdir> [part ...]\n", argv[0]); return 2; }
    unsetenv("PIW_STORE"); unsetenv("PIW_CLAIM"); unsetenv("PIW_CHUNK_BYTES");
    gSelf = fs::absolute(argv[0]).string(); gWork = fs::absolute(argv[2]); gIn = gWork / "in"; gFloat = gWork / "in_float32"; gUint32 = gWork / "in_uint32";
    fs::remove_all(gWork); writeInputs(gIn); writeInputs<float>(gFloat, "<f4"); writeInputs<uint32_t>(gUint32, "<u4");
    const std::vector<std::pair<std::string, void (*)()>> parts = {
#ifdef __linux__
        {"races", races}, {"late", late}, {"probe", probe},
#endif
        {"missing", missing}, {"inputs", inputs}, {"types", types}, {"packs", packs}, {"ended", ended}, {"outputs", outputs}, {"planned", planned}};
    for(const auto& p : parts){
        bool wanted = argc == 3; for(int i = 3; i < argc; i++) wanted = wanted || p.first == argv[i];
        if(!wanted) continue;
        const int f = gFail, c = gChecks; std::printf("[%s]\n", p.first.c_str()); p.second(); std::printf("[%s] %d checks, %d failed\n", p.first.c_str(), gChecks - c, gFail - f);
    }
    if(!gFail) fs::remove_all(gWork);
    std::printf("%s: %d checks, %d failed\n", gFail ? "FAILED" : "PASSED", gChecks, gFail);
    return gFail ? 1 : 0;
}
#endif
