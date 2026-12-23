// The cluster steps when something else happens meanwhile: "exit status 0" must mean "the file is complete and right".
//
//   races  : two finishes of one workdir, both stores: the second is held up at each of its opens of the file, and at its
//            rename, while the first runs to its end; and the second is killed after some of its writes while the first,
//            with --verify, is held up: with file locks, and without them (as on a file system that has none). Whatever
//            each of them returns, one that returns 0 left a right file, a finish afterwards ends with a right file, and
//            a second finish that is refused says so. A merge that is killed leaves nothing under the file's name.
//   inputs : an input that is written again after the plan: plan, its task (also when it is done already) and worker
//            refuse it, naming it; the other tasks run. Plans without the inputs' stamps (1.4.0's) work, also with plan
//            again. setup keeps a workdir's tiles from another setup's; the same setup again goes on.
//   types  : a zarr of another sample type or shape than the manifest's: every tile task fails and names both.
//   probe  : a duplicate of a finished task that is killed right after its first write leaves the file right; a file
//            system that takes O_DIRECT at open and refuses the writes; a blob that is missing can be written again.
//   packs  : finish --verify finds a changed byte of a pack; two runs of one task, one of them killed; a write of the
//            merge that fails, each in turn: never 0 with a wrong file.
//   ended  : finish of a finished workdir whose file is gone, or with another output: fails and names the file it wrote.
//   outputs: every command that writes a file refuses <workdir>/output.ims while that workdir's single file, which is
//            written under the same name, holds parts, and leaves it as it is; replaces a symbolic link and not what it
//            points to; and refuses a folder.
//
//   usage: finishTest <parallelimariswriter (not used)> <workdir> [part ...]
// The program runs itself for each step (piw::runCli), on Linux with a hook in the calls that touch files. Exit 0 = pass,
// 1 = fail, 77 = skipped (Windows: the single-file path is not supported there).
#ifdef _WIN32
#include <cstdio>
int main(){ std::printf("finishTest: skipped (the single-file cluster output is not supported on Windows)\n"); return 77; }
#else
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
// HOOK_DIR/go), kill (before the call), killafter, eio (the call fails; a read with ESTALE), einval (every O_DIRECT write fails). With a hook, an
// open with O_DIRECT works on a file system that has none (tmpfs) too: without it, but the program does not know.
#ifdef __linux__
#include <dlfcn.h>
namespace {
struct Hook { bool on = false; std::string call, part, action, dir; int nth = 0; std::atomic<int> seen{0}; };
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
enum { Go, Fail, KillAfter };
int reached(const char* call, const char* path, bool direct = false){
    Hook& h = hook();
    if(!h.on || h.call != call || !path || !std::strstr(path, h.part.c_str())) return Go;
    if(h.action == "einval") return direct ? Fail : Go;
    if(++h.seen != h.nth) return Go;
    if(h.action == "pause") pauseHere(h.dir);
    else if(h.action == "kill") kill(getpid(), SIGKILL);
    else if(h.action == "killafter") return KillAfter;
    else return Fail;
    return Go;
}
int reachedFd(const char* call, int fd){
    Hook& h = hook(); if(!h.on || h.call != call) return Go;
    char link[64], path[4096]; std::snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    const ssize_t n = readlink(link, path, sizeof path - 1); if(n < 0) return Go;
    path[n] = 0; return reached(call, path, (fd < 4096 && gDirect[fd]) || (fcntl(fd, F_GETFL) & O_DIRECT));
}
template<class R> R after(int what, R r){ if(what == KillAfter) kill(getpid(), SIGKILL); return r; }
}
extern "C" {
int hookOpen(const char* p, int flags, ...) __asm__("open");
int hookOpen(const char* p, int flags, ...){ va_list a; va_start(a, flags); const mode_t m = (flags & O_CREAT) ? va_arg(a, mode_t) : 0; va_end(a);
    static const auto f = next<int (*)(const char*, int, ...)>("open"); const int w = reached("open", p); return after(w, openAs(f, p, flags, m)); }
int hookOpen64(const char* p, int flags, ...) __asm__("open64");
int hookOpen64(const char* p, int flags, ...){ va_list a; va_start(a, flags); const mode_t m = (flags & O_CREAT) ? va_arg(a, mode_t) : 0; va_end(a);
    static const auto f = next<int (*)(const char*, int, ...)>("open64"); const int w = reached("open", p); return after(w, openAs(f, p, flags, m)); }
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
}
static void readHook(){
    const char* s = getenv("HOOK"); if(!s) return;
    Hook& h = hook(); const std::string t = s; size_t p = 0; std::vector<std::string> v;
    for(;;){ const size_t e = t.find(':', p); v.push_back(t.substr(p, e == std::string::npos ? e : e - p)); if(e == std::string::npos) break; p = e + 1; }
    if(v.size() != 4) _exit(98);
    h.call = v[0]; h.part = v[1]; h.nth = std::atoi(v[2].c_str()); h.action = v[3];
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
static fs::path gIn;   // A_t0, A_t1, A_t2
static void writeInputs(const fs::path& dir){ fs::create_directories(dir); for(int t = 0; t < 3; t++) writeZarr<uint16_t>(dir / ("A_t" + std::to_string(t) + ".zarr"), t, "<u2"); }
static Args planArgs(const std::string& kind, const fs::path& wd, const fs::path& in){
    Args a = {"plan", wd.string(), "-r", "zarr", "-F", in.string(), "-P", "A_", "-v", "0.1,0.1,0.3", "--start-time", "2024-05-06 07:08:09"};
    if(kind != "series"){ a.insert(a.end(), {"--tiles", "128,140,56", "--chunk-bytes", "65536", "--store", kind == "packs" ? "packs" : "mono"}); }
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
static Args finishArgs(const fs::path& wd, bool verify = false){ Args a = {"finish", wd.string(), (wd / "output.ims").string(), "--threads", "2"}; if(verify) a.push_back("--verify"); return a; }
static void changeManifest(const fs::path& wd, const std::function<void(nlohmann::ordered_json&)>& f){
    std::string b; readBytes(wd / "manifest.json", b); nlohmann::ordered_json j = nlohmann::ordered_json::parse(b); f(j); writeBytes(wd / "manifest.json", j.dump(1) + "\n"); }
static void dropStamps(const fs::path& wd){ changeManifest(wd, [](nlohmann::ordered_json& j){ j.erase("inputStamps"); }); }
// A workdir of each kind with every task done, and its file.
struct Kind { std::string name; fs::path done, ref; };
static Kind makeKind(const std::string& name){
    Kind k{name, gWork / ("done_" + name), gWork / ("ref_" + name + ".ims")};
    must(planArgs(name, k.done, gIn)); for(const Task& t : tasksOf(k.done)) must(taskArgs(k.done, t));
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
static void races(){
    for(const std::string& name : {std::string("series"), std::string("tiles"), std::string("packs")}){
        const Kind k = makeKind(name); int held = 0;
        for(bool locks : {true, false}){
            if(name == "tiles" && !locks) continue;   // as the series'
            for(int n = 1; n <= 12; n++){ const int before = held; raceCase(k, "the second held at open " + std::to_string(n), "open:output.ims:" + std::to_string(n) + ":pause", false, locks, held); if(held == before) break; }
            raceCase(k, "the second held at its rename", "rename:output.ims:1:pause", true, locks, held);
            bool r = true; int points = 0;
            for(int w : {1, 8}) if(locks) killCase(k, "rename:output.ims:1:pause", w, true, r);
            for(int n = 1; n <= 12 && !locks; n++){ killCase(k, "open:output.ims:" + std::to_string(n) + ":pause", n % 2 ? 1 : 8, false, r); if(!r) break; points++; }
            check(locks || points >= 3, name + ": the first finish was held at " + std::to_string(points) + " opens only");
        }
        check(held >= 4, name + ": the second finish was held at " + std::to_string(held) + " points only");
        // killed alone: nothing under the file's name, and it can run again
        for(int w : {1, 5, 20}){ const fs::path wd = gWork / "wd"; copyTree(k.done, wd);
            const int rc = step(finishArgs(wd), nullptr, "pwrite:output.ims:" + std::to_string(w) + ":kill"); std::string why;
            if(rc) check(!fs::exists(wd / "output.ims"), name + ": killed at write " + std::to_string(w) + ", it leaves an output.ims");
            check(step(finishArgs(wd)) == 0 && same(k.ref, wd / "output.ims", &why), name + ": killed at write " + std::to_string(w) + ", then again: " + why); }
    }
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
    std::string b; readBytes(idx, b); std::memcpy(&offset, b.data() + 24, 8); std::memcpy(&size, b.data() + 32, 8); return b; }
static void missing(){
    for(const std::string& name : {std::string("series"), std::string("tiles")}){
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
          rewrite(in3 / "A_t0.zarr", 8); release(); a.end(); check(a.rc == 1 && has(a.out, "A_t0.zarr") && has(a.out, "changed"), name + ": a task whose input was changed while it read returns " + std::to_string(a.rc) + ": " + a.out); }
#endif
        // changed after its task: the task that is done says so too
        rewrite(in / "A_t0.zarr", 6); rc = step(taskArgs(wd, all[0]), &o); check(rc == 1 && has(o, "A_t0.zarr"), name + ": a done task whose input was changed returns " + std::to_string(rc) + ": " + o);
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
static void packs(){
    const Kind k = makeKind("packs"); const fs::path wd = gWork / "wd", out = wd / "output.ims"; std::string o, why;
    copyTree(k.done, wd); int rc = step(finishArgs(wd, true), &o); check(rc == 0 && has(o, "--verify") && same(k.ref, out, &why), "packs: finish --verify: " + o + why);
    for(const char* cmd : {"finish", "monitor"}){
        copyTree(k.done, wd); fs::path pack; for(const auto& e : fs::directory_iterator(wd / "chunks")) if(e.path().extension() == ".pack" && (pack.empty() || e.path() < pack)) pack = e.path();
        std::string b; readBytes(pack, b); b[b.size() / 3] ^= 0x10; writeBytes(pack, b);
        rc = step({cmd, wd.string(), out.string(), "--verify", "--threads", "2"}, &o); check(rc == 1 && has(o, "--verify: ") && !fs::exists(out), std::string("packs: ") + cmd + " --verify with a changed byte in a pack returns " + std::to_string(rc) + ": " + o);
    }
#ifdef __linux__
    // two runs of one task: the first is held before it renames its pack, the second is killed as it begins to write
    fs::remove_all(wd); must(planArgs("packs", wd, gIn)); const std::vector<Task> all = tasksOf(wd); reset();
    Step a, b; a.start(taskArgs(wd, all[0]), "rename:.pack.tmp:1:pause"); check(a.held(), "packs: the first run of a task is held");
    b.start(taskArgs(wd, all[0]), "fopen:.pack.tmp:1:killafter"); check(b.end() == 128 + SIGKILL, "packs: the second run is killed"); release(); check(a.end() == 0, "packs: the first run of the task: " + a.out);
    reset(); for(const Task& t : all){ rc = step(taskArgs(wd, t), &o); check(rc == 0, "packs: after two runs of one task, a task: " + o); }
    rc = step(finishArgs(wd), &o); check(rc == 0 && same(k.ref, out, &why), "packs: two runs of one task: finish returns " + std::to_string(rc) + ": " + o + why);
    int left = 0; for(const auto& e : fs::directory_iterator(wd / "chunks")) if(has(e.path().filename().string(), ".tmp")) left++;
    check(left == 0, "packs: finish leaves " + std::to_string(left) + " temporary files");
    // each write of the merge fails once
    int failed = 0;
    for(int n = 1; n <= 400; n++){ copyTree(k.done, wd); const bool sparse = n > 40 && n % 16; if(sparse) continue;
        rc = step(finishArgs(wd), &o, "pwrite:output.ims:" + std::to_string(n) + ":eio"); if(rc) failed++;
        check(rc ? !fs::exists(out) : same(k.ref, out, &why), "packs: write " + std::to_string(n) + " of the merge failed: exit status " + std::to_string(rc) + ", the file: " + why);
        if(rc == 0 && n > 40) break; }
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
    // HDF5 locks the files it opens when this tells it to: not against the finish's own lock
    for(const std::string& name : {std::string("series"), std::string("tiles"), std::string("packs")}){ const Kind q = makeKind(name);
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
    const std::vector<Command> commands = {
        {"finish of the packs store", [&](const fs::path& f){ return Args{"finish", pk.string(), f.string()}; }},
        {"monitor of the packs store", [&](const fs::path& f){ return Args{"monitor", pk.string(), f.string()}; }},
        {"combineone", [&](const fs::path& f){ return Args{"combineone", pk.string(), "0", "0", f.string()}; }},
        {"link", [&](const fs::path& f){ return Args{"link", pk.string(), f.string(), "parts"}; }},
        {"linkparts", [&](const fs::path& f){ return Args{"linkparts", pk.string(), f.string(), "parts"}; }},
        {"the conversion", [&](const fs::path& f){ const std::string p = f.parent_path().string(), s = f.stem().string(); return Args{"-r", "zarr", "-F", gIn.string(), "-P", "A_", "-o", p.empty() ? "." : p, "-n", s}; }},
        {"finish of the single file", [&](const fs::path& f){ return Args{"finish", (gWork / "wd_single").string(), f.string()}; }},
    };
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

int main(int argc, char** argv){
    if(argc > 1 && !std::strcmp(argv[1], "--step")){
        readHook(); if(getenv("HOOK_NOLOCKS")) piw::detail::engineProbe().noLocks = true;
        std::vector<char*> v; v.push_back(argv[0]); for(int i = 2; i < argc; i++) v.push_back(argv[i]);
        v.push_back(nullptr); return piw::runCli((int)v.size() - 1, v.data());
    }
    std::setvbuf(stdout, nullptr, _IONBF, 0);
    if(argc < 3){ std::fprintf(stderr, "usage: %s <parallelimariswriter> <workdir> [part ...]\n", argv[0]); return 2; }
    unsetenv("PIW_STORE"); unsetenv("PIW_CLAIM"); unsetenv("PIW_CHUNK_BYTES");
    gSelf = fs::absolute(argv[0]).string(); gWork = fs::absolute(argv[2]); gIn = gWork / "in"; fs::remove_all(gWork); writeInputs(gIn);
    const std::vector<std::pair<std::string, void (*)()>> parts = {
#ifdef __linux__
        {"races", races}, {"probe", probe},
#endif
        {"missing", missing}, {"inputs", inputs}, {"types", types}, {"packs", packs}, {"ended", ended}, {"outputs", outputs}};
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
