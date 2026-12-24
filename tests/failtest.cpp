// Failure test: a conversion whose output cannot be written must end with an error, not hang.
//
// ImarisWriter writes the .ims in its own threads, and an error there used to be dropped: the
// converter then waited forever (or wrote an incomplete file and exited 0). This runs the shipped
// executable on generated inputs whose output cannot be written, and checks that it exits with
// code 1 and an "ERROR: ... write ..." message within 30 s (a run still going then is killed and
// counted as a hang; PIW_FAILTEST_TIMEOUT=<seconds> changes the limit, e.g. for a sanitizer build):
//   1. a file-size limit (RLIMIT_FSIZE, SIGXFSZ ignored, so write() fails with EFBIG) of 8 MB, far
//      below the output of an incompressible 40 MB volume (random uint16 in an uncompressed Zarr);
//      also with -C 64,64,64 (block processing) and with two timepoints, and once with SIGXFSZ at its
//      default (as under a shell's ulimit -f): the executable ignores it itself.
//   2. a limit one byte below the size of the complete file, single-threaded (then every run writes
//      the same layout): the last write fails, which may be the flush when the file is closed; with the direct
//      engine it is in the chunk indexes, behind the chunks. Also with ImarisWriter (PIW_ENGINE=iw).
//   3. the output file name is taken by a directory, so the file cannot get its name.
// After each of these, the output folder holds neither output.ims nor output.ims.partial (the file
// is written under the second name and renamed only when complete).
//   4. a conversion killed with SIGKILL while it writes leaves no output.ims (only output.ims.partial),
//      and leaves an existing complete output.ims as it was; the next run replaces both.
//      The next run writes a new file, not into the leftover one: the kernel may hold a write error for that.
//   5. a full disk that is told only after the write: at the close, or after it (tests/failshim.cpp and
//      failshim_macos.cpp play the kernel; PIW_FAILTEST_SHIM is the library's path), with each writer; and 2 and 5 for float32 and uint32. No file is left either.
//   6. the same for every file of the cluster steps (macOS: of the packs store; the single file needs hard links, which
//      its SMB mounts do not have), and the same step again on what a killed run left, whose error nobody was told: it succeeds.
// Then the same inputs convert without a limit: exit code 0, and level 0 equals the input.
// POSIX only (fork/exec and setrlimit); not built on Windows.
//   usage: failTest <path-to-parallelimariswriter> [workdir]
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>
#include <filesystem>

#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

#include "zarr.h"                // cpp-zarr
#include "parallelwritezarr.h"
#include "filesizelimit.h"
#include "imsutil.h"             // .ims decoding (HDF5 + lz4)

extern char** environ;

namespace fs = std::filesystem;

static const uint64_t X = 512, Y = 512, Z = 80;           // 40 MiB of uint16
static const rlim_t kLimit = 8ull << 20;                  // file-size limit of case 1
static double gTimeout = 30;                              // seconds a run may take
static bool gIgnoreXfsz = true;                           // the child starts with SIGXFSZ ignored (else default)

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    if(!ok){ std::printf("  FAIL: %s\n", what.c_str()); ++gFailures; }
}

// Random (incompressible) voxels; xorshift64 so every platform writes the same data.
static std::vector<uint16_t> makeVolume(uint64_t seed){
    std::vector<uint16_t> v(X*Y*Z);
    uint64_t s = 0x9E3779B97F4A7C15ull * (seed + 1);
    for(auto& e : v){ s ^= s << 13; s ^= s >> 7; s ^= s << 17; e = (uint16_t)(s >> 24); }
    return v;
}

// <dir>/<name>.zarr: F order, uncompressed 128x128x64 chunks.
template<class T> static bool writeZarr(const fs::path& dir, const std::string& name, const std::vector<T>& v, const char* dtype = "<u2"){
    fs::create_directories(dir);
    std::vector<uint64_t> shape = {X, Y, Z}, chunks = {128, 128, 64};
    zarr Zw;
    Zw.set_fileName((dir/(name + ".zarr")).string());
    Zw.set_cname("none"); Zw.set_order("F");
    Zw.set_chunks(chunks); Zw.set_dimension_separator("."); Zw.set_dtype(dtype); Zw.set_shape(shape);
    Zw.write_zarray();
    Zw.set_chunkInfo({0, 0, 0}, shape);
    if(parallelWriteZarr(Zw, (void*)v.data(), {0, 0, 0}, shape, shape, 8*sizeof(T), false, false, false)){
        std::printf("  FAIL: Zarr write of %s failed: %s\n", name.c_str(), Zw.get_errString().c_str());
        return false;
    }
    return true;
}

// C stdio, not iostreams: on macOS this binary binds part of the C++ runtime to the copy bundled (and
// exported) by libcppZarr, and iostream calls that mix the two copies abort.
static std::string readText(const fs::path& p){
    std::string b;
    FILE* f = std::fopen(p.string().c_str(), "rb");
    if(!f) return b;
    char buf[1 << 16]; size_t n;
    while((n = std::fread(buf, 1, sizeof buf, f)) > 0) b.append(buf, n);
    std::fclose(f);
    return b;
}

struct RunResult {
    int exitCode = -1;      // exit code, or -1 if killed by a signal or by the timeout
    int signal = 0;         // the signal that ended it
    bool timedOut = false;  // still running after gTimeout seconds (killed)
    double seconds = 0;
    std::string output;     // stdout + stderr
};

// Runs <exe> <args> with its output in <log>; fsizeLimit > 0 sets RLIMIT_FSIZE for it (and makes it
// ignore SIGXFSZ), threads > 0 sets OMP_NUM_THREADS. Everything the child needs is prepared before
// fork(), because this process has threads (OpenMP) and the child may only make system calls.
static RunResult run(const std::string& exe, const std::vector<std::string>& args, const fs::path& log,
                     rlim_t fsizeLimit, int threads){
    std::vector<std::string> argStore = {exe};
    argStore.insert(argStore.end(), args.begin(), args.end());
    std::vector<char*> argv;
    for(auto& a : argStore) argv.push_back(const_cast<char*>(a.c_str()));
    argv.push_back(nullptr);
    std::vector<std::string> envStore;
    for(char** e = environ; *e; ++e)
        if(threads <= 0 || std::strncmp(*e, "OMP_NUM_THREADS=", 16) != 0) envStore.push_back(*e);
    if(threads > 0) envStore.push_back("OMP_NUM_THREADS=" + std::to_string(threads));
    std::vector<char*> envp;
    for(auto& e : envStore) envp.push_back(const_cast<char*>(e.c_str()));
    envp.push_back(nullptr);
    const std::string logName = log.string();

    std::string cmd;
    for(auto& a : argStore) cmd += (cmd.empty() ? "" : " ") + a;
    std::printf("  $ %s%s%s\n", fsizeLimit ? ("(file-size limit " + std::to_string(fsizeLimit) + " bytes) ").c_str() : "",
                threads > 0 ? ("OMP_NUM_THREADS=" + std::to_string(threads) + " ").c_str() : "", cmd.c_str());
    std::fflush(stdout);

    RunResult r;
    const auto t0 = std::chrono::steady_clock::now();
    pid_t pid = fork();
    if(pid < 0){ check(false, std::string("fork failed: ") + std::strerror(errno)); return r; }
    if(pid == 0){
#ifdef __linux__
        prctl(PR_SET_PDEATHSIG, SIGKILL);   // never outlive the test (if ctest kills it)
#endif
        int fd = open(logName.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if(fd >= 0){ dup2(fd, 1); dup2(fd, 2); close(fd); }
        if(fsizeLimit){
            signal(SIGXFSZ, gIgnoreXfsz ? SIG_IGN : SIG_DFL);
            struct rlimit rl;
            if(getrlimit(RLIMIT_FSIZE, &rl) == 0){
                rl.rlim_cur = fsizeLimit;
                setrlimit(RLIMIT_FSIZE, &rl);
            }
        }
        execve(argv[0], argv.data(), envp.data());
        _exit(127);
    }
    int status = 0;
    for(;;){
        pid_t w = waitpid(pid, &status, WNOHANG);
        if(w == pid) break;
        if(w < 0 && errno != EINTR){ check(false, std::string("waitpid failed: ") + std::strerror(errno)); return r; }
        if(std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() > gTimeout){
            kill(pid, SIGKILL);
            waitpid(pid, &status, 0);
            r.timedOut = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    r.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    if(!r.timedOut && WIFEXITED(status)) r.exitCode = WEXITSTATUS(status);
    else if(WIFSIGNALED(status)) r.signal = WTERMSIG(status);
    r.output = readText(log);
    return r;
}

// The output's last lines that are not progress lines.
static std::string tail(const std::string& output){
    std::vector<std::string> lines;
    for(size_t b = 0; b < output.size();){
        size_t e = output.find('\n', b);
        if(e == std::string::npos) e = output.size();
        const std::string l = output.substr(b, e - b);
        if(l.rfind("Progress", 0) != 0) lines.push_back(l);
        b = e + 1;
    }
    std::string t;
    for(size_t i = lines.size() > 3 ? lines.size() - 3 : 0; i < lines.size(); i++) t += "    | " + lines[i] + "\n";
    return t;
}

static std::string lower(std::string s){
    for(auto& c : s) c = (char)std::tolower((unsigned char)c);
    return s;
}

static std::vector<std::string> convertArgs(const fs::path& in, const fs::path& out, const std::vector<std::string>& extra){
    std::vector<std::string> a = {"-r", "zarr", "-P", "CamA", "-F", in.string(), "-o", out.string(), "-v", "1,1,1"};
    a.insert(a.end(), extra.begin(), extra.end());
    return a;
}

// Runs <exe> <args> (output in <log>) and kills it with SIGKILL as soon as <watch> exists. Returns false
// when the run ended before <watch> appeared.
static bool runAndKill(const std::string& exe, const std::vector<std::string>& args, const fs::path& log, const fs::path& watch,
                       int threads){
    std::vector<std::string> argStore = {exe};
    argStore.insert(argStore.end(), args.begin(), args.end());
    std::vector<char*> argv;
    for(auto& a : argStore) argv.push_back(const_cast<char*>(a.c_str()));
    argv.push_back(nullptr);
    std::vector<std::string> envStore;
    for(char** e = environ; *e; ++e) if(std::strncmp(*e, "OMP_NUM_THREADS=", 16) != 0) envStore.push_back(*e);
    envStore.push_back("OMP_NUM_THREADS=" + std::to_string(threads));
    std::vector<char*> envp;
    for(auto& e : envStore) envp.push_back(const_cast<char*>(e.c_str()));
    envp.push_back(nullptr);
    const std::string logName = log.string();
    std::printf("  $ (killed once %s exists) %s ...\n", watch.filename().string().c_str(), exe.c_str());
    std::fflush(stdout);
    pid_t pid = fork();
    if(pid < 0){ check(false, std::string("fork failed: ") + std::strerror(errno)); return false; }
    if(pid == 0){
#ifdef __linux__
        prctl(PR_SET_PDEATHSIG, SIGKILL);
#endif
        int fd = open(logName.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if(fd >= 0){ dup2(fd, 1); dup2(fd, 2); close(fd); }
        execve(argv[0], argv.data(), envp.data());
        _exit(127);
    }
    const auto t0 = std::chrono::steady_clock::now();
    int status = 0;
    bool killed = false;
    for(;;){
        if(waitpid(pid, &status, WNOHANG) == pid) break;
        std::error_code ec;
        if(fs::exists(watch, ec) || std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count() > gTimeout){
            kill(pid, SIGKILL);
            waitpid(pid, &status, 0);
            killed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return killed && WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL;
}

// Neither <out>/output.ims nor <out>/output.ims.partial.
static void expectNoOutput(const fs::path& out){
    check(!fs::exists(out/"output.ims"), "output.ims was left in " + out.string());
    check(!fs::exists(out/"output.ims.partial"), "output.ims.partial was left in " + out.string());
}

// A run that cannot write its output: it must exit 1 with an error that says so, within gTimeout.
static void expectWriteFailure(const std::string& what, const std::string& exe, const fs::path& in,
                               const fs::path& out, const std::vector<std::string>& extra,
                               rlim_t fsizeLimit, int threads){
    std::printf("[%s]\n", what.c_str());
    if(fsizeLimit && !canLimitFileSize(in.parent_path(), what)) return;
    const int before = gFailures;
    RunResult r = run(exe, convertArgs(in, out, extra), out.string() + ".log", fsizeLimit, threads);
    if(r.timedOut) check(false, "still running after " + std::to_string((int)gTimeout) + " s (a hang): killed");
    else if(r.signal) check(false, "killed by signal " + std::to_string(r.signal) + " after " + std::to_string(r.seconds) + " s");
    else check(r.exitCode == 1, "exit code " + std::to_string(r.exitCode) + ", expected 1");
    const std::string o = lower(r.output);
    check(o.find("error:") != std::string::npos && o.find("write") != std::string::npos,
          "no \"ERROR: ... write ...\" message in the output");
    // HDF5 says so on exit when it could not close a file
    check(r.output.find("infinite loop") == std::string::npos, "HDF5 kept the failed file open");
    if(fs::is_directory(out/"output.ims")) check(!fs::exists(out/"output.ims.partial"), "output.ims.partial was left");
    else expectNoOutput(out);
    std::printf("  exit %d after %.1f s\n%s", r.exitCode, r.seconds, tail(r.output).c_str());
    if(gFailures == before) std::printf("  OK\n");
}

// A run without a limit: exit 0 and (one timepoint) level 0 equal to the input. Returns the file size.
template<class T = uint16_t> static uintmax_t expectSuccess(const std::string& what, const std::string& exe, const fs::path& in,
                               const fs::path& out, const std::vector<std::string>& extra, int threads,
                               const std::vector<const std::vector<T>*>& inputs){
    std::printf("[%s]\n", what.c_str());
    const int before = gFailures;
    fs::remove_all(out); fs::create_directories(out);
    RunResult r = run(exe, convertArgs(in, out, extra), out.string() + ".log", 0, threads);
    check(r.exitCode == 0, "exit code " + std::to_string(r.exitCode) + (r.timedOut ? " (hang: killed)" : "") +
                           (r.signal ? " (signal " + std::to_string(r.signal) + ")" : "") + ", expected 0");
    const fs::path ims = out/"output.ims";
    uintmax_t size = 0;
    if(r.exitCode == 0 && fs::exists(ims)){
        size = fs::file_size(ims);
        for(size_t t = 0; t < inputs.size(); t++){
            ImsVolumeInfo info;
            std::vector<uint8_t> got = imsReadVolume(ims, 0, (int)t, 0, info);
            check(got.size() == inputs[t]->size()*sizeof(T) && std::memcmp(got.data(), inputs[t]->data(), got.size()) == 0,
                  "timepoint " + std::to_string(t) + ": level 0 differs from the input" +
                  (info.error.empty() ? "" : " (" + info.error + ")"));
        }
    }
    else std::printf("%s", tail(r.output).c_str());
    std::printf("  exit %d after %.1f s, %llu bytes\n", r.exitCode, r.seconds, (unsigned long long)size);
    if(gFailures == before) std::printf("  OK\n");
    return size;
}

// While it lives, the programs that are started lose a write (tests/failshim.cpp, failshim_macos.cpp).
#ifdef __APPLE__
static const char* const kPreload = "DYLD_INSERT_LIBRARIES";
#else
static const char* const kPreload = "LD_PRELOAD";
#endif
struct Shim {
    Shim(const std::string& library, const std::string& fault, const std::string& smb){
        setenv("PIW_FAILSHIM", fault.c_str(), 1);
        if(!smb.empty()) setenv("PIW_FAILSHIM_SMB", smb.c_str(), 1);
        setenv(kPreload, library.c_str(), 1);   // (this process has started)
    }
    ~Shim(){ unsetenv(kPreload); unsetenv("PIW_FAILSHIM"); unsetenv("PIW_FAILSHIM_SMB"); }
};

// 2 and 5 for another sample type (dtype: the Zarr's name of it), with each writer: the limit one byte below the complete
// file, and the faults of the disk. PIW_ENGINE is left set.
struct Fault { const char* writer; const char* fault; const char* smb; };
template<class T> static void otherType(const std::string& name, const char* dtype, const std::string& exe, const std::string& shim,
                                        const std::vector<uint16_t>& v0, const std::vector<Fault>& faults, const fs::path& work){
    const std::vector<T> v(v0.begin(), v0.end());
    const fs::path in = work/("in_" + name);
    if(!writeZarr(in, "CamA_t0000", v, dtype)){ ++gFailures; return; }
    for(const char* writer : {"", "iw"}){
        setenv("PIW_ENGINE", writer, 1);
        const std::string what = ", one thread, " + name + (*writer ? ", ImarisWriter" : "");
        const uintmax_t full = expectSuccess<T>("no limit" + what, exe, in, work/("out_full_" + name), {}, 1, {&v});
        if(full > 1) expectWriteFailure("file-size limit of the complete size - 1" + what, exe, in, work/("out_short_" + name), {}, (rlim_t)(full - 1), 1);
    }
    for(const Fault& f : faults){
        setenv("PIW_ENGINE", f.writer, 1);
        const Shim on(shim, std::string(f.fault) + ":.ims.partial", f.smb);
        expectWriteFailure(std::string("full disk told late, or a file that cannot be asked about, ") + f.fault + (*f.smb ? ", as on SMB" : "") + ", " + name + (*f.writer ? ", ImarisWriter" : ""),
                           exe, in, work/("out_late_" + name), {}, 0, 0);
    }
}

// 6. The cluster steps. Each file they write is asked about; each question has a case here. lost: the step fails and says
// why. again: the same step on the file that is there, with an error of an earlier run that nobody was told: it succeeds.
static void clusterSteps(const std::string& exe, const std::string& shim, const fs::path& in, const fs::path& work){
    int steps = 0;
    const auto step = [&](const std::string& what, const std::vector<std::string>& args, const std::string& fault, const std::string& smb, bool fails, const char* why = "No space left on device"){
        std::printf("[%s%s%s%s]\n", what.c_str(), fault.empty() ? "" : ", ", fault.c_str(), smb.empty() ? "" : ", as on SMB");
        const int before = gFailures;
        const fs::path log = work/("step" + std::to_string(++steps) + ".log");
        RunResult r;
        if(fault.empty()) r = run(exe, args, log, 0, 2);
        else { const Shim on(shim, fault, smb); r = run(exe, args, log, 0, 2); }
        check(r.exitCode == (fails ? 1 : 0), "exit code " + std::to_string(r.exitCode) + ", expected " + (fails ? "1" : "0"));
        if(fails) check(lower(r.output).find("error:") != std::string::npos && r.output.find(why) != std::string::npos,
                        std::string("no \"ERROR: ... ") + why + "\" message in the output");
        if(gFailures == before) std::printf("  OK\n");
        else std::printf("%s", tail(r.output).c_str());
    };
    const auto lost = [&](const std::string& what, const std::vector<std::string>& args, const std::string& fault, const std::string& smb){
        step(what, args, fault, "", true);
#ifdef __linux__
        step(what, args, fault, smb, true);   // (macOS: no pause, the error is there at once)
#else
        (void)smb;
#endif
    };
    const auto again = [&](const std::string& what, const std::vector<std::string>& args, const std::string& name){
        step(what + " again", args, "old:1:" + name, "", false);
    };
    const auto leave = [](const fs::path& file){   // what a killed run left
        FILE* f = std::fopen(file.c_str(), "wb");
        check(f && std::fputs("left", f) >= 0 && std::fclose(f) == 0, "cannot write " + file.string());
    };
    const auto plan = [&](const fs::path& wd, const std::vector<std::string>& more){
        std::vector<std::string> a = {"plan", wd.string(), "-r", "zarr", "-F", in.string(), "-P", "CamA", "-v", "1,1,1"};
        a.insert(a.end(), more.begin(), more.end());
        return a;
    };
    const auto task = [](const fs::path& wd, const std::string& stage, const std::string& index = "0"){ return std::vector<std::string>{"task", wd.string(), stage, index}; };
    const auto finish = [](const fs::path& wd, const fs::path& out){ return std::vector<std::string>{"finish", wd.string(), out.string()}; };
    // The other tasks of a tile plan, as the plan lists them ("  stage level0: 6 tasks: ...").
    const auto others = [&](const fs::path& wd){
        const RunResult r = run(exe, {"status", wd.string()}, work/"status.log", 0, 2);
        for(size_t at = 0; (at = r.output.find("stage ", at)) != std::string::npos;){
            char stage[32]; int done = 0, all = 0;
            if(std::sscanf(r.output.c_str() + at, "stage %31[a-z0-9]: %d of %d", stage, &done, &all) == 3)
                for(int i = 0; i < all; i++) check(run(exe, {"task", wd.string(), stage, std::to_string(i)}, work/"task.log", 0, 2).exitCode == 0,
                                                    std::string("task ") + stage + " " + std::to_string(i));
            at += 6;
        }
    };
    const std::vector<std::string> packs = {"--tiles", "512,512,128", "--store", "packs"};
    const fs::path wdp = work/"wd_packs", outp = work/"packs.ims";
    lost("packs: the manifest", plan(wdp, packs), "late:1:manifest.json.tmp", "10");             // writeFileAtomic
    step("packs: the manifest", plan(wdp, packs), "", "", false);
    lost("packs: a tile's chunks", task(wdp, "level0"), "late:1:.pack.tmp", "10");                // storePack
    step("packs: a tile's chunks that cannot be asked about", task(wdp, "level0"), "refuse:1:.pack.tmp", "", true, "Too many open files");
    step("packs: a tile's chunks", task(wdp, "level0"), "", "", false);
    others(wdp);
    lost("packs: the output", finish(wdp, outp), "late:1:packs.ims", "60");                       // Output::finish
    check(!fs::exists(outp), "the output of a failed finish was left");
    leave(outp); leave(outp.string() + ".partial");
    again("packs: the output", finish(wdp, outp), "packs.ims");
    step("verify", {"verify", outp.string()}, "", "", false);
#ifdef __APPLE__
    step("verify of a file that lost a write", {"verify", outp.string()}, "old:1:packs.ims", "", true);
#endif

#ifdef __linux__
    const std::vector<std::string> mono = {"--tiles", "256,512,128", "--store", "mono"};
    const fs::path wd = work/"wd_mono", out = wd/"mono.ims";
    step("single file: plan", plan(wd, mono), "", "", false);
    lost("single file: the claims' mode", task(wd, "level0"), "late:1:/mono/tmp/mode.", "10");         // MonoClaims::open
    lost("single file: a tile's chunks", task(wd, "level0"), "sync:1:output.ims.partial", "10");       // syncFd
    lost("single file: a tile's index", task(wd, "level0"), "sync:1:.idx.tmp.", "10");                 // mono_write_atomic
    again("single file: a tile's chunks", task(wd, "level0"), "output.ims.partial");
    lost("single file: a claim", task(wd, "level0", "1"), "write:1:/mono/tmp/", "10");                 // appendLink
    others(wd);
    lost("single file: the structure", finish(wd, out), "sync:1:output.ims.partial", "10");            // pvClose
    again("single file: the structure", finish(wd, out), "output.ims.partial");

    // The journal of the fcntl claims. A claim that failed is in it, and the next run finds it there and writes nothing:
    // a workdir for each case.
    setenv("PIW_CLAIM", "fcntl", 1);
    for(const char* smb : {"", "10"}){
        const fs::path wdj = work/(std::string("wd_journal") + smb);
        step("single file, fcntl claims: plan", plan(wdj, mono), "", "", false);
        step("single file, fcntl claims: the journal", task(wdj, "level0"), "sync:1:claims.journal", smb, true);   // syncFd
        // the other tile's claim: an error of the journal from before, or one that is there when it gets the lock
        if(*smb) again("single file, fcntl claims: another tile's claim in the journal", task(wdj, "level0", "1"), "claims.journal");
        else step("single file, fcntl claims: another task's error at the lock", task(wdj, "level0", "1"), "lock:1:claims.journal", "", false);
    }
    unsetenv("PIW_CLAIM");
    const fs::path wds = work/"wd_series";
    step("series: plan", plan(wds, {}), "", "", false);
    lost("series: the layout", task(wds, "convert"), "sync:1:/tmp/layout.", "10");                  // checkLayout
    lost("series: the data", task(wds, "convert"), "sync:1:output.ims.partial", "10");              // finishPart
    step("series: task", task(wds, "convert"), "", "", false);
    step("series: finish", {"finish", wds.string(), (wds/"series.ims").string(), "--verify"}, "", "", false);
    step("verify", {"verify", out.string()}, "", "", false);
#endif
}

int main(int argc, char** argv){
    if(argc < 2){ std::fprintf(stderr, "usage: %s <parallelimariswriter> [workdir]\n", argv[0]); return 2; }
    const std::string exe = fs::absolute(argv[1]).string();
    const fs::path work = (argc > 2) ? fs::path(argv[2]) : fs::temp_directory_path()/"piw_failtest";
    if(const char* t = std::getenv("PIW_FAILTEST_TIMEOUT")) if(std::atof(t) > 0) gTimeout = std::atof(t);
    fs::remove_all(work); fs::create_directories(work);

    const fs::path one = work/"in_one", two = work/"in_two";
    const std::vector<uint16_t> v0 = makeVolume(0), v1 = makeVolume(1);
    if(!writeZarr(one, "CamA_t0000", v0) || !writeZarr(two, "CamA_t0000", v0) || !writeZarr(two, "CamA_t0001", v1))
        return 1;

    // 1. file-size limit far below the output
    expectWriteFailure("8 MB file-size limit", exe, one, work/"out_limit", {}, kLimit, 0);
    expectWriteFailure("8 MB file-size limit, -C 64,64,64", exe, one, work/"out_limit_C", {"-C", "64,64,64"}, kLimit, 0);
    expectWriteFailure("8 MB file-size limit, two timepoints", exe, two, work/"out_limit_2t", {}, kLimit, 0);
    gIgnoreXfsz = false;
    expectWriteFailure("8 MB file-size limit, SIGXFSZ at its default", exe, one, work/"out_limit_sig", {}, kLimit, 0);
    gIgnoreXfsz = true;

    // 2. limit one byte below the complete file; one thread, so that ImarisWriter writes the same layout twice
    {
        const char* set = std::getenv("PIW_ENGINE");
        const std::string engine = set ? set : "";
        const uintmax_t direct = expectSuccess("no limit, one thread", exe, one, work/"out_full1", {}, 1, {&v0});
        if(direct > 1)
            expectWriteFailure("file-size limit of the complete size - 1, one thread", exe, one, work/"out_short",
                               {}, (rlim_t)(direct - 1), 1);
        setenv("PIW_ENGINE", "iw", 1);
        const uintmax_t full = expectSuccess("no limit, one thread, ImarisWriter", exe, one, work/"out_full1_iw", {}, 1, {&v0});
        if(full > 1)
            expectWriteFailure("file-size limit of the complete size - 1, one thread, ImarisWriter", exe, one, work/"out_short_iw",
                               {}, (rlim_t)(full - 1), 1);
        if(set) setenv("PIW_ENGINE", engine.c_str(), 1);
        else unsetenv("PIW_ENGINE");
    }

    // 3. the output file name is taken by a directory
    {
        const fs::path out = work/"out_isdir";
        fs::create_directories(out/"output.ims");
        expectWriteFailure("output.ims is a directory", exe, one, out, {}, 0, 0);
    }

    // 4. killed with SIGKILL while it writes: no output.ims; an earlier complete one is left as it was
    for(const char* writer : {"", "iw"}){
        const char* set = std::getenv("PIW_ENGINE");
        const std::string engine = set ? set : "";
        setenv("PIW_ENGINE", writer, 1);
        std::printf("[SIGKILL while writing%s]\n", *writer ? ", ImarisWriter" : "");
        const int before = gFailures;
        const fs::path out = work/"out_killed";
        fs::remove_all(out); fs::create_directories(out);
        const fs::path ims = out/"output.ims", partial = out/"output.ims.partial";
        check(runAndKill(exe, convertArgs(two, out, {}), out.string() + ".log", partial, 1), "the run ended before it could be killed");
        check(!fs::exists(ims), "a killed run left output.ims");
        check(fs::exists(partial), "a killed run left no output.ims.partial (expected: it is not removed)");
        struct stat leftover, written;
        const int held = open(partial.c_str(), O_RDONLY);   // held open: its inode's number is not used again
        check(held >= 0 && fstat(held, &leftover) == 0, "output.ims.partial cannot be opened");
        const RunResult next = run(exe, convertArgs(one, out, {}), out.string() + ".next.log", 0, 0);
        check(next.exitCode == 0 && fs::exists(ims) && !fs::exists(partial), "the next run did not replace output.ims.partial by output.ims");
        if(next.exitCode == 0 && fs::exists(ims)){
            check(stat(ims.c_str(), &written) == 0 && written.st_ino != leftover.st_ino, "the next run wrote into the leftover file");
            const std::string earlier = readText(ims);
            check(runAndKill(exe, convertArgs(two, out, {}), out.string() + ".log2", partial, 1), "the second run ended before it could be killed");
            check(readText(ims) == earlier, "a killed run changed the earlier output.ims");
        }
        if(held >= 0) close(held);
        if(set) setenv("PIW_ENGINE", engine.c_str(), 1);
        else unsetenv("PIW_ENGINE");
        if(gFailures == before) std::printf("  OK\n");
    }

    // 5. the disk is full, and the file system tells it at the close, or only after it (SMB mounts)
    if(const char* shim = std::getenv("PIW_FAILTEST_SHIM")){
        const char* set = std::getenv("PIW_ENGINE");
        const std::string engine = set ? set : "";
        // The second close is the last: the engine closes the file after the chunks and after the structure; ImarisWriter
        // creates the file, closes it and opens it again. smb: the error comes so many ms after the close, too late for
        // the question before the check of the file, and in time for the one after it.
        const std::vector<Fault> cases = {
#ifdef __APPLE__
            {"", "late:2", ""}, {"iw", "late:2", ""}, {"iw", "refuse:1", ""}};
#else
            {"", "close:1", ""}, {"", "close:2", ""}, {"", "late:2", ""}, {"", "late:2", "60"},
            {"iw", "close:2", ""}, {"iw", "late:2", ""}, {"iw", "late:2", "60"}, {"iw", "refuse:1", ""}};
#endif
        for(const auto& c : cases){
            setenv("PIW_ENGINE", c.writer, 1);
            const Shim on(shim, std::string(c.fault) + ":.ims.partial", c.smb);
            expectWriteFailure(std::string("full disk told late, or a file that cannot be asked about, ") + c.fault + (*c.smb ? ", as on SMB" : "") + (*c.writer ? ", ImarisWriter" : ""),
                               exe, one, work/"out_late", {}, 0, 0);
        }
        otherType<float>("float32", "<f4", exe, shim, v0, cases, work);
        otherType<uint32_t>("uint32", "<u4", exe, shim, v0, cases, work);
        if(set) setenv("PIW_ENGINE", engine.c_str(), 1);
        else unsetenv("PIW_ENGINE");
        clusterSteps(exe, shim, one, work);
    }

    // The same inputs without a limit.
    expectSuccess("no limit", exe, one, work/"out_ok", {}, 0, {&v0});
    expectSuccess("no limit, -C 64,64,64", exe, one, work/"out_ok_C", {"-C", "64,64,64"}, 0, {&v0});
    expectSuccess("no limit, two timepoints", exe, two, work/"out_ok_2t", {}, 0, {&v0, &v1});

    if(gFailures == 0){
        std::printf("failtest PASSED\n");
        fs::remove_all(work);
        return 0;
    }
    std::printf("failtest FAILED (%d checks)\n", gFailures);
    return 1;
}
