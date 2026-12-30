/***************************************************************************
 *   Copyright (c) 2020-present Bitplane AG Zuerich                        *
 *                                                                         *
 *   Licensed under the Apache License, Version 2.0 (the "License");       *
 *   you may not use this file except in compliance with the License.      *
 *   You may obtain a copy of the License at                               *
 *                                                                         *
 *       http://www.apache.org/licenses/LICENSE-2.0                        *
 *                                                                         *
 *   Unless required by applicable law or agreed to in writing, software   *
 *   distributed under the License is distributed on an "AS IS" BASIS,     *
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or imp   *
 *   See the License for the specific language governing permissions and   *
 *   limitations under the License.                                        *
 ***************************************************************************/

// The converter core: TIFF/Zarr volumes to one Imaris .ims through ImarisWriter's C interface.
// No printing and no exit here: the command line's text goes to Callbacks::message, errors come
// back as a Status, and src/cli.cpp turns both into the command line's output and exit codes.
// Include order as in the original main.cpp: cpp-tiff's helperfunctions.h must win over cpp-zarr's.
#include "bpImageConverterInterfaceC.h"
#include "helperfunctions.h"
#include "parallelreadtiff.h"
#include "zarr.h"
#include "parallelreadzarr.h"
#include "parallelimariswriter.h"
#include "imsmeta.h"
#include "piwfile.h"
#include "pairing.h"
#include "h5plugins.h"
#include "blockcopy.h"
#include "engine.h"
#include "processlock.h"
#include "teamend.h"
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <stdlib.h>
#include <dirent.h>
#include <stdint.h>
#include <sys/stat.h>
#include <omp.h>
#if defined(__linux__)
#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>
#endif
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <climits>
#include <cmath>
#include <condition_variable>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#ifndef PIW_VERSION
#define PIW_VERSION "unknown"
#endif

namespace piw {
namespace detail {
// HDF5 in this build is not thread-safe, and every Imaris writer has its own HDF5-calling thread:
// one library call (conversion, write or read) at a time per process (src/imsread.cpp and the single-file
// cluster steps in src/mono.cpp and src/parallel.cpp take it too). Throws in a child forked during such a call.
std::mutex& libraryMutex();
std::mutex& libraryMutex(){
    static ProcessLock vLock;
    return vLock.mutex();
}
Status verifyImsLocked(const std::string& aFile, ImsVerifyResult& aResult);   // src/imsread.cpp
}
using detail::libraryMutex;
using detail::fillBlockStrided;
using detail::forBlockRows;
using detail::kFillSmall;

namespace {

// Blocks under kFillSmall bytes are filled kFillBatchBytes at a time (at most 256 blocks) by up to
// kFillThreads threads, each block by one thread (ImsWriter::writeRegion); larger blocks one at a time,
// their rows by up to 16 threads (forBlockRows). 16 threads and 64 MiB from 16 TIFF time points of
// 1024x2304x321 uint16 in 64x64x78 blocks, 24 cores (33 s with one thread): 2, 4, 8, 16 threads took 29 to 30,
// 24 to 25, 22.5 to 23 and 20.5 to 21 s with batches of 16 or 64 MiB; with -C ..,64 29 to 32, 25 to 26,
// 23 to 24.5 and 22.5 s.
const uint64_t kFillBatchBytes = 64ull << 20;
const int kFillThreads = 16;

// The threads that fill blocks under 8 MiB several at a time (ImsWriter::writeRegion): workers that
// sleep on a condition variable between batches, started once per output file, since a thread per
// batch would be thousands of thread starts (46,080 blocks of 64x64x78 in 16 TIFF time points) and
// OpenMP's idle workers would spin (see forBlockRows). run() hands the indices of one batch out from
// an atomic counter to the workers and the calling thread, and returns when every index is done.
// A worker that cannot be started is left out: with none, run() is a plain loop on the caller.
// The pool is one-shot: once stop() has run (at the start of ImsWriter::finish and in its destructor)
// start() starts no threads again, and run() is a plain loop on the caller. A restart would need each
// new worker to begin from the current batch number, and nothing writes after finish anyway.
// The job must not throw (the fills do not); if it did on the calling thread, run() still waits for
// the workers to leave the batch before the exception leaves run(), since they use the job.
class FillPool {
public:
    FillPool() : mStop(false), mStarted(false), mGeneration(0), mCount(0), mNext(0), mBusy(0), mJob(NULL) {}
    ~FillPool(){ stop(); }
    void start(int aWorkers);
    void run(uint64_t aCount, const std::function<void(uint64_t)>& aJob);
    void stop();
private:
    FillPool(const FillPool&);
    FillPool& operator=(const FillPool&);
    void work();

    std::mutex mMutex;
    std::condition_variable mWake, mDone;
    bool mStop;
    bool mStarted;
    uint64_t mGeneration;                       // one per batch: every worker takes part in each once
    uint64_t mCount;
    std::atomic<uint64_t> mNext;
    int mBusy;                                  // workers not done with the current batch
    const std::function<void(uint64_t)>* mJob;
    std::vector<std::thread> mThreads;
};

void FillPool::start(int aWorkers){
    if(mStarted) return;
    mStarted = true;
    for(int i = 0; i < aWorkers; ++i){
        try{
            mThreads.emplace_back(&FillPool::work, this);
        }
        catch(...){
            break;   // fewer workers, down to the caller's thread alone
        }
#if defined(__linux__)
        pthread_setname_np(mThreads.back().native_handle(), "piw-fill");
#endif
    }
}

void FillPool::work(){
    uint64_t vSeen = 0;
    std::unique_lock<std::mutex> vLock(mMutex);
    for(;;){
        mWake.wait(vLock, [&]{ return mStop || mGeneration != vSeen; });
        if(mStop) return;
        vSeen = mGeneration;
        const std::function<void(uint64_t)>& vJob = *mJob;
        const uint64_t vCount = mCount;
        vLock.unlock();
        for(;;){
            const uint64_t i = mNext.fetch_add(1);
            if(i >= vCount) break;
            vJob(i);
        }
        vLock.lock();
        if(--mBusy == 0) mDone.notify_one();
    }
}

void FillPool::run(uint64_t aCount, const std::function<void(uint64_t)>& aJob){
    if(mThreads.empty() || aCount <= 1){
        for(uint64_t i = 0; i < aCount; ++i) aJob(i);
        return;
    }
    {
        std::lock_guard<std::mutex> vLock(mMutex);
        mJob = &aJob;
        mCount = aCount;
        mNext.store(0);
        mBusy = (int)mThreads.size();
        ++mGeneration;
    }
    mWake.notify_all();
    struct WaitForWorkers {   // also when aJob throws on this thread: the workers use aJob until they leave
        FillPool& pool;
        uint64_t count;
        ~WaitForWorkers(){
            pool.mNext.store(count);   // no index is handed out any more
            std::unique_lock<std::mutex> vLock(pool.mMutex);
            pool.mDone.wait(vLock, [this]{ return pool.mBusy == 0; });
        }
    } vWait = {*this, aCount};
    for(;;){
        const uint64_t i = mNext.fetch_add(1);
        if(i >= aCount) break;
        aJob(i);
    }
}

void FillPool::stop(){
    if(!mThreads.empty()){
        {
            std::lock_guard<std::mutex> vLock(mMutex);
            mStop = true;
        }
        mWake.notify_all();
        for(auto& t : mThreads) t.join();
        mThreads.clear();
    }
    mStarted = true;   // one-shot: no restart after a stop (see the class comment)
}

// Fill one Imaris block-sized buffer from the read-block data: image voxel (gx, gy, gz) is
// src[(gx-x0)*sx + (gy-y0)*sy + (gz-z0)*sz] (element strides; the readers' buffers have
// sx = 1, sy = xN, sz = xN*yN). With sx == 1, row-wise memcpy/memset instead of per-voxel index
// math + a per-voxel type switch -- profiling showed the old per-voxel loop was ~1/4 of the
// whole conversion's CPU. src==NULL (a pure zero-pad read-block) yields all zeros. Indexing
// reduces to the whole-image indices when there is a single read-block (x0=y0=z0=0).
template<typename T>
static void fillBlock(T* buf, const T* src,
        uint64_t vX, uint64_t vY, uint64_t vZ,
        uint64_t bx, uint64_t by, uint64_t bz,
        uint64_t shapeX, uint64_t shapeY, uint64_t shapeZ,
        uint64_t x0, uint64_t y0, uint64_t z0, int64_t sx, int64_t sy, int64_t sz){
    const uint64_t gxBase = vX*bx, gyBase = vY*by, gzBase = vZ*bz;
    const uint64_t avail  = (gxBase < shapeX) ? (shapeX - gxBase) : 0;
    const uint64_t xValid = !src ? 0 : (avail < bx ? avail : bx);   // in-image cols of this block
    if(src && sx != 1){
        const uint64_t yAvail = (gyBase < shapeY) ? (shapeY - gyBase) : 0;
        const uint64_t zAvail = (gzBase < shapeZ) ? (shapeZ - gzBase) : 0;
        const uint64_t vBlock[3] = {bx, by, bz};
        const uint64_t vValid[3] = {xValid, yAvail < by ? yAvail : by, zAvail < bz ? zAvail : bz};
        if(!vValid[0] || !vValid[1] || !vValid[2]){
            memset(buf, 0, bx*by*bz*sizeof(T));
            return;
        }
        const int64_t vStride[3] = {sx, sy, sz};
        const T* origin = src + (int64_t)(gxBase - x0)*sx + (int64_t)(gyBase - y0)*sy + (int64_t)(gzBase - z0)*sz;
        fillBlockStrided(buf, origin, vBlock, vValid, vStride);
        return;
    }
    const uint64_t nRows  = by*bz;
    forBlockRows(nRows, nRows*bx*sizeof(T), [&](uint64_t r0, uint64_t r1){   // rows r = y + z*by
        for(uint64_t r = r0; r < r1; ++r){
            const uint64_t z = r / by, y = r % by;
            T* brow = buf + y*bx + z*bx*by;
            const uint64_t gy = gyBase + y, gz = gzBase + z;
            if(xValid == 0 || gy >= shapeY || gz >= shapeZ){
                memset(brow, 0, bx*sizeof(T));                       // row entirely outside the image
            } else {
                const T* srow = src + (gxBase - x0) + (int64_t)(gy - y0)*sy + (int64_t)(gz - z0)*sz;
                memcpy(brow, srow, xValid*sizeof(T));               // contiguous in-image run
                if(xValid < bx) memset(brow + xValid, 0, (bx - xValid)*sizeof(T));  // zero-pad tail
            }
        }
    });
}

// OpenMP's thread count of the calling thread for the duration of a call (numThreads > 0).
class ThreadCount {
public:
    explicit ThreadCount(int aThreads) : mSet(aThreads > 0), mPrevious(omp_get_max_threads()) {
        if(mSet) omp_set_num_threads(aThreads);
    }
    ~ThreadCount(){ if(mSet) omp_set_num_threads(mPrevious); }
private:
    bool mSet;
    int mPrevious;
};

// Formats one line of the command line's output and hands it to Callbacks::message.
void say(const Callbacks& aCallbacks, const char* aFormat, ...)
#if defined(__GNUC__) && !defined(_WIN32)
    __attribute__((format(printf, 2, 3)))
#endif
    ;
void say(const Callbacks& aCallbacks, const char* aFormat, ...){
    if(!aCallbacks.message) return;
    char vSmall[512];
    va_list vArgs;
    va_start(vArgs, aFormat);
    const int vLength = vsnprintf(vSmall, sizeof(vSmall), aFormat, vArgs);
    va_end(vArgs);
    if(vLength < 0) return;
    if((size_t)vLength < sizeof(vSmall)){ aCallbacks.message(vSmall, aCallbacks.user); return; }
    std::vector<char> vText((size_t)vLength + 1);
    va_start(vArgs, aFormat);
    vsnprintf(vText.data(), vText.size(), aFormat, vArgs);
    va_end(vArgs);
    aCallbacks.message(vText.data(), aCallbacks.user);
}

bool cancelled(const Callbacks& aCallbacks){
    return aCallbacks.cancel && aCallbacks.cancel(aCallbacks.user);
}

Status cancelledStatus(){ return Status(Code::Cancelled, "The conversion was cancelled."); }

std::string sizeText(const uint64_t aSize[3]){
    return std::to_string(aSize[0]) + "x" + std::to_string(aSize[1]) + "x" + std::to_string(aSize[2]);
}

// Removes the partial output after a failure (only a regular file: never a folder of that name).
void removeOutput(const std::string& aFile){
    struct stat vInfo;
    if(stat(aFile.c_str(), &vInfo) != 0 || (vInfo.st_mode & S_IFMT) != S_IFREG) return;
    #ifdef _WIN32
    detail::removeFile(aFile);   // waited for while another program holds the file (piwfile.h)
    #else
    remove(aFile.c_str());
    #endif
}

// The name a file is written under until it is complete: "<name>.partial", in the same folder.
std::string partialName(const std::string& aFile){
    return aFile + ".partial";
}

// The output's name cannot be taken by a folder: the file is renamed to it only at the end.
Status checkOutputName(const std::string& aFile){
    struct stat vInfo;
    if(stat(aFile.c_str(), &vInfo) == 0 && (vInfo.st_mode & S_IFMT) == S_IFDIR){
        return Status(Code::WriteFailed, "Cannot write " + aFile + ": a folder has that name.");
    }
    return Status();
}

// Renames the complete file to its name, replacing a file of that name in one step (POSIX rename; on
// Windows one move that replaces it, waited for while another program holds either file: piwfile.h).
// When it fails, a file of that name is still there as it was.
Status renameOutput(const std::string& aFrom, const std::string& aTo){
    #ifdef _WIN32
    const unsigned long vError = detail::replaceFile(aFrom, aTo);
    if(vError){
        struct stat vInfo;   // (a read-only file in the way is not held by another program)
        const bool vTaken = stat(aTo.c_str(), &vInfo) == 0 && (vInfo.st_mode & S_IFMT) == S_IFREG && (vInfo.st_mode & S_IWRITE);
        return Status(Code::WriteFailed, "Could not rename the written file " + aFrom + " to " + aTo + ": " +
                      detail::windowsErrorText(vError) + (vTaken ? " (is " + aTo + " open in another program?)." : "."));
    }
    #else
    if(rename(aFrom.c_str(), aTo.c_str()) != 0){
        return Status(Code::WriteFailed, "Could not rename the written file " + aFrom + " to " + aTo + ": " + strerror(errno) + ".");
    }
    #endif
    return Status();
}

typedef std::chrono::steady_clock Clock;

double secondsSince(Clock::time_point aStart){
    return std::chrono::duration<double>(Clock::now() - aStart).count();
}

// Starts the kernel's writeback of the output while it is being written (Linux; elsewhere a no-op).
// The kernel writes a file back only after about 30 s or when dirty memory passes a share of the
// RAM (tens of GB on a large node), so most of a big output was still in memory when the Imaris
// writer closed the file, and the close then blocked for 14-39 s per 43 GB on a network file
// system. A helper thread asks for the writeback of the dirty pages every 500 ms
// (sync_file_range, SYNC_FILE_RANGE_WRITE: it starts the writes and changes no byte); a file
// system that rejects the call is left alone. stop() joins the thread and closes its descriptor:
// ImsWriter calls it when Finish has returned, and on every early stop (a cancel, a read or write
// failure) before it destroys the Imaris writer and removes the partial file.
class Writeback {
public:
    Writeback() : mStop(false) {}
    ~Writeback(){ stop(); }
    void start(const std::string& aFile);
    void stop();
private:
    Writeback(const Writeback&);
    Writeback& operator=(const Writeback&);
#if defined(__linux__)
    void run(int aFd);   // the helper thread (Linux only: elsewhere start and stop do nothing)
#endif

    std::mutex mMutex;
    std::condition_variable mWake;
    bool mStop;
    std::thread mThread;
};

#if defined(__linux__)
void Writeback::start(const std::string& aFile){
    if(mThread.joinable()) return;
    const int vFd = open(aFile.c_str(), O_RDONLY | O_CLOEXEC);
    if(vFd < 0) return;
    {
        std::lock_guard<std::mutex> vLock(mMutex);
        mStop = false;
    }
    try{
        mThread = std::thread(&Writeback::run, this, vFd);
    }
    catch(...){
        close(vFd);   // no thread: the conversion runs without the early writeback
        return;
    }
    pthread_setname_np(mThread.native_handle(), "piw-writeback");   // named before start returns
}

void Writeback::run(int aFd){
    std::unique_lock<std::mutex> vLock(mMutex);
    bool vSupported = true;
    while(vSupported && !mWake.wait_for(vLock, std::chrono::milliseconds(500), [this]{ return mStop; })){
        vLock.unlock();
        vSupported = sync_file_range(aFd, 0, 0, SYNC_FILE_RANGE_WRITE) == 0 || errno == EINTR;
        vLock.lock();
    }
    vLock.unlock();
    close(aFd);
}

void Writeback::stop(){
    if(!mThread.joinable()) return;
    {
        std::lock_guard<std::mutex> vLock(mMutex);
        mStop = true;
    }
    mWake.notify_all();
    mThread.join();
}
#else
void Writeback::start(const std::string&){}
void Writeback::stop(){}
#endif

// Owns a buffer the readers allocated with malloc.
class ReadBuffer {
public:
    explicit ReadBuffer(void* aData) : mData(aData) {}
    ~ReadBuffer(){ free(mData); }   // free(NULL) is a no-op for pure zero-pad read-blocks
private:
    ReadBuffer(const ReadBuffer&);
    ReadBuffer& operator=(const ReadBuffer&);
    void* mData;
};

// The sample type of a Zarr from cpp-zarr's dtype: NumPy's typestr after a byte-order mark
// ("<u2", "|u1", ">f4", "|b1", "<c8"), or "bfloat16". Big-endian data is swapped by the reader, so
// the byte order does not matter.
std::string zarrSampleType(const std::string& aDtype){
    const bool vMark = !aDtype.empty() && (aDtype[0] == '<' || aDtype[0] == '>' || aDtype[0] == '|');
    const std::string vRest = vMark ? aDtype.substr(1) : aDtype;
    bool vNumbered = vRest.size() >= 2 && vRest.size() <= 3;
    for(size_t i = 1; vNumbered && i < vRest.size(); ++i) vNumbered = vRest[i] >= '0' && vRest[i] <= '9';
    if(!vNumbered) return vRest;
    const std::string vBits = std::to_string(strtoul(vRest.c_str() + 1, NULL, 10)*8);
    switch(vRest[0]){
        case 'u': return "uint" + vBits;
        case 'i': return "int" + vBits;
        case 'f': return "float" + vBits;
        case 'c': return "complex" + vBits;
        case 'b': return "bool";
        default: return vRest;
    }
}

// The sample type of a TIFF from its BitsPerSample, SampleFormat and SamplesPerPixel tags.
std::string tiffSampleType(const TiffInfo& aInfo){
    const std::string vBits = std::to_string((unsigned long long)aInfo.bits);
    std::string vType = aInfo.sampleFormat == 1 ? "uint" + vBits : aInfo.sampleFormat == 2 ? "int" + vBits :
                        aInfo.sampleFormat == 3 ? "float" + vBits :
                        "SampleFormat " + std::to_string((unsigned)aInfo.sampleFormat) + " (" + vBits + "-bit)";
    if(aInfo.samples > 1) vType += " with " + std::to_string((unsigned long long)aInfo.samples) + " samples per pixel";
    return vType;
}

// The sample types an .ims gets, by the name the two functions above give them. Everything else
// (signed integers, float16 and float64, 64-bit integers, bool, complex, several samples per
// pixel) is refused before any output exists.
bool imsDataType(const std::string& aSampleType, DataType& aType){
    if(aSampleType == "uint8") aType = DataType::UInt8;
    else if(aSampleType == "uint16") aType = DataType::UInt16;
    else if(aSampleType == "uint32") aType = DataType::UInt32;
    else if(aSampleType == "float32") aType = DataType::Float32;
    else return false;
    return true;
}

Status unsupportedType(const std::string& aFile, const std::string& aSampleType){
    return Status(Code::Unsupported, aFile + " has sample type " + aSampleType + "; supported are uint8, uint16, "
                  "uint32 and float32, one sample per pixel.");
}

// Shape (X, Y, Z), default block size and sample type of one input volume. The readers report
// errors with NULL or 1, and cpp-zarr's constructor throws std::string: all become ReadFailed.
Status volumeInfo(bool aTiff, const std::string& aFile, uint64_t aShape[3], uint64_t aChunks[3], std::string& aSampleType){
    const std::string vFailed = "could not read " + aFile;
    try{
        if(aTiff){
            // The shape as the reads see it: rows, columns, and the slices a read returns (getTiffInfo's z: the
            // images= count of an ImageJ stack read by cpp-tiff's ImageJ reader -- one uncompressed, untiled,
            // contiguous directory with an ImageJ description, followed by every slice -- else the directories).
            // getImageSize counted the directories only, so such a stack of N slices was converted as its first.
            TiffInfo vInfo;
            if(getTiffInfo(aFile.c_str(), vInfo)) return Status(Code::ReadFailed, vFailed);
            aShape[0] = vInfo.y;
            aShape[1] = vInfo.x;
            aShape[2] = vInfo.z;
            aChunks[0] = 64;
            aChunks[1] = 64;
            aChunks[2] = 78;
            aSampleType = tiffSampleType(vInfo);
        }
        else{
            zarr Zarr(aFile);
            if(Zarr.get_ndims() != 3){
                return Status(Code::Unsupported, aFile + " has " + std::to_string((unsigned long long)Zarr.get_ndims()) +
                              " dimensions; only 3-D arrays are supported.");
            }
            aChunks[0] = Zarr.get_chunks(0);
            aChunks[1] = Zarr.get_chunks(1);
            aChunks[2] = Zarr.get_chunks(2);
            aSampleType = zarrSampleType(Zarr.get_dtype());
            aShape[0] = Zarr.get_shape(0);
            aShape[1] = Zarr.get_shape(1);
            aShape[2] = Zarr.get_shape(2);
        }
    }
    catch(const std::string& vError){ return Status(Code::ReadFailed, vFailed + ": " + vError); }
    catch(const std::exception& vError){ return Status(Code::ReadFailed, vFailed + ": " + vError.what()); }
    catch(...){ return Status(Code::ReadFailed, vFailed); }
    return Status();
}

std::string boxText(const uint64_t aBox[6]){
    return std::to_string(aBox[0]) + "," + std::to_string(aBox[1]) + "," + std::to_string(aBox[2]) + "," +
           std::to_string(aBox[3]) + "," + std::to_string(aBox[4]) + "," + std::to_string(aBox[5]);
}

typedef std::array<uint64_t, 3> Shape;

// Every input must match the first (same sample type; same shape, or with a bounding box: contain
// it). Runs before the output is created, so a bad file fails at the start and leaves no output.
// aShapes: every input's shape, channel by channel (checkRead compares what a read finds with it).
Status checkInputs(const ConvertOptions& aOptions, bool aTiff, const uint64_t aShape[3], const std::string& aSampleType,
                   std::vector<Shape>& aShapes){
    const std::string& vFirst = aOptions.files[0][0];
    const uint64_t* vBox = aOptions.boundingBox;
    for(size_t vC = 0; vC < aOptions.files.size(); ++vC){
        for(size_t vT = 0; vT < aOptions.files[vC].size(); ++vT){
            const std::string& vFile = aOptions.files[vC][vT];
            uint64_t vShape[3] = {aShape[0], aShape[1], aShape[2]};
            uint64_t vChunks[3];
            std::string vSampleType = aSampleType;
            if(vC || vT){
                Status vStatus = volumeInfo(aTiff, vFile, vShape, vChunks, vSampleType);
                if(!vStatus.ok()) return vStatus;
            }
            if(vSampleType != aSampleType){
                return Status(Code::InvalidArgument, vFile + " has sample type " + vSampleType + " but " + vFirst + " has " +
                              aSampleType + "; every input must have the same sample type.");
            }
            if(aOptions.hasBoundingBox){
                if(vBox[3] > vShape[0] || vBox[4] > vShape[1] || vBox[5] > vShape[2]){
                    const uint64_t vBoxSize[3] = {vBox[3] - vBox[0], vBox[4] - vBox[1], vBox[5] - vBox[2]};
                    return Status(Code::InvalidArgument, "The bounding box " + boxText(vBox) + " (" + sizeText(vBoxSize) +
                                  ") does not fit in " + vFile + " (" + sizeText(vShape) + ").");
                }
            }
            else if(vShape[0] != aShape[0] || vShape[1] != aShape[1] || vShape[2] != aShape[2]){
                return Status(Code::InvalidArgument, vFile + " is " + sizeText(vShape) + " but " + vFirst + " is " +
                              sizeText(aShape) + "; every input must have the same size.");
            }
            const Shape vSeen = {{vShape[0], vShape[1], vShape[2]}};
            aShapes.push_back(vSeen);
        }
    }
    return Status();
}

// What a read finds in the input's header must be what checkInputs saw: a file that was replaced or cut since,
// or a failed read of its header now or then, would give other voxels under the first header's shape.
Status checkRead(const std::string& aFile, const Shape& aSeen, DataType aSeenType, const uint64_t aShape[3],
                 const std::string& aSampleType){
    DataType vType = DataType::UInt16;
    if(aShape[0] == aSeen[0] && aShape[1] == aSeen[1] && aShape[2] == aSeen[2] && imsDataType(aSampleType, vType) &&
       vType == aSeenType) return Status();
    static const char* const kTypes[5] = {"", "uint8", "uint16", "float32", "uint32"};
    return Status(Code::ReadFailed, "could not read " + aFile + ": it is " + sizeText(aShape) + " " + aSampleType +
                  " now, and was " + sizeText(aSeen.data()) + " " + kTypes[(int)aSeenType] +
                  " when the inputs were checked (was it replaced or cut meanwhile?).");
}

// A float32 each: a caller's double may have become 0 or infinite.
Status checkVoxelSize(const float aVoxelSize[3]){
    for(int i = 0; i < 3; ++i){
        if(!(aVoxelSize[i] > 0) || !std::isfinite(aVoxelSize[i])){
            return Status(Code::InvalidArgument, "Voxel sizes must be finite and greater than 0 as 32-bit floats.");
        }
    }
    return Status();
}

Status validate(const ConvertOptions& aOptions){
    if(aOptions.reader != "tiff" && aOptions.reader != "zarr"){
        return Status(Code::InvalidArgument, "Reader type \"" + aOptions.reader + "\" is not a supported reader type.");
    }
    if(aOptions.inputAxes != InputAxes::YXZ && aOptions.inputAxes != InputAxes::ZYX){
        return Status(Code::InvalidArgument, "Unknown input axes " + std::to_string((int)aOptions.inputAxes) + ".");
    }
    if(aOptions.inputAxes == InputAxes::ZYX && aOptions.reader != "zarr"){
        return Status(Code::InvalidArgument, "(z, y, x) input axes are for Zarr input only; TIFF pages are (y, x, z).");
    }
    if(aOptions.files.empty() || aOptions.files[0].empty()){
        return Status(Code::InvalidArgument, "No input files were given.");
    }
    for(size_t vC = 1; vC < aOptions.files.size(); ++vC){
        if(aOptions.files[vC].size() != aOptions.files[0].size()){
            return Status(Code::InvalidArgument, "Channel " + std::to_string(vC) + " has " + std::to_string(aOptions.files[vC].size()) +
                          " input files but channel 0 has " + std::to_string(aOptions.files[0].size()) +
                          "; every channel needs one file per time point.");
        }
    }
    if(aOptions.outputFile.empty()) return Status(Code::InvalidArgument, "No output file was given.");
    if(aOptions.hasBlockSize && (!aOptions.blockSize[0] || !aOptions.blockSize[1] || !aOptions.blockSize[2])){
        return Status(Code::InvalidArgument, "Block sizes must be at least 1.");
    }
    if(aOptions.hasBoundingBox){
        const uint64_t* vBox = aOptions.boundingBox;
        if(vBox[3] <= vBox[0] || vBox[4] <= vBox[1] || vBox[5] <= vBox[2]){
            return Status(Code::InvalidArgument, "The bounding box " + boxText(vBox) + " must end after it starts along every axis.");
        }
    }
    if(aOptions.numThreads < 0) return Status(Code::InvalidArgument, "The number of threads cannot be negative.");
    Status vStatus = checkVoxelSize(aOptions.voxelSize);
    if(!vStatus.ok()) return vStatus;
    return checkOutputName(aOptions.outputFile);
}

size_t dataTypeBytes(DataType aType){
    return aType == DataType::UInt8 ? 1 : aType == DataType::UInt16 ? 2 : 4;
}

bool validDataType(DataType aType){
    return aType == DataType::UInt8 || aType == DataType::UInt16 || aType == DataType::Float32 || aType == DataType::UInt32;
}

// One output file, through the direct engine (engine.h: not on Windows) or else the
// ImarisWriter C interface. open, writeRegion and finish make the file, under partialName(aOutputFile) until
// finish has checked it (aVerify) and renamed it; without a successful finish the destructor stops the writer
// and removes the partial file.
// With aPlaces it makes a part of a shared file instead (engine.h), which finish describes in aPart, and has no file of
// its own to rename or remove.
class ImsWriter {
public:
    ImsWriter(const Callbacks& aCallbacks, bool aVerify, detail::PartPlaces* aPlaces = NULL, detail::PartChunks* aPart = NULL)
        : mPlaces(aPlaces), mPart(aPart), mCallbacks(aCallbacks), mVerify(aVerify), mConverter(NULL), mDataType(DataType::UInt16), mChunkRows(1), mBuffer(NULL),
          mBlockBytes(0), mBatch(1), mByEngine(false), mFinished(false), mKeepPartial(false), mFeedSeconds(0), mFinishSeconds(0), mVerifySeconds(0) {}
    ~ImsWriter();

    Status open(DataType aDataType, const bpConverterTypesC_Size5D& aImageSize, const bpConverterTypesC_Size5D& aBlockSize,
                const float aVoxelSize[3], const imsmeta::Metadata& aMetadata, const std::string& aOutputFile);
    // Copies the Imaris blocks [aBlockBase, aBlockLimit) of (aC, aT) from one read-block: aSrc holds
    // the image region that starts at (aX0, aY0, aZ0), with element strides aStride along X, Y, Z
    // (NULL: all zero padding).
    Status writeRegion(uint64_t aC, uint64_t aT, const uint64_t aBlockBase[3], const uint64_t aBlockLimit[3],
                       const void* aSrc, uint64_t aX0, uint64_t aY0, uint64_t aZ0, const int64_t aStride[3]);
    // Finish, then (when that succeeded) destroys the Imaris writer, so the file is complete and
    // closed; checks it (verifyIms and the expected size, type and counts) and renames it.
    Status finish();
    uint64_t chunkRows() const { return mChunkRows; }         // of a part: of the output's chunks, along Imaris Y
    double feedSeconds() const { return mFeedSeconds; }       // in writeRegion
    double finishSeconds() const { return mFinishSeconds; }   // in finish, up to the close
    double verifySeconds() const { return mVerifySeconds; }   // in finish, the check

private:
    ImsWriter(const ImsWriter&);
    ImsWriter& operator=(const ImsWriter&);

    Status checkErrors();
    void fillOne(void* aBuffer, const void* aSrc, uint64_t aX, uint64_t aY, uint64_t aZ, uint64_t aX0, uint64_t aY0, uint64_t aZ0,
                 const int64_t aStride[3]);
    void copyOne(void* aBuffer, bpConverterTypesC_Index5D& aIndex);
    Status writeWithEngine(int aC, int aT, const uint64_t aBlockBase[3], const uint64_t aBlockLimit[3],
                           const void* aSrc, uint64_t aX0, uint64_t aY0, uint64_t aZ0, const int64_t aStride[3]);
    void writeMetadata();
    Status lostWrite(int aPauseMs);
    Status verifyWritten();
    static void onProgress(bpConverterTypesC_Float aProgress, bpConverterTypesC_UInt64 aTotalBytesWritten, void* aUserData);

    detail::PartPlaces* const mPlaces;
    detail::PartChunks* const mPart;
    const Callbacks& mCallbacks;
    const bool mVerify;
    detail::OwnFile mOwn;                      // the partial file, when the engine writes it
    std::unique_ptr<detail::Engine> mEngine;   // set: writes the file, and mConverter, mBuffer and mFill are not used
    bpImageConverterCPtr mConverter;
    DataType mDataType;
    bpConverterTypesC_Size5D mImageSize;
    bpConverterTypesC_Size5D mBlockSize;
    float mVoxelSize[3];
    imsmeta::Metadata mMetadata;
    std::string mOutputFile, mPartialFile;
    uint64_t mChunkRows;
    void* mBuffer;          // mBatch blocks of mBlockBytes
    uint64_t mBlockBytes;
    uint64_t mBatch;        // blocks filled at a time: 1 for blocks of 8 MiB or more
    FillPool mFill;         // started at the first batch, stopped by finish and the destructor
    bool mByEngine;         // mOwn is the partial file, or could not be created
    bool mFinished;
    bool mKeepPartial;   // complete but not renamed (the output's name is taken, e.g. open elsewhere): kept
    double mFeedSeconds, mFinishSeconds, mVerifySeconds;
    Writeback mWriteback;
    detail::LostWrites mLost;   // on the partial file, when ImarisWriter writes it
};

ImsWriter::~ImsWriter(){
    mFill.stop();
    mWriteback.stop();   // joined (and its descriptor closed) before the file is closed or removed
    mLost.close();
    // Without a successful finish, destroying the writer stops it (third_party/imariswriter/README.md):
    // no histograms, metadata or thumbnail are written, and the incomplete file is removed below
    // (also a complete one that failed its check; one that could not be renamed is kept).
    // The same with the engine: its destructor drops what is not written and joins its threads.
    mEngine.reset();
    if(mConverter) bpImageConverterC_Destroy(mConverter);
    free(mBuffer);
    if(!mPartialFile.empty() && !mFinished && !mKeepPartial){
        if(mByEngine) mOwn.remove();   // not a file another conversion has under this name
        else removeOutput(mPartialFile);
    }
}

void ImsWriter::onProgress(bpConverterTypesC_Float aProgress, bpConverterTypesC_UInt64 aTotalBytesWritten, void* aUserData){
    const Callbacks* vCallbacks = (const Callbacks*)aUserData;
    vCallbacks->progress(aProgress, aTotalBytesWritten, vCallbacks->user);
}

Status ImsWriter::checkErrors(){
    const char* vException = bpImageConverterC_GetLastException(mConverter);
    if(!vException) return Status();
    return Status(Code::WriteFailed, vException);
}

Status ImsWriter::open(DataType aDataType, const bpConverterTypesC_Size5D& aImageSize, const bpConverterTypesC_Size5D& aBlockSize,
                       const float aVoxelSize[3], const imsmeta::Metadata& aMetadata, const std::string& aOutputFile){
    mDataType = aDataType;
    mImageSize = aImageSize;
    mBlockSize = aBlockSize;
    mVoxelSize[0] = aVoxelSize[0];
    mVoxelSize[1] = aVoxelSize[1];
    mVoxelSize[2] = aVoxelSize[2];
    mMetadata = aMetadata;
    mOutputFile = aOutputFile;
    if(!mPlaces){
        const std::string vParts = detail::placedPartsIn(aOutputFile);
        if(!vParts.empty()) return Status(Code::InvalidArgument, vParts);
        mPartialFile = partialName(aOutputFile);   // (removed after an error from here on)
    }

    detail::EngineImage vImage;
    vImage.type = aDataType;
    vImage.size[0] = aImageSize.mValueX;
    vImage.size[1] = aImageSize.mValueY;
    vImage.size[2] = aImageSize.mValueZ;
    vImage.block[0] = aBlockSize.mValueX;
    vImage.block[1] = aBlockSize.mValueY;
    vImage.block[2] = aBlockSize.mValueZ;
    vImage.channels = (int)aImageSize.mValueC;
    vImage.timepoints = (int)aImageSize.mValueT;
    for(int i = 0; i < 3; ++i) vImage.voxelSize[i] = aVoxelSize[i];
    vImage.metadata = aMetadata;
    if(mPlaces){
        if(!detail::engineTakes(vImage)) return Status(Code::Unsupported, "The direct engine does not write this image.");
        mChunkRows = detail::engineChunkRows(vImage);
        Status vStatus;
        mEngine = detail::openPartEngine(vImage, *mPlaces, mOutputFile, omp_get_max_threads(), mCallbacks, vStatus);
        return vStatus;
    }
    if(detail::engineTakes(vImage)){
        piwNoFilterPlugins();
        mByEngine = true;
        Status vStatus = mOwn.create(mPartialFile);
        if(!vStatus.ok()) return vStatus;
        mEngine = detail::openEngine(vImage, mOwn, mPartialFile, omp_get_max_threads(), mCallbacks, vStatus);
        if(vStatus.ok() && mEngine->buffered()) mWriteback.start(mPartialFile);
        return vStatus;
    }

    bpConverterTypesC_DataType vType = aDataType == DataType::UInt8 ? bpConverterTypesC_UInt8Type :
                                       aDataType == DataType::UInt16 ? bpConverterTypesC_UInt16Type :
                                       aDataType == DataType::UInt32 ? bpConverterTypesC_UInt32Type : bpConverterTypesC_FloatType;
    bpConverterTypesC_Size5D aSample = { 1, 1, 1, 1, 1 };

    bpConverterTypesC_DimensionSequence5D aDimensionSequence = {
        bpConverterTypesC_DimensionX,
        bpConverterTypesC_DimensionY,
        bpConverterTypesC_DimensionZ,
        bpConverterTypesC_DimensionC,
        bpConverterTypesC_DimensionT
    };

    bpConverterTypesC_Options aOptions;
    aOptions.mThumbnailSizeXY = 256;
    aOptions.mFlipDimensionX = false;
    aOptions.mFlipDimensionY = false;
    aOptions.mFlipDimensionZ = false;
    aOptions.mForceFileBlockSizeZ1 = false;
    aOptions.mEnableLogProgress = true;
    aOptions.mNumberOfThreads = omp_get_max_threads();
    aOptions.mCompressionAlgorithmType = eCompressionAlgorithmLShuffleLZ4;

    bpConverterTypesC_String aApplicationName = imsmeta::creatorName();   // ImarisDataSet Creator, Version
    bpConverterTypesC_String aApplicationVersion = PIW_VERSION;
    bpConverterTypesC_ProgressCallback aProgressCallback = mCallbacks.progress ? onProgress : NULL;

    piwNoFilterPlugins();   // before ImarisWriter registers its LZ4 filter
    removeOutput(mPartialFile);   // a killed run's: a new file has none of its write errors (piwfile.h)
    mConverter = bpImageConverterC_Create(
                vType, &mImageSize, &aSample,
                &aDimensionSequence, &mBlockSize,
                mPartialFile.c_str(), &aOptions,
                aApplicationName, aApplicationVersion,
                aProgressCallback, (void*)&mCallbacks
                );
    Status vStatus = checkErrors();
    if(!vStatus.ok()) return vStatus;
    // the Imaris writer has created the file
    if(const int vError = mLost.open(mPartialFile))
        return Status(Code::WriteFailed, "Could not write to " + mPartialFile + ": it cannot be opened to check the writes: " + strerror(vError) + ".");
    mWriteback.start(mPartialFile);

    unsigned long long vBlockSize =
            (unsigned long long)mBlockSize.mValueX *
            mBlockSize.mValueY * mBlockSize.mValueZ *
            mBlockSize.mValueC * mBlockSize.mValueT;
    mBlockBytes = vBlockSize*dataTypeBytes(mDataType);
    // Blocks under 8 MiB are filled several at a time (writeRegion): as many as fit in 64 MiB, at most
    // 256; blocks of 8 MiB or more one at a time, each by up to 16 threads (forBlockRows).
    mBatch = 1;
    if(mBlockBytes && mBlockBytes < kFillSmall) mBatch = std::max<uint64_t>(1, std::min<uint64_t>(kFillBatchBytes / mBlockBytes, 256));
    if(mBatch > 1){
        mBuffer = malloc(mBatch*mBlockBytes);
        if(!mBuffer) mBatch = 1;
    }
    if(!mBuffer) mBuffer = malloc(mBlockBytes);
    if(!mBuffer) return Status(Code::Internal, "Out of memory for one block of " + std::to_string(vBlockSize) + " voxels.");
    return Status();
}

void ImsWriter::fillOne(void* aBuffer, const void* aSrc, uint64_t aX, uint64_t aY, uint64_t aZ, uint64_t aX0, uint64_t aY0, uint64_t aZ0,
                        const int64_t aStride[3]){
    const int64_t sx = aStride[0], sy = aStride[1], sz = aStride[2];
    const uint64_t bx = mBlockSize.mValueX, by = mBlockSize.mValueY, bz = mBlockSize.mValueZ;
    const uint64_t shapeX = mImageSize.mValueX, shapeY = mImageSize.mValueY, shapeZ = mImageSize.mValueZ;
    switch(mDataType){
        case DataType::UInt8:
            fillBlock<uint8_t> ((uint8_t*)aBuffer, (const uint8_t*)aSrc, aX,aY,aZ, bx,by,bz, shapeX,shapeY,shapeZ, aX0,aY0,aZ0, sx,sy,sz);
            break;
        case DataType::UInt16:
            fillBlock<uint16_t>((uint16_t*)aBuffer, (const uint16_t*)aSrc, aX,aY,aZ, bx,by,bz, shapeX,shapeY,shapeZ, aX0,aY0,aZ0, sx,sy,sz);
            break;
        case DataType::UInt32:
            fillBlock<uint32_t>((uint32_t*)aBuffer, (const uint32_t*)aSrc, aX,aY,aZ, bx,by,bz, shapeX,shapeY,shapeZ, aX0,aY0,aZ0, sx,sy,sz);
            break;
        case DataType::Float32:
            fillBlock<float>   ((float*)aBuffer, (const float*)aSrc, aX,aY,aZ, bx,by,bz, shapeX,shapeY,shapeZ, aX0,aY0,aZ0, sx,sy,sz);
            break;
    }
}

void ImsWriter::copyOne(void* aBuffer, bpConverterTypesC_Index5D& aIndex){
    switch(mDataType){
        case DataType::UInt8:   bpImageConverterC_CopyBlockUInt8(mConverter, (uint8_t*)aBuffer, &aIndex); break;
        case DataType::UInt16:  bpImageConverterC_CopyBlockUInt16(mConverter, (uint16_t*)aBuffer, &aIndex); break;
        case DataType::UInt32:  bpImageConverterC_CopyBlockUInt32(mConverter, (uint32_t*)aBuffer, &aIndex); break;
        case DataType::Float32: bpImageConverterC_CopyBlockFloat(mConverter, (float*)aBuffer, &aIndex); break;
    }
}

// The blocks go to the Imaris writer in the same order (Z outside, then Y, then X), with the same bytes
// and the same checks after each, whether they are filled one at a time or in batches: up to mBatch
// blocks are filled at once by the fill threads, each block by one thread, then handed to CopyBlock one
// by one on this thread (the Imaris writer's C interface is fed from one thread). A failed write or a
// cancel therefore stops at the same block as with one-at-a-time filling.
Status ImsWriter::writeRegion(uint64_t aC, uint64_t aT, const uint64_t aBlockBase[3], const uint64_t aBlockLimit[3],
                              const void* aSrc, uint64_t aX0, uint64_t aY0, uint64_t aZ0, const int64_t aStride[3]){
    struct AddTime {
        double& total;
        Clock::time_point start;
        ~AddTime(){ total += secondsSince(start); }
    } vAddTime = {mFeedSeconds, Clock::now()};
    if(mEngine) return writeWithEngine((int)aC, (int)aT, aBlockBase, aBlockLimit, aSrc, aX0, aY0, aZ0, aStride);
    bpConverterTypesC_Index5D aBlockIndex = { 0, 0, 0, (unsigned int)aC, (unsigned int)aT };
    const uint64_t nX = aBlockLimit[0] - aBlockBase[0], nY = aBlockLimit[1] - aBlockBase[1], nZ = aBlockLimit[2] - aBlockBase[2];
    const uint64_t vTotal = nX*nY*nZ;
    const int vThreads = std::min(omp_get_max_threads(), kFillThreads);
    const uint64_t vBatch = vThreads > 1 ? mBatch : 1;
    if(vBatch > 1 && vTotal > 1) mFill.start(vThreads - 1);
    for(uint64_t vFirst = 0; vFirst < vTotal; vFirst += vBatch){
        const uint64_t vCount = std::min(vBatch, vTotal - vFirst);
        auto blockOf = [&](uint64_t aK, uint64_t vXyz[3]){   // k-th block of the region, X fastest
            vXyz[0] = aBlockBase[0] + aK % nX;
            vXyz[1] = aBlockBase[1] + (aK / nX) % nY;
            vXyz[2] = aBlockBase[2] + aK / (nX*nY);
        };
        if(vCount == 1){
            uint64_t v[3];
            blockOf(vFirst, v);
            fillOne(mBuffer, aSrc, v[0], v[1], v[2], aX0, aY0, aZ0, aStride);
        } else {
            mFill.run(vCount, [&](uint64_t i){
                uint64_t v[3];
                blockOf(vFirst + i, v);
                fillOne((char*)mBuffer + i*mBlockBytes, aSrc, v[0], v[1], v[2], aX0, aY0, aZ0, aStride);
            });
        }
        for(uint64_t i = 0; i < vCount; ++i){
            uint64_t v[3];
            blockOf(vFirst + i, v);
            aBlockIndex.mValueX = (unsigned int)v[0];
            aBlockIndex.mValueY = (unsigned int)v[1];
            aBlockIndex.mValueZ = (unsigned int)v[2];
            copyOne((char*)mBuffer + i*mBlockBytes, aBlockIndex);
            Status vStatus = checkErrors();
            if(!vStatus.ok()) return vStatus;
            if(cancelled(mCallbacks)) return cancelledStatus();
        }
    }
    return Status();
}

// writeRegion with the engine: the blocks only say which voxels the region holds and, one poll a block as with the
// Imaris writer, how often a cancel is asked for.
Status ImsWriter::writeWithEngine(int aC, int aT, const uint64_t aBlockBase[3], const uint64_t aBlockLimit[3],
                                  const void* aSrc, uint64_t aX0, uint64_t aY0, uint64_t aZ0, const int64_t aStride[3]){
    const uint64_t vBlock[3] = {mBlockSize.mValueX, mBlockSize.mValueY, mBlockSize.mValueZ};
    const uint64_t vSize[3] = {mImageSize.mValueX, mImageSize.mValueY, mImageSize.mValueZ};
    const uint64_t vOrigin[3] = {aX0, aY0, aZ0};
    uint64_t vLo[3], vHi[3], vPolls = 1;
    bool vEmpty = !aSrc;
    int64_t vAt = 0;
    for(int i = 0; i < 3; ++i){
        vPolls *= aBlockLimit[i] - aBlockBase[i];
        vLo[i] = aBlockBase[i]*vBlock[i];
        vHi[i] = std::min(aBlockLimit[i]*vBlock[i], vSize[i]);
        if(vLo[i] >= vHi[i]) vEmpty = true;
        else vAt += (int64_t)(vLo[i] - vOrigin[i])*aStride[i];
    }
    if(vEmpty) return Status();   // outside the image: the engine pads its own chunks
    const char* vSrc = (const char*)aSrc + vAt*(int64_t)dataTypeBytes(mDataType);
    return mEngine->writeRegion(aC, aT, vLo, vHi, vSrc, aStride, vPolls, [this]{ return cancelled(mCallbacks); });
}

// The metadata resolved by imsmeta::resolveMetadata (src/imscore.h's writeImsMeta writes the
// same for the cluster path), then bpImageConverterC_Finish.
void ImsWriter::writeMetadata(){
    bpConverterTypesC_ImageExtent aImageExtent = {
        0, 0, 0,
        mImageSize.mValueX * mVoxelSize[0],
        mImageSize.mValueY * mVoxelSize[1],
        mImageSize.mValueZ * mVoxelSize[2]
    };

    unsigned int vNumberOfOtherSections = 1; // Image
    unsigned int vNumberOfSections = vNumberOfOtherSections + mImageSize.mValueC;
    std::vector<bpConverterTypesC_ParameterSection> vParameterSections(vNumberOfSections);

    bpConverterTypesC_Parameter vUnitParameter = { "Unit", "um" };
    bpConverterTypesC_ParameterSection* vImageSection = &vParameterSections[0];
    vImageSection->mName = "Image";
    vImageSection->mValuesCount = 1;
    vImageSection->mValues = &vUnitParameter;

    // Name, and the wavelengths that were given (ImarisWriter adds Description and the colors).
    std::vector<std::string> vSectionNames(mImageSize.mValueC);
    std::vector<std::string> vTexts(2 * mImageSize.mValueC);
    std::vector<bpConverterTypesC_Parameter> vChannelParameters(3 * mImageSize.mValueC);
    for (unsigned int vC = 0; vC < mImageSize.mValueC; ++vC) {
        bpConverterTypesC_Parameter* vThisChannelParameters = &vChannelParameters[3 * vC];
        unsigned int vCount = 0;
        vThisChannelParameters[vCount].mName = "Name";
        vThisChannelParameters[vCount++].mValue = mMetadata.names[vC].c_str();
        if (mMetadata.emission[vC] > 0) {
            vTexts[2 * vC] = imsmeta::wavelengthString(mMetadata.emission[vC]);
            vThisChannelParameters[vCount].mName = "LSMEmissionWavelength";
            vThisChannelParameters[vCount++].mValue = vTexts[2 * vC].c_str();
        }
        if (mMetadata.excitation[vC] > 0) {
            vTexts[2 * vC + 1] = imsmeta::wavelengthString(mMetadata.excitation[vC]);
            vThisChannelParameters[vCount].mName = "LSMExcitationWavelength";
            vThisChannelParameters[vCount++].mValue = vTexts[2 * vC + 1].c_str();
        }
        bpConverterTypesC_ParameterSection* vChannelSection = &vParameterSections[vNumberOfOtherSections + vC];
        vSectionNames[vC] = "Channel " + std::to_string(vC);
        vChannelSection->mName = vSectionNames[vC].c_str();
        vChannelSection->mValues = vThisChannelParameters;
        vChannelSection->mValuesCount = vCount;
    }

    bpConverterTypesC_Parameters aParameters;
    aParameters.mValuesCount = vNumberOfSections;
    aParameters.mValues = vParameterSections.data();

    std::vector<bpConverterTypesC_TimeInfo> vTimeInfos(mImageSize.mValueT);
    for (unsigned int vT = 0; vT < mImageSize.mValueT; ++vT) {
        imsmeta::julianTime(mMetadata.times[vT], vTimeInfos[vT].mJulianDay, vTimeInfos[vT].mNanosecondsOfDay);
    }
    bpConverterTypesC_TimeInfos aTimeInfoPerTimePoint;
    aTimeInfoPerTimePoint.mValuesCount = mImageSize.mValueT;
    aTimeInfoPerTimePoint.mValues = vTimeInfos.data();

    std::vector<bpConverterTypesC_ColorInfo> vColorInfos(mImageSize.mValueC);
    for (unsigned int vC = 0; vC < mImageSize.mValueC; ++vC) {
        bpConverterTypesC_ColorInfo* vColor = &vColorInfos[vC];
        vColor->mIsBaseColorMode = true;
        vColor->mBaseColor.mRed = mMetadata.colors[vC].red;
        vColor->mBaseColor.mGreen = mMetadata.colors[vC].green;
        vColor->mBaseColor.mBlue = mMetadata.colors[vC].blue;
        vColor->mBaseColor.mAlpha = 1;
        vColor->mColorTable = NULL;
        vColor->mColorTableSize = 0;
        vColor->mOpacity = 0;
        vColor->mRangeMin = 0;
        vColor->mRangeMax = 255;
        vColor->mGammaCorrection = 1;
    }
    bpConverterTypesC_ColorInfos aColorInfoPerChannel;
    aColorInfoPerChannel.mValuesCount = mImageSize.mValueC;
    aColorInfoPerChannel.mValues = vColorInfos.data();

    bool aAutoAdjustColorRange = true;

    const numbertext::PointLocale vPoint;   // ImarisWriter writes the colors' text with a stream, on this thread
    bpImageConverterC_Finish(mConverter,
                             &aImageExtent, &aParameters, &aTimeInfoPerTimePoint,
                             &aColorInfoPerChannel, aAutoAdjustColorRange);
}

Status ImsWriter::finish(){
    const Clock::time_point vStart = Clock::now();
    if(mPlaces){
        const Status vStatus = mEngine->finishPart(*mPart);
        mEngine.reset();
        mFinishSeconds = secondsSince(vStart);
        return vStatus;
    }
    mFill.stop();
    // One line at the start of each step, so that a slow or stuck end shows where it is.
    say(mCallbacks, "Finishing the file\n");
    Status vStatus;
    if(mEngine){
        vStatus = mEngine->finish(mVerify);   // closes the file
    } else {
        writeMetadata();   // bpImageConverterC_Finish closes the file
        vStatus = checkErrors();
    }
    mWriteback.stop();   // joined before the file is checked, renamed or removed
    if(mEngine){
        mEngine.reset();   // joins its threads and frees its buffers
    } else if(vStatus.ok()){
        bpImageConverterC_Destroy(mConverter);   // joins the writer's threads; nothing is left to write
        mConverter = NULL;
        free(mBuffer);
        mBuffer = NULL;
    }
    mFinishSeconds = secondsSince(vStart);
    if(vStatus.ok()) vStatus = lostWrite(detail::kLostPause);
    if(!vStatus.ok()) return vStatus;
    if(mVerify){
        say(mCallbacks, "Checking the written file\n");
        const Clock::time_point vCheck = Clock::now();
        vStatus = verifyWritten();
        mVerifySeconds = secondsSince(vCheck);
        if(!vStatus.ok()) return vStatus;
    }
    vStatus = lostWrite(detail::kLostLastPause);   // again: the later, the surer (piwfile.h)
    if(!vStatus.ok()) return vStatus;
    mLost.close();
    if(mByEngine){
        vStatus = mOwn.check();
        if(!vStatus.ok()) return vStatus;
    }
    say(mCallbacks, "Renaming to %s\n", mOutputFile.c_str());
    vStatus = renameOutput(mPartialFile, mOutputFile);
    if(vStatus.ok()){
        mFinished = true;
        return vStatus;
    }
    // The file is complete (and checked, unless verify is off): keep it rather than lose the whole
    // conversion, e.g. when the old output is open in another program on Windows.
    mKeepPartial = true;
    return Status(Code::WriteFailed, vStatus.message + " The complete file was kept as " + mPartialFile +
                  "; rename it to " + mOutputFile + " once that name is free.");
}

// After the writer's close: whether the file system refused data that it had taken before.
Status ImsWriter::lostWrite(int aPauseMs){
    const int vError = mByEngine ? detail::lostWrite(mOwn.descriptor(), aPauseMs) : mLost.find(aPauseMs);
    if(!vError) return Status();
    return Status(Code::WriteFailed, "Could not write to " + mPartialFile + ": " + strerror(vError) + " (reported after the write).");
}

// The closed file is complete (verifyIms) and holds what was written: the image size, sample type,
// time points and channels.
Status ImsWriter::verifyWritten(){
    ImsVerifyResult vFound;
    Status vStatus = detail::verifyImsLocked(mPartialFile, vFound);
    if(!vStatus.ok()) return Status(Code::WriteFailed, "The written file is not complete: " + vStatus.message);
    const uint64_t vSize[3] = {mImageSize.mValueX, mImageSize.mValueY, mImageSize.mValueZ};
    if(vFound.size[0] != vSize[0] || vFound.size[1] != vSize[1] || vFound.size[2] != vSize[2] || vFound.dataType != mDataType ||
       vFound.timepoints != mImageSize.mValueT || vFound.channels != mImageSize.mValueC){
        auto text = [](const uint64_t aXyz[3], uint64_t aT, uint64_t aC, DataType aType){
            static const char* const kTypes[5] = {"", "uint8", "uint16", "float32", "uint32"};
            return sizeText(aXyz) + " " + kTypes[(int)aType] + ", " + std::to_string(aT) + " time point(s), " + std::to_string(aC) + " channel(s)";
        };
        return Status(Code::WriteFailed, "The written file " + mPartialFile + " holds " +
                      text(vFound.size, vFound.timepoints, vFound.channels, vFound.dataType) + ", not the " +
                      text(vSize, mImageSize.mValueT, mImageSize.mValueC, mDataType) + " written.");
    }
    return Status();
}

void reportTiming(const Callbacks& aCallbacks, double aRead, const ImsWriter& aWriter){
    if(aCallbacks.timing){
        aCallbacks.timing(aRead, aWriter.feedSeconds(), aWriter.finishSeconds(), aWriter.verifySeconds(), aCallbacks.user);
    }
}

uint64_t numBlocks(uint64_t aSize, uint64_t aBlockSize){
    return (aSize + aBlockSize - 1) / aBlockSize;
}

// aAxis[i]: the input axis that becomes Imaris axis i. Imaris X, Y, Z are the image's y, x, z
// (x, y, z with xOnImarisX); the image's y, x, z are input axes 0, 1, 2 (1, 2, 0 with ZYX).
void imarisAxes(const ConvertOptions& aOptions, int aAxis[3]){
    const bool vZyx = aOptions.inputAxes == InputAxes::ZYX;
    const int vImageY = vZyx ? 1 : 0, vImageX = vZyx ? 2 : 1, vImageZ = vZyx ? 0 : 2;
    aAxis[0] = aOptions.xOnImarisX ? vImageX : vImageY;
    aAxis[1] = aOptions.xOnImarisX ? vImageY : vImageX;
    aAxis[2] = vImageZ;
}

// The conversion itself (options validated, library mutex held). The options and the printed
// lines are along the input's axes 0, 1, 2; the writer gets Imaris X, Y, Z, and vAxis[i] is the
// input axis that becomes Imaris axis i.
// The checks of a conversion before any output exists (options validated): the metadata first (a
// bad metadata option fails before any input is read), then the first input's sample type and every
// input against it. aShape, aChunks: the first input's shape and default blocks; aShapes: every
// input's shape (checkInputs).
Status inspectInputs(const ConvertOptions& aOptions, imsmeta::Metadata& aMetadata, uint64_t aShape[3], uint64_t aChunks[3],
                     DataType& aType, std::vector<Shape>& aShapes){
    const bool vTiff = aOptions.reader == "tiff";
    const std::string vMetadataError = imsmeta::resolveMetadata(aOptions, aMetadata);
    if(!vMetadataError.empty()) return Status(Code::InvalidArgument, vMetadataError);

    std::string vSampleType;
    Status vStatus = volumeInfo(vTiff, aOptions.files[0][0], aShape, aChunks, vSampleType);
    if(!vStatus.ok()) return vStatus;
    // The type of the first input decides the .ims's (every other input must have the same).
    aType = DataType::UInt16;
    if(!imsDataType(vSampleType, aType)) return unsupportedType(aOptions.files[0][0], vSampleType);
    return checkInputs(aOptions, vTiff, aShape, vSampleType, aShapes);
}

Status convertValidated(const ConvertOptions& aOptions, const Callbacks& aCallbacks, detail::PartPlaces* aPlaces = NULL,
                        detail::PartChunks* aPart = NULL){
    detail::endTeamWithThread();
    const bool vTiff = aOptions.reader == "tiff";
    const uint64_t channels = aOptions.files.size();
    const uint64_t timepoints = aOptions.files[0].size();
    const bool vZyx = aOptions.inputAxes == InputAxes::ZYX;
    int vAxis[3];
    imarisAxes(aOptions, vAxis);

    imsmeta::Metadata vMetadata;
    uint64_t vShape[3] = {0, 0, 0};
    uint64_t vChunks[3] = {0, 0, 0};
    DataType vType = DataType::UInt16;
    std::vector<Shape> vShapes;   // of every input: they may differ with a bounding box
    Status vStatus = inspectInputs(aOptions, vMetadata, vShape, vChunks, vType, vShapes);
    if(!vStatus.ok()) return vStatus;

    // Use custom chunk sizes if provided
    if(aOptions.hasBlockSize){
        vChunks[0] = aOptions.blockSize[0];
        vChunks[1] = aOptions.blockSize[1];
        vChunks[2] = aOptions.blockSize[2];
    }
    say(aCallbacks, "Block Sizes: %llu,%llu,%llu\n",
        (unsigned long long)vChunks[0], (unsigned long long)vChunks[1], (unsigned long long)vChunks[2]);
    const size_t vBytes = dataTypeBytes(vType);

    // Bounding Box
    uint64_t boundingBox[6] = {0, 0, 0, vShape[0], vShape[1], vShape[2]};
    if(aOptions.hasBoundingBox){
        for(int i = 0; i < 6; i++) boundingBox[i] = aOptions.boundingBox[i];
        vShape[0] = boundingBox[3]-boundingBox[0];
        vShape[1] = boundingBox[4]-boundingBox[1];
        vShape[2] = boundingBox[5]-boundingBox[2];
        say(aCallbacks, "Bounding Box: %llu %llu %llu %llu %llu %llu\n",
            (unsigned long long)boundingBox[0], (unsigned long long)boundingBox[1], (unsigned long long)boundingBox[2],
            (unsigned long long)boundingBox[3], (unsigned long long)boundingBox[4], (unsigned long long)boundingBox[5]);
        say(aCallbacks, "New Shape: %llu %llu %llu\n",
            (unsigned long long)vShape[0], (unsigned long long)vShape[1], (unsigned long long)vShape[2]);
    }
    const uint64_t shapeX = vShape[vAxis[0]], shapeY = vShape[vAxis[1]], shapeZ = vShape[vAxis[2]];
    if(shapeX > UINT_MAX || shapeY > UINT_MAX || shapeZ > UINT_MAX || channels > UINT_MAX || timepoints > UINT_MAX ||
       vChunks[0] > UINT_MAX || vChunks[1] > UINT_MAX || vChunks[2] > UINT_MAX){
        return Status(Code::Unsupported, "The image or block size does not fit the Imaris writer (at most " +
                      std::to_string(UINT_MAX) + " per axis).");
    }

    // The Imaris image is exactly the data size; the writer pads each resolution
    // level up to its chunk boundary internally. (Earlier code added shapeX %
    // chunkXSize here to "round up" to a chunk multiple, but that formula was
    // wrong -- it added the remainder, not its complement -- inflating a
    // non-chunk-aligned dimension into extra zero-filled planes and skewing the
    // pyramid. It also made the output depend on the arbitrary zarr chunk size,
    // so the same data chunked differently produced different .ims files.)
    bpConverterTypesC_Size5D aImageSize = {
        (unsigned int)shapeX, (unsigned int)shapeY, (unsigned int)shapeZ, (unsigned int)channels, (unsigned int)timepoints
    };

    say(aCallbacks, "Voxel Sizes: %f,%f,%f\n", aOptions.voxelSize[0], aOptions.voxelSize[1], aOptions.voxelSize[2]);
    const float vVoxelSize[3] = {aOptions.voxelSize[vAxis[0]], aOptions.voxelSize[vAxis[1]], aOptions.voxelSize[vAxis[2]]};

    bpConverterTypesC_Size5D aBlockSize = {
        (unsigned int)vChunks[vAxis[0]], (unsigned int)vChunks[vAxis[1]], (unsigned int)vChunks[vAxis[2]], 1, 1
    };

    ImsWriter vWriter(aCallbacks, aOptions.verify, aPlaces, aPart);
    vStatus = vWriter.open(vType, aImageSize, aBlockSize, vVoxelSize, vMetadata, aOptions.outputFile);
    if(!vStatus.ok()) return vStatus;

    const uint64_t vNBlocksX = numBlocks(aImageSize.mValueX, aBlockSize.mValueX);
    const uint64_t vNBlocksY = numBlocks(aImageSize.mValueY, aBlockSize.mValueY);
    const uint64_t vNBlocksZ = numBlocks(aImageSize.mValueZ, aBlockSize.mValueZ);
    const uint64_t vNBlocksC = numBlocks(aImageSize.mValueC, aBlockSize.mValueC);
    const uint64_t vNBlocksT = numBlocks(aImageSize.mValueT, aBlockSize.mValueT);

    // Processing block (-C): how much of a timepoint to hold in RAM at once,
    // expressed in whole Imaris blocks so an output block never straddles a read.
    // Default (no -C) = the whole timepoint in one read (prior behavior). For tiff
    // only Z is blocked (full X/Y slabs); zarr blocks in all three.
    uint64_t cbX = vNBlocksX, cbY = vNBlocksY, cbZ = vNBlocksZ;
    if(aOptions.hasProcessBlock){
        const uint64_t userX = aOptions.processBlock[vAxis[0]];
        const uint64_t userY = aOptions.processBlock[vAxis[1]];
        const uint64_t userZ = aOptions.processBlock[vAxis[2]];
        cbZ = userZ < aBlockSize.mValueZ ? 1 : (userZ + aBlockSize.mValueZ - 1) / aBlockSize.mValueZ;
        if(!vTiff){   // non-tiff (zarr): also block X and Y
            cbX = userX < aBlockSize.mValueX ? 1 : (userX + aBlockSize.mValueX - 1) / aBlockSize.mValueX;
            cbY = userY < aBlockSize.mValueY ? 1 : (userY + aBlockSize.mValueY - 1) / aBlockSize.mValueY;
            if(aPlaces) detail::wideBlock(vNBlocksX, vNBlocksY, aBlockSize.mValueY, vWriter.chunkRows(), cbX, cbY);
        }
        say(aCallbacks, "Processing Block (chunks XYZ): %llu,%llu,%llu\n",
            (unsigned long long)cbX, (unsigned long long)cbY, (unsigned long long)cbZ);
    }
    double vReadSeconds = 0;

    for (uint64_t vC = 0; vC < vNBlocksC; ++vC) {
        for (uint64_t vT = 0; vT < vNBlocksT; ++vT) {
            const std::string& vFile = aOptions.files[vC][vT];
            const char* fileName = vFile.c_str();
            const Shape& vWhole = vShapes[vC*timepoints + vT];   // this input's own rows, columns and pages
            say(aCallbacks, "Current File: %s\n", fileName);
            // Iterate the Imaris block grid in read-block-sized groups and read only
            // that sub-region of the timepoint at a time (bounded RAM). Walking the
            // SAME grid as a whole read keeps the voxels identical, and for uint8 and uint16
            // the rest too (float32's and uint32's histograms, and with them the display
            // range and the thumbnail, can move with the regions).
            for (uint64_t vZbase = 0; vZbase < vNBlocksZ; vZbase += cbZ) {
              uint64_t vZlimit = (vZbase+cbZ < vNBlocksZ) ? vZbase+cbZ : vNBlocksZ;
              uint64_t z0 = vZbase*aBlockSize.mValueZ;
              uint64_t zEnd = vZlimit*aBlockSize.mValueZ; if(zEnd > shapeZ) zEnd = shapeZ;
              uint64_t zN = (z0 < shapeZ) ? zEnd-z0 : 0;
            for (uint64_t vYbase = 0; vYbase < vNBlocksY; vYbase += cbY) {
              uint64_t vYlimit = (vYbase+cbY < vNBlocksY) ? vYbase+cbY : vNBlocksY;
              uint64_t y0 = vYbase*aBlockSize.mValueY;
              uint64_t yEnd = vYlimit*aBlockSize.mValueY; if(yEnd > shapeY) yEnd = shapeY;
              uint64_t yN = (y0 < shapeY) ? yEnd-y0 : 0;
            for (uint64_t vXbase = 0; vXbase < vNBlocksX; vXbase += cbX) {
              uint64_t vXlimit = (vXbase+cbX < vNBlocksX) ? vXbase+cbX : vNBlocksX;
              uint64_t x0 = vXbase*aBlockSize.mValueX;
              uint64_t xEnd = vXlimit*aBlockSize.mValueX; if(xEnd > shapeX) xEnd = shapeX;
              uint64_t xN = (x0 < shapeX) ? xEnd-x0 : 0;

            if(cancelled(aCallbacks)) return cancelledStatus();

            // Read this read-block. NULL when it is entirely in the zero-pad region
            // (nothing to read) -- the fill loop zero-fills those blocks.
            void* vData = NULL;
            const void* vSrc = NULL;
            int64_t vStride[3] = {1, 1, 1};
            if(xN && yN && zN){
                // The region along the input's axes (inside the bounding box).
                const uint64_t vStart[3] = {x0, y0, z0}, vEnd[3] = {xEnd, yEnd, zEnd};
                uint64_t inStart[3], inEnd[3];
                for(int i = 0; i < 3; ++i){
                    inStart[vAxis[i]] = boundingBox[vAxis[i]] + vStart[i];
                    inEnd[vAxis[i]] = boundingBox[vAxis[i]] + vEnd[i];
                }
                std::string vWhy;
                const Clock::time_point vReadStart = Clock::now();
                try{
                    if(vTiff){
                        // whole slices, the region's Z-slab, as readTiffParallelWrapper reads them (one getTiffInfo,
                        // then the read with it, which reads an ImageJ stack with cpp-tiff's ImageJ reader)
                        TiffInfo vInfo;
                        if(!getTiffInfo(fileName, vInfo)){
                            const uint64_t vNow[3] = {vInfo.y, vInfo.x, vInfo.z};
                            vStatus = checkRead(vFile, vWhole, vType, vNow, tiffSampleType(vInfo));
                            if(!vStatus.ok()) return vStatus;
                            vData = readTiffParallelInfo(fileName, vInfo, NULL, 1, {inStart[2], inEnd[2]});
                        }
                    }
                    else{
                        // (a read past the end of a Zarr that is smaller now gives zeros, not an error)
                        zarr Zarr(vFile);
                        const bool v3D = Zarr.get_ndims() == 3;
                        const uint64_t vNow[3] = {v3D ? Zarr.get_shape(0) : 0, v3D ? Zarr.get_shape(1) : 0, v3D ? Zarr.get_shape(2) : 0};
                        vStatus = checkRead(vFile, vWhole, vType, vNow, zarrSampleType(Zarr.get_dtype()));
                        if(!vStatus.ok()) return vStatus;
                        // with vZyx in C order, the input's axis 2 (the image's x) fastest: a (z, y, x) Zarr
                        // is stored so, and the fill reads it as a (z, y, x) array in memory
                        vData = parallelReadZarrWriteWrapper(Zarr, true, {inStart[0], inStart[1], inStart[2]},
                                                             {inEnd[0], inEnd[1], inEnd[2]}, vZyx);
                    }
                }
                catch(const std::string& vError){ vWhy = vError; }
                catch(const std::exception& vError){ vWhy = vError.what(); }
                catch(...){ vWhy = "unknown error"; }
                vReadSeconds += secondsSince(vReadStart);
                // The readers return NULL on failure; don't let it zero-fill like padding.
                if(!vData) return Status(Code::ReadFailed, "could not read " + vFile + (vWhy.empty() ? "" : ": " + vWhy));
                // The buffer runs along the input's axes, axis 0 fastest (axis 2 with vZyx). A
                // TIFF read holds the file's whole pages, so the region starts at the box's row and
                // column inside them.
                const uint64_t vRows = vTiff ? vWhole[0] : inEnd[0] - inStart[0];
                const uint64_t vCols = vTiff ? vWhole[1] : inEnd[1] - inStart[1];
                const uint64_t vPages = inEnd[2] - inStart[2];
                const int64_t vInStride[3] = {vZyx ? (int64_t)(vCols*vPages) : 1,
                                              vZyx ? (int64_t)vPages : (int64_t)vRows,
                                              vZyx ? 1 : (int64_t)(vRows*vCols)};
                for(int i = 0; i < 3; ++i) vStride[i] = vInStride[vAxis[i]];
                const uint64_t vOffset = vTiff ? inStart[0] + inStart[1]*vRows : 0;
                vSrc = (const char*)vData + vOffset*vBytes;
            }
            ReadBuffer vHold(vData);

            const uint64_t vBase[3] = {vXbase, vYbase, vZbase};
            const uint64_t vLimit[3] = {vXlimit, vYlimit, vZlimit};
            vStatus = vWriter.writeRegion(vC, vT, vBase, vLimit, vSrc, x0, y0, z0, vStride);
            if(!vStatus.ok()) return vStatus;
            }
            }
            }
        }
    }

    vStatus = vWriter.finish();
    if(vStatus.ok()) reportTiming(aCallbacks, vReadSeconds, vWriter);
    return vStatus;
}

Status internalError(const char* aWhat){
    return Status(Code::Internal, std::string("Internal error: ") + aWhat);
}
Status internalError(const std::exception& aError){
    return Status(Code::Internal, detail::errorText("Internal error: ", aError));
}

// The inputs a reader takes, by extension: tiff .tif and .tiff in any case, zarr .zarr; an empty
// reader takes both.
bool isTiffName(const char* aName){
    const char* vDot = strrchr(aName, '.');
    if(!vDot) return false;
    std::string vExt(vDot + 1);
    for(size_t i = 0; i < vExt.size(); ++i) vExt[i] = (char)tolower((unsigned char)vExt[i]);
    return vExt == "tif" || vExt == "tiff";
}
bool isZarrName(const char* aName){
    const char* vDot = strrchr(aName, '.');
    return vDot && !strcmp(vDot, ".zarr");
}

// One folder's entries that the reader takes, appended to aEntries as (name, path); names that begin with "._"
// (the side files macOS writes on shares) are no inputs.
Status listFolder(const std::string& aFolder, const std::string& aReader,
                  std::vector<std::pair<std::string, std::string> >& aEntries){
    DIR* dir = opendir(aFolder.c_str());
    if (!dir){
        const int vErrno = errno;
        if(vErrno == ENOENT || vErrno == ENOTDIR){
            return Status(Code::NotFound, "Input folder \"" + aFolder + "\" does not exist or is not a folder.");
        }
        return Status(Code::ReadFailed, "Could not open input folder \"" + aFolder + "\": " + strerror(vErrno) + ".");
    }
    const std::unique_ptr<DIR, int(*)(DIR*)> vClose(dir, closedir);
    struct dirent* dp;
    // (readdir gives NULL at the end and on an error, which only errno tells apart)
    while (errno = 0, (dp = readdir(dir)) != NULL)
    {
        if(!strcmp(dp->d_name, ".") || !strcmp(dp->d_name, "..") || !strncmp(dp->d_name, "._", 2)) continue;
        const bool vTake = aReader == "tiff" ? isTiffName(dp->d_name) : aReader == "zarr" ? isZarrName(dp->d_name) :
                           isTiffName(dp->d_name) || isZarrName(dp->d_name);
        if(!vTake) continue;
        aEntries.push_back(std::make_pair(std::string(dp->d_name), detail::joinPath(aFolder, dp->d_name)));
    }
    const int vErrno = errno;
    if(vErrno) return Status(Code::ReadFailed, "Could not read input folder \"" + aFolder + "\": " + strerror(vErrno) + ".");
    return Status();
}

// strcmp order, with Windows' '\' compared as '/' so files sort the same on every platform (a 0x5C that is the
// trail byte of a double-byte character is not a '\': piwfile.h's forwardSlashes).
bool lessPath(const std::string& aA, const std::string& aB){
    #ifdef _WIN32
    const unsigned vCodePage = detail::fileApiCodePage();
    return strcmp(detail::forwardSlashes(aA, vCodePage).c_str(), detail::forwardSlashes(aB, vCodePage).c_str()) < 0;
    #else
    return strcmp(aA.c_str(), aB.c_str()) < 0;
    #endif
}

Status validateWrite(const WriteOptions& aOptions, const std::vector<Volume>& aVolumes){
    if(aOptions.outputFile.empty()) return Status(Code::InvalidArgument, "No output file was given.");
    if(!validDataType(aOptions.dataType)) return Status(Code::InvalidArgument, "Unknown data type " +
                                                        std::to_string((int)aOptions.dataType) + ".");
    for(int i = 0; i < 3; ++i){
        if(!aOptions.size[i] || aOptions.size[i] > UINT_MAX){
            return Status(Code::InvalidArgument, "The volume size " + sizeText(aOptions.size) + " must be 1 to " +
                          std::to_string(UINT_MAX) + " along every axis.");
        }
        if(aOptions.hasBlockSize && (!aOptions.blockSize[i] || aOptions.blockSize[i] > UINT_MAX)){
            return Status(Code::InvalidArgument, "Block sizes must be 1 to " + std::to_string(UINT_MAX) + ".");
        }
    }
    if(!aOptions.channels || !aOptions.timepoints){
        return Status(Code::InvalidArgument, "At least one channel and one time point are needed.");
    }
    const uint64_t vCount = (uint64_t)aOptions.channels*aOptions.timepoints;
    if(aVolumes.size() != vCount){
        return Status(Code::InvalidArgument, std::to_string(aVolumes.size()) + " volumes were given for " +
                      std::to_string(aOptions.channels) + " channels x " + std::to_string(aOptions.timepoints) +
                      " time points; one per channel and time point is needed.");
    }
    if(aOptions.numThreads < 0) return Status(Code::InvalidArgument, "The number of threads cannot be negative.");
    const Status vVoxels = checkVoxelSize(aOptions.voxelSize);
    if(!vVoxels.ok()) return vVoxels;
    for(size_t vI = 0; vI < aVolumes.size(); ++vI){
        const Volume& vVolume = aVolumes[vI];
        if(!vVolume.data) return Status(Code::InvalidArgument, "Volume " + std::to_string(vI) + " has no data.");
        // Positive strides, and the farthest element's offset must fit in 63 bits.
        uint64_t vLast = 0;
        for(int i = 0; i < 3; ++i){
            if(vVolume.stride[i] <= 0){
                return Status(Code::InvalidArgument, "Volume " + std::to_string(vI) + " has stride " +
                              std::to_string((long long)vVolume.stride[i]) + " along axis " + std::to_string(i) +
                              "; strides must be positive.");
            }
            const uint64_t vSpan = aOptions.size[i] - 1, vStep = (uint64_t)vVolume.stride[i];
            if(vSpan && vStep > ((uint64_t)INT64_MAX - vLast)/vSpan){
                return Status(Code::InvalidArgument, "Volume " + std::to_string(vI) + ": its strides overflow.");
            }
            vLast += vSpan*vStep;
        }
    }
    return checkOutputName(aOptions.outputFile);
}

// The write itself (options validated, library mutex held).
Status writeValidated(const WriteOptions& aOptions, const std::vector<Volume>& aVolumes, const Callbacks& aCallbacks){
    // The metadata first: a bad metadata option fails before the output is created.
    imsmeta::Metadata vMetadata;
    const std::string vMetadataError = imsmeta::resolveMetadataFields(aOptions, aOptions.channels, aOptions.timepoints, NULL, vMetadata);
    if(!vMetadataError.empty()) return Status(Code::InvalidArgument, vMetadataError);
    // Without a block size: 64 voxels an axis. For uint8 and uint16 images that ImarisWriter writes up to 256: it copies
    // every block, padding too, on the calling thread, which limits it with small or padded ones. So an axis of up to
    // 256 voxels is one block, and a longer one is cut into equal blocks, a multiple of 32 (others are slower to copy).
    // Not for uint32 and float32: the blocks move their histograms' bins, and so the display range and the thumbnail.
    uint64_t vBlock[3] = {64, 64, 64};
    if(aOptions.hasBlockSize) std::copy(aOptions.blockSize, aOptions.blockSize + 3, vBlock);
    else if(aOptions.dataType == DataType::UInt8 || aOptions.dataType == DataType::UInt16){
        detail::EngineImage vImage;
        vImage.type = aOptions.dataType;
        std::copy(aOptions.size, aOptions.size + 3, vImage.size);
        vImage.channels = (int)aOptions.channels;
        vImage.timepoints = (int)aOptions.timepoints;
        if(!detail::engineTakes(vImage)) for(int i = 0; i < 3; ++i){
            const uint64_t vParts = numBlocks(aOptions.size[i], 256);
            vBlock[i] = vParts == 1 ? aOptions.size[i] : numBlocks(numBlocks(aOptions.size[i], vParts), 32)*32;
        }
    }
    say(aCallbacks, "Block Sizes: %llu,%llu,%llu\n",
        (unsigned long long)vBlock[0], (unsigned long long)vBlock[1], (unsigned long long)vBlock[2]);
    say(aCallbacks, "Voxel Sizes: %f,%f,%f\n", aOptions.voxelSize[0], aOptions.voxelSize[1], aOptions.voxelSize[2]);
    const bpConverterTypesC_Size5D aImageSize = {
        (unsigned int)aOptions.size[0], (unsigned int)aOptions.size[1], (unsigned int)aOptions.size[2],
        aOptions.channels, aOptions.timepoints
    };
    const bpConverterTypesC_Size5D aBlockSize = {(unsigned int)vBlock[0], (unsigned int)vBlock[1], (unsigned int)vBlock[2], 1, 1};

    ImsWriter vWriter(aCallbacks, aOptions.verify);
    Status vStatus = vWriter.open(aOptions.dataType, aImageSize, aBlockSize, aOptions.voxelSize, vMetadata, aOptions.outputFile);
    if(!vStatus.ok()) return vStatus;
    const uint64_t vBase[3] = {0, 0, 0};
    const uint64_t vLimit[3] = {numBlocks(aOptions.size[0], vBlock[0]), numBlocks(aOptions.size[1], vBlock[1]),
                                numBlocks(aOptions.size[2], vBlock[2])};
    // Channels outside, time points inside, as the converter walks its files.
    for(unsigned vC = 0; vC < aOptions.channels; ++vC){
        for(unsigned vT = 0; vT < aOptions.timepoints; ++vT){
            say(aCallbacks, "Current Volume: channel %u, time point %u\n", vC, vT);
            if(cancelled(aCallbacks)) return cancelledStatus();
            const Volume& vVolume = aVolumes[(size_t)vC*aOptions.timepoints + vT];
            vStatus = vWriter.writeRegion(vC, vT, vBase, vLimit, vVolume.data, 0, 0, 0, vVolume.stride);
            if(!vStatus.ok()) return vStatus;
        }
    }
    vStatus = vWriter.finish();
    if(vStatus.ok()) reportTiming(aCallbacks, 0, vWriter);
    return vStatus;
}

}  // namespace

Status findInputFiles(const std::vector<std::string>& folders, const std::vector<std::string>& patterns,
                      const std::string& reader, std::vector<std::vector<std::string> >& files,
                      std::vector<std::string>& warnings) noexcept{
    try{
        warnings.clear();
        if(!reader.empty() && reader != "tiff" && reader != "zarr"){
            return Status(Code::InvalidArgument, "Reader type \"" + reader + "\" is not a supported reader type.");
        }
        std::vector<std::pair<std::string, std::string> > vEntries;   // (name, path) in every folder
        for(size_t vF = 0; vF < folders.size(); ++vF){
            Status vStatus = listFolder(folders[vF], reader, vEntries);
            if(!vStatus.ok()) return vStatus;
            for(size_t vG = 0; vG < vF; ++vG){   // under another spelling too, or through a link
                if(detail::sameFolder(folders[vG], folders[vF])){
                    return Status(Code::InvalidArgument, "Input folder \"" + folders[vF] + "\" was found twice (it is the same folder as \"" +
                                  folders[vG] + "\").");
                }
            }
        }
        std::vector<std::vector<std::string> > vFiles(patterns.size());
        for(size_t vE = 0; vE < vEntries.size(); ++vE){
            size_t vMatch = patterns.size();
            for(size_t vP = 0; vP < patterns.size(); ++vP){
                if(!strstr(vEntries[vE].first.c_str(), patterns[vP].c_str())) continue;
                if(vMatch != patterns.size()){
                    return Status(Code::InvalidArgument, vEntries[vE].second + " matches both pattern \"" + patterns[vMatch] +
                                  "\" and pattern \"" + patterns[vP] + "\"; every input must match one pattern.");
                }
                vMatch = vP;
            }
            if(vMatch != patterns.size()) vFiles[vMatch].push_back(vEntries[vE].second);
        }
        for(size_t vP = 0; vP < patterns.size(); ++vP){
            std::vector<std::string>& vChannel = vFiles[vP];
            if(vChannel.empty()){
                return Status(Code::NotFound, "Given pattern \"" + patterns[vP] + "\" was not found in any of the provided folders.");
            }
            std::sort(vChannel.begin(), vChannel.end(), lessPath);
            for(size_t vT = 1; vT < vChannel.size(); ++vT){
                if(vChannel[vT] == vChannel[vT - 1]){
                    return Status(Code::InvalidArgument, vChannel[vT] + " was found twice (is a folder given twice?).");
                }
            }
            if(reader.empty()){
                const bool vTiff = isTiffName(vChannel[0].c_str());
                for(size_t vT = 1; vT < vChannel.size(); ++vT){
                    if(isTiffName(vChannel[vT].c_str()) != vTiff){
                        return Status(Code::InvalidArgument, "Pattern \"" + patterns[vP] + "\" matches both TIFF and Zarr inputs (" +
                                      vChannel[0] + ", " + vChannel[vT] + "); give the reader.");
                    }
                }
            }
        }
        for(size_t vP = 1; vP < patterns.size(); ++vP){
            if(vFiles[vP].size() == vFiles[0].size()) continue;
            std::string vCounts;
            for(size_t vQ = 0; vQ < patterns.size(); ++vQ){
                vCounts += (vQ ? ", \"" : "\"") + patterns[vQ] + "\" " + std::to_string(vFiles[vQ].size());
            }
            return Status(Code::InvalidArgument, "The channels have different numbers of files: " + vCounts +
                          "; every channel needs one file per time point.");
        }
        detail::checkPairing(patterns, vFiles, warnings);
        files.swap(vFiles);
        return Status();
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

namespace detail {
// What convert() checks before it creates its output, without converting (src/cluster.cpp's plan):
// the options, the metadata, every input's sample type and shape, the bounding box. aSize: the
// output's Imaris X, Y, Z; aMetadata: the metadata the conversion would write.
Status inspectConversion(const ConvertOptions& aOptions, uint64_t aSize[3], DataType& aType, imsmeta::Metadata& aMetadata){
    endTeamWithThread();
    try{
        Status vStatus = validate(aOptions);
        if(!vStatus.ok()) return vStatus;
        uint64_t vShape[3] = {0, 0, 0}, vChunks[3] = {0, 0, 0};
        std::vector<Shape> vShapes;
        vStatus = inspectInputs(aOptions, aMetadata, vShape, vChunks, aType, vShapes);
        if(!vStatus.ok()) return vStatus;
        if(aOptions.hasBoundingBox) for(int i = 0; i < 3; ++i) vShape[i] = aOptions.boundingBox[i + 3] - aOptions.boundingBox[i];
        int vAxis[3];
        imarisAxes(aOptions, vAxis);
        for(int i = 0; i < 3; ++i) aSize[i] = vShape[vAxis[i]];
        if(aSize[0] > UINT_MAX || aSize[1] > UINT_MAX || aSize[2] > UINT_MAX || aOptions.files.size() > UINT_MAX || aOptions.files[0].size() > UINT_MAX){
            return Status(Code::Unsupported, "The image size does not fit the Imaris writer (at most " + std::to_string(UINT_MAX) + " per axis).");
        }
        return Status();
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}
}  // namespace detail

Status findInputFiles(const std::vector<std::string>& folders, const std::vector<std::string>& patterns,
                      const std::string& reader, std::vector<std::vector<std::string> >& files) noexcept{
    std::vector<std::string> vWarnings;
    return findInputFiles(folders, patterns, reader, files, vWarnings);
}

Status findInputFiles(const std::vector<std::string>& folders, const std::vector<std::string>& patterns,
                      std::vector<std::vector<std::string> >& files) noexcept{
    return findInputFiles(folders, patterns, std::string(), files);
}

Status convert(const ConvertOptions& options, const Callbacks& callbacks) noexcept{
    piw::detail::takeStandardDescriptors();
    try{
        Status vStatus = validate(options);
        if(!vStatus.ok()) return vStatus;
        std::lock_guard<std::mutex> vLock(detail::libraryMutex());
        ThreadCount vThreads(options.numThreads);
        return convertValidated(options, callbacks);
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

namespace detail {
Status convertPart(const ConvertOptions& options, const Callbacks& callbacks, PartPlaces& places, PartChunks& part) noexcept{
    takeStandardDescriptors();
    try{
        Status vStatus = validate(options);
        if(!vStatus.ok()) return vStatus;
        std::lock_guard<std::mutex> vLock(libraryMutex());
        ThreadCount vThreads(options.numThreads);
        return convertValidated(options, callbacks, &places, &part);
    }
    catch(const std::exception& vError){ return internalError(vError.what()); }
    catch(...){ return internalError("unknown exception"); }
}

void wideBlock(uint64_t aInputX, uint64_t aInputY, uint64_t aInputRows, uint64_t aChunkRows, uint64_t& aX, uint64_t& aY){
    if(aX >= aInputX) return;
    const uint64_t vArea = aX*std::min(aY, aInputY);
    aX = std::min(vArea, aInputX);
    aY = vArea/aX;
    // whole chunks of the output, so that none stays open until the next block
    const uint64_t vWhole = aInputRows && aChunkRows % aInputRows == 0 ? aChunkRows/aInputRows : 1;
    if(aY > vWhole) aY -= aY % vWhole;
}
}  // namespace detail

Status writeVolumes(const WriteOptions& options, const std::vector<Volume>& volumes, const Callbacks& callbacks) noexcept{
    piw::detail::takeStandardDescriptors();
    try{
        Status vStatus = validateWrite(options, volumes);
        if(!vStatus.ok()) return vStatus;
        std::lock_guard<std::mutex> vLock(libraryMutex());
        ThreadCount vThreads(options.numThreads);
        return writeValidated(options, volumes, callbacks);
    }
    catch(const std::exception& vError){ return internalError(vError); }
    catch(...){ return internalError("unknown exception"); }
}

const char* version() noexcept{
    return PIW_VERSION;
}

int defaultThreads() noexcept{
    return omp_get_max_threads();
}

}  // namespace piw
