// The stored chunks of an .ims file, read and decoded on several threads: the parts of imsread.cpp that do the work of
// readIms and of imsInfo's checksums. No HDF5 call is made here, so any thread may run it: a chunk's bytes are read with
// pread at the address HDF5 gave, decoded in the thread's own buffer, and its samples go from their shuffled byte
// planes straight into the caller's array.
#ifndef PIW_CHUNKREAD_H
#define PIW_CHUNKREAD_H

#include "blockcopy.h"   // TransposeTile
#include "lz4block.h"
#include <errno.h>
#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif
#include <algorithm>
#include <atomic>
#include <climits>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace piw {
namespace detail {

// Memory of one thread: grows without a copy and is not filled with zeros.
class RawBuffer {
public:
    RawBuffer() : mSize(0) {}
    uint8_t* get(size_t size){
        if(size > mSize || !mData){
            mData.reset();
            mSize = 0;
            mData.reset(new uint8_t[size]);
            mSize = size;
        }
        return mData.get();
    }
private:
    std::unique_ptr<uint8_t[]> mData;
    size_t mSize;
};

// More bytes than a chunk of raw bytes can be stored in, whatever the size of the lz4 filter's blocks (a block of one
// byte takes six): a stored size above it is damaged, and no memory is asked for it.
inline uint64_t storedLimit(uint64_t raw){ return 8*raw + 1024; }

// The threads for n chunks that each take bytes of memory while they are worked on: together at most 512 MiB (chunks of
// this library are 1 MiB).
inline int threadsFor(int threads, size_t n, uint64_t bytes){
    const uint64_t fit = ((uint64_t)512 << 20)/std::max<uint64_t>(bytes, 1);
    return (int)std::max<uint64_t>(1, std::min<uint64_t>(std::min<uint64_t>((uint64_t)std::max(threads, 1), n), fit));
}

// The first failure of a team: of a read (its errno), or a text.
struct ReadFailure {
    bool failed = false;
    int error = 0;
    std::string text;
};

// work(thread, i) for every i below n, in this order, on at most the given number of threads. It returns an errno, or 0
// and a text (its last argument) that is empty when all went well; the first failure or exception ends the team. The
// threads are the call's own, not an OpenMP team: libgomp keeps a team for the thread's next region, and a forked child
// has it in its memory without the threads, so that a region there waits for them without end.
template<class Work>
void runTeam(size_t n, int threads, const Work& work, ReadFailure& failure){
    std::atomic<size_t> next(0);
    std::atomic<bool> stop(false);
    std::mutex mutex;            // of failure and thrown
    std::exception_ptr thrown;   // none may leave a thread
    const auto body = [&](int id){
        try{
            std::string text;
            while(!stop){
                const size_t i = next.fetch_add(1);
                if(i >= n) break;
                const int error = work(id, i, text);
                if(!error && text.empty()) continue;
                std::lock_guard<std::mutex> lock(mutex);
                if(!failure.failed){
                    failure.failed = true;
                    failure.error = error;
                    failure.text.swap(text);
                }
                stop = true;
            }
        }
        catch(...){
            std::lock_guard<std::mutex> lock(mutex);
            if(!thrown) thrown = std::current_exception();
            stop = true;
        }
    };
    std::vector<std::thread> team;
    const size_t helpers = std::min<size_t>(n, (size_t)std::max(threads, 1));
    try{
        team.reserve(helpers);   // push_back must not throw: it would destroy a running thread
        for(size_t id = 1; id < helpers; ++id) team.push_back(std::thread(body, (int)id));
    }
    catch(...){}                 // fewer threads, down to the caller's alone
    body(0);
    for(std::thread& t : team) t.join();
    if(thrown) std::rethrow_exception(thrown);
}

// ---------------- the pages of the output ----------------
// The output is often memory that nobody has touched yet: the system gives it a page at the first write to it, and Linux
// fills a page of 2 MiB (transparent huge pages) with zeros before it sees that another thread was given the same one
// meanwhile. Threads that decode neighbouring chunks write to the same planes, so most of that work was done several
// times. Here one thread touches each 2 MiB of the output first, just before a chunk needs it, and the others wait for it.
// A touch leaves every byte as it is: the output may hold an image already, which a read that fails, or one of the same
// image by another process into shared memory, must not change. Other systems have no such pages: nothing is done there.
#ifdef __linux__
class OutputPages {
public:
    static const uint64_t kBlock = (uint64_t)2 << 20;
    // Of the output of the region [start, end) with these strides (positive, in samples of bytes bytes). Only one of some
    // size, without gaps, since the memory in them is the caller's and may have no page yet, and with its Z planes one after
    // the other (else a chunk's runs are as long as the output, and looking through them for every chunk takes long); else
    // nothing is touched.
    OutputPages(void* out, const uint64_t start[3], const uint64_t end[3], const int64_t stride[3], size_t bytes, int threads)
        : mOut((uint8_t*)out), mFirst(0), mBlocks(0), mBytes(bytes), mThreads((size_t)std::max(threads, 1)) {
        uint64_t voxels = 1;
        bool dense = true;
        const int fast = stride[0] < stride[1] ? 0 : 1;
        for(int a : {fast, 1 - fast, 2}){
            mStart[a] = start[a];
            mEnd[a] = end[a];
            mStride[a] = (uint64_t)stride[a]*bytes;
            const uint64_t n = end[a] - start[a];
            dense = dense && (n == 1 || (uint64_t)stride[a] == voxels);
            voxels *= n;
        }
        if(threads < 2 || !dense || voxels*bytes < 8*kBlock) return;
        mFirst = (uint64_t)(uintptr_t)mOut/kBlock;
        const size_t blocks = (size_t)(((uint64_t)(uintptr_t)mOut + voxels*bytes - 1)/kBlock - mFirst + 1);
        mState.reset(new std::atomic<uint8_t>[blocks]);
        for(size_t i = 0; i < blocks; ++i) mState[i].store(0, std::memory_order_relaxed);
        mBlocks = blocks;
    }
    // Touches what the part of a chunk (dims chunk, at origin) inside the region lies in: a run of the output in each Z
    // plane. Each thread begins with another plane, so that those of neighbouring chunks take different blocks.
    void touch(int thread, const uint64_t chunk[3], const uint64_t origin[3]){
        if(!mBlocks) return;
        uint64_t n[3], at = (uint64_t)(uintptr_t)mOut, length = mBytes;
        for(int a = 0; a < 3; ++a){
            const uint64_t lo = std::max(origin[a], mStart[a]), hi = std::min(origin[a] + chunk[a], mEnd[a]);
            if(lo >= hi) return;
            n[a] = hi - lo;
            at += (lo - mStart[a])*mStride[a];
            if(a < 2) length += (n[a] - 1)*mStride[a];
        }
        const uint64_t begin = (uint64_t)thread*n[2]/mThreads;
        for(int round = 0; round < 2; ++round) for(uint64_t z = 0; z < n[2]; ++z){   // first what nobody has taken, then wait for the rest
            const uint64_t from = at + (z + begin)%n[2]*mStride[2];
            for(uint64_t b = from/kBlock; b <= (from + length - 1)/kBlock; ++b){
                std::atomic<uint8_t>& state = mState[(size_t)(b - mFirst)];
                if(state.load(std::memory_order_acquire) == 2) continue;
                uint8_t none = 0;
                if(state.compare_exchange_strong(none, 1)){
                    // A 0 for a 0, else nothing: for the system a write, which gives the page. (Not a read first, nor an
                    // addition of 0, which a compiler may turn into a read: a page of a read is not yet the output's own.)
                    uint8_t zero = 0;
                    __atomic_compare_exchange_n(std::max(mOut, (uint8_t*)(uintptr_t)(b*kBlock)), &zero, (uint8_t)0, false, __ATOMIC_RELAXED, __ATOMIC_RELAXED);
                    state.store(2, std::memory_order_release);
                }
                else if(round) while(state.load(std::memory_order_acquire) != 2) std::this_thread::yield();
            }
        }
    }
private:
    uint8_t* mOut;
    uint64_t mFirst;                                  // the first block's number: its address over kBlock
    size_t mBlocks, mBytes, mThreads;
    uint64_t mStart[3], mEnd[3], mStride[3];          // the strides in bytes
    std::unique_ptr<std::atomic<uint8_t>[]> mState;   // 0: not touched, 1: a thread is at it, 2: done
};
#else
class OutputPages {
public:
    OutputPages(void*, const uint64_t[3], const uint64_t[3], const int64_t[3], size_t, int) {}
    void touch(int, const uint64_t[3], const uint64_t[3]) {}
};
#endif

#ifndef _WIN32
const size_t kMostRead = (size_t)1 << 30;   // bytes of one pread: macOS refuses more than INT_MAX, Linux reads less than asked

// Reads size bytes at from; an errno, EIO where the file ends before them.
inline int readAt(int fd, uint8_t* to, uint64_t size, uint64_t from){
    while(size){
        const ssize_t n = pread(fd, to, (size_t)std::min<uint64_t>(size, kMostRead), (off_t)from);
        if(n < 0 && errno == EINTR) continue;
        if(n < 0) return errno ? errno : EIO;
        if(n == 0) return EIO;
        to += n;
        from += (uint64_t)n;
        size -= (uint64_t)n;
    }
    return 0;
}

// Reads the n chunks of size(i) bytes at address(i), in this order, and calls use(thread, i, bytes, text) for each.
// The system is asked for the bytes up to kReadAhead in front of the chunks being read (network storage answers many
// requests at a time), in pieces of 1 MiB, since it reads no more than its largest request for one call.
const uint64_t kReadAhead = (uint64_t)256 << 20;
template<class Address, class Size, class Use>
void readChunks(int fd, size_t n, uint64_t limit, int threads, const Address& address, const Size& size, const Use& use,
                ReadFailure& failure){
    std::vector<RawBuffer> buffers((size_t)threads);
    #if defined(POSIX_FADV_WILLNEED)
    std::atomic<size_t> asked(0);
    std::atomic<uint64_t> askedBytes(0), readBytes(0);
    #endif
    runTeam(n, threads, [&](int thread, size_t i, std::string& text) -> int {
        const uint64_t bytes = size(i);
        if(bytes > limit) return EIO;
        #if defined(POSIX_FADV_WILLNEED)
        while(asked < n && askedBytes < readBytes + kReadAhead){
            const size_t a = asked.fetch_add(1);
            if(a >= n) break;
            const uint64_t all = size(a);
            askedBytes += all;
            if(a < i || all > limit) continue;
            for(uint64_t at = 0; at < all; at += (uint64_t)1 << 20)
                posix_fadvise(fd, (off_t)(address(a) + at), (off_t)std::min<uint64_t>(all - at, (uint64_t)1 << 20), POSIX_FADV_WILLNEED);
        }
        #endif
        uint8_t* stored = buffers[(size_t)thread].get((size_t)bytes);
        const int error = readAt(fd, stored, bytes, address(i));
        #if defined(POSIX_FADV_WILLNEED)
        readBytes += bytes;
        #endif
        if(error) return error;
        use(thread, i, stored, text);
        return 0;
    }, failure);
}
#endif

// ---------------- the lz4 filter ----------------
// Undoes it for a chunk or filter output of want bytes: [8 B raw size][4 B block size], then per block [4 B stored size]
// [data], all big-endian; which blocks are not compressed: src/lz4block.h.
inline uint64_t bigEndian(const uint8_t* p, int n){
    uint64_t v = 0;
    for(int i = 0; i < n; ++i) v = v << 8 | p[i];
    return v;
}
inline bool lz4Header(const uint8_t* in, size_t size, uint64_t& raw){
    if(size < 12) return false;
    raw = bigEndian(in, 8);
    return true;
}
inline bool lz4DecodeTo(const uint8_t* in, size_t size, uint8_t* out, size_t want){
    uint64_t raw = 0;
    if(!lz4Header(in, size, raw) || raw != want) return false;
    const uint64_t block = bigEndian(in + 8, 4);
    if(!block) return false;
    size_t at = 12, done = 0;
    while(done < want){
        const size_t part = (size_t)std::min<uint64_t>(block, want - done);
        if(size - at < 4) return false;
        const size_t stored = (size_t)bigEndian(in + at, 4);
        at += 4;
        if(stored > size - at) return false;
        if(!lz4BlockTo(in + at, stored, out + done, part)) return false;
        at += stored;
        done += part;
    }
    return true;
}

// ---------------- samples from their byte planes ----------------
// Sample k of a shuffled chunk of N samples has its byte b at b*N + k. These give the n samples from first on.
template<class T>
inline void joinPlanes(const uint8_t* planes, size_t N, size_t first, size_t n, T* out){   // uint8_t: a copy
    memcpy(out, planes + first, n);
    (void)N;
}
template<>
inline void joinPlanes<uint16_t>(const uint8_t* planes, size_t N, size_t first, size_t n, uint16_t* out){
    const uint8_t* a = planes + first;
    const uint8_t* b = a + N;
    size_t k = 0;
    #if defined(__SSE2__)
    for(; k + 16 <= n; k += 16){
        const __m128i va = _mm_loadu_si128((const __m128i*)(a + k)), vb = _mm_loadu_si128((const __m128i*)(b + k));
        _mm_storeu_si128((__m128i*)(out + k), _mm_unpacklo_epi8(va, vb));
        _mm_storeu_si128((__m128i*)(out + k + 8), _mm_unpackhi_epi8(va, vb));
    }
    #endif
    uint8_t* to = (uint8_t*)out;
    for(; k < n; ++k){ to[2*k] = a[k]; to[2*k + 1] = b[k]; }
}
template<>
inline void joinPlanes<uint32_t>(const uint8_t* planes, size_t N, size_t first, size_t n, uint32_t* out){
    const uint8_t* a = planes + first;
    const uint8_t* b = a + N;
    const uint8_t* c = b + N;
    const uint8_t* d = c + N;
    size_t k = 0;
    #if defined(__SSE2__)
    for(; k + 16 <= n; k += 16){
        const __m128i va = _mm_loadu_si128((const __m128i*)(a + k)), vb = _mm_loadu_si128((const __m128i*)(b + k));
        const __m128i vc = _mm_loadu_si128((const __m128i*)(c + k)), vd = _mm_loadu_si128((const __m128i*)(d + k));
        const __m128i ab0 = _mm_unpacklo_epi8(va, vb), ab1 = _mm_unpackhi_epi8(va, vb);
        const __m128i cd0 = _mm_unpacklo_epi8(vc, vd), cd1 = _mm_unpackhi_epi8(vc, vd);
        _mm_storeu_si128((__m128i*)(out + k), _mm_unpacklo_epi16(ab0, cd0));
        _mm_storeu_si128((__m128i*)(out + k + 4), _mm_unpackhi_epi16(ab0, cd0));
        _mm_storeu_si128((__m128i*)(out + k + 8), _mm_unpacklo_epi16(ab1, cd1));
        _mm_storeu_si128((__m128i*)(out + k + 12), _mm_unpackhi_epi16(ab1, cd1));
    }
    #endif
    uint8_t* to = (uint8_t*)out;
    for(; k < n; ++k){ to[4*k] = a[k]; to[4*k + 1] = b[k]; to[4*k + 2] = c[k]; to[4*k + 3] = d[k]; }
}

// One plane of nx x ny samples, X contiguous and rows fromRow apart, to an array with Y contiguous and X stepX apart.
template<class T>
inline void transposePlane(const T* from, size_t fromRow, size_t nx, size_t ny, T* to, uint64_t stepX){
    const size_t K = (size_t)TransposeTile<T>::K;
    size_t y = 0;
    for(; y + K <= ny; y += K){
        size_t x = 0;
        for(; x + K <= nx; x += K) TransposeTile<T>::copy(from + y*fromRow + x, (int64_t)fromRow, to + y + x*stepX, stepX);
        for(size_t j = y; j < y + K; ++j) for(size_t i = x; i < nx; ++i) to[j + i*stepX] = from[j*fromRow + i];
    }
    for(; y < ny; ++y) for(size_t i = 0; i < nx; ++i) to[y + i*stepX] = from[y*fromRow + i];
}

// The part of a decoded chunk (dims chunk, X fastest, at origin; its bytes still shuffled or not) inside [start, end),
// to the output (strides positive, in samples). plane: room for one Z plane of the chunk.
template<class T>
void placeChunk(const uint8_t* data, bool shuffled, const uint64_t chunk[3], const uint64_t origin[3], const uint64_t start[3],
                const uint64_t end[3], T* out, const int64_t stride[3], RawBuffer& plane){
    uint64_t lo[3], n[3];
    for(int a = 0; a < 3; ++a){
        lo[a] = std::max(origin[a], start[a]);
        const uint64_t hi = std::min(origin[a] + chunk[a], end[a]);
        if(lo[a] >= hi) return;
        n[a] = hi - lo[a];
    }
    const size_t N = (size_t)(chunk[0]*chunk[1]*chunk[2]), row = (size_t)chunk[0];
    for(uint64_t z = 0; z < n[2]; ++z){
        T* to = out + (int64_t)(lo[0] - start[0])*stride[0] + (int64_t)(lo[1] - start[1])*stride[1] + (int64_t)(lo[2] + z - start[2])*stride[2];
        const size_t first = (size_t)(lo[0] - origin[0]) + ((size_t)(lo[1] - origin[1]) + (size_t)(lo[2] + z - origin[2])*(size_t)chunk[1])*row;
        if(stride[0] == 1){
            for(uint64_t y = 0; y < n[1]; ++y){
                if(shuffled) joinPlanes(data, N, first + (size_t)y*row, (size_t)n[0], to + (int64_t)y*stride[1]);
                else memcpy(to + (int64_t)y*stride[1], (const T*)data + first + (size_t)y*row, (size_t)n[0]*sizeof(T));
            }
            continue;
        }
        const T* from = (const T*)data + first;
        if(shuffled){
            T* joined = (T*)plane.get(row*(size_t)chunk[1]*sizeof(T));
            if(n[0] == row) joinPlanes(data, N, first, row*(size_t)n[1], joined);
            else for(uint64_t y = 0; y < n[1]; ++y) joinPlanes(data, N, first + (size_t)y*row, (size_t)n[0], joined + (size_t)y*row);
            from = joined;
        }
        if(stride[1] == 1) transposePlane(from, row, (size_t)n[0], (size_t)n[1], to, (uint64_t)stride[0]);
        else for(uint64_t y = 0; y < n[1]; ++y)
            for(uint64_t x = 0; x < n[0]; ++x) to[(int64_t)x*stride[0] + (int64_t)y*stride[1]] = from[(size_t)y*row + (size_t)x];
    }
}

}  // namespace detail
}  // namespace piw

#endif
