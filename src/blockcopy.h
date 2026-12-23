// Copies from a volume in memory into the blocks a writer takes: the row and tile copies shared by the Imaris
// writer's fill (converter.cpp) and the direct engine (engine.cpp).
#ifndef PIW_BLOCKCOPY_H
#define PIW_BLOCKCOPY_H

#include <omp.h>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

namespace piw {
namespace detail {

// Blocks of kFillSmall bytes or more are filled one at a time, their rows by up to 16 threads
// (forBlockRows); smaller ones several at a time (FillPool, ImsWriter::writeRegion in converter.cpp).
const uint64_t kFillSmall = 8ull << 20;

// Runs fn(r0, r1) over the rows [0, nRows) of one block. No OpenMP here: an OpenMP region per
// block (thousands per volume) kept the idle workers spinning between regions for the whole
// conversion, on the cores that ImarisWriter's compression threads need. Blocks of 8 MiB or more
// are copied by threads that live only for this call; smaller ones on the caller's thread.
template<typename F>
inline void forBlockRows(uint64_t nRows, uint64_t blockBytes, const F& fn){
    const int nThreads = std::min(omp_get_max_threads(), 16);
    if(blockBytes < kFillSmall || nThreads <= 1){
        fn(0, nRows);
        return;
    }
    const uint64_t rowsPerChunk = 64;
    std::atomic<uint64_t> next(0);
    auto worker = [&](){
        for(;;){
            const uint64_t r0 = next.fetch_add(rowsPerChunk);
            if(r0 >= nRows) break;
            fn(r0, std::min(r0 + rowsPerChunk, nRows));
        }
    };
    std::vector<std::thread> threads;
    threads.reserve(nThreads - 1);
    try{ for(int i = 0; i < nThreads - 1; ++i) threads.emplace_back(worker); }
    catch(...){}   // fewer threads, down to the caller's alone
    worker();
    for(auto& t : threads) t.join();
}

// Copies one K x K tile, transposed: d[i + j*ds] = s[i*ss + j] for i, j < K. Scalar here; SSE2
// versions (always there on x86-64) below.
template<typename T>
struct TransposeTile {
    static const int K = 8;
    static void copy(const T* s, int64_t ss, T* d, uint64_t ds){
        for(int i = 0; i < K; ++i)
            for(int j = 0; j < K; ++j) d[i + j*ds] = s[i*ss + j];
    }
};
#if defined(__SSE2__)
template<>
struct TransposeTile<uint8_t> {
    static const int K = 16;
    static void copy(const uint8_t* s, int64_t ss, uint8_t* d, uint64_t ds){
        __m128i a[16], b[16];
        for(int i = 0; i < 16; ++i) a[i] = _mm_loadu_si128((const __m128i*)(s + i*ss));
        for(int round = 0; round < 4; ++round){   // interleaving row i with row i + 8 four times transposes the tile
            for(int i = 0; i < 8; ++i){
                b[2*i] = _mm_unpacklo_epi8(a[i], a[i + 8]);
                b[2*i + 1] = _mm_unpackhi_epi8(a[i], a[i + 8]);
            }
            for(int i = 0; i < 16; ++i) a[i] = b[i];
        }
        for(int j = 0; j < 16; ++j) _mm_storeu_si128((__m128i*)(d + j*ds), a[j]);
    }
};
template<>
struct TransposeTile<uint16_t> {
    static const int K = 8;
    static void copy(const uint16_t* s, int64_t ss, uint16_t* d, uint64_t ds){
        __m128i r[8], a[8], b[8];
        for(int i = 0; i < 8; ++i) r[i] = _mm_loadu_si128((const __m128i*)(s + i*ss));
        for(int i = 0; i < 4; ++i){
            a[2*i] = _mm_unpacklo_epi16(r[2*i], r[2*i + 1]);
            a[2*i + 1] = _mm_unpackhi_epi16(r[2*i], r[2*i + 1]);
        }
        for(int i = 0; i < 2; ++i){
            b[4*i] = _mm_unpacklo_epi32(a[4*i], a[4*i + 2]);
            b[4*i + 1] = _mm_unpackhi_epi32(a[4*i], a[4*i + 2]);
            b[4*i + 2] = _mm_unpacklo_epi32(a[4*i + 1], a[4*i + 3]);
            b[4*i + 3] = _mm_unpackhi_epi32(a[4*i + 1], a[4*i + 3]);
        }
        for(int j = 0; j < 4; ++j){
            _mm_storeu_si128((__m128i*)(d + (2*j)*ds), _mm_unpacklo_epi64(b[j], b[j + 4]));
            _mm_storeu_si128((__m128i*)(d + (2*j + 1)*ds), _mm_unpackhi_epi64(b[j], b[j + 4]));
        }
    }
};
template<typename T>
struct TransposeTile4 {
    static const int K = 4;
    static void copy(const T* s, int64_t ss, T* d, uint64_t ds){
        const __m128i r0 = _mm_loadu_si128((const __m128i*)(s)), r1 = _mm_loadu_si128((const __m128i*)(s + ss));
        const __m128i r2 = _mm_loadu_si128((const __m128i*)(s + 2*ss)), r3 = _mm_loadu_si128((const __m128i*)(s + 3*ss));
        const __m128i t0 = _mm_unpacklo_epi32(r0, r1), t1 = _mm_unpacklo_epi32(r2, r3);
        const __m128i t2 = _mm_unpackhi_epi32(r0, r1), t3 = _mm_unpackhi_epi32(r2, r3);
        _mm_storeu_si128((__m128i*)(d), _mm_unpacklo_epi64(t0, t1));
        _mm_storeu_si128((__m128i*)(d + ds), _mm_unpackhi_epi64(t0, t1));
        _mm_storeu_si128((__m128i*)(d + 2*ds), _mm_unpacklo_epi64(t2, t3));
        _mm_storeu_si128((__m128i*)(d + 3*ds), _mm_unpackhi_epi64(t2, t3));
    }
};
template<> struct TransposeTile<uint32_t> : TransposeTile4<uint32_t> {};
template<> struct TransposeTile<float> : TransposeTile4<float> {};
#endif

// Copies n voxels along X, Y, Z of a source whose X stride is not 1 (strides in elements) to dst: in lines along
// the source axis with the smallest stride, so the source is read in contiguous runs (for a (z, y, x)
// C-contiguous array: along its x, which is Imaris Y) and never element by element with a large stride. When
// that axis is contiguous and the destination's X runs across the lines (the (z, y, x) case), K x K tiles are
// transposed at once, which keeps the writes into the block contiguous too: 1.4 s -> 0.5 s for the 757 M voxels
// of a 1 GB tile, against 0.37 s for the row memcpy of an X-contiguous source (one thread, 64^3 uint16 blocks).
// aBlockBytes: the size that decides whether the rows are shared among threads (forBlockRows).
template<typename T>
inline void copyStrided(T* dst, const uint64_t aDstStride[3], const T* origin, const int64_t aStride[3],
                        const uint64_t aCount[3], uint64_t aBlockBytes){
    int inner = 0;
    for(int a = 1; a < 3; ++a) if(aStride[a] < aStride[inner]) inner = a;
    const int middle = inner == 0 ? 1 : 0;              // of the other two, the one with the
    const int outer = inner == 2 ? 1 : 2;               // smaller block stride runs faster
    const uint64_t n = aCount[inner], nMiddle = aCount[middle], nOuter = aCount[outer];
    const int64_t sIn = aStride[inner], sMid = aStride[middle], sOut = aStride[outer];
    const uint64_t dIn = aDstStride[inner], dMid = aDstStride[middle], dOut = aDstStride[outer];
    if(sIn == 1 && middle == 0){
        const uint64_t K = TransposeTile<T>::K;
        const uint64_t nTiles = (nMiddle + K - 1)/K;
        forBlockRows(nTiles*nOuter, aBlockBytes, [&](uint64_t r0, uint64_t r1){   // rows: (tile of X, outer)
            for(uint64_t r = r0; r < r1; ++r){
                const uint64_t m0 = (r % nTiles)*K, o = r / nTiles;
                const uint64_t mEnd = std::min(m0 + K, nMiddle);
                const T* s = origin + (int64_t)o*sOut;
                T* d = dst + o*dOut;
                uint64_t j = 0;
                if(mEnd - m0 == K){
                    for(; j + K <= n; j += K) TransposeTile<T>::copy(s + (int64_t)m0*sMid + j, sMid, d + m0 + j*dIn, dIn);
                }
                for(uint64_t m = m0; m < mEnd; ++m){             // what is left of the lines
                    const T* sl = s + (int64_t)m*sMid;
                    T* dl = d + m;
                    for(uint64_t i = j; i < n; ++i) dl[i*dIn] = sl[i];
                }
            }
        });
        return;
    }
    forBlockRows(nMiddle*nOuter, aBlockBytes, [&](uint64_t r0, uint64_t r1){
        for(uint64_t r = r0; r < r1; ++r){
            const uint64_t m = r % nMiddle, o = r / nMiddle;
            const T* s = origin + (int64_t)m*sMid + (int64_t)o*sOut;
            T* d = dst + m*dMid + o*dOut;
            if(sIn == 1){
                for(uint64_t i = 0; i < n; ++i) d[i*dIn] = s[i];
            } else {
                for(uint64_t i = 0; i < n; ++i) d[i*dIn] = s[(int64_t)i*sIn];
            }
        }
    });
}

// fillBlock (converter.cpp) for sources whose X stride is not 1: the in-image part of the block (aValid voxels of
// aBlock) from origin, the rest zeros.
template<typename T>
inline void fillBlockStrided(T* buf, const T* origin, const uint64_t aBlock[3], const uint64_t aValid[3],
                             const int64_t aStride[3]){
    const uint64_t blockElems = aBlock[0]*aBlock[1]*aBlock[2];
    if(aValid[0] < aBlock[0] || aValid[1] < aBlock[1] || aValid[2] < aBlock[2]) memset(buf, 0, blockElems*sizeof(T));
    const uint64_t bufStride[3] = {1, aBlock[0], aBlock[0]*aBlock[1]};
    copyStrided(buf, bufStride, origin, aStride, aValid, blockElems*sizeof(T));
}

}  // namespace detail
}  // namespace piw

#endif
