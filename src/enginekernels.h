// The per-chunk arithmetic of the direct engine (engine.cpp): the pyramid's box average and the byte shuffle, and for
// uint8 and uint16 the value counts. Each gives ImarisWriter's result; tests/enginetest.cpp compares the
// SSE2 forms with the scalar ones and the average with ImarisWriter's float arithmetic. The scalar forms are what
// arm64 runs (fixed strides and no aliasing tricks, so the compiler vectorizes them).
#ifndef PIW_ENGINEKERNELS_H
#define PIW_ENGINEKERNELS_H

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <vector>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace piw {
namespace detail {

// ---------------- the pyramid step ----------------
// ImarisWriter's ResampleBlockT sums the 1 to 8 voxels of a box as float, divides by their number and truncates. For
// uint8 and uint16 the sum is at most 8 x 65535, exact in float, and so is its division by a power of two: an integer
// sum and a shift give the same value.

// One output row: out[x] = the average of the SX x SY x SZ box at in[SX*x], rows and planes apart as given.
template<class T, int SX, int SY, int SZ>
inline void averageRowScalar(const T* in, size_t row, size_t plane, T* out, size_t n){
    const unsigned shift = (SX - 1) + (SY - 1) + (SZ - 1);
    for(size_t x = 0; x < n; ++x){
        uint32_t sum = 0;
        for(int k = 0; k < SZ; ++k)
            for(int j = 0; j < SY; ++j)
                for(int i = 0; i < SX; ++i) sum += in[SX*x + i + j*row + k*plane];
        out[x] = (T)(sum >> shift);
    }
}

#if defined(__SSE2__)
// The sums of neighbours (p[0] + p[1], p[2] + p[3], ...) of 8 uint16 as 4 uint32, of 16 uint8 as 8 uint16
inline __m128i pairSums(const uint16_t* p){
    const __m128i v = _mm_loadu_si128((const __m128i*)p);
    return _mm_add_epi32(_mm_and_si128(v, _mm_set1_epi32(0xffff)), _mm_srli_epi32(v, 16));
}
inline __m128i pairSums(const uint8_t* p){
    const __m128i v = _mm_loadu_si128((const __m128i*)p);
    return _mm_add_epi16(_mm_and_si128(v, _mm_set1_epi16(0xff)), _mm_srli_epi16(v, 8));
}
// The 2x2 (SZ = 1) or 2x2x2 box, as many whole vectors of the row as fit; returns the output voxels written.
template<int SZ>
inline size_t averageRowSse2(const uint16_t* in, size_t row, size_t plane, uint16_t* out, size_t n){
    const __m128i bias32 = _mm_set1_epi32(32768), bias16 = _mm_set1_epi16(-32768);
    size_t x = 0;
    for(; x + 8 <= n; x += 8){
        __m128i s[2];
        for(int h = 0; h < 2; ++h){
            const uint16_t* p = in + 2*x + 8*h;
            s[h] = _mm_add_epi32(pairSums(p), pairSums(p + row));
            if(SZ == 2) s[h] = _mm_add_epi32(s[h], _mm_add_epi32(pairSums(p + plane), pairSums(p + plane + row)));
            // SSE2 packs 32 to 16 bits with signed saturation only: shifted to the signed range and back
            s[h] = _mm_sub_epi32(_mm_srli_epi32(s[h], SZ + 1), bias32);
        }
        _mm_storeu_si128((__m128i*)(out + x), _mm_xor_si128(_mm_packs_epi32(s[0], s[1]), bias16));
    }
    return x;
}
template<int SZ>
inline size_t averageRowSse2(const uint8_t* in, size_t row, size_t plane, uint8_t* out, size_t n){
    size_t x = 0;
    for(; x + 16 <= n; x += 16){
        __m128i s[2];
        for(int h = 0; h < 2; ++h){
            const uint8_t* p = in + 2*x + 16*h;
            s[h] = _mm_add_epi16(pairSums(p), pairSums(p + row));   // at most 8 x 255: fits in 16 bits
            if(SZ == 2) s[h] = _mm_add_epi16(s[h], _mm_add_epi16(pairSums(p + plane), pairSums(p + plane + row)));
            s[h] = _mm_srli_epi16(s[h], SZ + 1);
        }
        _mm_storeu_si128((__m128i*)(out + x), _mm_packus_epi16(s[0], s[1]));
    }
    return x;
}
#endif

// float32 and uint32: the sum is rounded at each step, so it is ImarisWriter's own: every voxel as a float, added from 0
// along X, then Y, then Z. (Of two NaN, or infinities that cancel, the sum has the bits the processor's operand order
// gives, which is the compiler's choice: NaN in both files, maybe with another sign.)
inline void storeAverage(float v, float* out){ *out = v; }
inline void storeAverage(float v, uint32_t* out){ *out = v < 4294967296.0f ? (uint32_t)v : 4294967295u; }   // rounded up to 2^32
template<class T, int SX, int SY, int SZ>
inline void averageRowFloatScalar(const T* in, size_t row, size_t plane, T* out, size_t n){
    for(size_t x = 0; x < n; ++x){
        float sum = 0;
        for(int k = 0; k < SZ; ++k)
            for(int j = 0; j < SY; ++j)
                for(int i = 0; i < SX; ++i) sum += (float)in[SX*x + i + j*row + k*plane];
        storeAverage(sum/(float)(SX*SY*SZ), out + x);
    }
}
#if defined(__SSE2__)
inline __m128 loadAsFloat(const float* p){ return _mm_loadu_ps(p); }
inline __m128 loadAsFloat(const uint32_t* p){   // both halves are exact, so the sum is rounded once, as the scalar cast is
    const __m128i v = _mm_loadu_si128((const __m128i*)p);
    return _mm_add_ps(_mm_mul_ps(_mm_cvtepi32_ps(_mm_srli_epi32(v, 16)), _mm_set1_ps(65536.0f)),
                      _mm_cvtepi32_ps(_mm_and_si128(v, _mm_set1_epi32(0xffff))));
}
inline void storeAverages(__m128 v, float* out){ _mm_storeu_ps(out, v); }
inline void storeAverages(__m128 v, uint32_t* out){   // SSE2 casts to int32 only: less 2^31 from there on
    const __m128 half = _mm_set1_ps(2147483648.0f), high = _mm_cmpge_ps(v, half);
    const __m128i low31 = _mm_cvttps_epi32(_mm_sub_ps(v, _mm_and_ps(high, half)));
    const __m128i cast = _mm_xor_si128(low31, _mm_slli_epi32(_mm_castps_si128(high), 31));
    const __m128i over = _mm_castps_si128(_mm_cmpge_ps(v, _mm_set1_ps(4294967296.0f)));   // 4294967295
    _mm_storeu_si128((__m128i*)out, _mm_or_si128(cast, over));
}
// A box of 2 along X, as many whole vectors of the row as fit; returns the output voxels written.
template<class T, int SY, int SZ>
inline size_t averageRowFloatSse2(const T* in, size_t row, size_t plane, T* out, size_t n){
    const __m128 part = _mm_set1_ps(1.0f/(float)(2*SY*SZ));   // a power of two: the product is the quotient
    size_t x = 0;
    for(; x + 4 <= n; x += 4){
        __m128 sum = _mm_setzero_ps();
        for(int k = 0; k < SZ; ++k)
            for(int j = 0; j < SY; ++j){
                const T* p = in + 2*x + j*row + k*plane;
                const __m128 a = loadAsFloat(p), b = loadAsFloat(p + 4);
                sum = _mm_add_ps(sum, _mm_shuffle_ps(a, b, _MM_SHUFFLE(2, 0, 2, 0)));   // the boxes' first voxels, then
                sum = _mm_add_ps(sum, _mm_shuffle_ps(a, b, _MM_SHUFFLE(3, 1, 3, 1)));   // their second ones
            }
        storeAverages(_mm_mul_ps(sum, part), out + x);
    }
    return x;
}
#endif

template<class T, int SX, int SY, int SZ>
inline void averageRow(const T* in, size_t row, size_t plane, T* out, size_t n, std::false_type){   // uint8, uint16
    size_t x = 0;
#if defined(__SSE2__)
    if(SX == 2 && SY == 2) x = averageRowSse2<SZ>(in, row, plane, out, n);
#endif
    averageRowScalar<T, SX, SY, SZ>(in + SX*x, row, plane, out + x, n - x);
}
template<class T, int SX, int SY, int SZ>
inline void averageRow(const T* in, size_t row, size_t plane, T* out, size_t n, std::true_type){    // uint32, float32
    size_t x = 0;
#if defined(__SSE2__)
    if(SX == 2) x = averageRowFloatSse2<T, SY, SZ>(in, row, plane, out, n);
#endif
    averageRowFloatScalar<T, SX, SY, SZ>(in + SX*x, row, plane, out + x, n - x);
}
template<class T, int SX, int SY, int SZ>
inline void averageRow(const T* in, size_t row, size_t plane, T* out, size_t n){
    averageRow<T, SX, SY, SZ>(in, row, plane, out, n, std::integral_constant<bool, sizeof(T) == 4>());
}

// The box average of count voxels along X, Y, Z (multiples of the strides, each 1 or 2). in and out have their own
// row and plane distances, in elements.
template<class T, int SX, int SY, int SZ>
inline void averageBlock(const T* in, size_t inRow, size_t inPlane, const uint64_t count[3], T* out, size_t outRow, size_t outPlane){
    for(uint64_t z = 0; z < count[2]/SZ; ++z)
        for(uint64_t y = 0; y < count[1]/SY; ++y)
            averageRow<T, SX, SY, SZ>(in + SY*y*inRow + SZ*z*inPlane, inRow, inPlane, out + y*outRow + z*outPlane, count[0]/SX);
}
template<class T>
inline void averageBlock(const int stride[3], const T* in, size_t inRow, size_t inPlane, const uint64_t count[3],
                         T* out, size_t outRow, size_t outPlane){
    switch((stride[0] - 1) + 2*(stride[1] - 1) + 4*(stride[2] - 1)){
        case 0: averageBlock<T, 1, 1, 1>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 1: averageBlock<T, 2, 1, 1>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 2: averageBlock<T, 1, 2, 1>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 3: averageBlock<T, 2, 2, 1>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 4: averageBlock<T, 1, 1, 2>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 5: averageBlock<T, 2, 1, 2>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 6: averageBlock<T, 1, 2, 2>(in, inRow, inPlane, count, out, outRow, outPlane); break;
        case 7: averageBlock<T, 2, 2, 2>(in, inRow, inPlane, count, out, outRow, outPlane); break;
    }
}

// ---------------- the value counts ----------------
// How often each value occurs (the histograms are made from these 256 or 65,536 counts). Two tables, filled with
// alternate voxels: neighbours are often equal, and one table would make each increment wait for the one before it.
// The counters are 32-bit, half the cache of 64-bit ones, so the counts must be moved out (moveTo) before one could
// overflow: full(n) says when. aLimit is that bound; tests set a small one.
template<class T>
class ValueCounts {
    static_assert(sizeof(T) <= 2, "one count a value: for uint8 and uint16 only");
public:
    static const size_t kValues = (size_t)1 << (8*sizeof(T));
    explicit ValueCounts(uint64_t aLimit = UINT32_MAX) : mLimit(aLimit), mCounted(0), mZeros(0), mCounts(2*kValues, 0) {}

    bool full(uint64_t aMore) const { return mCounted + aMore > mLimit; }
    void add(const T* v, size_t n){
        uint32_t* a = mCounts.data();
        uint32_t* b = a + kValues;
        size_t i = 0;
        for(; i + 2 <= n; i += 2){ ++a[v[i]]; ++b[v[i + 1]]; }
        if(i < n) ++a[v[i]];
        mCounted += n;
    }
    void addZeros(uint64_t n){ mZeros += n; }   // a 64-bit count of its own: never full
    // Adds the counts of the values [aFirst, aLast) to aTotals and clears them. Disjoint ranges may be moved by
    // different threads; restart() then says that all were.
    void moveTo(uint64_t* aTotals, size_t aFirst, size_t aLast){
        uint32_t* a = mCounts.data();
        uint32_t* b = a + kValues;
        for(size_t i = aFirst; i < aLast; ++i) aTotals[i] += (uint64_t)a[i] + b[i];
        if(aFirst == 0) aTotals[0] += mZeros;
        std::fill(a + aFirst, a + aLast, 0u);
        std::fill(b + aFirst, b + aLast, 0u);
    }
    void restart(){ mCounted = 0; mZeros = 0; }

private:
    uint64_t mLimit, mCounted, mZeros;
    std::vector<uint32_t> mCounts;
};
template<class T> const size_t ValueCounts<T>::kValues;

// In its place for float32 and uint32, whose histograms are made otherwise (enginechains.h): nothing to do.
template<class T>
struct NoCounts {
    static const size_t kValues = 0;
    bool full(uint64_t) const { return false; }
    void add(const T*, size_t){}
    void addZeros(uint64_t){}
    void moveTo(uint64_t*, size_t, size_t){}
    void restart(){}
};
template<class T> const size_t NoCounts<T>::kValues;

// ---------------- the codec's first step ----------------
// The bytes of n uint16 samples grouped by position: every low byte, then every high byte (imscore.h's shuffle2).
inline void shuffleBytesScalar(const uint16_t* in, size_t n, uint8_t* out){
    for(size_t i = 0; i < n; ++i){
        out[i] = (uint8_t)(in[i] & 0xff);
        out[n + i] = (uint8_t)(in[i] >> 8);
    }
}
inline void shuffleBytes(const uint16_t* in, size_t n, uint8_t* out){
#if defined(__SSE2__)
    const __m128i low = _mm_set1_epi16(0xff);
    size_t i = 0;
    for(; i + 16 <= n; i += 16){
        const __m128i a = _mm_loadu_si128((const __m128i*)(in + i)), b = _mm_loadu_si128((const __m128i*)(in + i + 8));
        _mm_storeu_si128((__m128i*)(out + i), _mm_packus_epi16(_mm_and_si128(a, low), _mm_and_si128(b, low)));
        _mm_storeu_si128((__m128i*)(out + n + i), _mm_packus_epi16(_mm_srli_epi16(a, 8), _mm_srli_epi16(b, 8)));
    }
    for(; i < n; ++i){
        out[i] = (uint8_t)(in[i] & 0xff);
        out[n + i] = (uint8_t)(in[i] >> 8);
    }
#else
    shuffleBytesScalar(in, n, out);
#endif
}

// The same for uint32: the lowest bytes, then the second, third and highest (imscore.h's shuffleN).
inline void shuffleBytesScalar(const uint32_t* in, size_t n, uint8_t* out){
    for(size_t i = 0; i < n; ++i) for(size_t b = 0; b < 4; ++b) out[b*n + i] = (uint8_t)(in[i] >> (8*b));
}
inline void shuffleBytes(const uint32_t* in, size_t n, uint8_t* out){
    size_t i = 0;
#if defined(__SSE2__)
    const __m128i low = _mm_set1_epi32(0xff);
    for(; i + 16 <= n; i += 16){
        __m128i v[4];
        for(size_t k = 0; k < 4; ++k) v[k] = _mm_loadu_si128((const __m128i*)(in + i + 4*k));
        for(size_t b = 0; b < 4; ++b){
            const __m128i x = _mm_packs_epi32(_mm_and_si128(v[0], low), _mm_and_si128(v[1], low));
            const __m128i y = _mm_packs_epi32(_mm_and_si128(v[2], low), _mm_and_si128(v[3], low));
            _mm_storeu_si128((__m128i*)(out + b*n + i), _mm_packus_epi16(x, y));
            for(size_t k = 0; k < 4; ++k) v[k] = _mm_srli_epi32(v[k], 8);
        }
    }
#endif
    for(; i < n; ++i) for(size_t b = 0; b < 4; ++b) out[b*n + i] = (uint8_t)(in[i] >> (8*b));
}

// Whether the n bytes are all 0 (n >= 1): the first is, and each equals the next.
inline bool allZero(const void* data, size_t n){
    const char* p = (const char*)data;
    return p[0] == 0 && memcmp(p, p + 1, n - 1) == 0;
}

}  // namespace detail
}  // namespace piw

#endif
