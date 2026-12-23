// The histograms of float32 and uint32 levels in the direct engine (engine.cpp), and the levels themselves.
//
// For these types ImarisWriter counts in bins that widen while values come in (bpHistogramBuilderAdaptive), so that a
// level's histogram depends on the order of its chunks. A level has up to 16 builders; each counts chunks of its own,
// one after the other, and at the end they are merged in their order. ImarisWriter's level 0 has a fixed order: that in
// which the caller's blocks complete the chunks. It follows from the sizes, so each builder's chunks are listed here
// beforehand (a chain), and whichever thread is free counts the next one: the result is ImarisWriter's, for every
// number of threads. In the levels above, ImarisWriter's order is that in which its threads finish, which changes from
// run to run; here it is that of the chunks' numbers (engine.cpp), always the same.
#ifndef PIW_ENGINECHAINS_H
#define PIW_ENGINECHAINS_H

#include "blockcopy.h"
#include "bpHistogram.h"
#include "imscore.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>
#include <vector>

namespace piw {
namespace detail {

typedef std::array<uint64_t, 3> Xyz;

struct Level {
    Xyz size, block, grid;     // voxels, voxels per chunk, chunks
    int stride[3];             // 1 or 2: the box averaged into a voxel of the next level
    uint64_t chunks, voxels;   // in the level; per chunk (padding included)
    uint64_t first;            // the level's first chunk in a volume's chunk list
    Xyz chunkAt(uint64_t i) const { Xyz c = {{i % grid[0], (i/grid[0]) % grid[1], i/(grid[0]*grid[1])}}; return c; }
    uint64_t indexOf(const Xyz& c) const { return c[0] + grid[0]*(c[1] + grid[1]*c[2]); }
    // Chunk c's voxels along axis a: [begin, end), the end inside the image.
    uint64_t begin(const Xyz& c, int a) const { return c[a]*block[a]; }
    uint64_t end(const Xyz& c, int a) const { return std::min((c[a] + 1)*block[a], size[a]); }
};

// Use: beginVolume; for each region beginRegion, add for every chunk the region completes, order (one thread); then, on
// any threads, run for each of level 0's chains and hand for every chunk with a buffer of its own; at the end of the
// region finished must be true; after the last region histogram for each level.
template<class T>
class HistogramChains {
    static_assert(sizeof(T) == 4, "uint8 and uint16 have exact counts instead (ValueCounts)");
public:
    // block: EngineImage::block. release: takes back the buffer of a chunk that is counted (on any thread).
    HistogramChains(const std::vector<Level>& levels, const uint64_t block[3], const std::function<void(T*)>& release)
        : mLevels(levels), mRelease(release), mSource(NULL), mPlanned(0), mLeft(0) {
        for(int a = 0; a < 3; ++a) mBlock[a] = block[a];
        const Level& last = levels.back();
        mLink.resize((size_t)(last.first + last.chunks));
    }

    void beginVolume(){
        mChains.clear();
        mChains.resize(mLevels.size());
        for(size_t r = 0; r < mLevels.size(); ++r){
            const uint64_t builders = std::min<uint64_t>(16, (mLevels[r].chunks + 63)/64);   // bpImsImage3D's
            for(uint64_t b = 0; b < builders; ++b) mChains[r].push_back(std::unique_ptr<Chain>(new Chain()));
        }
    }

    // The region [lo, hi), its voxels as Engine::writeRegion has them. src is read until the region is finished.
    void beginRegion(const uint64_t lo[3], const uint64_t hi[3], const T* src, const int64_t stride[3]){
        for(int a = 0; a < 3; ++a){ mLo[a] = lo[a]; mHi[a] = hi[a]; mStride[a] = stride[a]; }
        mSource = src;
        mPlanned = mLeft = 0;
        mCompleted.clear();
        for(std::vector<std::unique_ptr<Chain> >& level : mChains)
            for(std::unique_ptr<Chain>& chain : level){ chain->links.clear(); chain->next = 0; }
    }
    // The region completes this chunk. Above level 0 in the order in which they are to be counted.
    void add(size_t r, uint64_t index){
        if(r > 0){ append(r, index, false); return; }
        // ImarisWriter gets the region's blocks one after the other (Z outside, then Y, then X), takes each slice by
        // slice, and goes after each slice through the chunks that the block touches. A chunk is complete with the
        // block of its last voxel, and in it with the chunk's last slice.
        const Level& level = mLevels[0];
        const Xyz c = level.chunkAt(index);
        Completed done;
        for(int a = 0; a < 3; ++a) done.first[(size_t)(2 - a)] = (std::min(level.end(c, a), mHi[a]) - 1)/mBlock[a];
        done.first[3] = std::min(level.end(c, 2), mHi[2]);
        done.first[4] = c[1];
        done.first[5] = c[0];
        done.second = index;
        mCompleted.push_back(done);
    }
    void order(){
        std::sort(mCompleted.begin(), mCompleted.end());
        const Level& level = mLevels[0];
        for(const Completed& done : mCompleted){
            const Xyz c = level.chunkAt(done.second);
            bool inRegion = true;   // read from it once more; else its shared buffer is waited for
            for(int a = 0; a < 3; ++a) inRegion = inRegion && level.begin(c, a) >= mLo[a] && level.end(c, a) <= mHi[a];
            append(0, done.second, inRegion);
        }
        mPlanned = mCompleted.size();
    }

    size_t chains() const { return mChains[0].size(); }   // of level 0
    uint64_t planned() const { return mPlanned; }         // level 0's chunks of this region

    // Counts what is ready of level 0's chain b, unless a thread is at it. room: the calling thread's, for a chunk's
    // voxels. stopped is asked before each chunk; once it says so, the chain is not counted any more.
    template<class Stopped> void run(size_t b, std::vector<T>& room, const Stopped& stopped){ count(0, *mChains[0][b], room, stopped); }
    // The chunk (added in this region) is in the buffer data, which is this object's from now on.
    template<class Stopped> void hand(size_t r, uint64_t index, T* data, std::vector<T>& room, const Stopped& stopped){
        Chain& chain = chainOf(r, index);
        {
            std::lock_guard<std::mutex> lock(chain.mutex);
            Link& link = chain.links[(size_t)mLink[(size_t)(mLevels[r].first + index)]];
            link.data = data;
            link.ready = true;
        }
        count(r, chain, room, stopped);
    }

    bool finished() const { return mLeft == 0; }   // every chunk added in this region is counted

    // Level r's histogram once the volume is complete, as bpImsImage3D::GetHistogram. False: it does not count every
    // voxel of the level.
    bool histogram(size_t r, imscore::ColorHist& hist) const {
        const std::vector<std::unique_ptr<Chain> >& chains = mChains[r];
        bpHistogramBuilderAdaptive merged;
        if(chains.size() > 1) for(const std::unique_ptr<Chain>& chain : chains) if(chain->builder) merged.Merge(*chain->builder);
        if(chains.size() == 1 && !chains[0]->builder) return false;
        const bpHistogram found = chains.size() > 1 ? merged.GetHistogram() : chains[0]->builder->GetHistogram();
        hist.hmin = found.GetMin();
        hist.hmax = found.GetMax();
        hist.bins.resize((size_t)found.GetNumberOfBins());
        uint64_t counted = 0;
        for(size_t i = 0; i < hist.bins.size(); ++i) counted += hist.bins[i] = found.GetCount(i);
        return counted == mLevels[r].size[0]*mLevels[r].size[1]*mLevels[r].size[2];
    }

    // The chunks in the order in which chain b of level r counts them in this region (for tests/enginechainstest.cpp).
    std::vector<uint64_t> listed(size_t r, size_t b) const {
        std::vector<uint64_t> chunks;
        for(const Link& link : mChains[r][b]->links) chunks.push_back(link.index);
        return chunks;
    }

private:
    struct Link { uint64_t index; bool ready; T* data; };   // data: its buffer; NULL: read from the region
    struct Chain {
        std::mutex mutex;
        std::vector<Link> links;   // of this region
        size_t next = 0;
        bool busy = false;         // a thread counts link next
        std::unique_ptr<bpHistogramBuilderAdaptive> builder;   // made with the first chunk, as ImarisWriter's
    };
    typedef std::pair<std::array<uint64_t, 6>, uint64_t> Completed;   // when; the chunk

    Chain& chainOf(size_t r, uint64_t index){   // bpImsImage3D::GetHistogramBuilderIndexForBlock
        const Xyz c = mLevels[r].chunkAt(index);
        return *mChains[r][(size_t)((c[0] + 4*c[1] + 3*c[2]) % mChains[r].size())];
    }
    void append(size_t r, uint64_t index, bool ready){
        Chain& chain = chainOf(r, index);
        mLink[(size_t)(mLevels[r].first + index)] = (uint32_t)chain.links.size();
        const Link link = {index, ready, NULL};
        chain.links.push_back(link);
        ++mLeft;
    }

    // A thread that finds the next chunk ready counts it and goes on. A chunk that is not complete yet stops the
    // chain, and the thread that hands it in takes the chain up again.
    template<class Stopped>
    void count(size_t r, Chain& chain, std::vector<T>& room, const Stopped& stopped){
        for(bool first = true;; first = false){
            Link link;
            {
                std::lock_guard<std::mutex> lock(chain.mutex);
                if(first){
                    if(chain.busy) return;
                    chain.busy = true;
                }
                if(chain.next == chain.links.size() || !chain.links[chain.next].ready){ chain.busy = false; return; }
                link = chain.links[chain.next++];
            }
            if(stopped()) return;   // busy for good: nobody else goes on with it either
            if(!chain.builder) chain.builder.reset(new bpHistogramBuilderAdaptive());
            size_t voxels;
            const T* values = voxelsOf(mLevels[r], link, room, voxels);
            add(*chain.builder, values, voxels);
            if(link.data) mRelease(link.data);
            --mLeft;
        }
    }
    static void add(bpHistogramBuilderAdaptive& builder, const float* v, size_t n){ builder.AddValues(v, n); }
    static void add(bpHistogramBuilderAdaptive& builder, const uint32_t* v, size_t n){ builder.AddValues((const bpUInt32*)v, n); }

    // The chunk's voxels inside the image, one behind the other.
    const T* voxelsOf(const Level& level, const Link& link, std::vector<T>& room, size_t& voxels) const {
        const Xyz c = level.chunkAt(link.index);
        uint64_t n[3], all = 1;
        for(int a = 0; a < 3; ++a) all *= n[a] = level.end(c, a) - level.begin(c, a);
        voxels = (size_t)all;
        if(link.data && n[0] == level.block[0] && n[1] == level.block[1]) return link.data;
        const T* from = link.data;
        int64_t step[3] = {1, (int64_t)level.block[0], (int64_t)(level.block[0]*level.block[1])};
        if(!link.data){
            from = mSource;
            for(int a = 0; a < 3; ++a){
                step[a] = mStride[a];
                from += (int64_t)(level.begin(c, a) - mLo[a])*step[a];
            }
        }
        if(room.size() < voxels) room.resize((size_t)level.voxels);
        const uint64_t to[3] = {1, n[0], n[0]*n[1]};
        if(step[0] == 1){
            for(uint64_t z = 0; z < n[2]; ++z)
                for(uint64_t y = 0; y < n[1]; ++y)
                    memcpy(room.data() + y*to[1] + z*to[2], from + (int64_t)y*step[1] + (int64_t)z*step[2], (size_t)n[0]*sizeof(T));
        } else {
            copyStrided(room.data(), to, from, step, n, 0);   // 0: on this thread alone
        }
        return room.data();
    }

    const std::vector<Level>& mLevels;
    const std::function<void(T*)> mRelease;
    uint64_t mBlock[3];
    uint64_t mLo[3], mHi[3];                 // the region
    const T* mSource;
    int64_t mStride[3];
    std::vector<std::vector<std::unique_ptr<Chain> > > mChains;   // [r][builder]
    std::vector<uint32_t> mLink;             // of each chunk of the volume: its place in its chain
    std::vector<Completed> mCompleted;       // level 0's chunks of this region
    uint64_t mPlanned;
    std::atomic<uint64_t> mLeft;             // added and not yet counted
};

// In their place for uint8 and uint16: nothing to do.
template<class T>
struct NoChains {
    NoChains(const std::vector<Level>&, const uint64_t*, const std::function<void(T*)>&) {}
    void beginVolume(){}
    void beginRegion(const uint64_t*, const uint64_t*, const T*, const int64_t*){}
    void add(size_t, uint64_t){}
    void order(){}
    size_t chains() const { return 0; }
    uint64_t planned() const { return 0; }
    template<class Stopped> void run(size_t, std::vector<T>&, const Stopped&){}
    template<class Stopped> void hand(size_t, uint64_t, T*, std::vector<T>&, const Stopped&){}
    bool finished() const { return true; }
    bool histogram(size_t, imscore::ColorHist&) const { return false; }
};

}  // namespace detail
}  // namespace piw

#endif
