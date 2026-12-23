// The order in which the direct engine counts the voxels of float32 and uint32 images (src/enginechains.h):
//   - level 0's chunks per builder, and the region that completes each, against a simulation of ImarisWriter, which gets
//     the caller's blocks one after the other, copies them slice by slice, and gives a chunk to its builder with the
//     slice that completes it: 10,000 random images, chunks, blocks and regions (-C);
//   - the histograms of level 0 and of a level above, counted by 1 to 4 threads that take the chains and hand in the
//     chunks in any order, against ImarisWriter's builders filled in the simulated order: random float32 and uint32
//     voxels, also NaN and outliers, sources of any axis order;
//   - time points in one display range (imscore::channelColorHistMulti): a value just below the upper limit, whose place
//     rounds to one past the last bin, counts in the last bin;
//   - a chunk that was never handed in: the region is not finished, and there is no histogram.
//   usage: enginechainsTest <not used> <not used> [images] [seed]
#include "enginechains.h"
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <random>
#include <string>
#include <thread>
using namespace piw::detail;

static int gFailures = 0;
static void check(bool ok, const std::string& what){
    if(ok) return;
    if(++gFailures <= 20) std::printf("  FAIL: %s\n", what.c_str());
}

static Level makeLevel(const Xyz& size, const Xyz& block, uint64_t first){
    Level l;
    l.size = size; l.block = block; l.first = first;
    l.chunks = l.voxels = 1;
    for(int a = 0; a < 3; ++a){
        l.stride[a] = 1;
        l.grid[a] = (size[a] + block[a] - 1)/block[a];
        l.chunks *= l.grid[a];
        l.voxels *= block[a];
    }
    return l;
}
static std::string text(const Xyz& v){ return std::to_string(v[0]) + "x" + std::to_string(v[1]) + "x" + std::to_string(v[2]); }

struct Region { Xyz lo, hi; };
struct Case {
    std::vector<Level> levels;
    Xyz block;                      // the caller's
    std::vector<Region> regions;
    std::string what;
};
static Case randomCase(std::mt19937& rng, uint64_t most){
    Case c;
    Xyz size, chunk, region;
    const bool thin = rng() % 8 == 0;   // a row of chunks along one axis: of several builders some get none
    const int along = (int)(rng() % 3);
    for(int a = 0; a < 3; ++a){
        chunk[a] = (uint64_t)1 << (rng() % 5);
        size[a] = 1 + rng() % (chunk[a]*(1 + rng() % (thin && a == along ? 300 : most)));
        c.block[a] = rng() % 3 ? (uint64_t)1 << (rng() % 7) : 1 + rng() % 50;
        while(size[a]/c.block[a] > 40) c.block[a] *= 2;
        const uint64_t blocks = (size[a] + c.block[a] - 1)/c.block[a], parts = rng() % 3 ? 1 : 1 + rng() % 4;
        region[a] = c.block[a]*((blocks + parts - 1)/parts);
        if(thin && a != along){ size[a] = 1 + rng() % chunk[a]; c.block[a] = region[a] = size[a]; }
        if(rng() % 12 == 0) c.block[a] = region[a] = size[a] + rng() % 9;   // a block larger than the image
    }
    c.levels.push_back(makeLevel(size, chunk, 0));
    c.levels.push_back(makeLevel(size, chunk, c.levels[0].chunks));   // another level, of any shape
    Region r;
    for(r.lo[2] = 0; r.lo[2] < size[2]; r.lo[2] += region[2])
        for(r.lo[1] = 0; r.lo[1] < size[1]; r.lo[1] += region[1])
            for(r.lo[0] = 0; r.lo[0] < size[0]; r.lo[0] += region[0]){
                for(int a = 0; a < 3; ++a) r.hi[a] = std::min(r.lo[a] + region[a], size[a]);
                c.regions.push_back(r);
            }
    c.what = "image " + text(size) + ", chunks " + text(chunk) + ", blocks " + text(c.block) + ", regions " + text(region);
    return c;
}

typedef std::vector<std::vector<uint64_t> > Lists;   // [builder]: chunks
static size_t builderOf(const Level& level, uint64_t index, size_t builders){
    const Xyz c = level.chunkAt(index);
    return (size_t)((c[0] + 4*c[1] + 3*c[2]) % builders);
}
// What each builder gets from ImarisWriter while it copies the region; left: the voxels each chunk still waits for.
static Lists simulate(const Level& level, const Xyz& block, const Region& r, std::vector<uint64_t>& left, size_t builders){
    Lists lists(builders);
    for(uint64_t bz = r.lo[2]; bz < r.hi[2]; bz += block[2])
        for(uint64_t by = r.lo[1]; by < r.hi[1]; by += block[1])
            for(uint64_t bx = r.lo[0]; bx < r.hi[0]; bx += block[0]){
                const uint64_t ex = std::min(bx + block[0], r.hi[0]), ey = std::min(by + block[1], r.hi[1]), ez = std::min(bz + block[2], r.hi[2]);
                for(uint64_t z = bz; z < ez; ++z)
                    for(uint64_t cy = by/level.block[1]; cy*level.block[1] < ey; ++cy)
                        for(uint64_t cx = bx/level.block[0]; cx*level.block[0] < ex; ++cx){
                            const uint64_t nx = std::min(ex, (cx + 1)*level.block[0]) - std::max(bx, cx*level.block[0]);
                            const uint64_t ny = std::min(ey, (cy + 1)*level.block[1]) - std::max(by, cy*level.block[1]);
                            const Xyz c = {{cx, cy, z/level.block[2]}};
                            const uint64_t index = level.indexOf(c);
                            if((left[(size_t)index] -= nx*ny) == 0) lists[builderOf(level, index, builders)].push_back(index);
                        }
            }
    return lists;
}
static std::vector<uint64_t> allVoxels(const Level& level){
    std::vector<uint64_t> left((size_t)level.chunks, 1);
    for(uint64_t i = 0; i < level.chunks; ++i){
        const Xyz c = level.chunkAt(i);
        for(int a = 0; a < 3; ++a) left[(size_t)i] *= level.end(c, a) - level.begin(c, a);
    }
    return left;
}
// The voxels of chunk c that lie in the region.
static uint64_t inRegion(const Level& level, const Xyz& c, const Region& r){
    uint64_t n = 1;
    for(int a = 0; a < 3; ++a){
        const uint64_t lo = std::max(level.begin(c, a), r.lo[a]), hi = std::min(level.end(c, a), r.hi[a]);
        if(lo >= hi) return 0;
        n *= hi - lo;
    }
    return n;
}
// As the engine: tells the chains the chunks that the region completes, in row order, and returns them.
template<class T>
static std::vector<uint64_t> addCompleted(HistogramChains<T>& chains, const Level& level, const Region& r, std::vector<uint64_t>& left){
    std::vector<uint64_t> done;
    for(uint64_t i = 0; i < level.chunks; ++i){
        const uint64_t n = inRegion(level, level.chunkAt(i), r);
        if(n && (left[(size_t)i] -= n) == 0){ chains.add(0, i); done.push_back(i); }
    }
    return done;
}

static void orderTest(int images, std::mt19937& rng){
    uint64_t chunks = 0, builders = 0;
    for(int k = 0; k < images; ++k){
        const Case c = randomCase(rng, k % 20 ? 9 : 40);
        const Level& level = c.levels[0];
        HistogramChains<float> chains(c.levels, c.block.data(), [](float*){});
        chains.beginVolume();
        std::vector<uint64_t> left = allVoxels(level), leftOfWriter = left;
        const float none = 0;
        const int64_t stride[3] = {1, 1, 1};
        for(size_t i = 0; i < c.regions.size(); ++i){
            const Region& r = c.regions[i];
            chains.beginRegion(r.lo.data(), r.hi.data(), &none, stride);
            const size_t done = addCompleted(chains, level, r, left).size();
            chains.order();
            const Lists want = simulate(level, c.block, r, leftOfWriter, chains.chains());
            bool same = chains.planned() == done && chains.finished() == (done == 0);
            for(size_t b = 0; b < want.size(); ++b) same = same && chains.listed(0, b) == want[b];
            check(same, c.what + ", region " + std::to_string(i) + ": not ImarisWriter's order");
        }
        check(std::count(left.begin(), left.end(), 0u) == (std::ptrdiff_t)left.size() && leftOfWriter == left, c.what + ": chunks not complete");
        chunks += level.chunks;
        builders = std::max<uint64_t>(builders, chains.chains());
    }
    std::printf("[order] %d images, %llu chunks, up to %llu builders\n", images, (unsigned long long)chunks, (unsigned long long)builders);
    check(builders == 16, "no image with 16 builders");
}

static void add(bpHistogramBuilderAdaptive& b, const float* v, size_t n){ b.AddValues(v, n); }
static void add(bpHistogramBuilderAdaptive& b, const uint32_t* v, size_t n){ b.AddValues((const bpUInt32*)v, n); }
static void randomValues(std::vector<float>& v, std::mt19937& rng){
    std::normal_distribution<float> normal(0, 1);
    const int kind = (int)(rng() % 4);
    for(float& f : v){
        const uint32_t r = rng();
        f = kind == 0 ? (float)(r % 1000)*0.25f : kind == 1 ? normal(rng)*(r % 1000 ? 1.0f : 1e6f) : kind == 2 && r % 50 == 0 ? std::numeric_limits<float>::quiet_NaN() : normal(rng);
    }
}
static void randomValues(std::vector<uint32_t>& v, std::mt19937& rng){
    const int kind = (int)(rng() % 3);
    for(uint32_t& u : v){ const uint32_t r = rng(); u = kind == 0 ? r : kind == 1 ? r % 700 : r % 1000 ? r % 300 : r; }
}
static bool same(const imscore::ColorHist& a, const bpHistogram& b){
    bool ok = a.bins.size() == b.GetNumberOfBins() && a.hmin == b.GetMin() && a.hmax == b.GetMax();
    for(size_t i = 0; ok && i < a.bins.size(); ++i) ok = a.bins[i] == b.GetCount(i);
    return ok;
}

template<class T> static void countTest(int images, std::mt19937& rng){
    int merged = 0, idle = 0;
    for(int k = 0; k < images; ++k){
        const Case c = randomCase(rng, k % 10 ? 6 : 20);
        const Level &level = c.levels[0], &upper = c.levels[1];
        const Xyz size = level.size;
        std::vector<T> image((size_t)(size[0]*size[1]*size[2]));
        randomValues(image, rng);
        int64_t stride[3];   // the axes in any order
        int axes[3] = {0, 1, 2};
        std::shuffle(axes, axes + 3, rng);
        int64_t step = 1;
        for(int a : axes){ stride[a] = step; step *= (int64_t)size[a]; }
        const auto voxel = [&](uint64_t x, uint64_t y, uint64_t z){ return image[(size_t)((int64_t)x*stride[0] + (int64_t)y*stride[1] + (int64_t)z*stride[2])]; };
        const auto chunkOf = [&](const Level& l, uint64_t index, bool padded){
            const Xyz c = l.chunkAt(index);
            std::vector<T> v;
            for(uint64_t z = l.begin(c, 2); z < (padded ? (c[2] + 1)*l.block[2] : l.end(c, 2)); ++z)
                for(uint64_t y = l.begin(c, 1); y < (padded ? (c[1] + 1)*l.block[1] : l.end(c, 1)); ++y)
                    for(uint64_t x = l.begin(c, 0); x < (padded ? (c[0] + 1)*l.block[0] : l.end(c, 0)); ++x)
                        v.push_back(x < size[0] && y < size[1] && z < size[2] ? voxel(x, y, z) : (T)77);   // the padding is not counted
            return v;
        };
        std::atomic<int> buffers(0);
        HistogramChains<T> chains(c.levels, c.block.data(), [&](T* buffer){ delete[] buffer; --buffers; });
        chains.beginVolume();
        const size_t builders[2] = {chains.chains(), (size_t)std::min<uint64_t>(16, (upper.chunks + 63)/64)};
        std::vector<std::unique_ptr<bpHistogramBuilderAdaptive> > want[2];
        for(int r = 0; r < 2; ++r) want[r].resize(builders[r]);
        const auto count = [&](int r, uint64_t index){
            std::unique_ptr<bpHistogramBuilderAdaptive>& b = want[r][builderOf(c.levels[(size_t)r], index, builders[r])];
            if(!b) b.reset(new bpHistogramBuilderAdaptive());
            const std::vector<T> v = chunkOf(c.levels[(size_t)r], index, false);
            add(*b, v.data(), v.size());
        };
        std::vector<uint64_t> left = allVoxels(level), leftOfWriter = left;
        bool finished = true;
        const uint64_t part = rng() % 7;   // the upper level's chunks are spread over the regions
        for(size_t i = 0; i < c.regions.size(); ++i){
            const Region& r = c.regions[i];
            const T* src = &image[(size_t)((int64_t)r.lo[0]*stride[0] + (int64_t)r.lo[1]*stride[1] + (int64_t)r.lo[2]*stride[2])];
            chains.beginRegion(r.lo.data(), r.hi.data(), src, stride);
            std::vector<std::pair<size_t, uint64_t> > hand;   // chunks with a buffer, in any order
            for(const uint64_t index : addCompleted(chains, level, r, left)){
                const Xyz at = level.chunkAt(index);
                uint64_t all = 1;
                for(int a = 0; a < 3; ++a) all *= level.end(at, a) - level.begin(at, a);
                if(inRegion(level, at, r) != all) hand.push_back(std::make_pair((size_t)0, index));
            }
            for(uint64_t index = 0; index < upper.chunks; ++index)
                if(i + 1 == c.regions.size() ? index % 7 >= part || c.regions.size() == 1 : i == 0 && index % 7 < part){
                    chains.add(1, index);
                    hand.push_back(std::make_pair((size_t)1, index));
                    count(1, index);
                }
            chains.order();
            for(const std::vector<uint64_t>& list : simulate(level, c.block, r, leftOfWriter, builders[0])) for(const uint64_t index : list) count(0, index);
            std::shuffle(hand.begin(), hand.end(), rng);
            std::atomic<size_t> next(0), nextChain(0);
            const auto work = [&]{
                std::vector<T> room;
                const auto go = []{ return false; };
                for(size_t b; (b = nextChain++) < chains.chains();) chains.run(b, room, go);
                for(size_t n; (n = next++) < hand.size();){
                    const std::vector<T> v = chunkOf(c.levels[hand[n].first], hand[n].second, true);
                    T* buffer = new T[v.size()];
                    ++buffers;
                    std::copy(v.begin(), v.end(), buffer);
                    chains.hand(hand[n].first, hand[n].second, buffer, room, go);
                }
            };
            std::vector<std::thread> threads;
            for(int t = k % 4; t > 0; --t) threads.emplace_back(work);
            work();
            for(std::thread& t : threads) t.join();
            finished = finished && chains.finished();
        }
        check(finished && buffers == 0, c.what + ": not every chunk was counted, or a buffer was kept");
        for(int r = 0; r < 2; ++r){
            imscore::ColorHist got;
            const bool complete = chains.histogram((size_t)r, got);
            bpHistogramBuilderAdaptive all;
            for(const auto& b : want[r]) if(b) all.Merge(*b);
            merged += builders[r] > 1;
            for(const auto& b : want[r]) idle += !b;
            check(complete && same(got, builders[r] == 1 ? want[r][0]->GetHistogram() : all.GetHistogram()), c.what + ": the histogram of level " + std::to_string(r));
        }
    }
    std::printf("[counts, %s] %d images, %d histograms merged from several builders, %d builders without a chunk\n", std::is_same<T, float>::value ? "float32" : "uint32", images, merged, idle);
    check(merged > images/20 && idle > 0, "too few histograms of several builders, or no builder without a chunk");
}

static void unfinishedTest(){
    const Xyz size = {{16, 8, 4}}, chunk = {{8, 8, 4}};
    const std::vector<Level> levels(1, makeLevel(size, chunk, 0));
    const std::vector<float> v(16*8*4, 1.5f);
    const uint64_t lo[3] = {0, 0, 0}, middle[3] = {12, 8, 4}, hi[3] = {16, 8, 4}, half[3] = {12, 0, 0};
    const int64_t stride[3] = {1, 16, 128};
    std::vector<float> room;
    const auto go = []{ return false; };
    const auto start = [&](HistogramChains<float>& chains){
        chains.beginVolume();
        chains.beginRegion(lo, middle, v.data(), stride);
        chains.add(0, 0);
        chains.order();
        chains.run(0, room, go);
        check(chains.finished(), "the first chunk was not counted");
        chains.beginRegion(half, hi, v.data() + 12, stride);
        chains.add(0, 1);
        chains.order();
        chains.run(0, room, go);
    };
    int released = 0;
    HistogramChains<float> chains(levels, chunk.data(), [&](float*){ ++released; });
    imscore::ColorHist h;
    start(chains);
    check(!chains.finished() && !chains.histogram(0, h), "a chunk that was never handed in went unnoticed");
    std::vector<float> data(8*8*4, 1.5f);
    chains.hand(0, 1, data.data(), room, go);
    check(chains.finished() && chains.histogram(0, h) && released == 1, "the chunk handed in was not counted");
    start(chains);
    chains.hand(0, 1, data.data(), room, []{ return true; });
    check(!chains.finished() && !chains.histogram(0, h) && released == 1, "a stopped chain went on");
    HistogramChains<float> none(levels, chunk.data(), [](float*){});
    none.beginVolume();
    check(!none.histogram(0, h), "a histogram of no voxels");
    std::printf("[unfinished chains]\n");
}

// The first time point is of -1 to 1, all values of the second are one float below 1 or 1: of -1 to 1 that is 2 in float.
static void lastBinTest(){
    const float below = std::nextafter(1.f, 0.f);
    const imscore::ColorHist wide = {std::vector<uint64_t>(1000, 1), -1.f, 1.f}, narrow = {std::vector<uint64_t>(1000, 5), below, 1.f};
    check(below < 1.f && imscore::layoutBin(below, -1.f, 1.f, 0.f) == 65536, "the value's place is not one past the last bin");
    const imscore::ColorHist h = imscore::channelColorHistMulti({wide, narrow}, true);
    uint64_t all = 0;
    for(const uint64_t n : h.bins) all += n;
    check(h.bins.size() == 1024 && all == 6000 && h.bins.back() >= 5000,
          "of 6000 values " + std::to_string(all) + " are counted, " + std::to_string(h.bins.empty() ? 0 : h.bins.back()) + " of them in the last bin");
    std::printf("[the last bin of several time points]\n");
}

int main(int argc, char** argv){
    const int images = argc > 3 ? std::atoi(argv[3]) : 10000;
    std::mt19937 rng(argc > 4 ? (unsigned)std::atoi(argv[4]) : 1u);
    orderTest(images, rng);
    countTest<float>(std::max(1, images/20), rng);
    countTest<uint32_t>(std::max(1, images/20), rng);
    unfinishedTest();
    lastBinTest();
    std::printf("%d failures\n", gFailures);
    return gFailures ? 1 : 0;
}
