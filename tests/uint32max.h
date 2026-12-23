// uint32 volumes up to 4294967295 and their pyramid, for apitest (the converter) and typestest (the cluster steps).
//
// A voxel of a reduced level is the average of its box as a float, cut to a whole number. From 4294967168 up a uint32
// is 2^32 as a float, which uint32 cannot hold: such an average is 4294967295 (through 1.4.0: 0 on x86-64).
//
// And a float32 volume with values past uint32's, infinities and NaN, whose averages are stored as they are: the rule
// above is uint32's alone.
#ifndef UINT32MAX_H
#define UINT32MAX_H
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <optional>
#include <string>
#include <vector>
#include "imsutil.h"

// Cubes of 16 voxels: 4294967295, 4294967167, 4294967168 and 0 alone, the four and two labels mixed voxel by voxel, and
// 4294967295 with one 0 in every 2 x 2 x 2 box. shift moves the cubes along.
inline std::vector<uint32_t> uint32MaxVolume(uint64_t nx, uint64_t ny, uint64_t nz, uint64_t shift = 0){
    static const uint32_t kValues[6] = {4294967295u, 4294967167u, 4294967168u, 0u, 7u, 3000000000u};
    std::vector<uint32_t> v((size_t)(nx*ny*nz));
    for(uint64_t z = 0; z < nz; ++z) for(uint64_t y = 0; y < ny; ++y) for(uint64_t x = 0; x < nx; ++x){
        const uint64_t cube = (x/16 + 2*(y/16) + 3*(z/16) + shift) % 6;
        uint32_t s = cube < 4 ? kValues[cube] : (x & y & z & 1) ? 0u : 4294967295u;
        if(cube == 4) s = kValues[((x*73856093u ^ y*19349663u ^ z*83492791u) >> 4) % 6];
        v[(size_t)(x + nx*(y + ny*z))] = s;
    }
    return v;
}

// Cubes of 16 voxels: 1e10, +inf, -1e10, 0.5 and 2^32 alone, the values mixed voxel by voxel, 1e10 with one NaN in every
// 2 x 2 x 2 box, and 3e30 with one -inf in every such box.
inline std::vector<float> floatLargeVolume(uint64_t nx, uint64_t ny, uint64_t nz){
    const float inf = std::numeric_limits<float>::infinity(), nan = std::numeric_limits<float>::quiet_NaN();
    const float kValues[8] = {1e10f, inf, -1e10f, 0.5f, 4294967296.0f, 0.0f, 3e30f, 1234.5f};
    std::vector<float> v((size_t)(nx*ny*nz));
    for(uint64_t z = 0; z < nz; ++z) for(uint64_t y = 0; y < ny; ++y) for(uint64_t x = 0; x < nx; ++x){
        const uint64_t cube = (x/16 + 2*(y/16) + 3*(z/16)) % 8;
        const bool one = (x & y & z & 1) != 0;
        v[(size_t)(x + nx*(y + ny*z))] = cube < 5 ? kValues[cube] : cube == 5 ? kValues[((x*73856093u ^ y*19349663u ^ z*83492791u) >> 4) % 8] :
                                         cube == 6 ? (one ? nan : 1e10f) : (one ? -inf : 3e30f);
    }
    return v;
}

// An average as a voxel: uint32's by the rule above, float32's as it is.
template<typename T> T averageAsVoxel(double average);
template<> inline uint32_t averageAsVoxel<uint32_t>(double average){ return average >= 4294967296.0 ? 4294967295u : (uint32_t)(uint64_t)average; }
template<> inline float averageAsVoxel<float>(double average){ return (float)average; }

// The next level: the sums as ImarisWriter's floats (each step rounded to one).
template<typename T> std::vector<T> averagedLevel(const std::vector<T>& v, const uint64_t d[3], const uint64_t lo[3]){
    const uint64_t st[3] = {d[0]/lo[0], d[1]/lo[1], d[2]/lo[2]};
    std::vector<T> out((size_t)(lo[0]*lo[1]*lo[2]));
    for(uint64_t z = 0; z < lo[2]; ++z) for(uint64_t y = 0; y < lo[1]; ++y) for(uint64_t x = 0; x < lo[0]; ++x){
        double sum = 0;
        for(uint64_t dz = 0; dz < st[2]; ++dz) for(uint64_t dy = 0; dy < st[1]; ++dy) for(uint64_t dx = 0; dx < st[0]; ++dx)
            sum = (float)(sum + (double)(float)v[(size_t)((x*st[0] + dx) + d[0]*((y*st[1] + dy) + d[1]*(z*st[2] + dz)))]);
        const double average = sum / (double)(st[0]*st[1]*st[2]);
        out[(size_t)(x + lo[0]*(y + lo[1]*z))] = averageAsVoxel<T>(average);
    }
    return out;
}

// What is wrong with the file's time point t of channel 0, whose source is v (empty: nothing): every level's voxels,
// the histograms (they count every voxel, the largest values at their upper end) and the ColorRange.
inline std::vector<std::string> uint32MaxProblems(const std::filesystem::path& ims, std::vector<uint32_t> v, uint64_t nx,
                                                  uint64_t ny, uint64_t nz, int t = 0){
    std::vector<std::string> bad;
    uint64_t d[3] = {nx, ny, nz};
    auto number = [](const std::optional<std::string>& s){ return s && !s->empty() ? std::strtod(s->c_str(), nullptr) : std::nan(""); };
    int level = 0;
    for(; imsExists(ims, imsutil::datasetGroup(level, t, 0)); ++level){
        const std::string where = "level " + std::to_string(level) + ": ", group = imsutil::datasetGroup(level, t, 0);
        ImsVolumeInfo info;
        const std::vector<uint8_t> bytes = imsReadVolume(ims, level, t, 0, info);
        const uint64_t lo[3] = {info.sizeX, info.sizeY, info.sizeZ};
        if(!info.error.empty() || bytes.size() != lo[0]*lo[1]*lo[2]*4 || bytes.empty()){ bad.push_back(where + "not read: " + info.error); return bad; }
        if(level > 0) v = averagedLevel(v, d, lo);
        std::copy(lo, lo + 3, d);
        std::vector<uint32_t> back(bytes.size()/4);
        std::memcpy(back.data(), bytes.data(), bytes.size());
        if(back.size() != v.size()){ bad.push_back(where + "another size"); return bad; }
        uint64_t differ = 0, first = 0, top = 0, zeros = 0;
        for(size_t i = 0; i < v.size(); ++i){
            if(back[i] != v[i] && differ++ == 0) first = i;
            top += v[i] >= 4294967040u; zeros += v[i] == 0;
        }
        if(differ) bad.push_back(where + std::to_string(differ) + " of " + std::to_string(v.size()) + " voxels differ, the first is " +
                                 std::to_string(back[first]) + ", not " + std::to_string(v[first]));
        if(!top || !zeros) bad.push_back(where + "the test's volume has no largest or no smallest value here");

        const double a = number(imsReadAttribute(ims, group, "HistogramMin")), b = number(imsReadAttribute(ims, group, "HistogramMax"));
        const std::vector<uint64_t> h = imsReadHistogram(ims, level, t, 0);
        const std::string limits = "histogram from " + std::to_string(a) + " to " + std::to_string(b);
        // the limits are those of the values, but for a bin or two that hold more than one value
        if(!std::isfinite(a) || !std::isfinite(b) || std::fabs(a) > 0.01*4294967296.0 || std::fabs(b/4294967296.0 - 1) > 0.01) bad.push_back(where + limits);
        uint64_t n = 0, nTop = 0, nZero = 0;
        for(size_t i = 0; i < h.size(); ++i){
            const double lower = a + (b - a)*(double)i/(double)h.size(), upper = a + (b - a)*(double)(i + 1)/(double)h.size();
            n += h[i];
            if(upper > 0.98*4294967296.0) nTop += h[i];
            if(lower < 0.02*4294967296.0) nZero += h[i];
        }
        if(n != v.size() || nTop < top || nZero < zeros)
            bad.push_back(where + limits + " counts " + std::to_string(n) + " voxels, " + std::to_string(nTop) + " at the top, " + std::to_string(nZero) +
                          " at 0; the volume has " + std::to_string(v.size()) + ", " + std::to_string(top) + ", " + std::to_string(zeros));
    }
    if(level < 3) bad.push_back(std::to_string(level) + " levels");
    const std::string range = imsReadAttribute(ims, "/DataSetInfo/Channel 0", "ColorRange").value_or("");
    double a = std::nan(""), b = std::nan("");
    if(std::sscanf(range.c_str(), "%lf %lf", &a, &b) != 2 || !(std::fabs(a) < 0.01*4294967296.0) || !(std::fabs(b/4294967296.0 - 1) < 0.01))
        bad.push_back("ColorRange \"" + range + "\"");
    return bad;
}

// The same for the voxels of a float32 file: every level's are the source's averages, NaN where those are NaN.
inline std::vector<std::string> floatLargeProblems(const std::filesystem::path& ims, std::vector<float> v, uint64_t nx, uint64_t ny, uint64_t nz){
    std::vector<std::string> bad;
    uint64_t d[3] = {nx, ny, nz};
    int level = 0;
    for(; imsExists(ims, imsutil::datasetGroup(level, 0, 0)); ++level){
        const std::string where = "level " + std::to_string(level) + ": ";
        ImsVolumeInfo info;
        const std::vector<uint8_t> bytes = imsReadVolume(ims, level, 0, 0, info);
        const uint64_t lo[3] = {info.sizeX, info.sizeY, info.sizeZ};
        if(!info.error.empty() || bytes.size() != lo[0]*lo[1]*lo[2]*4 || bytes.empty()){ bad.push_back(where + "not read: " + info.error); return bad; }
        if(level > 0) v = averagedLevel(v, d, lo);
        std::copy(lo, lo + 3, d);
        std::vector<float> back(bytes.size()/4);
        std::memcpy(back.data(), bytes.data(), bytes.size());
        if(back.size() != v.size()){ bad.push_back(where + "another size"); return bad; }
        uint64_t differ = 0, first = 0, large = 0, infinite = 0, nans = 0;
        for(size_t i = 0; i < v.size(); ++i){
            if(!(back[i] == v[i] || (std::isnan(back[i]) && std::isnan(v[i]))) && differ++ == 0) first = i;
            large += std::isfinite(v[i]) && v[i] > 4294967296.0f; infinite += v[i] == std::numeric_limits<float>::infinity(); nans += std::isnan(v[i]);
        }
        if(differ) bad.push_back(where + std::to_string(differ) + " of " + std::to_string(v.size()) + " voxels differ, the first is " +
                                 std::to_string(back[first]) + ", not " + std::to_string(v[first]));
        if(!large || !infinite || !nans) bad.push_back(where + "the test's volume has no value past 2^32, no infinity or no NaN here");
    }
    if(level < 3) bad.push_back(std::to_string(level) + " levels");
    return bad;
}
#endif
