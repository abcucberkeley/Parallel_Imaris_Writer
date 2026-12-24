// The HDF5 structure of an .ims file over chunks that are already in it, shared by the single-file cluster finisher
// (mono.cpp, which defines these) and the direct engine (engine.cpp). Not on Windows.
#ifndef PIW_MONOBUILD_H
#define PIW_MONOBUILD_H
#ifndef _WIN32
#include "imscore.h"
#include "mono.h"
#include "monoidx.h"
#include "monovfd.h"
#include <functional>
#include <string>
#include <vector>

namespace piw { namespace detail {

// What the finished file holds, whichever writers placed the chunks: nT x nC datasets per level (dataset k = t*nC + c)
// over chunks already in the file, and the metadata of a single-node conversion of all of them.
struct FileSpec {
    std::string wd, partial;
    int nT=0, nC=0, threads=1;
    std::vector<MonoIdxLevel> geo;   // each level as the file stores it
    imscore::Manifest im;            // the metadata's source: size, voxel size, channels, timepoints
    std::function<void(int k,size_t r,size_t& n,MonoChunkAt& at)> chunks;            // dataset (k, r): its chunks, (z, y, x) order
    std::function<Status(int r,int t,int c,std::vector<uint64_t>& bins)> hist;        // level r of (t, c): exact 65536 bins
    std::function<const uint64_t*(int k,size_t r)> sums;                              // set: XXH64 of each of these chunks' stored bytes, or NULL
    std::function<Status(int r,int t,int c,hid_t g)> writeHist;                       // set: writes level r of (t, c)'s histograms
                                                                                      // itself (float32, uint32); hist is not used
    imscore::ColorRangeFn colorRange;                                                 // set: the ColorRange (float32, uint32)
    std::function<Status(int k,size_t r,hid_t g,MonoVfd& vfd)> data;                  // writes <g>/Data (library mutex held)
    uint64_t armedWant=0;            // chunks indexed through the placement driver
};

// The adaptive histograms of float32 (isFloat) and uint32 data as ImarisWriter writes them: the limits of float32 ones
// have as many decimals as their range needs.
bool writeAdaptiveHist(hid_t g,const imscore::ColorHist& h,bool isFloat);
imscore::ColorHist withWrittenLimits(const imscore::ColorHist& h,bool isFloat);   // the limits as those texts have them
// A channel's ColorRange, d's and as text, from its timepoints' level-0 histograms, as bpImageConverterImpl's
// AdjustColorRange. A small float32 range keeps the fraction of its upper limit and is computed from hsSmall: the same
// histograms, those of several timepoints with their limits as written.
void adaptiveColorRange(const std::vector<imscore::ColorHist>& hs,const std::vector<imscore::ColorHist>& hsSmall,bool isFloat,
                        imscore::ChannelDisplay& d,std::string& text);

// HDF5 is called under the library mutex: these take it, or the caller has it (a conversion holds it throughout).
enum class Library { Take, Held };

// Builds the HDF5 structure over the placed chunks, in ImarisWriter's order (imscore.h): root attributes and
// /DataSet, every (t, c) and its levels, /DataSetInfo, then the thumbnail. thumbVol: the voxels of level
// imsthumb::thumbnailLevel of timepoint 0, a dense volume per channel.
Status buildFile(const FileSpec& s,MonoVfd& vfd,const std::vector<std::vector<uint8_t> >& thumbVol,MonoFinishResult& res,Library library);
// Reopens the file with the stock driver: every chunk index must equal the chunks it was built from.
Status checkFile(const FileSpec& s,const MonoVfd& vfd,MonoFinishResult& res,Library library);
// --verify: reads and decodes every chunk of the file again and compares its voxels with the writer's histograms
// (s: partial, nT, nC, threads, geo, chunks, hist), and its stored bytes with the writer's checksums (sums).
Status verifyChunks(const FileSpec& s,MonoFinishResult& res);

} }
#endif
#endif
