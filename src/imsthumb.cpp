// /Thumbnail for the cluster outputs through ImarisWriter's own thumbnail builder (see imsthumb.h).
#include "imsthumb.h"
#if defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wreorder"   // bpThumbnailBuilder::cResampler's member order
#endif
#include "bpThumbnailBuilder.h"
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
#include <algorithm>
#include <cstddef>
#include <new>
#include <string>

namespace imsthumb {

namespace {
std::vector<bpVec3> sizesOf(const std::vector<imscore::Vec3>& levelSizes){
    std::vector<bpVec3> v;
    for(const imscore::Vec3& s : levelSizes){ bpVec3 b = {{(bpSize)s[0], (bpSize)s[1], (bpSize)s[2]}}; v.push_back(b); }
    return v;
}
// The settings bpImageConverterImpl::Finish passes on: base-colour mode, the adjusted ColorRange.
bpConverterTypes::cColorInfo colorInfo(const imscore::ChannelDisplay& d){
    bpConverterTypes::cColorInfo c;
    c.mIsBaseColorMode = true;
    c.mBaseColor = bpConverterTypes::cColor{ d.color[0], d.color[1], d.color[2], d.color[3] };
    c.mOpacity = d.opacity; c.mRangeMin = d.rangeMin; c.mRangeMax = d.rangeMax; c.mGammaCorrection = d.gamma;
    return c;
}
// All the builder takes from a volume, as a volume of two slices: the maximum along Z (from 0 up, as the builder
// starts, so that a NaN or a negative value counts as 0) and the middle slice, which is slice 2/2 of the two.
template<class T>
std::vector<T> twoSlices(const T* voxels, const bpVec3& size){
    const size_t n = (size_t)(size[0] * size[1]);
    std::vector<T> slices(2 * n);
    T* const maximum = slices.data();
    for(bpSize z = 0; z < size[2]; z++){
        const T* const slice = voxels + (size_t)z * n;
        for(size_t i = 0; i < n; i++) maximum[i] = slice[i] > maximum[i] ? slice[i] : maximum[i];
    }
    std::copy(voxels + (size_t)(size[2] / 2) * n, voxels + (size_t)(size[2] / 2 + 1) * n, slices.begin() + (std::ptrdiff_t)n);
    return slices;
}
template<class T>
struct Volume { const T* voxels; size_t count; };
template<class T>
imscore::Status build(const std::vector<imscore::Vec3>& levelSizes, const std::vector<Volume<T> >& volumes,
                      const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3], Thumbnail& out){
    out = Thumbnail();
    if(levelSizes.empty() || volumes.empty()) return imscore::Status::fail("thumbnail: no levels or no channels");
    if(display.size() != volumes.size()) return imscore::Status::fail("thumbnail: " + std::to_string(volumes.size()) + " channels but "
                                                                     + std::to_string(display.size()) + " channel colours");
    std::vector<bpVec3> sizes = sizesOf(levelSizes);
    const bpSize r = bpComputeThumbnailIndexR(THUMBNAIL_SIZE, sizes);
    const bpSize n = sizes[r][0] * sizes[r][1] * sizes[r][2];
    for(size_t c = 0; c < volumes.size(); c++)
        if(volumes[c].count != n) return imscore::Status::fail("thumbnail: channel " + std::to_string(c) + " has " + std::to_string(volumes[c].count)
                                                               + " voxels, level " + std::to_string(r) + " has " + std::to_string(n));
    // The builder visits every slice for each of its pixels, on one thread: with two slices in place of the level's
    // it takes milliseconds, not tenths of a second. Z counts for nothing else in it.
    std::vector<std::vector<T> > slices;
    std::vector<Volume<T> > blocks = volumes;
    if(sizes[r][2] > 2){
        for(size_t c = 0; c < volumes.size(); c++){
            slices.push_back(twoSlices(volumes[c].voxels, sizes[r]));
            blocks[c] = Volume<T>{ slices.back().data(), slices.back().size() };
        }
        sizes[r][2] = 2;
    }
    // one block per channel (only level r's block size is used)
    bpThumbnailBuilder<T> builder(THUMBNAIL_SIZE, sizes, sizes, volumes.size());
    for(size_t c = 0; c < volumes.size(); c++)
        builder.StartCopyDataBlock(bpConstMemoryBlock<T>(blocks[c].voxels, blocks[c].count, []{}), 0, 0, 0, 0, c, r);
    std::vector<bpConverterTypes::cColorInfo> colors;
    for(const imscore::ChannelDisplay& d : display) colors.push_back(colorInfo(d));
    const bpConverterTypes::cImageExtent extent = { 0, 0, 0, extentMax[0], extentMax[1], extentMax[2] };
    const bpThumbnail t = builder.CreateThumbnail(colors, extent);
    out.sizeX = t.GetSizeX(); out.sizeY = t.GetSizeY();
    out.rgba.assign(t.GetRGBAPointer(), t.GetRGBAPointer() + out.sizeX * out.sizeY * 4);
    return imscore::Status();
}
}  // namespace

size_t thumbnailLevel(const std::vector<imscore::Vec3>& levelSizes){
    return levelSizes.empty() ? 0 : (size_t)bpComputeThumbnailIndexR(THUMBNAIL_SIZE, sizesOf(levelSizes));
}

namespace {
template<class T>
imscore::Status buildCaught(const std::vector<imscore::Vec3>& levelSizes, const std::vector<Volume<T> >& volumes,
                            const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3], Thumbnail& out){
    try{ return build(levelSizes, volumes, display, extentMax, out); }
    catch(const std::bad_alloc&){ throw; }   // not a failed write: the caller reports it, as for its own allocations
    catch(const std::exception& e){ return imscore::Status::fail(std::string("thumbnail: ") + e.what()); }
    catch(const char* e){ return imscore::Status::fail(std::string("thumbnail: ") + e); }
    catch(...){ return imscore::Status::fail("thumbnail: unexpected error"); }
}
template<class T>
std::vector<Volume<T> > asVolumes(const std::vector<std::vector<T> >& volumes){
    std::vector<Volume<T> > v;
    for(const std::vector<T>& volume : volumes) v.push_back(Volume<T>{ volume.data(), volume.size() });
    return v;
}
template<class T>
std::vector<Volume<T> > volumesInBytes(const std::vector<std::vector<uint8_t> >& volumes){
    std::vector<Volume<T> > v;
    for(const std::vector<uint8_t>& volume : volumes) v.push_back(Volume<T>{ reinterpret_cast<const T*>(volume.data()), volume.size() / sizeof(T) });
    return v;
}
template<class T>
imscore::Status buildAndWrite(hid_t file, const std::vector<imscore::Vec3>& levelSizes, const std::vector<Volume<T> >& volumes,
                              const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3]){
    Thumbnail t; imscore::Status s = buildCaught(levelSizes, volumes, display, extentMax, t);
    return s.ok() ? writeThumbnail(file, t) : s;
}
}  // namespace

imscore::Status buildThumbnail(const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<uint16_t> >& volumes,
                               const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3], Thumbnail& out){
    return buildCaught(levelSizes, asVolumes(volumes), display, extentMax, out);
}
imscore::Status buildThumbnail(const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<uint8_t> >& volumes,
                               const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3], Thumbnail& out){
    return buildCaught(levelSizes, asVolumes(volumes), display, extentMax, out);
}
imscore::Status buildThumbnail(const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<float> >& volumes,
                               const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3], Thumbnail& out){
    return buildCaught(levelSizes, asVolumes(volumes), display, extentMax, out);
}

imscore::Status writeThumbnail(hid_t file, const Thumbnail& t){
    if(t.sizeX * t.sizeY == 0) return imscore::Status();
    if(t.rgba.size() != t.sizeX * t.sizeY * 4) return imscore::Status::fail("thumbnail: wrong data size");
    const imscore::Status bad = imscore::Status::fail("cannot write /Thumbnail (HDF5 error above)");
    hid_t g = H5Gcreate2(file, "Thumbnail", H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    if(g < 0) return bad;
    hsize_t dims[2] = { (hsize_t)t.sizeY, (hsize_t)t.sizeX * 4 };
    hid_t sp = H5Screate_simple(2, dims, NULL);
    hid_t d = sp < 0 ? -1 : H5Dcreate2(g, "Data", H5T_NATIVE_UCHAR, sp, H5P_DEFAULT, H5P_DEFAULT, H5P_DEFAULT);
    bool ok = d >= 0 && H5Dwrite(d, H5T_NATIVE_UCHAR, H5S_ALL, H5S_ALL, H5P_DEFAULT, t.rgba.data()) >= 0;
    if(d >= 0) ok = H5Dclose(d) >= 0 && ok;
    if(sp >= 0) H5Sclose(sp);
    ok = H5Gclose(g) >= 0 && ok;
    return ok ? imscore::Status() : bad;
}

imscore::Status writeThumbnail(hid_t file, const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<uint16_t> >& volumes,
                               const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3]){
    return buildAndWrite(file, levelSizes, asVolumes(volumes), display, extentMax);
}
imscore::Status writeThumbnail(hid_t file, const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<uint8_t> >& volumes,
                               const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3]){
    return buildAndWrite(file, levelSizes, asVolumes(volumes), display, extentMax);
}
imscore::Status writeThumbnail(hid_t file, const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<float> >& volumes,
                               const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3]){
    return buildAndWrite(file, levelSizes, asVolumes(volumes), display, extentMax);
}
imscore::Status writeThumbnailOfBytes(hid_t file, const std::vector<imscore::Vec3>& levelSizes, const std::vector<std::vector<uint8_t> >& volumes, Sample type,
                                      const std::vector<imscore::ChannelDisplay>& display, const float extentMax[3]){
    if(type == Sample::UInt8) return buildAndWrite(file, levelSizes, asVolumes(volumes), display, extentMax);
    if(type == Sample::UInt16) return buildAndWrite(file, levelSizes, volumesInBytes<uint16_t>(volumes), display, extentMax);
    if(type == Sample::UInt32) return buildAndWrite(file, levelSizes, volumesInBytes<uint32_t>(volumes), display, extentMax);
    return buildAndWrite(file, levelSizes, volumesInBytes<float>(volumes), display, extentMax);
}

}  // namespace imsthumb
