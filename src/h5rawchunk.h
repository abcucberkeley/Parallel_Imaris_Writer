// The raw (still compressed) bytes of one stored chunk, with HDF5 1.14 and 2.x.
// HDF5 2.x maps H5Dread_chunk to H5Dread_chunk2, which takes the buffer's size and, when the chunk does not
// fit, reads nothing, sets the size needed and still returns success; 1.14's H5Dread_chunk takes no size.
// The callers size the buffer from the chunk's stored size, so a chunk of any other size is an error.
#ifndef PIW_H5RAWCHUNK_H
#define PIW_H5RAWCHUNK_H
#include "hdf5.h"
#include <cstddef>
#include <cstdint>

inline herr_t piwReadRawChunk(hid_t dset, const hsize_t* offset, uint32_t* filters, void* buf, size_t size){
#if H5_VERSION_GE(2, 0, 0)
    size_t needed = size;
    if(H5Dread_chunk2(dset, H5P_DEFAULT, offset, filters, buf, &needed) < 0) return -1;
    return needed == size ? 0 : -1;
#else
    (void)size;
    return H5Dread_chunk(dset, H5P_DEFAULT, offset, filters, buf);
#endif
}
#endif
