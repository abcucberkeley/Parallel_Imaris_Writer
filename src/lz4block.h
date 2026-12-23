// One block of a chunk of HDF5's lz4 filter (id 32004), for every reader of such chunks.
#ifndef PIW_LZ4BLOCK_H
#define PIW_LZ4BLOCK_H

#include <lz4.h>
#include <limits.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

namespace piw {
namespace detail {

// True if a match of this LZ4 block, which decodes, has the offset 0: the format calls it invalid
// (doc/lz4_Block_format.md), no compressor writes it, but LZ4_decompress_safe takes it.
inline bool lz4ZeroOffset(const uint8_t* in, size_t size){
    size_t at = 0;
    const auto length = [&](size_t n){   // 15: the bytes that follow are added
        for(bool more = n == 15; more && at < size; ++at){
            n += in[at];
            more = in[at] == 255;
        }
        return n;
    };
    while(at < size){
        const uint8_t token = in[at++];
        const size_t literals = length(token >> 4);
        if(size - at < 2 || literals > size - at - 2) return false;   // the last ones
        at += literals;
        if(!in[at] && !in[at + 1]) return true;
        at += 2;
        length(token & 15);
    }
    return false;
}

// Undoes one block, stored bytes at in, to raw bytes at out; false if it does not decode to them. A block stored with its
// raw size is not compressed, except in files of this program up to 1.4.0 and of ImarisWriter, where it can be LZ4's. So
// one that decodes to its raw size is taken as LZ4, but for blocks with an offset of 0: a few of a million small blocks
// that are stored as they are decode by chance, nearly all of them through such a match.
inline bool lz4BlockTo(const uint8_t* in, size_t stored, uint8_t* out, size_t raw){
    if(stored <= INT_MAX && raw <= INT_MAX && LZ4_decompress_safe((const char*)in, (char*)out, (int)stored, (int)raw) == (int)raw &&
       (stored != raw || !lz4ZeroOffset(in, stored))) return true;
    if(stored != raw) return false;
    memcpy(out, in, raw);
    return true;
}

}
}

#endif
