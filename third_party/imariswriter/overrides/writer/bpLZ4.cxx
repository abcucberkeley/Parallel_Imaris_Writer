/***************************************************************************
 *   Copyright (c) 2020-present Bitplane AG Zuerich                        *
 *                                                                         *
 *   Licensed under the Apache License, Version 2.0 (the "License");       *
 *   you may not use this file except in compliance with the License.      *
 *   You may obtain a copy of the License at                               *
 *                                                                         *
 *       http://www.apache.org/licenses/LICENSE-2.0                        *
 *                                                                         *
 *   Unless required by applicable law or agreed to in writing, software   *
 *   distributed under the License is distributed on an "AS IS" BASIS,     *
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or imp   *
 *   See the License for the specific language governing permissions and   *
 *   limitations under the License.                                        *
 ***************************************************************************/
// Modified for Parallel_Imaris_Writer (see third_party/imariswriter/README.md): no block is exactly as long
// as its data (CompressBlock).
#include "bpLZ4.h"

#include <lz4.h>

#include <cstring>


bpSize bpLZ4::GetMaxCompressedSize(bpSize aDataSize)
{
  return static_cast<bpSize>(LZ4_compressBound(static_cast<int>(aDataSize))) + 16;
}


static void WriteBytes(char* aDest, bpSize aValue, bpSize aNBytes)
{
  for (bpSize vIndex = 0; vIndex < aNBytes; vIndex++) {
    aDest[aNBytes - 1 - vIndex] = static_cast<char>((aValue >> (8 * vIndex)) & 0xff);
  }
}


// aSize bytes as one LZ4 block without a match: longer than aSize, within LZ4_compressBound(aSize).
static int StoreLiterals(const char* aData, char* aDest, int aSize)
{
  char* vDest = aDest + 1;
  int vRest = aSize - 15;
  if (vRest < 0) {
    *aDest = static_cast<char>(aSize << 4);
  }
  else {
    *aDest = static_cast<char>(0xf0);
    for (; vRest >= 255; vRest -= 255) {
      *vDest++ = static_cast<char>(0xff);
    }
    *vDest++ = static_cast<char>(vRest);
  }
  memcpy(vDest, aData, static_cast<size_t>(aSize));
  return static_cast<int>(vDest - aDest) + aSize;
}


// LZ4_compress_default, but never exactly aSize bytes: readers of the HDF5 filter take a block as long as its data
// as stored raw. The same steps as lz4Block in src/imscore.h, whose files must be the same.
static int CompressBlock(const char* aData, char* aDest, int aSize, int aCapacity)
{
  int vSize = LZ4_compress_default(aData, aDest, aSize, aCapacity);
  for (int vEffort = 2; vSize == aSize && vEffort <= 1024; vEffort *= 2) {
    vSize = LZ4_compress_fast(aData, aDest, aSize, aCapacity, vEffort);
  }
  return vSize == aSize ? StoreLiterals(aData, aDest, aSize) : vSize;
}


void bpLZ4::Compress(const void* aData, bpSize aDataSize, void* aCompressedData, bpSize& aCompressedDataSize)
{
  char* vDest = static_cast<char*>(aCompressedData);
  aCompressedDataSize = static_cast<bpSize>(CompressBlock(
    static_cast<const char*>(aData),
    vDest + 16,
    static_cast<int>(aDataSize),
    static_cast<int>(aCompressedDataSize) - 16));   // the buffer's size, less the header's

  WriteBytes(vDest, aDataSize, 8);
  vDest += 8;
  WriteBytes(vDest, aDataSize, 4);
  vDest += 4;
  WriteBytes(vDest, aCompressedDataSize, 4);

  aCompressedDataSize += 16;
}

