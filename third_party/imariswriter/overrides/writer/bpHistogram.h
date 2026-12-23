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
// Modified for Parallel_Imaris_Writer (see third_party/imariswriter/README.md): the adaptive builder adds
// many values in one call (AddValues), GetBin has no undefined cast and joins small float ranges without
// loss, and bpLimitDecimals and bpIsSmallColorRange are new.
#ifndef __BP_HISTOGRAM__
#define __BP_HISTOGRAM__


#include "../interface/bpConverterTypes.h"


// The number of decimals with which the limits of a float32 image's histogram or ColorRange are written: 3, or more
// where the range needs them for 4 significant digits (equal limits: where their value does). src/imscore.h uses it too.
static inline bpInt16 bpLimitDecimals(bpFloat aMin, bpFloat aMax)
{
  bpDouble vRange = static_cast<bpDouble>(aMax) - aMin;
  if (vRange == 0) {
    vRange = aMax < 0 ? -static_cast<bpDouble>(aMax) : aMax;
  }
  bpInt16 vDecimals = 3;
  if (vRange > 0) {
    for (; vRange < 1; vRange *= 10) {
      ++vDecimals;
    }
  }
  return vDecimals;
}


// Whether the ColorRange of a float32 image, before its upper limit is cut to a whole number, is so small that the cut
// would distort it: it is then left out.
static inline bool bpIsSmallColorRange(bpFloat aMin, bpFloat aMax)
{
  return aMax - aMin < 10;
}


class bpHistogram
{
public:
  bpHistogram(bpFloat aMin, bpFloat aMax, std::vector<bpUInt64> aBins)
    : mMin(aMin), mMax(aMax), mBins(std::move(aBins))
  {
  }

  bpFloat GetMin() const
  {
    return mMin;
  }

  bpFloat GetMax() const
  {
    return mMax;
  }

  bpSize GetNumberOfBins() const
  {
    return mBins.size();
  }

  bpUInt64 GetCount(bpSize aBin) const
  {
    return mBins[aBin];
  }

  bpFloat GetBinValue(bpSize aBin) const
  {
    return mMin + (mMax - mMin) * aBin / mBins.size();
  }

  // The bin of the value, or GetNumberOfBins() for a value that has none: rounding can take one just below the upper
  // limit there. Limits more than about 5e33 apart make the position infinite (or NaN), which has no integer: bin 0,
  // what x86-64 made of infinity.
  // The limits are taken as whole numbers, the upper one as a value of its own: they span mMax - mMin + 1. That squeezes
  // small float ranges into the first bins (0 to 1 into half of them), so aStep = 0 leaves the 1 out.
  bpSize GetBin(bpFloat aValue, bpFloat aStep = 1) const
  {
    if (aValue <= mMin) {
      return 0;
    }
    if (aValue >= mMax) {
      return mBins.size() - 1;
    }
    const bpFloat vPosition = (aValue - mMin) * mBins.size() / (mMax - mMin + aStep);
    return vPosition <= static_cast<bpFloat>(mBins.size()) ? static_cast<bpSize>(vPosition) : 0;
  }

private:
  bpFloat mMin;
  bpFloat mMax;
  std::vector<bpUInt64> mBins;
};


bpHistogram bpResampleHistogram(const bpHistogram& aHistogram, bpSize aNewNumberOfBins);


static inline void bpMergeBins(std::vector<bpUInt64>& aBins, const std::vector<bpUInt64>& aOtherBins)
{
  bpSize vSize = aBins.size();
  for (bpSize vIndex = 0; vIndex < vSize; ++vIndex) {
    aBins[vIndex] += aOtherBins[vIndex];
  }
}


class bpHistogramBuilderAdaptive
{
public:
  bpHistogramBuilderAdaptive();
  ~bpHistogramBuilderAdaptive();

  bpHistogram GetHistogram() const;
  void AddValue(bpFloat aValue);
  // The same as AddValue on each of the values in order, in less time.
  void AddValues(const bpFloat* aValues, bpSize aCount);
  void AddValues(const bpUInt32* aValues, bpSize aCount);
  void Merge(const bpHistogramBuilderAdaptive& aOther);

private:
  class cImpl;
  bpUniquePtr<cImpl> mImpl;
};


template<typename T>
class bpHistogramBuilder : public bpHistogramBuilderAdaptive
{
};


template<>
class bpHistogramBuilder<bpUInt8>
{
public:
  bpHistogram GetHistogram() const
  {
    return bpHistogram(0, 255, mBins);
  }

  void AddValue(bpUInt8 aValue)
  {
    ++mBins[aValue];
  }

  void Merge(const bpHistogramBuilder& aOther)
  {
    bpMergeBins(mBins, aOther.mBins);
  }

private:
  std::vector<bpUInt64> mBins = std::vector<bpUInt64>(256);
};


template<>
class bpHistogramBuilder<bpUInt16>
{
public:
  bpHistogram GetHistogram() const
  {
    bpUInt16 vMin = 0;
    bpUInt16 vMax = mBins.size() - 1;
    for (; vMin + 256 < vMax && mBins[vMax] == 0; --vMax);
    //for (; vMin + 256 < vMax && mBins[vMin] == 0; ++vMin); // let it start from zero
    std::vector<bpUInt64> vBins(mBins.begin() + vMin, mBins.begin() + (vMax + 1));
    return bpHistogram(vMin, vMax, std::move(vBins));
  }

  void AddValue(bpUInt16 aValue)
  {
    ++mBins[aValue];
  }

  void Merge(const bpHistogramBuilder& aOther)
  {
    bpMergeBins(mBins, aOther.mBins);
  }

private:
  std::vector<bpUInt64> mBins = std::vector<bpUInt64>(256 * 256);
};


#endif
