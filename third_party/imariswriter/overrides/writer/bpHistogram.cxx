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
// many values in one call (AddValues), its loops that move the bins end for every value (MoveBins), and its
// histogram never has limits that are infinite or NaN (mUsable).
#include "bpHistogram.h"

#include <limits>
#if defined(__SSE2__)
#include <emmintrin.h>
#endif


bpHistogram bpResampleHistogram(const bpHistogram& aHistogram, bpSize aNewNumberOfBins)
{
  bpSize vOldNumberOfBins = aHistogram.GetNumberOfBins();
  if (vOldNumberOfBins == aNewNumberOfBins) {
    return aHistogram;
  }

  std::vector<bpUInt64> vBins(aNewNumberOfBins);
  for (bpSize vI = 0; vI < vOldNumberOfBins; ++vI) {
    bpSize vJ = vI * aNewNumberOfBins / vOldNumberOfBins;
    vBins[vJ] += aHistogram.GetCount(vI);
  }
  return bpHistogram(aHistogram.GetMin(), aHistogram.GetMax(), vBins);
}


class bpHistogramBuilderAdaptive::cImpl
{
public:
  explicit cImpl(bpSize aNumberOfBins = 1000)
    : mCountTotal(0),
      mBinCounts(aNumberOfBins),
      mValueMin(bpFloat()),
      mValueMax(bpFloat()),
      mBinValueMin(bpFloat()),
      mBinValueMax(bpFloat())
  {
  }

  bpSize GetNumberOfBins() const
  {
    return mBinCounts.size();
  }

  bpUInt64 GetCount(bpSize aBinId) const
  {
    return mBinCounts[aBinId];
  }

  // The values of closed bins (see Close) that are counted apart from the bins.
  bpUInt64 GetCountBelow() const
  {
    return mCountBelow;
  }

  bpUInt64 GetCountAbove() const
  {
    return mCountAbove;
  }

  bpUInt64 GetCountTotal() const
  {
    return mCountTotal;
  }

  bool Empty() const
  {
    return mCountTotal == 0;
  }

  bpFloat GetValueDelta() const
  {
    return (mBinValueMax - mBinValueMin) / GetNumberOfBins();
  }

  bpFloat GetBinValueMin() const
  {
    return mBinValueMin;
  }

  bpFloat GetBinValueMax() const
  {
    return mBinValueMax;
  }

  bpFloat GetValue(bpSize aBinId) const
  {
    return static_cast<bpFloat>(mBinValueMin + (aBinId + 0.5f) * GetValueDelta());
  }

  bpSize GetBinId(const bpFloat& aValue) const
  {
    // a value inside the bins: the quotient is not negative, so truncating it is ToInt's floor
    const bpFloat vValueDelta = GetValueDelta();
    if (vValueDelta > 0) {
      const bpFloat vBin = (aValue - mBinValueMin) / vValueDelta;
      if (vBin >= 0 && vBin < GetNumberOfBins()) {
        return static_cast<bpSize>(vBin);
      }
    }
    bpSizeSigned vBinId = GetBinIdSigned(aValue);
    if (vBinId < 0) {
      return 0;
    }
    else if (vBinId >= static_cast<bpSizeSigned>(GetNumberOfBins())) {
      return GetNumberOfBins() - 1;
    }
    else {
      return static_cast<bpSize>(vBinId);
    }
  }

  void AddValue(const bpFloat& aValue, bpUInt64 aCount = 1)
  {
    if (aCount == 0) {
      return;
    }

    if (mIsClosedOrHasUsable) {
      if (mUsable && !mUsableIsFed) {
        mUsable->AddValue(aValue, aCount);
      }
      if (mIsGivenUp) {
        return;
      }
      if (mIsClosed) {
        AddValueClosed(aValue, aCount);
        return;
      }
    }

    if (Empty()) {
      if (!(std::abs(aValue) <= MaxLimit()) && !mUsable) {
        StartUsable(mBinCounts, mBinValueMin, mBinValueMax);
        mUsable->AddValue(aValue, aCount);
      }
      mValueMin = aValue;
      mValueMax = aValue;
      mBinValueMin = aValue;
      mBinValueMax = aValue;
    }
    else if (aValue < mBinValueMin || IsRightOfBins(aValue)) {
      const bool vHadUsable = mUsable != nullptr;
      if (!MoveBins(aValue)) {
        if (mUsable) {
          GiveUp();
        }
        else {
          Close();
          AddValueClosed(aValue, aCount);
        }
        return;
      }
      if (!vHadUsable && mUsable) {
        mUsable->AddValue(aValue, aCount);
      }
    }

    bpSize vBinId = GetBinId(aValue);
    mBinCounts[vBinId] += aCount;
    mCountTotal += aCount;
    if (aValue < mValueMin) {
      mValueMin = aValue;
    }
    if (aValue >= mValueMax) {
      mValueMax = aValue;
    }
  }

  // The same as AddValue on each of the values in order. While the bins cover the values, adding one changes
  // no bin limits, so the order does not matter and runs of values are counted by AddRun. AddValue takes the
  // rest: the values that move the bins, short calls (clearing the counts of a run costs more), and all values
  // while the builder has no usable range (empty, one value only, or limits that are infinite or NaN). NaN moves no
  // bins, nor do the values that closed bins count apart: AddRun counts them too.
  void AddValues(const bpFloat* aValues, bpSize aCount)
  {
    const bpSize vMinRun = 64;
    std::vector<bpUInt32> vCounts;
    bpSize vIndex = 0;
    bool vFeedsUsable = false;
    while (vIndex < aCount && !mIsGivenUp) {
      if (mUsable && !mUsableIsFed) {
        mUsable->AddValues(aValues + vIndex, aCount - vIndex);
        mUsableIsFed = true;
        vFeedsUsable = true;
      }
      const bool vHasRange = HasFiniteRange();
      if (aCount - vIndex >= vMinRun && vHasRange) {
        vIndex += AddRun(aValues + vIndex, aCount - vIndex, vCounts);
      }
      // the four values that ended the run (or its tail): one of them is outside the bins; or 64 without a range
      for (bpSize vEnd = std::min<bpSize>(vIndex + (vHasRange ? 4 : 64), aCount); vIndex < vEnd; ++vIndex) {
        AddValue(aValues[vIndex]);
      }
    }
    if (vFeedsUsable) {
      EndFeed();
    }
  }

  void Merge(const cImpl& aOther)
  {
    if (!mUsable && !aOther.mUsable) {
      MergeBins(aOther);
      return;
    }
    const cImpl& vOther = aOther.mUsable ? *aOther.mUsable : aOther;
    if (mIsClosed) {
      MergeBins(vOther);
      return;
    }
    if (!mUsable) {
      StartUsable(mBinCounts, mBinValueMin, mBinValueMax);
    }
    mUsable->MergeBins(vOther);
    mUsableIsFed = true;
    if (aOther.mIsClosed) {
      GiveUp();
    }
    else {
      MergeBins(aOther);
    }
    EndFeed();
  }

  bool HasUsable() const
  {
    return mUsable != nullptr;
  }

  const cImpl& GetUsable() const
  {
    return *mUsable;
  }

  bpHistogram GetHistogram() const
  {
    bpSize vSize = GetNumberOfBins();
    bpSize vMin = 0;
    bpSize vMax = vSize - 1;
    for (; vMin + 256 < vMax && GetCount(vMax) == 0; --vMax);
    for (; vMin + 256 < vMax && GetCount(vMin) == 0; ++vMin);
    std::vector<bpUInt64> vBins(vMax - vMin + 1);
    for (bpSize vBinId = vMin; vBinId <= vMax; ++vBinId) {
      vBins[vBinId - vMin] = GetCount(vBinId);
    }
    vBins.front() += GetCountBelow();
    vBins.back() += GetCountAbove();
    bpFloat vBinValueMin = GetBinValueMin();
    bpFloat vBinValueMax = GetBinValueMax();
    bpFloat vValueMin = vBinValueMin + (vBinValueMax - vBinValueMin) * vMin / (vSize - 1);
    bpFloat vValueMax = vBinValueMin + (vBinValueMax - vBinValueMin) * vMax / (vSize - 1);
    return bpHistogram(vValueMin, vValueMax, std::move(vBins));
  }

  void Reset()
  {
    mCountTotal = 0;
    std::fill(mBinCounts.begin(), mBinCounts.end(), 0);
    mValueMin = bpFloat();
    mValueMax = bpFloat();
    mBinValueMin = bpFloat();
    mBinValueMax = bpFloat();
    mIsClosed = false;
    mCountBelow = 0;
    mCountAbove = 0;
    mUsable.reset();
    mIsClosedOrHasUsable = false;
  }

private:
  // ---- the bins for a histogram with finite limits ----
  // For an infinity (where MoveBins ends), NaN as the first value and huge values the limits of upstream's bins are
  // infinite or NaN, or so far apart that those of the histogram are. The bins stay as they are, for they may still
  // become part of a histogram with finite limits, which must be upstream's. But from the first value on that takes a
  // limit beyond +-MaxLimit(), mUsable gets every value too: closed bins, which start as the bins before that value.
  // GetHistogram returns theirs if the limits are not finite in the end; and where upstream would never return, they
  // are what remains (GiveUp). Without such a value there is no mUsable. Closed bins have none.

  bool HasUsableLimits() const
  {
    return std::abs(mBinValueMin) <= MaxLimit() && std::abs(mBinValueMax) <= MaxLimit();
  }

  // mUsable from bins that hold mCountTotal values
  void StartUsable(const std::vector<bpUInt64>& aBinCounts, bpFloat aBinValueMin, bpFloat aBinValueMax)
  {
    mIsClosedOrHasUsable = true;
    mUsable = std::make_unique<cImpl>(aBinCounts.size());
    mUsable->mCountTotal = mCountTotal;
    mUsable->mBinCounts = aBinCounts;
    mUsable->mBinValueMin = aBinValueMin;
    mUsable->mBinValueMax = aBinValueMax;
    mUsable->Close();
  }

  // Upstream would not return for a value that mUsable has already. If the current call fed mUsable, it may still give
  // values to this builder, which mUsable has too: they are ignored until EndFeed.
  void GiveUp()
  {
    if (mUsableIsFed) {
      mIsGivenUp = true;
      return;
    }
    mIsClosed = true;
    mCountTotal = mUsable->mCountTotal;
    mCountBelow = mUsable->mCountBelow;
    mCountAbove = mUsable->mCountAbove;
    mBinValueMin = mUsable->mBinValueMin;
    mBinValueMax = mUsable->mBinValueMax;
    mBinCounts.swap(mUsable->mBinCounts);
    mUsable.reset();
  }

  void EndFeed()
  {
    mUsableIsFed = false;
    if (mIsGivenUp) {
      mIsGivenUp = false;
      GiveUp();
    }
  }

  void MergeBins(const cImpl& aOther)
  {
    if (aOther.mIsClosed) {
      Close();
      AddValueClosed(-std::numeric_limits<bpFloat>::infinity(), aOther.mCountBelow);
      AddValueClosed(std::numeric_limits<bpFloat>::infinity(), aOther.mCountAbove);
    }
    // remember actual min and max
    bpFloat vValueMin = mValueMin;
    bpFloat vValueMax = mValueMax;
    // extend data range as much as needed by adding the last non-zero value to avoid subsequent expansions to the right
    bpSize vLastBinId = aOther.GetNumberOfBins() - 1;
    while (vLastBinId > 0 && aOther.GetCount(vLastBinId) == 0) {
      --vLastBinId;
    }
    AddValue(aOther.GetValue(vLastBinId), aOther.GetCount(vLastBinId));
    // add all the other values from other bins (might be, that min and max are exceeded)
    for (bpSize vBinId = 0; vBinId < vLastBinId; vBinId++) {
      AddValue(aOther.GetValue(vBinId), aOther.GetCount(vBinId));
    }
    // set the "true" min and max from both histograms
    mValueMin = std::min(vValueMin, aOther.mValueMin);
    mValueMax = std::max(vValueMax, aOther.mValueMax);
  }

  // ---- moving the bins to a value ----

  bool IsRightOfBins(const bpFloat& aValue) const
  {
    return aValue > mBinValueMax || (mValueMin < mValueMax && aValue == mBinValueMax);
  }

  // Upstream's two loops, which move the bins until they cover a value. For some values they never end; then this
  // returns false, with the bins as they were. How it knows: the smallest and largest value and the total do not
  // change within a loop, so each call of ResetBins has the same arguments and leaves the same bins (or returns at
  // once and changes nothing): a loop that calls it a second time repeats itself for ever. Between two calls each
  // turn moves a limit outwards, to another float, which cannot go on for ever. So a loop ends if and only if it
  // calls ResetBins at most once and that call ends (ResetBins says when it does not).
  bool MoveBins(const bpFloat& aValue)
  {
    const std::vector<bpUInt64> vBinCounts = mBinCounts;
    const bpFloat vBinValueMin = mBinValueMin;
    const bpFloat vBinValueMax = mBinValueMax;
    mResetCount = 0;
    while (mResetCount < 2 && aValue < mBinValueMin) {
      ExpandLeft(aValue);
    }
    if (mResetCount < 2) {
      mResetCount = 0;
    }
    while (mResetCount < 2 && IsRightOfBins(aValue)) {
      ExpandRight(aValue);
    }
    if (mResetCount < 2) {
      if (!mUsable && !HasUsableLimits()) {
        StartUsable(vBinCounts, vBinValueMin, vBinValueMax);
      }
      return true;
    }
    mBinCounts = vBinCounts;
    mBinValueMin = vBinValueMin;
    mBinValueMax = vBinValueMax;
    return false;
  }

  // ---- closed bins, from the first value on for which upstream's loops never end ----
  // The upper limit belongs to the last bin (upstream: to none), the limits are finite, and Widen, which always
  // ends, moves them. Values beyond +-MaxLimit(), so the infinities too, are counted apart, NaN with those below;
  // GetHistogram adds them to the first and the last bin it returns. mValueMin and mValueMax are not used any more.

  // so that the limits' difference times 65536 (bpHistogram::GetBin and GetBinValue) is a finite bpFloat
  static bpFloat MaxLimit()
  {
    return 1e33f;
  }

  // (the limits are not beyond MaxLimit(): from there on there is mUsable)
  void Close()
  {
    mIsClosed = true;
    mIsClosedOrHasUsable = true;
  }

  void AddValueClosed(const bpFloat& aValue, bpUInt64 aCount)
  {
    if (aCount == 0) {
      return;
    }
    if (aValue > MaxLimit()) {
      mCountAbove += aCount;
    }
    else if (!(aValue >= -MaxLimit())) {
      mCountBelow += aCount;
    }
    else {
      if (mCountTotal == mCountBelow + mCountAbove) {   // the first value in the bins
        mBinValueMin = aValue;
        mBinValueMax = aValue;
      }
      else if (aValue < mBinValueMin || aValue > mBinValueMax) {
        Widen(aValue);
      }
      mBinCounts[GetBinId(aValue)] += aCount;
    }
    mCountTotal += aCount;
  }

  // Moves one limit of closed bins so that they cover a value: 2, 4, 8, ... times the range, which joins whole
  // bins (at most 300 doublings: from the smallest denormal to twice MaxLimit()).
  void Widen(const bpFloat& aValue)
  {
    const std::vector<bpUInt64> vBinCounts = mBinCounts;
    const bpFloat vBinValueMin = mBinValueMin;
    const bpFloat vValueDelta = GetValueDelta();
    const double vMin = mBinValueMin;
    const double vMax = mBinValueMax;
    double vRange = vMin < vMax ? vMax - vMin : std::abs(aValue - vMax);
    while (aValue < vMax - vRange || aValue > vMin + vRange) {
      vRange *= 2;
    }
    if (aValue < vMin) {
      mBinValueMin = std::max(static_cast<bpFloat>(vMax - vRange), -MaxLimit());
    }
    else {
      mBinValueMax = std::min(static_cast<bpFloat>(vMin + vRange), MaxLimit());
    }
    std::fill(mBinCounts.begin(), mBinCounts.end(), 0);
    for (bpSize vBinId = 0; vBinId < vBinCounts.size(); ++vBinId) {
      if (vBinCounts[vBinId] > 0) {
        mBinCounts[GetBinId(vBinValueMin + (vBinId + 0.5f) * vValueDelta)] += vBinCounts[vBinId];
      }
    }
  }

  // ---- many values a call ----

  bool HasFiniteRange() const
  {
    if (!mIsClosed && !(mValueMin < mValueMax)) {
      return false;
    }
    bpFloat vValueDelta = GetValueDelta();
    return vValueDelta > 0 && vValueDelta <= std::numeric_limits<bpFloat>::max();
  }

  // Counts values, four at a time, up to the first four of which one would move the bins, and returns how many
  // it took. Needs HasFiniteRange(). The bins are those of GetBinId (the same float operations; the quotient is
  // not negative, so truncating it is floor). Even and odd values have counts of their own: equal neighbours
  // then do not wait for each other's increment.
  bpSize AddRun(const bpFloat* aValues, bpSize aCount, std::vector<bpUInt32>& aCounts)
  {
    const bpSize vNBins = GetNumberOfBins();
    const bpFloat vMin = mBinValueMin;
    // (closed bins include their upper limit)
    const bpFloat vMax =
      mIsClosed ? std::nextafter(mBinValueMax, std::numeric_limits<bpFloat>::max()) : mBinValueMax;
    const bpFloat vValueDelta = GetValueDelta();
    const bpFloat vLastBin = static_cast<bpFloat>(vNBins - 1);
    aCounts.assign(2 * vNBins, 0);
    bpUInt32* vCountsEven = aCounts.data();
    bpUInt32* vCountsOdd = vCountsEven + vNBins;
    bpFloat vLow[4] = { mValueMin, mValueMin, mValueMin, mValueMin };
    bpFloat vHigh[4] = { mValueMax, mValueMax, mValueMax, mValueMax };
#if defined(__SSE2__)
    const __m128 vMin4 = _mm_set1_ps(vMin);
    const __m128 vMax4 = _mm_set1_ps(vMax);
    const __m128 vValueDelta4 = _mm_set1_ps(vValueDelta);
    const __m128 vLastBin4 = _mm_set1_ps(vLastBin);
    __m128 vLow4 = _mm_loadu_ps(vLow);
    __m128 vHigh4 = _mm_loadu_ps(vHigh);
#endif

    const bpSize vEnd = std::min<bpSize>(aCount, bpSize(1) << 30) / 4 * 4;   // the counts have 32 bits
    bpSize vIndex = 0;
    for (; vIndex < vEnd; vIndex += 4) {
      const bpFloat* vValues = aValues + vIndex;
#if defined(__SSE2__)
      const __m128 vValues4 = _mm_loadu_ps(vValues);
      const bool vInside = _mm_movemask_ps(_mm_and_ps(_mm_cmpge_ps(vValues4, vMin4), _mm_cmplt_ps(vValues4, vMax4))) == 15;
#else
      bool vInside = true;
      for (int vI = 0; vI < 4; ++vI) {
        vInside = vInside && vValues[vI] >= vMin && vValues[vI] < vMax;
      }
#endif
      if (!vInside) {
        bool vOutside = false;
        for (int vI = 0; vI < 4; ++vI) {
          const bool vIsCountedApart = mIsClosed && std::abs(vValues[vI]) > MaxLimit();
          vOutside = vOutside || ((vValues[vI] < vMin || vValues[vI] >= vMax) && !vIsCountedApart);
        }
        if (vOutside) {
          break;
        }
        // None of the four moves the bins: each is inside them, NaN (which GetBinId puts in the first bin), or
        // counted apart by closed bins (NaN too). They are counted here and not by AddValue: with a call in this
        // loop, the compiler would keep the running minimum and maximum of the values inside in memory.
        for (int vI = 0; vI < 4; ++vI) {
          const bpFloat vValue = vValues[vI];
          if (vValue >= vMin && vValue < vMax) {
            ++vCountsEven[static_cast<bpInt32>(std::min((vValue - vMin) / vValueDelta, vLastBin))];
            mValueMin = std::min(mValueMin, vValue);
            mValueMax = std::max(mValueMax, vValue);
          }
          else if (!mIsClosed) {
            ++vCountsEven[0];
          }
          else {
            ++(vValue > MaxLimit() ? mCountAbove : mCountBelow);
            ++mCountTotal;
          }
        }
        continue;
      }

      bpInt32 vBinIds[4];
#if defined(__SSE2__)
      const __m128 vBins4 = _mm_min_ps(_mm_div_ps(_mm_sub_ps(vValues4, vMin4), vValueDelta4), vLastBin4);
      _mm_storeu_si128(reinterpret_cast<__m128i*>(vBinIds), _mm_cvttps_epi32(vBins4));
      vLow4 = _mm_min_ps(vLow4, vValues4);
      vHigh4 = _mm_max_ps(vHigh4, vValues4);
#else
      for (int vI = 0; vI < 4; ++vI) {
        vBinIds[vI] = static_cast<bpInt32>(std::min((vValues[vI] - vMin) / vValueDelta, vLastBin));
        vLow[vI] = std::min(vLow[vI], vValues[vI]);
        vHigh[vI] = std::max(vHigh[vI], vValues[vI]);
      }
#endif
      ++vCountsEven[vBinIds[0]];
      ++vCountsOdd[vBinIds[1]];
      ++vCountsEven[vBinIds[2]];
      ++vCountsOdd[vBinIds[3]];
    }

#if defined(__SSE2__)
    _mm_storeu_ps(vLow, vLow4);
    _mm_storeu_ps(vHigh, vHigh4);
#endif
    for (int vI = 0; vI < 4; ++vI) {
      mValueMin = std::min(mValueMin, vLow[vI]);
      mValueMax = std::max(mValueMax, vHigh[vI]);
    }
    bpUInt64* vBinCounts = mBinCounts.data();
    bpUInt64 vCountRun = 0;
    for (bpSize vBinId = 0; vBinId < vNBins; ++vBinId) {
      const bpUInt64 vCount = static_cast<bpUInt64>(vCountsEven[vBinId]) + vCountsOdd[vBinId];
      vBinCounts[vBinId] += vCount;
      vCountRun += vCount;
    }
    mCountTotal += vCountRun;
    return vIndex;
  }

  // Upstream casts any floor to an integer, which C++ leaves undefined where the integer does not hold it (large
  // values, infinities, NaN). The results are those of the cast on the processor, which files depend on: the
  // smallest integer on x86-64, the nearest one (NaN: 0) on arm64.
  static bpSizeSigned ToInt(double aValue)
  {
    const double vFloor = std::floor(aValue);
    const double vEnd = 9223372036854775808.0;   // 2^63
    if (vFloor >= -vEnd && vFloor < vEnd) {
      return static_cast<bpSizeSigned>(vFloor);
    }
#if defined(__aarch64__)
    if (!(vFloor < 0)) {
      return vFloor > 0 ? std::numeric_limits<bpSizeSigned>::max() : 0;
    }
#endif
    return std::numeric_limits<bpSizeSigned>::min();
  }

  void ShiftAndMergeBinCountsToLeft()
  {
    bpSize vCount = mBinCounts.size() / 2;
    for (bpSize vBinId = 0; vBinId < vCount; ++vBinId) {
      mBinCounts[vBinId] = mBinCounts[2 * vBinId] + mBinCounts[2 * vBinId + 1];
    }
    if (vCount * 2 < mBinCounts.size()) {
      mBinCounts[vCount] = mBinCounts[2 * vCount];
      ++vCount;
    }
    std::fill(mBinCounts.begin() + vCount, mBinCounts.end(), 0);
  }

  void ShiftAndMergeBinCountsToLeftWithOffset()
  {
    bpSize vCount = mBinCounts.size() / 2;
    mBinCounts[0] = mBinCounts[0];
    for (bpSize vBinId = 1; vBinId < vCount; ++vBinId) {
      mBinCounts[vBinId] = mBinCounts[2 * vBinId] + mBinCounts[2 * vBinId - 1];
    }
    mBinCounts[vCount] = mBinCounts[2 * vCount - 1];
    if (vCount * 2 < mBinCounts.size()) {
      mBinCounts[vCount] += mBinCounts[2 * vCount];
    }
    ++vCount;
    std::fill(mBinCounts.begin() + vCount, mBinCounts.end(), 0);
  }

  void ShiftAndMergeBinCountsToRight()
  {
    bpSize vSize = mBinCounts.size();
    bpSize vCount = vSize / 2;
    bpSize vLast = vSize - 1;
    for (bpSize vBinId = 0; vBinId < vCount; ++vBinId) {
      mBinCounts[vLast - vBinId] = mBinCounts[vLast - 2 * vBinId] + mBinCounts[vLast - 2 * vBinId - 1];
    }
    if (vCount * 2 < mBinCounts.size()) {
      mBinCounts[vLast - vCount] = mBinCounts[vLast - 2 * vCount];
      ++vCount;
    }
    std::fill(mBinCounts.begin(), mBinCounts.begin() + (vSize - vCount), 0);
  }

  void ShiftAndMergeBinCountsToRightWithOffset()
  {
    bpSize vSize = mBinCounts.size();
    bpSize vCount = vSize / 2;
    bpSize vLast = vSize - 1;
    mBinCounts[vLast] = mBinCounts[vLast];
    for (bpSize vBinId = 1; vBinId < vCount; ++vBinId) {
      mBinCounts[vLast - vBinId] = mBinCounts[vLast - 2 * vBinId] + mBinCounts[vLast - 2 * vBinId + 1];
    }
    mBinCounts[vLast - vCount] = mBinCounts[vLast - 2 * vCount + 1];
    if (vCount * 2 < mBinCounts.size()) {
      mBinCounts[vLast - vCount] += mBinCounts[vLast - 2 * vCount];
    }
    ++vCount;
    std::fill(mBinCounts.begin(), mBinCounts.begin() + (vSize - vCount), 0);
  }

  void MoveEmptyBinsToLeft()
  {
    bpSize vEmptyCount = 0;
    bpSize vSize = mBinCounts.size();
    bpSize vLast = vSize - 1;
    while (mBinCounts[vLast - vEmptyCount] == 0) {
      ++vEmptyCount;
    }
    if (vEmptyCount == 0) {
      return;
    }
    for (bpSize vBinId = vEmptyCount; vBinId < vSize; ++vBinId) {
      mBinCounts[vLast - vBinId + vEmptyCount] = mBinCounts[vLast - vBinId];
    }
    for (bpSize vBinId = 0; vBinId < vEmptyCount; ++vBinId) {
      mBinCounts[vBinId] = 0;
    }
    bpFloat vOffset = GetValueDelta() * vEmptyCount;
    mBinValueMin -= vOffset;
    mBinValueMax -= vOffset;
  }

  void MoveEmptyBinsToRight()
  {
    bpSize vEmptyCount = 0;
    bpSize vSize = mBinCounts.size();
    while (mBinCounts[vEmptyCount] == 0) {
      ++vEmptyCount;
    }
    if (vEmptyCount == 0) {
      return;
    }
    for (bpSize vBinId = vEmptyCount; vBinId < vSize; ++vBinId) {
      mBinCounts[vBinId - vEmptyCount] = mBinCounts[vBinId];
    }
    for (bpSize vBinId = vSize - vEmptyCount; vBinId < vSize; ++vBinId) {
      mBinCounts[vBinId] = 0;
    }
    bpFloat vOffset = GetValueDelta() * vEmptyCount;
    mBinValueMin += vOffset;
    mBinValueMax += vOffset;
  }

  void ExpandRight(const bpFloat& aValue)
  {
    if (mValueMin >= mValueMax) {
      ResetBins(mValueMin, aValue);
      return;
    }

    MoveEmptyBinsToRight();
    if (aValue < mBinValueMax) {
      return;
    }

    bpFloat vValueDelta = 2 * GetValueDelta();
    bpFloat vBinValueMin = ToInt(mBinValueMin / vValueDelta) * vValueDelta;
    bpFloat vBinValueMax = vBinValueMin + GetNumberOfBins() * vValueDelta;
    if (vBinValueMax > mBinValueMax) {
      bool vOffset = std::abs(vBinValueMin - mBinValueMin) > vValueDelta / 4;
      mBinValueMin = vBinValueMin;
      mBinValueMax = vBinValueMax;
      if (vOffset) {
        ShiftAndMergeBinCountsToLeftWithOffset();
      }
      else {
        ShiftAndMergeBinCountsToLeft();
      }
    }
    else {
      ResetBins(mValueMin, aValue);
    }
  }

  void ExpandLeft(const bpFloat& aValue)
  {
    if (mValueMin >= mValueMax) {
      ResetBins(aValue, mValueMax);
      return;
    }

    MoveEmptyBinsToLeft();
    if (aValue >= mBinValueMin) {
      return;
    }

    bpFloat vValueDelta = 2 * GetValueDelta();
    bpFloat vBinValueMax = ToInt(ceil(mBinValueMax / vValueDelta)) * vValueDelta;
    bpFloat vBinValueMin = vBinValueMax - GetNumberOfBins() * vValueDelta;
    if (vBinValueMin < mBinValueMin) {
      bool vOffset = std::abs(vBinValueMax - mBinValueMax) > vValueDelta / 4;
      mBinValueMin = vBinValueMin;
      mBinValueMax = vBinValueMax;
      if (vOffset) {
        ShiftAndMergeBinCountsToRightWithOffset();
      }
      else {
        ShiftAndMergeBinCountsToRight();
      }
    }
    else {
      ResetBins(aValue, mValueMax);
    }
  }

  static bool CanReduceBinSize(bpFloat aBinSize)
  {
    return aBinSize / 2 > 0 && aBinSize / 2 < aBinSize;
  }

  // Counts its calls for MoveBins, and makes them two where its own second loop would never end: the bin size is
  // infinite and still too small (an infinite aValueMin on x86-64).
  void ResetBins(bpFloat aValueMin, bpFloat aValueMax)
  {
    if (++mResetCount == 2) {
      return;
    }
    if (aValueMin >= aValueMax) {
      return;
    }

    bpSize vLast = mBinCounts.size() - 1;
    bpFloat vValueDelta = 1;
    while (CanReduceBinSize(vValueDelta) && ToInt(aValueMin / vValueDelta + vLast) > ToInt(aValueMax / vValueDelta)) {
      vValueDelta /= 2;
    }
    while (ToInt(aValueMin / vValueDelta + vLast) < ToInt(aValueMax / vValueDelta)) {
      if (vValueDelta > std::numeric_limits<bpFloat>::max()) {
        mResetCount = 2;
        return;
      }
      vValueDelta *= 2;
    }

    mBinValueMin = ToInt(aValueMin / vValueDelta) * vValueDelta;
    mBinValueMax = mBinValueMin + (vLast + 1) * vValueDelta;
    std::fill(mBinCounts.begin(), mBinCounts.end(), 0);
    mBinCounts[GetBinId((mValueMin + mValueMax) * 0.5f)] = mCountTotal;
  }

  bpSizeSigned GetBinIdSigned(const bpFloat& aValue) const
  {
    bpFloat vValueDelta = GetValueDelta();
    if (vValueDelta == 0) {
      return static_cast<bpSizeSigned>(GetNumberOfBins() / 2);
    }
    return ToInt((aValue - mBinValueMin) / vValueDelta);
  }

  bpUInt64 mCountTotal;
  bpFloat mValueMin;
  bpFloat mValueMax;
  bpFloat mBinValueMin;
  bpFloat mBinValueMax;

  std::vector<bpUInt64> mBinCounts;

  int mResetCount = 0;         // calls of ResetBins in the current loop of MoveBins
  bool mIsClosed = false;
  bpUInt64 mCountBelow = 0;    // closed bins: values below any limit, and NaN
  bpUInt64 mCountAbove = 0;    // closed bins: values above any limit
  std::unique_ptr<cImpl> mUsable;
  bool mIsClosedOrHasUsable = false;   // one test for AddValue
  bool mUsableIsFed = false;   // the current call gave mUsable its values already
  bool mIsGivenUp = false;     // see GiveUp
};


bpHistogramBuilderAdaptive::bpHistogramBuilderAdaptive()
  : mImpl(std::make_unique<cImpl>())
{
}

bpHistogramBuilderAdaptive::~bpHistogramBuilderAdaptive()
{
}

bpHistogram bpHistogramBuilderAdaptive::GetHistogram() const
{
  // limits that are not finite: the histogram of the bins kept for that (mUsable)
  bpHistogram vHistogram = mImpl->GetHistogram();
  if (mImpl->HasUsable() && !(std::isfinite(vHistogram.GetMin()) && std::isfinite(vHistogram.GetMax()))) {
    return mImpl->GetUsable().GetHistogram();
  }
  return vHistogram;
}

void bpHistogramBuilderAdaptive::AddValue(bpFloat aValue)
{
  mImpl->AddValue(aValue);
}

void bpHistogramBuilderAdaptive::AddValues(const bpFloat* aValues, bpSize aCount)
{
  mImpl->AddValues(aValues, aCount);
}

void bpHistogramBuilderAdaptive::AddValues(const bpUInt32* aValues, bpSize aCount)
{
  // converted as in a call of AddValue
  bpFloat vValues[4096];
  while (aCount > 0) {
    const bpSize vCount = std::min<bpSize>(aCount, 4096);
    for (bpSize vIndex = 0; vIndex < vCount; ++vIndex) {
      vValues[vIndex] = static_cast<bpFloat>(aValues[vIndex]);
    }
    mImpl->AddValues(vValues, vCount);
    aValues += vCount;
    aCount -= vCount;
  }
}

void bpHistogramBuilderAdaptive::Merge(const bpHistogramBuilderAdaptive& aOther)
{
  mImpl->Merge(*aOther.mImpl);
}
