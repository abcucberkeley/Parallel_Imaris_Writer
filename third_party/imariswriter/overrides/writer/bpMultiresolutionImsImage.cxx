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
// Modified for Parallel_Imaris_Writer (see third_party/imariswriter/README.md): an error in any of the
// pipeline's threads ends the conversion with that error instead of being lost (which left
// FinishWriteDataBlocks waiting forever), the file is closed by WriteMetadata, and the destructor waits
// until no thread uses the image any more. The histograms of float32 and uint32 blocks are filled with
// many values a call (AddValues). GetChannelHistogram leaves out a value without a bin,
// and joins the time points of small float32 ranges without loss. An average of a uint32
// image that rounds to 2^32 is stored as 4294967295.

#include "bpMultiresolutionImsImage.h"
#include "bpWriterFactoryHDF5.h"
#include "bpOptimalBlockLayout.h"
#include "bpThreadPool.h"

#include <condition_variable>
#include <iomanip>
#include <locale>
#include <mutex>
#include <sstream>


// What the threads of the pipeline share: the first error raised in any of them, and the number of resample
// closures and lower-resolution compute tasks that have not finished yet. Each is counted (bpPendingTask)
// from before it is queued until it has finished, and it queues its follow-up work before it finishes, so
// once the full-resolution compute tasks are done, a count of 0 means that nothing is left to run.
class bpPipelineState
{
public:
  // Keeps the first error (the later ones are consequences of it) and wakes WaitPending.
  void SetError(bpString aMessage)
  {
    std::lock_guard<std::mutex> vLock(mMutex);
    if (!mFailed) {
      mMessage = std::move(aMessage);
      mFailed = true;
    }
    mCondition.notify_all();
  }

  // For the destructor: as SetError, but without a text, for which there may be no memory (nothing reads it).
  void Stop() noexcept
  {
    std::lock_guard<std::mutex> vLock(mMutex);
    mFailed = true;
    mCondition.notify_all();
  }

  bool HasFailed() const
  {
    return mFailed;
  }

  void ThrowIfFailed() const
  {
    if (mFailed) {
      std::lock_guard<std::mutex> vLock(mMutex);
      throw bpError(mMessage);
    }
  }

  void AddPending()
  {
    ++mPending;
  }

  void RemovePending()
  {
    if (--mPending == 0) {
      std::lock_guard<std::mutex> vLock(mMutex);
      mCondition.notify_all();
    }
  }

  // Returns when nothing is pending, or as soon as a thread has failed if aUntilFailure.
  void WaitPending(bool aUntilFailure)
  {
    std::unique_lock<std::mutex> vLock(mMutex);
    mCondition.wait(vLock, [this, aUntilFailure] { return mPending == 0 || (aUntilFailure && mFailed); });
  }

private:
  std::atomic<bool> mFailed{ false };   // read for every block: kept away from the counter's cache line
  mutable std::mutex mMutex;
  std::condition_variable mCondition;
  bpString mMessage;
  std::atomic<bpSize> mPending{ 0 };
};


// Counts a task as pending while any copy of it exists: until it has run, or until it is dropped without
// running (a resample closure whose block's write could not be started, a task of a destroyed thread pool).
class bpPendingTask
{
public:
  explicit bpPendingTask(bpSharedPtr<bpPipelineState> aPipeline)
    : mPipeline(std::move(aPipeline))
  {
    mPipeline->AddPending();
  }

  ~bpPendingTask()
  {
    mPipeline->RemovePending();
  }

  bpPendingTask(const bpPendingTask&) = delete;
  bpPendingTask& operator=(const bpPendingTask&) = delete;

private:
  bpSharedPtr<bpPipelineState> mPipeline;
};


// The message of the exception being handled (call inside a catch block); ImarisWriter also throws C strings.
// It throws nothing, or the failure would be lost: the texts given here are short enough to need no memory.
static bpString GetCurrentExceptionMessage() noexcept
{
  try {
    try {
      throw;
    }
    catch (const bpException& aException) {
      return aException.what();
    }
    catch (const char* aMessage) {
      return aMessage ? aMessage : "Unknown error";
    }
    catch (...) {
      return "Unknown error";
    }
  }
  catch (...) {
    return "out of memory";
  }
}


static inline bpSize DivEx(bpSize aNum, bpSize aDiv)
{
  return (aNum + aDiv - 1) / aDiv;
}


template<typename TDataType>
bpMultiresolutionImsImage<TDataType>::bpMultiresolutionImsImage(
  bpSize aSizeX, bpSize aSizeY, bpSize aSizeZ, bpSize aSizeC, bpSize aSizeT,
  bpConverterTypes::tDataType aDataType,
  const bpVec2& aCopyBlockSizeXY, const bpVec2& aSampleXY,
  const bpSharedPtr<bpWriterFactory>& aWriterFactory,
  const bpString& aOutputFile, bpConverterTypes::tCompressionAlgorithmType aCompressionAlgorithmType,
  bpSize aThumbnailSizeXY, bool aForceFileBlockSizeZ1, bpSize aNumberOfThreads)
: mMaxRunningJobsPerThread(32),
  mCopyBlockSizeXY(aCopyBlockSizeXY),
  mSampleXY(aSampleXY),
  mPipeline(std::make_shared<bpPipelineState>())
{
  bool vReduceZ = !aForceFileBlockSizeZ1;
  std::vector<bpVec3> vResolutionSizes = GetOptimalImagePyramid(bpVec3{ aSizeX, aSizeY, aSizeZ }, vReduceZ);
  std::vector<bpVec3> vResolutionBlockSizes = ComputeMemoryBlockSizes(vResolutionSizes, aSizeT);

  if (aForceFileBlockSizeZ1) {
    for (bpVec3& vBlockSize : vResolutionBlockSizes) {
      vBlockSize[2] = 1;
    }
  }

  bpImsLayout vLayout(vResolutionSizes, aSizeT, aSizeC, vResolutionBlockSizes, aDataType);

  mWriter = aWriterFactory->CreateWriter(aOutputFile, vLayout, aCompressionAlgorithmType);

  bpSharedPtr<bpMemoryManager<TDataType> > vMemoryManager = std::make_shared<bpMemoryManager<TDataType> >();

  bpSize vResolutionLevels = vResolutionSizes.size();
  mImages.reserve(vResolutionLevels);
  for (bpSize vIndex = 0; vIndex < vResolutionLevels; vIndex++) {
    const bpVec3& vSize = vResolutionSizes[vIndex];
    const bpVec3& vBlockSize = vResolutionBlockSizes[vIndex];
    mImages.emplace_back(vSize[0], vSize[1], vSize[2], aSizeC, aSizeT, vBlockSize[0], vBlockSize[1], vBlockSize[2], vMemoryManager);
  }

  mThumbnailBuilder = std::make_shared<bpThumbnailBuilder<TDataType>>(aThumbnailSizeXY, vResolutionSizes, vResolutionBlockSizes, aSizeC);
  mComputeThread = std::make_shared<bpThreadPool>(1);

  for (bpSize vIndex = 0; vIndex < aNumberOfThreads; vIndex++) {
    mHistogramThreads.push_back(std::make_shared<bpThreadPool>(1));
  }

  mCopyBlocksLeft.resize(vResolutionLevels);
  for (bpSize vResolution = 0; vResolution < vResolutionLevels; vResolution++) {
    InitCopyBlocksLeft(vResolution);
  }
}


template<typename TDataType>
bpMultiresolutionImsImage<TDataType>::~bpMultiresolutionImsImage()
{
  // After a failure, or when the conversion is abandoned, tasks that use this object may still be queued or
  // running in the compute, compression, histogram and writer threads: keep them from starting new work and
  // wait until all have finished, before the members (and the threads) are destroyed. After Finish there is
  // nothing to wait for.
  mPipeline->Stop();
  mComputeThread->WaitAll();
  mPipeline->WaitPending(false);
  mComputeThread->WaitAll();
  for (const auto& vThread : mHistogramThreads) {
    vThread->WaitAll();
  }
  try {
    mWriter->FinishWriteDataBlocks();
  }
  catch (...) {
  }
}


static bool IsEmpty(const bpHistogram& aHistogram)
{
  bpSize vSize = aHistogram.GetNumberOfBins();
  for (bpSize vIndex = 0; vIndex < vSize; vIndex++) {
    if (aHistogram.GetCount(vIndex) > 0) {
      return false;
    }
  }
  return true;
}


template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::FinishWriteDataBlocks()
{
  // The full-resolution compute tasks, then the resamples and the tasks they queued (the pending count). It
  // polled the count of running resamples before, which kept this thread busy, never ended when a resample
  // was lost to an error, and could see 0 while the compute task queued by the last resample had not run.
  mComputeThread->WaitAll();
  mPipeline->WaitPending(true);
  mPipeline->ThrowIfFailed();
  mComputeThread->WaitAll();
  for (const auto& vThread : mHistogramThreads) {
    vThread->WaitAll();
  }
  mPipeline->ThrowIfFailed();

  bpSize vSizeR = mImages.size();
  bpSize vSizeT = mImages[0].GetSizeT();
  bpSize vSizeC = mImages[0].GetSizeC();
  for (bpSize vIndexR = 0; vIndexR < vSizeR; ++vIndexR) {
    for (bpSize vIndexT = 0; vIndexT < vSizeT; ++vIndexT) {
      for (bpSize vIndexC = 0; vIndexC < vSizeC; ++vIndexC) {
        if (!mHistogramThreads.empty()) {
          mHistogramThreads[(vIndexT + vSizeT * vIndexC) % mHistogramThreads.size()]->Run([this, vIndexT, vIndexC, vIndexR] {
            try {
              bpHistogram vHistogram = mImages[vIndexR].GetImage3D(vIndexT, vIndexC).GetHistogram(1024);
              if (!IsEmpty(vHistogram)) {
                mWriter->WriteHistogram(vHistogram, vIndexT, vIndexC, vIndexR);
              }
            }
            catch (...) {
              mPipeline->SetError(GetCurrentExceptionMessage());
            }
          });
        }
        else {
          bpHistogram vHistogram = mImages[vIndexR].GetImage3D(vIndexT, vIndexC).GetHistogram(1024);
          if (!IsEmpty(vHistogram)) {
            mWriter->WriteHistogram(vHistogram, vIndexT, vIndexC, vIndexR);
          }
        }
      }
    }
  }

  for (const auto& vThread : mHistogramThreads) {
    vThread->WaitAll();
  }
  mPipeline->ThrowIfFailed();

  mWriter->FinishWriteDataBlocks();
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::WriteMetadata(
  const bpString& aApplicationName,
  const bpString& aApplicationVersion,
  const bpConverterTypes::cImageExtent& aImageExtent,
  const bpConverterTypes::tParameters& aParameters,
  const bpConverterTypes::tTimeInfoVector& aTimeInfoPerTimePoint,
  const bpConverterTypes::tColorInfoVector& aColorInfoPerChannel)
{
  mWriter->WriteMetadata(aApplicationName, aApplicationVersion, aImageExtent, aParameters, aTimeInfoPerTimePoint, aColorInfoPerChannel);
  mWriter->WriteThumbnail(mThumbnailBuilder->CreateThumbnail(aColorInfoPerChannel, aImageExtent));
  // the last write: close the file here, where an error can still be reported (the destructor closed it before)
  mWriter->Close();
}

// The histogram with its limits as bpWriterHDF5 writes them (HistogramMin and HistogramMax), which is what the cluster
// steps know of them (src/mono.cpp): from these both get the same ColorRange.
static bpHistogram WithWrittenLimits(const bpHistogram& aHistogram)
{
  const bpInt16 vDecimals = bpLimitDecimals(aHistogram.GetMin(), aHistogram.GetMax());
  const auto vWritten = [vDecimals](bpFloat aValue) {
    std::stringstream vStream;
    vStream.imbue(std::locale::classic());
    vStream << std::fixed << std::setprecision(vDecimals) << aValue;
    vStream >> aValue;
    return aValue;
  };
  std::vector<bpUInt64> vBins(aHistogram.GetNumberOfBins());
  for (bpSize vBinId = 0; vBinId < vBins.size(); vBinId++) {
    vBins[vBinId] = aHistogram.GetCount(vBinId);
  }
  return bpHistogram(vWritten(aHistogram.GetMin()), vWritten(aHistogram.GetMax()), std::move(vBins));
}


template<typename TDataType>
bpHistogram bpMultiresolutionImsImage<TDataType>::GetChannelHistogram(bpSize aIndexC, bool aIsSmallRange) const
{
  const bpImsImage5D<TDataType>& vImage = mImages[0];
  bpSize vSizeT = vImage.GetSizeT();
  if (vSizeT == 1) {
    return vImage.GetImage3D(0, aIndexC).GetHistogram(1024);
  }

  std::vector<bpHistogram> vHistograms;
  vHistograms.reserve(vSizeT);
  bpFloat vMin = 0;
  bpFloat vMax = 0;
  for (bpSize vIndexT = 0; vIndexT < vSizeT; vIndexT++) {
    vHistograms.push_back(vImage.GetImage3D(vIndexT, aIndexC).GetHistogram(256 * 256));
    if (aIsSmallRange) {
      vHistograms.back() = WithWrittenLimits(vHistograms.back());
    }
    const auto& vHist = vHistograms.back();
    if (vIndexT == 0 || vHist.GetMin() < vMin) {
      vMin = vHist.GetMin();
    }
    if (vIndexT == 0 || vHist.GetMax() > vMax) {
      vMax= vHist.GetMax();
    }
  }
  std::vector<bpUInt64> vBins(256 * 256);
  bpHistogram vLayout(vMin, vMax, vBins);
  for (const auto& vHist : vHistograms) {
    for (bpSize vBinId = 0; vBinId < vHist.GetNumberOfBins(); vBinId++) {
      bpSize vDestBinId = vLayout.GetBin(vHist.GetBinValue(vBinId), aIsSmallRange ? 0.0f : 1.0f);
      if (aIsSmallRange) {
        vDestBinId = std::min(vDestBinId, vBins.size() - 1);
      }
      if (vDestBinId < vBins.size()) {
        vBins[vDestBinId] += vHist.GetCount(vBinId);
      }
    }
  }
  bpHistogram vHistogram(vMin, vMax, vBins);
  if (vHistogram.GetNumberOfBins() > 1024) {
    vHistogram = bpResampleHistogram(vHistogram, 1024);
  }
  return vHistogram;
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::CopyData(bpSize aIndexT, bpSize aIndexC, bpSize aIndexZ, const bpVec2& aCopyBlockIndexXY, const TDataType* aDataBlockXY, bpSize aIndexR)
{
  // report an error of the pipeline's threads to the caller (bpImageConverterC_GetLastException)
  mPipeline->ThrowIfFailed();

  auto& vImage5D = mImages[aIndexR];
  auto& vImage3D = vImage5D.GetImage3D(aIndexT, aIndexC);
  bpVec3 vImageSize = vImage3D.GetImageSize();

  bpVec2 vBeginXY = { DivEx(aCopyBlockIndexXY[0] * mCopyBlockSizeXY[0], mSampleXY[0]), DivEx(aCopyBlockIndexXY[1] * mCopyBlockSizeXY[1], mSampleXY[1]) };
  bpVec2 vEndXY = { DivEx((aCopyBlockIndexXY[0] + 1) * mCopyBlockSizeXY[0], mSampleXY[0]), DivEx((aCopyBlockIndexXY[1] + 1) * mCopyBlockSizeXY[1], mSampleXY[1]) };
  if (vBeginXY[0] >= vImageSize[0] || vBeginXY[1] >= vImageSize[1] || aIndexZ >= vImageSize[2]) {
    return;
  }

  vImage5D.CopyData(aIndexT, aIndexC, aIndexZ, vBeginXY, vEndXY, aDataBlockXY);

  OnCopiedData(aIndexT, aIndexC, { aCopyBlockIndexXY[0], aCopyBlockIndexXY[1], aIndexZ }, aIndexR);
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::OnCopiedData(bpSize aIndexT, bpSize aIndexC, const bpVec3& aBlockIndexXYZ, bpSize aIndexR)
{
  // The thread pool drops a task's exception: record it, and submit nothing more once something has failed.
  // A lower-resolution task (queued by a resample closure) is pending until it has run; the full-resolution
  // ones, queued by CopyData, are waited for with WaitAll.
  bpSharedPtr<bpPendingTask> vPending;
  if (aIndexR > 0) {
    vPending = std::make_shared<bpPendingTask>(mPipeline);
  }
  bpThreadPool::tFunction vFunction = [this, aIndexT, aIndexC, aBlockIndexXYZ, aIndexR, vPending] {
    (void)vPending; // held by every copy of the task
    if (mPipeline->HasFailed()) {
      return;
    }
    try {
      OnCopiedDataImpl(aIndexT, aIndexC, aBlockIndexXYZ, aIndexR);
    }
    catch (...) {
      mPipeline->SetError(GetCurrentExceptionMessage());
    }
  };
  if (aIndexR == 0) {
    mComputeThread->WaitSome(mMaxRunningJobsPerThread);
  }
  mComputeThread->Run(vFunction, {}, aIndexR > 0);
}

template<typename TDataType>
bpSharedPtr<bpThreadPool> bpMultiresolutionImsImage<TDataType>::GetHistogramThread(bpSize aIndexR, bpSize aIndexT, bpSize aIndexC, const bpVec3& aBlockIndex) const
{
  if (mHistogramThreads.empty()) {
    return{};
  }

  bpSize vHistogramIndex = mImages[aIndexR].GetImage3D(aIndexT, aIndexC).GetHistogramBuilderIndexForBlock(aBlockIndex[0], aBlockIndex[1], aBlockIndex[2]);
  bpSharedPtr<bpThreadPool> vThread = mHistogramThreads[(vHistogramIndex + aIndexR * 5 + aIndexT + mImages[0].GetSizeT() * aIndexC) % mHistogramThreads.size()];
  vThread->WaitSome(mMaxRunningJobsPerThread);
  return vThread;
}

template<typename TDataType>
bpSize bpMultiresolutionImsImage<TDataType>::GetMemoryBlockIndex(bpSize aBlockIndexX, bpSize aBlockIndexY, bpSize aBlockIndexZ, bpSize aIndexC, bpSize aIndexT, bpSize aIndexR) const
{
  bpSize vSizeC = mImages[aIndexR].GetSizeC();
  bpVec3 vNBlocks = mImages[aIndexR].GetImage3D(0, 0).GetNBlocks();
  bpSize vBlockIndex = aBlockIndexX + vNBlocks[0] * (aBlockIndexY + vNBlocks[1] * (aBlockIndexZ + vNBlocks[2] * (aIndexC + vSizeC * aIndexT)));
  return vBlockIndex;
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::InitCopyBlocksLeft(bpSize aIndexR)
{
  const auto& vImage5D = mImages[aIndexR];
  const auto& vImage3D = vImage5D.GetImage3D(0, 0);
  bpVec3 vImageSize = vImage3D.GetImageSize();
  // determine CopyBlockSize
  bpVec3 vCopyBlockSize;
  bpVec3 vNCopyBlocks;
  bpVec2 vSampleXY{ 1, 1 };
  if (aIndexR == 0) {
    vSampleXY = mSampleXY;
    vCopyBlockSize[0] = mCopyBlockSizeXY[0];
    vCopyBlockSize[1] = mCopyBlockSizeXY[1];
    vCopyBlockSize[2] = 1;
    vNCopyBlocks[0] = DivEx(vImageSize[0] * vSampleXY[0], vCopyBlockSize[0]);
    vNCopyBlocks[1] = DivEx(vImageSize[1] * vSampleXY[1], vCopyBlockSize[1]);
    vNCopyBlocks[2] = DivEx(vImageSize[2], vCopyBlockSize[2]);
  }
  else {
    const auto& vImage5DHigherRes = mImages[aIndexR - 1];
    const auto& vImage3DHigherRes = vImage5DHigherRes.GetImage3D(0, 0);
    bpVec3 vMemoryBlockSizeHigherRes = vImage3DHigherRes.GetMemoryBlockSize();
    bpVec3 vStride = GetStrideToNextResolution(aIndexR - 1);
    vCopyBlockSize = {
      vMemoryBlockSizeHigherRes[0] / vStride[0] ,
      vMemoryBlockSizeHigherRes[1] / vStride[1],
      vMemoryBlockSizeHigherRes[2] / vStride[2]
    };
    vNCopyBlocks = vImage3DHigherRes.GetNBlocks();
  }

  bpSize vSizeC = vImage5D.GetSizeC();
  bpSize vSizeT = vImage5D.GetSizeT();

  // If a block, that was just modified, is full, write it to file and copy the block's data to the corresponding block of the lower resolution image.
  bpVec3 vNMemoryBlocks = vImage3D.GetNBlocks();
  bpVec3 vMemoryBlockSize = vImage3D.GetMemoryBlockSize();

  mCopyBlocksLeft[aIndexR].resize(vNMemoryBlocks[0] * vNMemoryBlocks[1] * vNMemoryBlocks[2] * vSizeC * vSizeT);
  for (bpSize vMemoryBlockIndexZ = 0; vMemoryBlockIndexZ < vNMemoryBlocks[2]; ++vMemoryBlockIndexZ) {
    bpSize vCopyBlockIndexBeginZ = vMemoryBlockIndexZ * vMemoryBlockSize[2] / vCopyBlockSize[2];
    bpSize vEndZ = std::min((vMemoryBlockIndexZ + 1) * vMemoryBlockSize[2], vImageSize[2]);
    bpSize vCopyBlockIndexEndZ = std::min(DivEx(vEndZ, vCopyBlockSize[2]), vNCopyBlocks[2]);
    for (bpSize vMemoryBlockIndexY = 0; vMemoryBlockIndexY < vNMemoryBlocks[1]; ++vMemoryBlockIndexY) {
      bpSize vCopyBlockIndexBeginY = vMemoryBlockIndexY * vMemoryBlockSize[1] * vSampleXY[1] / vCopyBlockSize[1];
      bpSize vEndY = std::min((vMemoryBlockIndexY + 1) * vMemoryBlockSize[1], vImageSize[1]);
      bpSize vCopyBlockIndexEndY = std::min(DivEx(vEndY * vSampleXY[1], vCopyBlockSize[1]), vNCopyBlocks[1]);
      for (bpSize vMemoryBlockIndexX = 0; vMemoryBlockIndexX < vNMemoryBlocks[0]; ++vMemoryBlockIndexX) {
        bpSize vCopyBlockIndexBeginX = vMemoryBlockIndexX * vMemoryBlockSize[0] * vSampleXY[0] / vCopyBlockSize[0];
        bpSize vEndX = std::min((vMemoryBlockIndexX + 1) * vMemoryBlockSize[0], vImageSize[0]);
        bpSize vCopyBlockIndexEndX = std::min(DivEx(vEndX * vSampleXY[0], vCopyBlockSize[0]), vNCopyBlocks[0]);

        bpSize vCopyBlockCount = (vCopyBlockIndexEndX - vCopyBlockIndexBeginX) * (vCopyBlockIndexEndY - vCopyBlockIndexBeginY) * (vCopyBlockIndexEndZ - vCopyBlockIndexBeginZ);
        for (bpSize vIndexT = 0; vIndexT < vSizeT; ++vIndexT) {
          for (bpSize vIndexC = 0; vIndexC < vSizeC; ++vIndexC) {
            bpSize vMemoryBlockIndex = GetMemoryBlockIndex(vMemoryBlockIndexX, vMemoryBlockIndexY, vMemoryBlockIndexZ, vIndexC, vIndexT, aIndexR);
            mCopyBlocksLeft[aIndexR][vMemoryBlockIndex] = vCopyBlockCount;
          }
        }
      }
    }
  }
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::OnCopiedDataImpl(bpSize aIndexT, bpSize aIndexC, const bpVec3& aCopyBlockIndexXYZ, bpSize aIndexR)
{
  auto& vImage5D = mImages[aIndexR];
  auto& vImage3D = vImage5D.GetImage3D(aIndexT, aIndexC);
  bpVec3 vImageSize = vImage3D.GetImageSize();
  // determine CopyBlockSize
  bpVec3 vCopyBlockSize;
  bpVec3 vNCopyBlocks;
  bpVec2 vSampleXY{ 1, 1 };
  if (aIndexR == 0) {
    vSampleXY = mSampleXY;
    vCopyBlockSize[0] = mCopyBlockSizeXY[0];
    vCopyBlockSize[1] = mCopyBlockSizeXY[1];
    vCopyBlockSize[2] = 1;
    vNCopyBlocks[0] = DivEx(vImageSize[0] * vSampleXY[0], vCopyBlockSize[0]);
    vNCopyBlocks[1] = DivEx(vImageSize[1] * vSampleXY[1], vCopyBlockSize[1]);
    vNCopyBlocks[2] = DivEx(vImageSize[2], vCopyBlockSize[2]);
  }
  else {
    auto& vImage5DHigherRes = mImages[aIndexR-1];
    auto& vImage3DHigherRes = vImage5DHigherRes.GetImage3D(aIndexT, aIndexC);
    bpVec3 vMemoryBlockSizeHigherRes = vImage3DHigherRes.GetMemoryBlockSize();
    bpVec3 vStride = GetStrideToNextResolution(aIndexR - 1);
    vCopyBlockSize = {
      vMemoryBlockSizeHigherRes[0] / vStride[0],
      vMemoryBlockSizeHigherRes[1] / vStride[1],
      vMemoryBlockSizeHigherRes[2] / vStride[2]
    };
    vNCopyBlocks = vImage3DHigherRes.GetNBlocks();
  }
  bpVec2 vBeginXY = { DivEx(aCopyBlockIndexXYZ[0] * vCopyBlockSize[0], vSampleXY[0]), DivEx(aCopyBlockIndexXYZ[1] * vCopyBlockSize[1], vSampleXY[1]) };
  bpVec2 vEndXY = { DivEx((aCopyBlockIndexXYZ[0] + 1) * vCopyBlockSize[0], vSampleXY[0]), DivEx((aCopyBlockIndexXYZ[1] + 1) * vCopyBlockSize[1], vSampleXY[1]) };
  bpSize vBeginZ = aCopyBlockIndexXYZ[2] * vCopyBlockSize[2];
  if (vBeginXY[0] >= vImageSize[0] || vBeginXY[1] >= vImageSize[1] || vBeginZ >= vImageSize[2]) {
    return;
  }

  // If a block, that was just modified, is full, write it to file and copy the block's data to the corresponding block of the lower resolution image.
  bpVec3 vNMemoryBlocks = vImage3D.GetNBlocks();
  bpVec3 vMemoryBlockSize = vImage3D.GetMemoryBlockSize();

  // find memory blocks overlapping with aCopyBlockIndex
  bpSize vMemoryBlockIndexBeginX = vBeginXY[0] / vMemoryBlockSize[0];
  bpSize vMemoryBlockIndexBeginY = vBeginXY[1] / vMemoryBlockSize[1];
  bpSize vMemoryBlockIndexZ = aCopyBlockIndexXYZ[2] * vCopyBlockSize[2] / vMemoryBlockSize[2];
  bpSize vMemoryBlockIndexEndX = std::min(DivEx(vEndXY[0], vMemoryBlockSize[0]), vNMemoryBlocks[0]);
  bpSize vMemoryBlockIndexEndY = std::min(DivEx(vEndXY[1], vMemoryBlockSize[1]), vNMemoryBlocks[1]);
  bpSize vMemoryBlockIndexBegin = GetMemoryBlockIndex(0, 0, vMemoryBlockIndexZ, aIndexC, aIndexT, aIndexR);
  for (bpSize vMemoryBlockIndexY = vMemoryBlockIndexBeginY; vMemoryBlockIndexY < vMemoryBlockIndexEndY; ++vMemoryBlockIndexY) {
    for (bpSize vMemoryBlockIndexX = vMemoryBlockIndexBeginX; vMemoryBlockIndexX < vMemoryBlockIndexEndX; ++vMemoryBlockIndexX) {
      bpSize vMemoryBlockIndex = vMemoryBlockIndexBegin + vMemoryBlockIndexX + vMemoryBlockIndexY * vNMemoryBlocks[0];
      bpSize& vCopyBlocksLeft = mCopyBlocksLeft[aIndexR][vMemoryBlockIndex];
      --vCopyBlocksLeft;
      bool vAllCopied = vCopyBlocksLeft == 0;
      if (vAllCopied) {
        bpImsImageBlock<TDataType>& vMemoryBlock = vImage5D.GetBlock(aIndexT, aIndexC, vMemoryBlockIndexX, vMemoryBlockIndexY, vMemoryBlockIndexZ);
        vImage5D.PadBorderBlockWithZeros(vMemoryBlockIndexX, vMemoryBlockIndexY, vMemoryBlockIndexZ, aIndexC, aIndexT);
        bpConstMemoryBlock<TDataType> vData = vMemoryBlock.ReleaseMemory();
        bpSize vResolutionLevels = mImages.size();
        bpVec3 vHigherResBlockIndex = { vMemoryBlockIndexX, vMemoryBlockIndexY, vMemoryBlockIndexZ };

        bpWriter::tPreFunction vResample;
        if (aIndexR + 1 < vResolutionLevels) {
          InitLowResBlock(vHigherResBlockIndex, aIndexR, aIndexT, aIndexC);
          bpSharedPtr<bpPendingTask> vPending = std::make_shared<bpPendingTask>(mPipeline);
          vResample = [this, vHigherResBlockIndex, aIndexR, aIndexT, aIndexC, vData, vPending] {
            (void)vPending; // held by every copy of the closure
            if (mPipeline->HasFailed()) {
              return;
            }
            try {
              ResampleBlock(vHigherResBlockIndex, aIndexR, aIndexT, aIndexC, vData);
            }
            catch (...) {
              mPipeline->SetError(GetCurrentExceptionMessage());
            }
          };
        }

        const auto& vHistogramThread = GetHistogramThread(aIndexR, aIndexT, aIndexC, vHigherResBlockIndex);
        if (vHistogramThread) {
          vHistogramThread->Run([this, &vImage3D, vHigherResBlockIndex, vData] {
            try {
              AddHistogramValues(vImage3D, vHigherResBlockIndex, vData);
            }
            catch (...) {
              mPipeline->SetError(GetCurrentExceptionMessage());
            }
          });
        }
        else {
          AddHistogramValues(vImage3D, vHigherResBlockIndex, vData);
        }

        mWriter->StartWriteDataBlock(vData, vMemoryBlockIndexX, vMemoryBlockIndexY, vMemoryBlockIndexZ, aIndexT, aIndexC, aIndexR, std::move(vResample));
        mThumbnailBuilder->StartCopyDataBlock(vData, vMemoryBlockIndexX, vMemoryBlockIndexY, vMemoryBlockIndexZ, aIndexT, aIndexC, aIndexR);
      }
    }
  }
}

template<typename TDataType>
bpVec3 bpMultiresolutionImsImage<TDataType>::GetStrideToNextResolution(bpSize aIndexR) const
{
  const bpImsImage3D<TDataType>& vHigherResImage = mImages[aIndexR].GetImage3D(0, 0);
  const bpImsImage3D<TDataType>& vLowerResImage = mImages[aIndexR + 1].GetImage3D(0, 0);
  bpVec3 vStride{ 1, 1, 1 };
  for (bpSize vDim = 0; vDim < 3; vDim++) {
    if (vLowerResImage.GetImageSize()[vDim] < vHigherResImage.GetImageSize()[vDim]) {
      vStride[vDim] = 2;
    }
  }
  return vStride;
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::InitLowResBlock(const bpVec3& aHigherResBlockIndex, bpSize aIndexR, bpSize aIndexT, bpSize aIndexC)
{
  bpVec3 vStride = GetStrideToNextResolution(aIndexR);
  bpSize vSmallIndexR = aIndexR + 1;
  const bpImsImage3D<TDataType>& vHigherResImage = mImages[aIndexR].GetImage3D(aIndexT, aIndexC);
  bpImsImage3D<TDataType>& vLowerResImage = mImages[vSmallIndexR].GetImage3D(aIndexT, aIndexC);
  bpVec3 vMemoryBlockSize = vHigherResImage.GetMemoryBlockSize();
  bpVec3 vLowerResBlockSize = vLowerResImage.GetMemoryBlockSize();

  //minIndex is first voxel in block, maxIndex is last (+1) in block or last voxel (+1) of image
  bpVec3 aLargeIndexMin;
  bpVec3 aLargeIndexMax;
  for (bpSize vDim = 0; vDim < 3; vDim++) {
    aLargeIndexMin[vDim] = aHigherResBlockIndex[vDim] * vMemoryBlockSize[vDim];
    aLargeIndexMax[vDim] = std::min((aHigherResBlockIndex[vDim] + 1) * vMemoryBlockSize[vDim], vLowerResImage.GetImageSize()[vDim] * vStride[vDim]);
  }

  if (aLargeIndexMin[0] >= aLargeIndexMax[0] || aLargeIndexMin[1] >= aLargeIndexMax[1] || aLargeIndexMin[2] >= aLargeIndexMax[2]) {
    return;
  }

  // special case: if higher resolution block only has one row and there is no corresponding lower resolution block anymore
  bpVec3 vLowerResNBlocks = vLowerResImage.GetNBlocks();

  bpSize vBlockIndexSmallMinX = (aLargeIndexMin[0] / vStride[0]) / vLowerResBlockSize[0];
  bpSize vBlockIndexSmallMaxX = std::min(((aLargeIndexMax[0] - 1) / vStride[0]) / vLowerResBlockSize[0] + 1, vLowerResNBlocks[0]);
  bpSize vBlockIndexSmallMinY = (aLargeIndexMin[1] / vStride[1]) / vLowerResBlockSize[1];
  bpSize vBlockIndexSmallMaxY = std::min(((aLargeIndexMax[1] - 1) / vStride[1]) / vLowerResBlockSize[1] + 1, vLowerResNBlocks[1]);
  bpSize vBlockIndexSmallMinZ = (aLargeIndexMin[2] / vStride[2]) / vLowerResBlockSize[2];
  bpSize vBlockIndexSmallMaxZ = std::min(((aLargeIndexMax[2] - 1) / vStride[2]) / vLowerResBlockSize[2] + 1, vLowerResNBlocks[2]);

  bpSize vNBlocksX = vBlockIndexSmallMaxX - vBlockIndexSmallMinX;
  bpSize vNBlocksY = vBlockIndexSmallMaxY - vBlockIndexSmallMinY;
  bpSize vNBlocksZ = vBlockIndexSmallMaxZ - vBlockIndexSmallMinZ;

  if (vNBlocksX == 0 || vNBlocksY == 0 || vNBlocksZ == 0) {
    return;
  }
  if (vNBlocksX > 1 || vNBlocksY > 1 || vNBlocksZ > 1) {
    throw "image layout";
  }

  bpImsImageBlock<TDataType>& vSmallMemoryBlock = vLowerResImage.GetBlock(vBlockIndexSmallMinX, vBlockIndexSmallMinY, vBlockIndexSmallMinZ);

  //tLock vLock(mMutexInitBlocks);
  vSmallMemoryBlock.GetData();
}

template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::ResampleBlock(const bpVec3& aHigherResBlockIndex, bpSize aIndexR, bpSize aIndexT, bpSize aIndexC, const bpConstMemoryBlock<TDataType>& aBlockData)
{
  bpVec3 vStride = GetStrideToNextResolution(aIndexR);
  ResampleBlockD(aHigherResBlockIndex, aIndexR, aIndexT, aIndexC, aBlockData, vStride);
}


template<typename TDataType>
template<bpSize Dim, bpSize... Stride>
std::enable_if_t<(Dim < 3)> bpMultiresolutionImsImage<TDataType>::ResampleBlockD(const bpVec3& aHigherResBlockIndex, bpSize aIndexR, bpSize aIndexT, bpSize aIndexC, const bpConstMemoryBlock<TDataType>& aBlockData, const bpVec3& aStride)
{
  if (aStride[Dim] == 2) {
    ResampleBlockD<Dim + 1, Stride..., 2>(aHigherResBlockIndex, aIndexR, aIndexT, aIndexC, aBlockData, aStride);
  }
  else {
    ResampleBlockD<Dim + 1, Stride..., 1>(aHigherResBlockIndex, aIndexR, aIndexT, aIndexC, aBlockData, aStride);
  }
}


template<typename TDataType>
template<bpSize Dim, bpSize... Stride>
std::enable_if_t<(Dim == 3)> bpMultiresolutionImsImage<TDataType>::ResampleBlockD(const bpVec3& aHigherResBlockIndex, bpSize aIndexR, bpSize aIndexT, bpSize aIndexC, const bpConstMemoryBlock<TDataType>& aBlockData, const bpVec3& aStride)
{
  bool vAddHistogramValues = false;
  if (vAddHistogramValues) {
    ResampleBlockT<Stride..., true>(aHigherResBlockIndex, aIndexR, aIndexT, aIndexC, aBlockData);
  }
  else {
    ResampleBlockT<Stride..., false>(aHigherResBlockIndex, aIndexR, aIndexT, aIndexC, aBlockData);
  }
}


// The average of a block of voxels as the image's type. From 4294967168 up a uint32 rounds to 2^32 as a float, which
// uint32 cannot hold (the cast is undefined: 0 on x86-64, 4294967295 on arm64).
template<typename TDataType>
static inline TDataType AverageToVoxel(bpFloat aAverage)
{
  return static_cast<TDataType>(aAverage);
}

template<>
inline bpUInt32 AverageToVoxel<bpUInt32>(bpFloat aAverage)
{
  return aAverage < 4294967296.0f ? static_cast<bpUInt32>(aAverage) : 4294967295u;
}


template<typename TDataType>
template<bpSize StrideX, bpSize StrideY, bpSize StrideZ, bool ShouldAddHistogramValues>
void bpMultiresolutionImsImage<TDataType>::ResampleBlockT(const bpVec3& aHigherResBlockIndex, bpSize aIndexR, bpSize aIndexT, bpSize aIndexC, const bpConstMemoryBlock<TDataType>& aBlockData)
{
  bpSize vSmallIndexR = aIndexR + 1;
  bpImsImage3D<TDataType>& vHigherResImage = mImages[aIndexR].GetImage3D(aIndexT, aIndexC);
  bpImsImage3D<TDataType>& vLowerResImage = mImages[vSmallIndexR].GetImage3D(aIndexT, aIndexC);
  bpVec3 vMemoryBlockSize = vHigherResImage.GetMemoryBlockSize();
  bpVec3 vLowerResBlockSize = vLowerResImage.GetMemoryBlockSize();
  const TDataType* vData = aBlockData.GetData();

  //minIndex is first voxel in block, maxIndex is last (+1) in block or last voxel (+1) of image
  bpVec3 aLargeIndexMin;
  bpVec3 aLargeIndexMax;
  bpVec3 vStride{ StrideX, StrideY, StrideZ };
  for (bpSize vDim = 0; vDim < 3; vDim++) {
    aLargeIndexMin[vDim] = aHigherResBlockIndex[vDim] * vMemoryBlockSize[vDim];
    aLargeIndexMax[vDim] = std::min((aHigherResBlockIndex[vDim] + 1) * vMemoryBlockSize[vDim], vLowerResImage.GetImageSize()[vDim] * vStride[vDim]);
  }

  if (aLargeIndexMin[0] >= aLargeIndexMax[0] || aLargeIndexMin[1] >= aLargeIndexMax[1] || aLargeIndexMin[2] >= aLargeIndexMax[2]) {
    return;
  }

  // special case: if higher resolution block only has one row and there is no corresponding lower resolution block anymore
  bpVec3 vLowerResNBlocks = vLowerResImage.GetNBlocks();

  bpSize vBlockIndexSmallMinX = (aLargeIndexMin[0] / StrideX) / vLowerResBlockSize[0];
  bpSize vBlockIndexSmallMaxX = std::min(((aLargeIndexMax[0] - 1) / StrideX) / vLowerResBlockSize[0] + 1, vLowerResNBlocks[0]);
  bpSize vBlockIndexSmallMinY = (aLargeIndexMin[1] / StrideY) / vLowerResBlockSize[1];
  bpSize vBlockIndexSmallMaxY = std::min(((aLargeIndexMax[1] - 1) / StrideY) / vLowerResBlockSize[1] + 1, vLowerResNBlocks[1]);
  bpSize vBlockIndexSmallMinZ = (aLargeIndexMin[2] / StrideZ) / vLowerResBlockSize[2];
  bpSize vBlockIndexSmallMaxZ = std::min(((aLargeIndexMax[2] - 1) / StrideZ) / vLowerResBlockSize[2] + 1, vLowerResNBlocks[2]);

  bpSize vNBlocksX = vBlockIndexSmallMaxX - vBlockIndexSmallMinX;
  bpSize vNBlocksY = vBlockIndexSmallMaxY - vBlockIndexSmallMinY;
  bpSize vNBlocksZ = vBlockIndexSmallMaxZ - vBlockIndexSmallMinZ;

  if (vNBlocksX == 0 || vNBlocksY == 0 || vNBlocksZ == 0) {
    if (ShouldAddHistogramValues) {
      AddHistogramValues(vHigherResImage, aHigherResBlockIndex, aBlockData);
    }
    return;
  }
  if (vNBlocksX > 1 || vNBlocksY > 1 || vNBlocksZ > 1) {
    throw "image layout";
  }

  // get memoryBlockSize of lowerResBlock
  bpSize vSmallBlockSizeX = vLowerResBlockSize[0];
  bpSize vSmallBlockSizeY = vLowerResBlockSize[1];
  bpSize vSmallBlockSizeZ = vLowerResBlockSize[2];

  // get memoryBlockSize of higherResBlock
  bpSize vLargeBlockSizeX = vMemoryBlockSize[0];
  bpSize vLargeBlockSizeXY = vLargeBlockSizeX * vMemoryBlockSize[1];

  // vNBlocks is 1 for our case, what is the middle case here?
  bpVec3 vLowerResImageSize = vLowerResImage.GetImageSize();
  bpSize vLargeMaxX = std::min(aLargeIndexMax[0], std::min(aLargeIndexMin[0] + vNBlocksX * vSmallBlockSizeX * StrideX, vLowerResImageSize[0] * StrideX));
  bpSize vLargeMaxY = std::min(aLargeIndexMax[1], std::min(aLargeIndexMin[1] + vNBlocksY * vSmallBlockSizeY * StrideY, vLowerResImageSize[1] * StrideY));
  bpSize vLargeMaxZ = std::min(aLargeIndexMax[2], std::min(aLargeIndexMin[2] + vNBlocksZ * vSmallBlockSizeZ * StrideZ, vLowerResImageSize[2] * StrideZ));

  // as we don't need absolute index, we can compute HigherResRegionSizes
  bpSize vLargeRegionX = vLargeMaxX - aLargeIndexMin[0];
  bpSize vLargeRegionY = vLargeMaxY - aLargeIndexMin[1];
  bpSize vLargeRegionZ = vLargeMaxZ - aLargeIndexMin[2];

  // special case: if higher resolution block has only one row, but there is a corresponding lower resolution block
  if (vLargeRegionX == 0 || vLargeRegionY == 0 || vLargeRegionZ == 0) {
    if (ShouldAddHistogramValues) {
      AddHistogramValues(vHigherResImage, aHigherResBlockIndex, aBlockData);
    }
    return;
  }

  bpSize vSmallBeginX = aLargeIndexMin[0] / StrideX;
  bpSize vSmallBeginY = aLargeIndexMin[1] / StrideY;
  bpSize vSmallBeginZ = aLargeIndexMin[2] / StrideZ;

  bpSize vSmallOffsetX = vSmallBeginX - vBlockIndexSmallMinX * vLowerResBlockSize[0];
  bpSize vSmallOffsetY = vSmallBeginY - vBlockIndexSmallMinY * vLowerResBlockSize[1];
  bpSize vSmallOffsetZ = vSmallBeginZ - vBlockIndexSmallMinZ * vLowerResBlockSize[2];

  bpImsImageBlock<TDataType>& vSmallMemoryBlock = vLowerResImage.GetBlock(vBlockIndexSmallMinX, vBlockIndexSmallMinY, vBlockIndexSmallMinZ);
  TDataType* vResult = vSmallMemoryBlock.GetData() + vSmallOffsetX + vSmallBlockSizeX * (vSmallOffsetY + vSmallBlockSizeY * vSmallOffsetZ);

  bpHistogramBuilder<TDataType>* vHighResHistogram = nullptr;
  if (ShouldAddHistogramValues) {
    vHighResHistogram = &vHigherResImage.GetHistogramBuilderForBlock(aHigherResBlockIndex[0], aHigherResBlockIndex[1], aHigherResBlockIndex[2]);
  }

  bpSize vSmallIndexZ = 0;
  for (bpSize vLargeIndexZ = 0; vLargeIndexZ < vLargeRegionZ; vLargeIndexZ += StrideZ, ++vSmallIndexZ) {
    bpSize vLargeOffsetZ = vLargeIndexZ * vLargeBlockSizeXY;
    bpSize vSmallOffsetZT = vSmallIndexZ * vSmallBlockSizeX * vSmallBlockSizeY;

    bpSize vSmallIndexY = 0;
    for (bpSize vLargeIndexY = 0; vLargeIndexY < vLargeRegionY; vLargeIndexY += StrideY, ++vSmallIndexY) {
      bpSize vLargeOffsetYZT = vLargeIndexY * vLargeBlockSizeX + vLargeOffsetZ;
      bpSize vSmallOffsetYZT = vSmallIndexY * vSmallBlockSizeX + vSmallOffsetZT;
      bpSize vSmallIndexX = 0;
      for (bpSize vLargeIndexX = 0; vLargeIndexX < vLargeRegionX; vLargeIndexX += StrideX, ++vSmallIndexX) {
        bpSize vLargeOffset = vLargeIndexX + vLargeOffsetYZT;
        bpSize vSmallOffset = vSmallIndexX + vSmallOffsetYZT;

        bpFloat vSumOfLarge = 0;  // or TDataType?
        for (bpSize vOffsetZ = 0; vOffsetZ < StrideZ; ++vOffsetZ) {
          bpSize vLargeOffsetStrideZ = vLargeOffset + vOffsetZ * vLargeBlockSizeXY;
          for (bpSize vOffsetY = 0; vOffsetY < StrideY; ++vOffsetY) {
            bpSize vLargeOffsetStrideYZ = vLargeOffsetStrideZ + vOffsetY * vLargeBlockSizeX;
            for (bpSize vOffsetX = 0; vOffsetX < StrideX; ++vOffsetX) {
              bpSize vLargeOffsetStrideXYZ = vLargeOffsetStrideYZ + vOffsetX;

              TDataType vValue = vData[vLargeOffsetStrideXYZ];
              vSumOfLarge += static_cast<bpFloat>(vValue);
              if (ShouldAddHistogramValues) {
                vHighResHistogram->AddValue(vValue);
              }
            }
          }
        }
        vSumOfLarge /= StrideZ * StrideY * StrideX;
        vResult[vSmallOffset] = AverageToVoxel<TDataType>(vSumOfLarge);
      }
    }
  }

  OnCopiedData(aIndexT, aIndexC, aHigherResBlockIndex, vSmallIndexR);

  if (!ShouldAddHistogramValues) {
    return;
  }

  bool vIsLastX = vLargeMaxX < aLargeIndexMax[0];
  bool vIsLastY = vLargeMaxY < aLargeIndexMax[1];
  bool vIsLastZ = vLargeMaxZ < aLargeIndexMax[2];

  if (vIsLastX) {
    bpSize vLargeOffset0 = vLargeRegionX;
    for (bpSize vLargeIndexZ = 0; vLargeIndexZ < vLargeRegionZ; ++vLargeIndexZ) {
      bpSize vLargeOffset1 = vLargeOffset0 + vLargeIndexZ * vLargeBlockSizeXY;
      for (bpSize vLargeIndexY = 0; vLargeIndexY < vLargeRegionY; ++vLargeIndexY) {
        vHighResHistogram->AddValue(vData[vLargeOffset1 + vLargeIndexY * vLargeBlockSizeX]);
      }
    }
  }

  if (vIsLastY) {
    bpSize vLargeOffset0 = vLargeRegionY * vLargeBlockSizeX;
    bpSize vExtendedLargeRegionX = aLargeIndexMax[0] - aLargeIndexMin[0];
    for (bpSize vLargeIndexZ = 0; vLargeIndexZ < vLargeRegionZ; ++vLargeIndexZ) {
      bpSize vLargeOffset1 = vLargeOffset0 + vLargeIndexZ * vLargeBlockSizeXY;
      for (bpSize vLargeIndexX = 0; vLargeIndexX < vExtendedLargeRegionX; ++vLargeIndexX) {
        vHighResHistogram->AddValue(vData[vLargeOffset1 + vLargeIndexX]);
      }
    }
  }

  if (vIsLastZ) {
    bpSize vLargeOffset0 = vLargeRegionZ * vLargeBlockSizeXY;
    bpSize vExtendedLargeRegionX = aLargeIndexMax[0] - aLargeIndexMin[0];
    bpSize vExtendedLargeRegionY = aLargeIndexMax[1] - aLargeIndexMin[1];
    for (bpSize vLargeIndexY = 0; vLargeIndexY < vExtendedLargeRegionY; ++vLargeIndexY) {
      bpSize vLargeOffset1 = vLargeOffset0 + vLargeIndexY * vLargeBlockSizeX;
      for (bpSize vLargeIndexX = 0; vLargeIndexX < vExtendedLargeRegionX; ++vLargeIndexX) {
        vHighResHistogram->AddValue(vData[vLargeOffset1 + vLargeIndexX]);
      }
    }
  }
}


// Adds the voxels of a block that are inside the image to a histogram, in memory order: a whole block in one call,
// and the rows of a block padded in X or Y through a buffer, since AddValues gains little on calls as short as a row.
// Only for the types of the adaptive histogram (float32, uint32); false for uint8 and uint16, whose caller adds the
// voxels one by one.
template<typename TDataType>
static bool AddHistogramRows(bpHistogramBuilderAdaptive& aHistogram, const TDataType* aData, const bpVec3& aBlockSize, bpSize aSizeX, bpSize aSizeY, bpSize aSizeZ)
{
  if (aSizeX == aBlockSize[0] && aSizeY == aBlockSize[1]) {
    aHistogram.AddValues(aData, aSizeX * aSizeY * aSizeZ);
    return true;
  }
  const bpSize vBufferSize = 4096;
  TDataType vBuffer[vBufferSize];
  bpSize vBuffered = 0;
  for (bpSize vIndexZ = 0; vIndexZ < aSizeZ; ++vIndexZ) {
    for (bpSize vIndexY = 0; vIndexY < aSizeY; ++vIndexY) {
      const TDataType* vRow = aData + (vIndexZ * aBlockSize[1] + vIndexY) * aBlockSize[0];
      for (bpSize vIndexX = 0; vIndexX < aSizeX;) {
        const bpSize vCount = std::min(aSizeX - vIndexX, vBufferSize - vBuffered);
        std::copy(vRow + vIndexX, vRow + vIndexX + vCount, vBuffer + vBuffered);
        vIndexX += vCount;
        vBuffered += vCount;
        if (vBuffered == vBufferSize) {
          aHistogram.AddValues(vBuffer, vBuffered);
          vBuffered = 0;
        }
      }
    }
  }
  aHistogram.AddValues(vBuffer, vBuffered);
  return true;
}

static bool AddHistogramRows(bpHistogramBuilder<bpUInt8>&, const bpUInt8*, const bpVec3&, bpSize, bpSize, bpSize)
{
  return false;
}

static bool AddHistogramRows(bpHistogramBuilder<bpUInt16>&, const bpUInt16*, const bpVec3&, bpSize, bpSize, bpSize)
{
  return false;
}


template<typename TDataType>
void bpMultiresolutionImsImage<TDataType>::AddHistogramValues(bpImsImage3D<TDataType>& aImage, const bpVec3& aHigherResBlockIndex, const bpConstMemoryBlock<TDataType>& aBlockData)
{
  bpVec3 vMemoryBlockSize = aImage.GetMemoryBlockSize();
  const TDataType* vData = aBlockData.GetData();

  //minIndex is first voxel in block, maxIndex is last (+1) in block or last voxel (+1) of image
  bpVec3 aLargeIndexMin;
  bpVec3 aLargeIndexMax;
  for (bpSize vDim = 0; vDim < 3; vDim++) {
    aLargeIndexMin[vDim] = aHigherResBlockIndex[vDim] * vMemoryBlockSize[vDim];
    aLargeIndexMax[vDim] = std::min((aHigherResBlockIndex[vDim] + 1) * vMemoryBlockSize[vDim], aImage.GetImageSize()[vDim]);
  }

  if (aLargeIndexMin[0] >= aLargeIndexMax[0] || aLargeIndexMin[1] >= aLargeIndexMax[1] || aLargeIndexMin[2] >= aLargeIndexMax[2]) {
    return;
  }

  auto& vHistogram = aImage.GetHistogramBuilderForBlock(aHigherResBlockIndex[0], aHigherResBlockIndex[1], aHigherResBlockIndex[2]);

  bpSize vLargeBlockSizeX = vMemoryBlockSize[0];
  bpSize vLargeBlockSizeXY = vLargeBlockSizeX * vMemoryBlockSize[1];

  bpSize vExtendedLargeRegionX = aLargeIndexMax[0] - aLargeIndexMin[0];
  bpSize vExtendedLargeRegionY = aLargeIndexMax[1] - aLargeIndexMin[1];
  bpSize vExtendedLargeRegionZ = aLargeIndexMax[2] - aLargeIndexMin[2];
  if (AddHistogramRows(vHistogram, vData, vMemoryBlockSize, vExtendedLargeRegionX, vExtendedLargeRegionY, vExtendedLargeRegionZ)) {
    return;
  }
  for (bpSize vLargeIndexZ = 0; vLargeIndexZ < vExtendedLargeRegionZ; ++vLargeIndexZ) {
    for (bpSize vLargeIndexY = 0; vLargeIndexY < vExtendedLargeRegionY; ++vLargeIndexY) {
      bpSize vLargeOffset = vLargeIndexZ * vLargeBlockSizeXY + vLargeIndexY * vLargeBlockSizeX;
      for (bpSize vLargeIndexX = 0; vLargeIndexX < vExtendedLargeRegionX; ++vLargeIndexX) {
        vHistogram.AddValue(vData[vLargeOffset + vLargeIndexX]);
      }
    }
  }
}


template<typename TDataType>
std::vector<bpVec3> bpMultiresolutionImsImage<TDataType>::ComputeMemoryBlockSizes(const std::vector<bpVec3>& aResolutionSizes, bpSize aSizeT)
{
  bpSize vImageBlockSize = 1024 * 1024;
  bpSize vImageElementSize = sizeof(TDataType);
  return GetOptimalBlockSizes(vImageBlockSize / vImageElementSize, aResolutionSizes, aSizeT);
}


template<typename TDataType>
std::vector<bpVec3> bpMultiresolutionImsImage<TDataType>::GetOptimalImagePyramid(const bpVec3& aImageSize, bool aReduceZ)
{
  bpSize vMaxImagSize = 1024 * 1024;
  bpSize vImageElementSize = sizeof(TDataType);
  return ::GetOptimalImagePyramid(vMaxImagSize / vImageElementSize, aImageSize, aReduceZ);
}


template class bpMultiresolutionImsImage<bpUInt8>;
template class bpMultiresolutionImsImage<bpUInt16>;
template class bpMultiresolutionImsImage<bpUInt32>;
template class bpMultiresolutionImsImage<bpFloat>;
