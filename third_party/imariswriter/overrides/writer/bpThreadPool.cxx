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
// Modified for Parallel_Imaris_Writer (see third_party/imariswriter/README.md): a task's function, and
// everything it captured, is destroyed before the task counts as finished, every waiter is woken when a task
// finishes, and once a task is queued nothing about it needs memory.
#include "bpThreadPool.h"

#include <deque>
#include <exception>
#include <list>

#include <thread>
#include <condition_variable>


class bpThreadPool::cImpl
{
public:
  explicit cImpl(bpSize aNumberOfThreads)
    : mNumberOfThreads(aNumberOfThreads)
  {
  }

  ~cImpl()
  {
    {
      std::lock_guard<std::mutex> vLock(mMutex);
      mTerminated = true;
      mTaskAddedCondition.notify_all();
    }

    for (std::thread& vThread : mThreads) {
      vThread.join();
    }
  }

  using tFunction = std::function<void()>;
  using tCallback = std::function<void()>;

  void Run(tFunction aFuntion, tCallback aCallback, bool aHighPriority)
  {
    // The task's list node goes with it from list to list (splice), so that only this call can run out of memory.
    std::list<tTask> vTask;
    vTask.emplace_back();
    vTask.front().mFunction = std::move(aFuntion);
    vTask.front().mCallback = std::move(aCallback);

    std::lock_guard<std::mutex> vLock(mMutex);
    if (mNumberOfThreads == 0) {
      if (vTask.front().mFunction) {
        vTask.front().mFunction();
      }
      if (vTask.front().mCallback) {
        mFinishedTasks.splice(mFinishedTasks.end(), vTask);
      }
      mTaskFinishedCondition.notify_all();
      return;
    }

    if (mNumberOfRunningTasks >= mThreads.size() && mThreads.size() < mNumberOfThreads) {
      try {
        mThreads.emplace_back([this] { TreadLoop(); });
      }
      catch (...) {
        if (mThreads.empty()) {
          throw;
        }
        // the threads there are do the task
      }
    }

    mTasks.splice(aHighPriority ? mTasks.begin() : mTasks.end(), vTask);
    mTaskAddedCondition.notify_one();
  }

  void WaitOne()
  {
    std::unique_lock<std::mutex> vLock(mMutex);
    if (mNumberOfRunningTasks > 0 || !mTasks.empty()) {
      mTaskFinishedCondition.wait(vLock);
    }
  }

  void WaitAll()
  {
    std::unique_lock<std::mutex> vLock(mMutex);
    mTaskFinishedCondition.wait(vLock, [this] { return mTasks.empty() && mNumberOfRunningTasks == 0; });
  }

  bpSize WaitSome(bpSize aMaxNumberOfWaitingFunctions)
  {
    std::unique_lock<std::mutex> vLock(mMutex);
    mTaskFinishedCondition.wait(vLock, [this, aMaxNumberOfWaitingFunctions] { return mTasks.size() <= aMaxNumberOfWaitingFunctions; });
    return mTasks.size();
  }

  void CallFinishedCallbacks()
  {
    std::list<tTask> vFinishedTasks;
    {
      std::lock_guard<std::mutex> vLock(mMutex);
      vFinishedTasks.swap(mFinishedTasks);
    }
    std::exception_ptr vError;
    for (tTask& vTask : vFinishedTasks) {
      vTask.mCallback();
      if (!vError) {
        vError = vTask.mError;
      }
    }
    if (vError) {
      std::rethrow_exception(vError);
    }
  }

private:
  struct tTask
  {
    tFunction mFunction;
    tCallback mCallback;
    std::exception_ptr mError;
  };

  void TreadLoop()
  {
    while (true) {
      std::list<tTask> vTask;
      if (!PopTask(vTask)) {
        return;
      }

      if (vTask.front().mFunction) {
        try {
          vTask.front().mFunction();
        }
        catch (...) {
          vTask.front().mError = std::current_exception();
        }
        // The function, and what it captured, is destroyed here, before the task counts as finished: a thread
        // that waits for the task (WaitAll) may destroy what the captures refer to as soon as it returns. It
        // was destroyed after the count and the notification, so when a converter was destroyed right after
        // its writer threads had finished, the memory blocks the last write task held were returned to the
        // writer's memory manager after it had been freed (heap corruption, "free(): corrupted unsorted chunks").
        vTask.front().mFunction = nullptr;
      }
      if (!vTask.front().mCallback) {
        vTask.clear();
      }

      std::lock_guard<std::mutex> vLock(mMutex);
      --mNumberOfRunningTasks;
      mFinishedTasks.splice(mFinishedTasks.end(), vTask);
      // all waiters: several threads may wait on one pool (WaitAll, WaitOne and WaitSome), and with a
      // single notification the thread woken may not be the one whose condition now holds
      mTaskFinishedCondition.notify_all();
    }
  }

  // Moves the first task to aTask, an empty list; false when the pool is being destroyed.
  bool PopTask(std::list<tTask>& aTask)
  {
    std::unique_lock<std::mutex> vLock(mMutex);
    mTaskAddedCondition.wait(vLock, [this] { return !mTasks.empty() || mTerminated; });
    if (mTerminated) {
      return false;
    }
    aTask.splice(aTask.end(), mTasks, mTasks.begin());
    ++mNumberOfRunningTasks;
    return true;
  }

  bpSize mNumberOfThreads;
  bool mTerminated = false;
  std::deque<std::thread> mThreads;
  std::list<tTask> mTasks;
  std::list<tTask> mFinishedTasks;   // those with a callback
  bpSize mNumberOfRunningTasks = 0;
  std::mutex mMutex;
  std::condition_variable mTaskAddedCondition;
  std::condition_variable mTaskFinishedCondition;
};


bpThreadPool::bpThreadPool(bpSize aNumberOfThreads)
  : mImpl(std::make_shared<cImpl>(aNumberOfThreads))
{
}


void bpThreadPool::Run(tFunction aFuntion, tCallback aCallback, bool aHighPriority)
{
  mImpl->Run(std::move(aFuntion), std::move(aCallback), aHighPriority);
}


void bpThreadPool::WaitOne()
{
  mImpl->WaitOne();
}


void bpThreadPool::WaitAll()
{
  mImpl->WaitAll();
}


bpSize bpThreadPool::WaitSome(bpSize aMaxNumberOfWaitingFunctions)
{
  return mImpl->WaitSome(aMaxNumberOfWaitingFunctions);
}


void bpThreadPool::CallFinishedCallbacks()
{
  mImpl->CallFinishedCallbacks();
}
