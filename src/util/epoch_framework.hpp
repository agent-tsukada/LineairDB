/*
 *   Copyright (C) 2020 Nippon Telegraph and Telephone Corporation.

 *   Licensed under the Apache License, Version 2.0 (the "License");
 *   you may not use this file except in compliance with the License.
 *   You may obtain a copy of the License at

 *   http://www.apache.org/licenses/LICENSE-2.0

 *   Unless required by applicable law or agreed to in writing, software
 *   distributed under the License is distributed on an "AS IS" BASIS,
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *   See the License for the specific language governing permissions and
 *   limitations under the License.
 */

#ifndef LINEAIRDB_EPOCH_FRAMEWORK_H_
#define LINEAIRDB_EPOCH_FRAMEWORK_H_

#include <assert.h>

#include <atomic>
#include <thread>

#include "util/thread_key_storage.h"

namespace LineairDB {

/**
 * @brief
 * Generic framework for thread-safely synchronizing objects.
 * It provides the concept of epoch, the monotonically increasing number which
 * is shared by all threads.
 * This number ensures the thread-safely object deletion.
 * When a thread see that an epoch number of an object is same with the return
 * value of #current_epoch, it means that the object may be accessed
 * simultaneously by the other threads and it is dangerous to do free/delete
 * into the object.
 * @see [Silo]: https://dl.acm.org/doi/10.1145/2517349.2522713
 * @see [FASTER]:
 * https://www.microsoft.com/en-us/research/uploads/prod/2018/03/faster-sigmod18.pdf
 */
class EpochFramework {
 public:
  static constexpr EpochNumber THREAD_OFFLINE = UINT32_MAX;

 public:
  EpochFramework(size_t epoch_duration_ms = 40)
      : start_(false),
        stop_(false),
        global_epoch_(1),
        epoch_writer_([=]() { EpochWriterJob(epoch_duration_ms); }) {}
  /**
   * @param pt called after each advance of the global epoch, with the epoch
   * before it.
   * @param before called at each advance, with the epoch about to be
   * reached, after the decision to advance and before the global epoch
   * changes: no thread is then online at an epoch below the current global
   * epoch, and none is yet at the new one.
   */
  EpochFramework(size_t epoch_duration_ms,
                 std::function<void(EpochNumber)>&& pt,
                 std::function<void(EpochNumber)>&& before = nullptr)
      : start_(false),
        stop_(false),
        global_epoch_(1),
        publish_target_(pt),
        before_advance_(before),
        epoch_writer_([=]() { EpochWriterJob(epoch_duration_ms); }) {}

  ~EpochFramework() { Stop(); }

  void SetGlobalEpoch(const EpochNumber epoch) { global_epoch_.store(epoch); }

  EpochNumber GetGlobalEpoch() const { return global_epoch_.load(); }
  EpochNumber GetMyThreadLocalEpoch() {
    auto* my_epoch = tls_.Get<EpochNumber>([]() { return THREAD_OFFLINE; });
    return my_epoch->load(std::memory_order_acquire);
  }

  void SetMyThreadLocalEpoch(const EpochNumber epoch) {
    auto* my_epoch = tls_.Get<EpochNumber>([]() { return THREAD_OFFLINE; });
    my_epoch->store(epoch, std::memory_order_release);
  }

  /**
   * Makes this thread online at the global epoch. On return, the global
   * epoch is at most one above this thread's epoch, and stays so while the
   * thread is online: the epoch writer advances from g only when no online
   * thread has an epoch below g. Storing the epoch read is not enough by
   * itself: the writer may advance between the read and the store, even more
   * than once, and the thread would then be online at an epoch the global
   * epoch has left behind. So the global epoch is read again after the store
   * (both sequentially consistent, as is the writer's scan) and the store
   * repeated until the two agree.
   */
  EpochNumber MakeMeOnline() {
    auto* my_epoch = tls_.Get<EpochNumber>([]() { return THREAD_OFFLINE; });
    assert(my_epoch->load(std::memory_order_relaxed) == THREAD_OFFLINE);
    EpochNumber val = global_epoch_.load(std::memory_order_seq_cst);
    for (;;) {
      my_epoch->store(val, std::memory_order_seq_cst);
      const EpochNumber now = global_epoch_.load(std::memory_order_seq_cst);
      if (now == val) return val;
      val = now;
    }
  }

  void MakeMeOffline() {
    auto* my_epoch = tls_.Get<EpochNumber>([]() { return THREAD_OFFLINE; });
    assert(my_epoch->load(std::memory_order_relaxed) != THREAD_OFFLINE);
    my_epoch->store(THREAD_OFFLINE, std::memory_order_release);
  }

  EpochNumber Sync() {
    assert(GetMyThreadLocalEpoch() == THREAD_OFFLINE);
    size_t reload_count = 0;
    for (;;) {
      auto current_epoch = global_epoch_.load();
      auto reload_epoch = global_epoch_.load();
      while (current_epoch == reload_epoch) {
        if (stop_.load()) return reload_epoch;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        reload_epoch = global_epoch_.load();
      }
      reload_count++;

      // Note that each thread always belongs to either one of the two epochs,
      // the old one and the one that matches the global epoch.
      // The first while loop waits for all threads that are in the old epoch
      // when Sync() is called. The next while loop waits for all threads to
      // progress to the next epoch.
      if (reload_count == 2) return reload_epoch;
    }
  }

  void Start() { start_.store(true); }
  void Stop() {
    stop_.store(true);
    if (epoch_writer_.joinable()) epoch_writer_.join();
  }

 public:
  uint32_t GetSmallestEpoch() {
    uint32_t min_epoch = THREAD_OFFLINE;
    tls_.ForEach([&](const std::atomic<EpochNumber>* local_epoch) {
      const EpochNumber e = local_epoch->load(std::memory_order_seq_cst);
      if (0 < e && e < min_epoch) {
        min_epoch = e;
      }
    });

    return min_epoch;
  }

  void EpochWriterJob(size_t epoch_duration_ms) {
    const uint64_t epoch_duration = epoch_duration_ms * 1000 * 1000;
    while (!start_.load()) std::this_thread::yield();

    for (;;) {
      std::this_thread::sleep_for(std::chrono::nanoseconds(epoch_duration));
      EpochNumber min_epoch = GetSmallestEpoch();
      EpochNumber old_epoch = global_epoch_;
      if (min_epoch == THREAD_OFFLINE || min_epoch == old_epoch) {
        if (before_advance_) before_advance_(old_epoch + 1);
        EpochNumber updated = global_epoch_.fetch_add(1);
        if (publish_target_) publish_target_(updated);
      }
      if (stop_.load() && min_epoch == THREAD_OFFLINE) break;
    }
  }

 private:
  std::atomic<bool> start_;
  std::atomic<bool> stop_;
  std::atomic<EpochNumber> global_epoch_;
  const std::function<void(EpochNumber)> publish_target_;
  const std::function<void(EpochNumber)> before_advance_;
  std::thread epoch_writer_;
  ThreadKeyStorage<std::atomic<EpochNumber>> tls_;
};

}  // namespace LineairDB
#endif
