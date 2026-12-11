/*
 *   Copyright (c) 2020 Nippon Telegraph and Telephone Corporation
 *   All rights reserved.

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
#ifndef LINEAIRDB_UTIL_COMPLETION_COUNTER_H
#define LINEAIRDB_UTIL_COMPLETION_COUNTER_H

#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <thread>

#include "util/thread_key_storage.h"

namespace LineairDB {

/**
 * @brief
 * Counts tasks started and finished, per starting thread, and lets a caller
 * wait until every task started before the wait has finished. A shared
 * counter would be touched by every task on every thread; here a task
 * touches only its starting thread's counts.
 *
 * A set of counts is balanced when, read finished first and started second,
 * the two are equal: the tasks finished at the first reading number as many
 * as those started at the second, and so at the first, so every task counted
 * in it by then has finished. (Read the other way round, a task started and
 * finished in between could stand in for an older one still running.)
 *
 * Under a steady load a thread's counts may never be balanced, so the tasks
 * go into one of two sets of counts, chosen by a phase that only waiters
 * change. A waiter waits for the set the phase does not name, flips the
 * phase, and waits for the set it named. After a flip, the set it replaced
 * grows only by tasks that read the phase before the flip, at most one per
 * thread; so each of the two waits ends once the tasks started before it,
 * and at most one more per thread, have finished. A task started before the
 * wait is in one of the two sets, and its count is seen by the wait for that
 * set.
 */
class CompletionCounter {
 public:
  struct Counts {
    alignas(64) std::atomic<uint64_t> started{0};
    alignas(64) std::atomic<uint64_t> finished{0};
  };
  struct Shard {
    Counts phase[2];
  };
  using Ticket = Counts*;

  // Counts a task as started on this thread; pass the result to Finish().
  Ticket Start() {
    auto* shard = shards_.Get();
    auto& counts = shard->phase[phase_.load() & 1];
    counts.started.fetch_add(1);
    return &counts;
  }
  static void Finish(Ticket ticket) { ticket->finished.fetch_add(1); }

  void WaitForAllStarted() {
    // One waiter at a time: a second flip while a waiter waits for a set
    // would send new tasks into that set.
    std::lock_guard<std::mutex> guard(waiters_latch_);
    const uint32_t current = phase_.load() & 1;
    WaitUntilBalanced(current ^ 1);
    phase_.store(current ^ 1);
    WaitUntilBalanced(current);
  }

 private:
  void WaitUntilBalanced(uint32_t phase) {
    shards_.ForEach([phase](Shard* shard) {
      auto& counts = shard->phase[phase];
      for (;;) {
        const auto finished = counts.finished.load();
        const auto started = counts.started.load();
        if (finished == started) break;
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    });
  }

  std::atomic<uint32_t> phase_{0};
  std::mutex waiters_latch_;
  ThreadKeyStorage<Shard> shards_;
};

}  // namespace LineairDB
#endif /* LINEAIRDB_UTIL_COMPLETION_COUNTER_H */
