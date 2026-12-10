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
 * Waiting reads, for each thread, the finished count and then the started
 * count. If they are equal, the tasks finished at the first reading number
 * as many as those started at the second, and so at the first: every task
 * that thread had started by then has finished. (Read the other way round,
 * a task started and finished in between could stand in for an older one
 * still running.)
 */
class CompletionCounter {
 public:
  struct Shard {
    alignas(64) std::atomic<uint64_t> started{0};
    alignas(64) std::atomic<uint64_t> finished{0};
  };

  // Counts a task as started on this thread; pass the result to Finish().
  Shard* Start() {
    auto* shard = shards_.Get();
    shard->started.fetch_add(1);
    return shard;
  }
  static void Finish(Shard* shard) { shard->finished.fetch_add(1); }

  void WaitForAllStarted() {
    shards_.ForEach([](Shard* shard) {
      for (;;) {
        const auto finished = shard->finished.load();
        const auto started = shard->started.load();
        if (finished == started) break;
        std::this_thread::sleep_for(std::chrono::microseconds(100));
      }
    });
  }

 private:
  ThreadKeyStorage<Shard> shards_;
};

}  // namespace LineairDB
#endif /* LINEAIRDB_UTIL_COMPLETION_COUNTER_H */
