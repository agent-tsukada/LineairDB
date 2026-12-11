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

#include "thread_local_callback_manager.h"

#include <lineairdb/database.h>

#include "types/definitions.h"

namespace LineairDB {

namespace Callback {

ThreadLocalCallbackManager::ThreadLocalCallbackManager() {}

void ThreadLocalCallbackManager::Enqueue(
    const LineairDB::Database::CallbackType& callback, EpochNumber epoch,
    bool entrusting) {
  auto* shard = queued_callbacks_.Start();
  if (entrusting) {
    // The callee thread is not willing to manage this callback: any thread
    // that runs callbacks may run it.
    auto* shared = shared_queues_.Get();
    std::lock_guard<std::mutex> guard(shared->latch);
    shared->queue.push_back({epoch, callback, shard});
  } else {
    // The caller thread manages the callback. Enqueue to thread-local queue.
    auto* my_storage = thread_key_storage_.Get();
    my_storage->callback_queue.push({epoch, callback, shard});
  }
}
// Runs the callbacks of every transaction whose epoch is at most
// stable_epoch: the caller passes the durable epoch, the largest epoch all of
// whose transactions are durable. Both kinds of queue use the same test, so a
// transaction is acknowledged at the same point whichever interface ran it.
//
// The thread's own queue first, then every shared queue, each time: the
// shared queues were served only by a thread whose own queue was empty, and
// under a steady load of pool transactions every pool thread's own queue
// holds the callbacks of the last epochs, so handler transactions' callbacks
// waited until the load stopped.
//
// An entry is taken out of its queue before it runs: a callback may itself
// call RequestCallbacks(), which runs the queues again (an own-queue entry
// run in place was run twice and then popped from under the outer loop).
void ThreadLocalCallbackManager::ExecuteCallbacks(EpochNumber stable_epoch) {
  auto& callback_queue = thread_key_storage_.Get()->callback_queue;
  for (;;) {
    if (callback_queue.empty()) break;
    if (callback_queue.front().epoch > stable_epoch) break;
    Entry entry = std::move(callback_queue.front());
    callback_queue.pop();
    entry.callback(TxStatus::Committed);
    CompletionCounter::Finish(entry.shard);
  }

  shared_queues_.ForEach([stable_epoch](SharedQueue* shared) {
    for (;;) {
      Entry entry;
      {
        std::lock_guard<std::mutex> guard(shared->latch);
        if (shared->queue.empty()) return;
        if (shared->queue.front().epoch > stable_epoch) return;
        entry = std::move(shared->queue.front());
        shared->queue.pop_front();
      }
      entry.callback(TxStatus::Committed);
      CompletionCounter::Finish(entry.shard);
    }
  });
}
// Waits until every callback queued before the call has run (not only been
// taken out of its queue).
void ThreadLocalCallbackManager::WaitForAllCallbacksToBeExecuted() {
  queued_callbacks_.WaitForAllStarted();
}

}  // namespace Callback
}  // namespace LineairDB
