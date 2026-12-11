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

ThreadLocalCallbackManager::ThreadLocalCallbackManager()
    : work_steal_queue_size_(0) {}

void ThreadLocalCallbackManager::Enqueue(
    const LineairDB::Database::CallbackType& callback, EpochNumber epoch,
    bool entrusting) {
  auto* shard = queued_callbacks_.Start();
  if (entrusting) {
    // The callee thread is not willing to manage this callback.
    // Enqueue to work-stealing queue.
    auto* my_work_steal_queue = GetMyWorkStealingQueue();
    my_work_steal_queue->queue.enqueue({epoch, callback, shard});

  } else {
    // The caller thread manages the callback. Enqueue to thread-local queue.
    auto* my_storage = thread_key_storage_.Get();
    my_storage->callback_queue.push({epoch, callback, shard});
  }
}
// Runs the callbacks of every transaction whose epoch is at most
// stable_epoch: the caller passes the durable epoch, the largest epoch all of
// whose transactions are durable. Both queues use the same test, so a
// transaction is acknowledged at the same point whichever interface ran it.
void ThreadLocalCallbackManager::ExecuteCallbacks(EpochNumber stable_epoch) {
  auto* queues = thread_key_storage_.Get();
  auto& callback_queue = queues->callback_queue;

  if (callback_queue.empty()) {
    // my thread-local callback queue is empty.
    // helping to the jobs on the work-stealing queue.
    const size_t queue_size = work_steal_queue_size_.load();
    if (0 == queue_size) return;
    size_t checked_queue = 0;
    auto work_steal_queue_itr = work_steal_queues_.begin();
    for (;;) {
      auto& queue = work_steal_queue_itr->queue;

      for (;;) {
        if (queue.size_approx() == 0) break;
        Entry entry;
        auto dequeued = queue.try_dequeue(entry);
        if (!dequeued) break;
        if (entry.epoch <= stable_epoch) {
          entry.callback(TxStatus::Committed);
          CompletionCounter::Finish(entry.shard);
        } else {
          queue.enqueue(std::move(entry));
          break;
        }
      }

      checked_queue++;
      if (checked_queue == queue_size) break;
      work_steal_queue_itr++;
    }
  } else {
    for (;;) {
      if (callback_queue.empty()) break;
      if (callback_queue.front().epoch > stable_epoch) break;
      // Taken out before it runs, as from the shared queues: a callback may
      // itself call RequestCallbacks(), which runs this queue again; run in
      // place, the entry was run twice and then popped from under the outer
      // loop.
      Entry entry = std::move(callback_queue.front());
      callback_queue.pop();
      entry.callback(TxStatus::Committed);
      CompletionCounter::Finish(entry.shard);
    }
  }
}
// Waits until every callback queued before the call has run (not only been
// taken out of its queue).
void ThreadLocalCallbackManager::WaitForAllCallbacksToBeExecuted() {
  queued_callbacks_.WaitForAllStarted();
}

ThreadLocalCallbackManager::WorkStealingQueueNode*
ThreadLocalCallbackManager::GetMyWorkStealingQueue() {
  auto* my_node = thread_local_work_steal_queue_
                      .Get<ThreadLocalCallbackManager::WorkStealingQueueNode*>(
                          []() { return nullptr; });
  if (nullptr != *my_node) return *my_node;

  std::lock_guard<std::mutex> guard(list_lock_);
  work_steal_queues_.emplace_back();
  work_steal_queue_size_.fetch_add(1);
  *my_node = &work_steal_queues_.back();

  return *my_node;
}

}  // namespace Callback
}  // namespace LineairDB
