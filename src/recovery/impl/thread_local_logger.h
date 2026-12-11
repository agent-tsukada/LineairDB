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
#ifndef LINEAIRDB_RECOVERY_THREAD_LOCAL_LOGGER_H
#define LINEAIRDB_RECOVERY_THREAD_LOCAL_LOGGER_H

#include <lineairdb/database.h>
#include <lineairdb/tx_status.h>
#include <stdio.h>
#include <unistd.h>

#include <cstdio>
#include <fstream>
#include <functional>
#include <msgpack.hpp>
#include <mutex>
#include <queue>
#include <sstream>

#include "recovery/logger.h"
#include "recovery/logger_base.h"
#include "types/definitions.h"
#include "util/epoch_framework.hpp"
#include "util/thread_key_storage.h"

namespace LineairDB {
namespace Recovery {

class ThreadLocalLogger final : public LoggerBase {
  struct ThreadLocalStorageNode;

 public:
  ThreadLocalLogger(const Config&);
  void RememberMe(const EpochNumber) final override;
  void HoldIfUnregistered(const EpochNumber) final override;
  void Enqueue(const WriteSetType& ws_ref_, EpochNumber epoch,
               bool entrusting) final override;
  void FlushLogs(EpochNumber stable_epoch) final override;
  void TruncateLogs(
      const EpochNumber checkpoint_completed_epoch) final override;
  EpochNumber GetMinDurableEpochForAllThreads() final override;
  std::string GetLogFileName(size_t thread_id) const;
  std::string GetWorkingLogFileName(size_t thread_id) const;

 private:
  ThreadLocalStorageNode* GetMyStorage();
  void Append(ThreadLocalStorageNode* node);
  void AppendAndSync(ThreadLocalStorageNode* node);

 private:
  std::string WorkingDir;

  struct ThreadLocalStorageNode {
   private:
    static std::atomic<size_t> ThreadIdCounter;

   public:
    size_t thread_id;
    // The epoch this thread's records are durable through (a pool thread),
    // or below which it holds the durable epoch (a handler thread in
    // EndTransaction), or THREAD_OFFLINE; packed with a ticket that tells
    // one hold from the next.
    std::atomic<uint64_t> state;
    uint32_t ticket;  // written by the owner thread only
    // [floor:32][appended:32]: below the floor the durable epoch is held
    // for records this (handler) thread has written but that may not be
    // synced (THREAD_OFFLINE if none); appended counts the records written,
    // so that a clearing after a sync fails if one was written since. Set by
    // the owner, cleared by whoever syncs (see ThreadLocalLogger.cpp).
    std::atomic<uint64_t> unsynced;
    EpochNumber truncated_epoch;
    // The log, opened for appending; -1 until the first write. Opened and
    // reopened by the owner thread, synced by it or by the epoch thread:
    // fd_latch keeps a sync from meeting a reopen.
    int log_fd;
    std::mutex fd_latch;
    Logger::LogRecords log_records;
    MSGPACK_DEFINE(log_records);

    ThreadLocalStorageNode()
        : thread_id(ThreadIdCounter.fetch_add(1)),
          state(static_cast<uint64_t>(EpochFramework::THREAD_OFFLINE) << 32),
          ticket(0),
          unsynced(static_cast<uint64_t>(EpochFramework::THREAD_OFFLINE) << 32),
          truncated_epoch(0),
          log_fd(-1) {}
    ~ThreadLocalStorageNode() {
      if (log_fd >= 0) close(log_fd);
    }
  };

 private:
  ThreadKeyStorage<ThreadLocalStorageNode> thread_key_storage_;
  std::shared_ptr<bool> is_alive_;
};

}  // namespace Recovery
}  // namespace LineairDB
#endif /* LINEAIRDB_RECOVERY_THREAD_LOCAL_LOGGER_H */
