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

#include "thread_local_logger.h"

#include <fcntl.h>
#include <glob.h>
#include <unistd.h>

#if defined(__APPLE__)
// macOS does not expose fdatasync in all compilation modes;
// F_FULLFSYNC provides stronger durability guarantees anyway.
#define fdatasync(fd) fcntl((fd), F_FULLFSYNC)
#endif
#include <lineairdb/database.h>
#include <lineairdb/tx_status.h>

#include <atomic>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <msgpack.hpp>
#include <util/logger.hpp>

#include "recovery/logger.h"
#include "types/definitions.h"

namespace LineairDB {
namespace Recovery {

std::atomic<size_t> ThreadLocalLogger::ThreadLocalStorageNode::ThreadIdCounter =
    {0};

ThreadLocalLogger::ThreadLocalLogger(const Config& config)
    : WorkingDir(config.work_dir), is_alive_(std::make_shared<bool>(true)) {
  LineairDB::Util::SetUpSPDLog();
}

namespace {

// A node's state: [epoch:32][ticket:31][written:1].
constexpr uint64_t Pack(EpochNumber epoch, uint32_t ticket, bool written) {
  return (static_cast<uint64_t>(epoch) << 32) |
         (static_cast<uint64_t>(ticket & 0x7fffffffu) << 1) |
         (written ? 1u : 0u);
}
constexpr EpochNumber EpochOf(uint64_t state) {
  return static_cast<EpochNumber>(state >> 32);
}
constexpr bool IsWritten(uint64_t state) { return (state & 1u) != 0; }
constexpr uint64_t Offline() {
  return Pack(EpochFramework::THREAD_OFFLINE, 0, false);
}

void WriteAll(int fd, const char* data, size_t size, const std::string& path) {
  while (size > 0) {
    const ssize_t n = write(fd, data, size);
    if (n < 0) {
      if (errno == EINTR) continue;
      SPDLOG_ERROR("Durability Error: fail to write {0}, errno: {1}", path,
                   errno);
      exit(EXIT_FAILURE);
    }
    data += n;
    size -= static_cast<size_t>(n);
  }
}

void SyncOrExit(int fd, const std::string& path) {
  if (fdatasync(fd) != 0) {
    SPDLOG_ERROR("Durability Error: fail to sync {0}, errno: {1}", path, errno);
    exit(EXIT_FAILURE);
  }
}

void SyncDirectoryOrExit(const std::string& dir) {
  int fd = open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (fd < 0 || fsync(fd) != 0) {
    SPDLOG_ERROR("Durability Error: fail to sync directory {0}, errno: {1}",
                 dir, errno);
    exit(EXIT_FAILURE);
  }
  close(fd);
}

int OpenForAppend(const std::string& path, const std::string& dir) {
  const bool existed = std::filesystem::exists(path);
  int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd < 0) {
    SPDLOG_ERROR("Durability Error: fail to open {0}, errno: {1}", path, errno);
    exit(EXIT_FAILURE);
  }
  // A new file's directory entry must be durable too.
  if (!existed) SyncDirectoryOrExit(dir);
  return fd;
}

}  // namespace

ThreadLocalLogger::ThreadLocalStorageNode* ThreadLocalLogger::GetMyStorage() {
  auto* my_storage = thread_key_storage_.Get();
  struct ThreadExitNotifier {
    ThreadLocalStorageNode* node;
    std::weak_ptr<bool> is_alive;
    std::string path;
    ThreadExitNotifier(ThreadLocalStorageNode* n, std::weak_ptr<bool> alive,
                       std::string p)
        : node(n), is_alive(alive), path(std::move(p)) {}
    ~ThreadExitNotifier() {
      if (auto lock = is_alive.lock()) {
        if (node) {
          // A record written but not yet synced is synced before the hold
          // goes: nothing else would sync it.
          if (IsWritten(node->state.load())) {
            std::lock_guard<std::mutex> guard(node->fd_latch);
            SyncOrExit(node->log_fd, path);
          }
          node->state.store(Offline());
        }
      }
    }
  };
  thread_local ThreadExitNotifier notifier(
      my_storage, is_alive_, GetLogFileName(my_storage->thread_id));
  return my_storage;
}

void ThreadLocalLogger::RememberMe(const EpochNumber epoch) {
  auto* my_storage = GetMyStorage();
  my_storage->state.store(Pack(epoch, ++my_storage->ticket, false));
}

// A pool thread's node is unregistered (THREAD_OFFLINE) until its first
// flush job, and an unregistered node does not count in the durable epoch.
// A pool thread that commits a transaction before its first flush job would
// then let the durable epoch pass the transaction's epoch while its record
// is still in the buffer: after a crash, the transactions that read from it
// would be recovered without it. Called before the thread goes online for a
// transaction, with the global epoch at that time, which the transaction's
// epoch is at least.
void ThreadLocalLogger::HoldIfUnregistered(const EpochNumber global_epoch) {
  auto* my_storage = GetMyStorage();
  if (EpochOf(my_storage->state.load()) != EpochFramework::THREAD_OFFLINE)
    return;
  my_storage->state.store(Pack(global_epoch > 0 ? global_epoch - 1 : 0,
                               ++my_storage->ticket, false));
}

// Appends the buffered records to this thread's log. The file is opened for
// appending: it may hold records an earlier call wrote (or TruncateLogs
// kept), which must stay.
void ThreadLocalLogger::Append(ThreadLocalStorageNode* node) {
  if (node->log_records.empty()) return;
  const auto path = GetLogFileName(node->thread_id);
  if (node->log_fd < 0) {
    std::lock_guard<std::mutex> guard(node->fd_latch);
    node->log_fd = OpenForAppend(path, WorkingDir);
  }
  msgpack::sbuffer packed;
  msgpack::pack(packed, node->log_records);
  WriteAll(node->log_fd, packed.data(), packed.size(), path);
  node->log_records.clear();
}

// A record counts as durable only once it would survive a power loss, not
// only a process crash: it is synced before the durable epoch can pass it.
void ThreadLocalLogger::AppendAndSync(ThreadLocalStorageNode* node) {
  if (node->log_records.empty()) return;
  Append(node);
  SyncOrExit(node->log_fd, GetLogFileName(node->thread_id));
}

void ThreadLocalLogger::Enqueue(const WriteSetType& ws_ref, EpochNumber epoch,
                                bool entrusting) {
  auto* my_storage = GetMyStorage();
  if (ws_ref.empty()) {
    // Nothing to log. A handler thread releases its hold.
    if (entrusting) my_storage->state.store(Offline());
    return;
  }

  /** Make log record and add it into local buffer  **/
  Recovery::Logger::LogRecord record;
  {
    record.epoch = epoch;

    for (auto& snapshot : ws_ref) {
      Logger::LogRecord::KeyValuePair kvp;
      kvp.key = snapshot.key;
      kvp.buffer = snapshot.data_item_copy.buffer.toString();
      kvp.tid = snapshot.data_item_copy.transaction_id.load();
      kvp.table_name = snapshot.table_name;

      record.key_value_pairs.emplace_back(std::move(kvp));
    }
  }
  my_storage->log_records.emplace_back(std::move(record));

  if (entrusting) {
    // The callee thread is not in LineairDB's thread pool and thus
    // this thread may be terminated after this transaction
    // The log record is not persisted when 1) this thread buffers its log
    // records and 2) will be terminated soon after here.
    // To ensure durability, we immediately write the log records. They are
    // synced by the epoch thread, which then releases this thread's hold on
    // the durable epoch (GetMinDurableEpochForAllThreads): a sync per
    // transaction here would make EndTransaction() wait for the disk, while
    // the commit is acknowledged by its callback, at the durable epoch,
    // anyway.
    Append(my_storage);
    const auto state = my_storage->state.load();
    my_storage->state.store(Pack(EpochOf(state), my_storage->ticket, true));
  }
}

void ThreadLocalLogger::FlushLogs(EpochNumber stable_epoch) {
  auto* my_storage = GetMyStorage();
  AppendAndSync(my_storage);
  my_storage->state.store(Pack(stable_epoch, ++my_storage->ticket, false));
}

void ThreadLocalLogger::TruncateLogs(
    const EpochNumber checkpoint_completed_epoch) {
  auto* my_storage = GetMyStorage();

  assert(my_storage->truncated_epoch <= checkpoint_completed_epoch);
  if (checkpoint_completed_epoch == my_storage->truncated_epoch) return;
  auto log_filename = GetLogFileName(my_storage->thread_id);
  std::ifstream old_file(log_filename,
                         std::ifstream::in | std::ifstream::binary);

  std::string buffer((std::istreambuf_iterator<char>(old_file)),
                     std::istreambuf_iterator<char>());
  if (buffer.empty()) {
    my_storage->truncated_epoch = checkpoint_completed_epoch;

    return;
  }
  Logger::LogRecords records;
  Logger::LogRecords deserialized_records;
  size_t offset = 0;
  for (;;) {
    if (offset == buffer.size()) break;
    try {
      auto oh = msgpack::unpack(buffer.data(), buffer.size(), offset);
      auto obj = oh.get();
      obj.convert(deserialized_records);

    } catch (const std::bad_cast& e) {
      SPDLOG_ERROR(
          "  Stop recovery procedure: msgpack deserialize failure. Some "
          "records may not be recovered.");
      exit(EXIT_FAILURE);
    } catch (...) {
      SPDLOG_ERROR(
          "  Stop recovery procedure: msgpack deserialize failure. Some "
          "records may not be recovered.");
      exit(EXIT_FAILURE);
    }

    // A completed checkpoint of version V holds the epochs below V.
    deserialized_records.erase(
        remove_if(deserialized_records.begin(), deserialized_records.end(),
                  [&](auto record) {
                    return record.epoch < checkpoint_completed_epoch;
                  }),
        deserialized_records.end());
    records.insert(records.end(), deserialized_records.begin(),
                   deserialized_records.end());
  }

  old_file.close();
  const auto working_filename = GetWorkingLogFileName(my_storage->thread_id);
  {
    int fd = open(working_filename.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
      SPDLOG_ERROR("Durability Error: fail to open {0}, errno: {1}",
                   working_filename, errno);
      exit(EXIT_FAILURE);
    }
    msgpack::sbuffer packed;
    msgpack::pack(packed, records);
    WriteAll(fd, packed.data(), packed.size(), working_filename);
    // Synced before the rename: otherwise the rename could survive a power
    // loss while the records it points to did not.
    SyncOrExit(fd, working_filename);
    close(fd);
  }

  // NOTE POSIX ensures that rename syscall provides atomicity
  if (rename(working_filename.c_str(), log_filename.c_str())) {
    SPDLOG_ERROR("Durability Error: fail to truncate logfile. errno: {0}",
                 errno);
    exit(1);
  }
  SyncDirectoryOrExit(WorkingDir);
  my_storage->truncated_epoch = checkpoint_completed_epoch;
  // Later records are appended to the truncated file. (Reopening it with
  // std::fstream::out, as before, emptied it, and the records kept above,
  // of the epochs the checkpoint does not hold, were lost.)
  std::lock_guard<std::mutex> guard(my_storage->fd_latch);
  if (my_storage->log_fd >= 0) close(my_storage->log_fd);
  my_storage->log_fd = OpenForAppend(log_filename, WorkingDir);
}

// Called by the epoch thread. A handler thread's record written but not yet
// synced is synced here, and the thread's hold released, unless the thread
// has moved on to another hold meanwhile (the ticket tells).
EpochNumber ThreadLocalLogger::GetMinDurableEpochForAllThreads() {
  EpochNumber min_flushed_epoch = EpochFramework::THREAD_OFFLINE;
  thread_key_storage_.ForEach([&](ThreadLocalStorageNode* node) {
    auto state = node->state.load();
    if (IsWritten(state)) {
      {
        std::lock_guard<std::mutex> guard(node->fd_latch);
        SyncOrExit(node->log_fd, GetLogFileName(node->thread_id));
      }
      if (node->state.compare_exchange_strong(state, Offline())) return;
      // state now holds the thread's newer hold: it counts below.
    }
    const EpochNumber epoch = EpochOf(state);
    if (epoch == EpochFramework::THREAD_OFFLINE) return;
    if (epoch < min_flushed_epoch) min_flushed_epoch = epoch;
  });
  return min_flushed_epoch;
}

std::string ThreadLocalLogger::GetLogFileName(size_t thread_id) const {
  // TODO: think of beautiful path concatation in C++
  return WorkingDir + "/thread" + std::to_string(thread_id) + ".log";
}

std::string ThreadLocalLogger::GetWorkingLogFileName(size_t thread_id) const {
  return WorkingDir + "/thread" + std::to_string(thread_id) + ".working.log";
}

}  // namespace Recovery
}  // namespace LineairDB
