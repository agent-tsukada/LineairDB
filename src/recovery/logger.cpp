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

#include "logger.h"

#include <fcntl.h>
#include <glob.h>
#include <lineairdb/config.h>
#include <unistd.h>

#if defined(__APPLE__)
// macOS does not expose fdatasync in all compilation modes;
// F_FULLFSYNC provides stronger durability guarantees anyway.
#define fdatasync(fd) fcntl((fd), F_FULLFSYNC)
#endif

#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <msgpack.hpp>
#include <unordered_map>
#include <util/logger.hpp>

#include "impl/thread_local_logger.h"
#include "types/definitions.h"

namespace LineairDB {
namespace Recovery {

Logger::Logger(const Config& config)
    : DurableEpochNumberFileName(config.work_dir + "/durable_epoch.json"),
      DurableEpochNumberWorkingFileName(config.work_dir +
                                        "/durable_epoch.working.json"),
      WorkingDir(config.work_dir),
      durable_epoch_(0) {
  // A name created here must itself be durable before anything relies on
  // it: an fsync of a file does not make its directory entry durable, and
  // after a power loss the work directory, or the durable epoch file in it,
  // could be gone though every record was synced (the durable epoch would
  // then be read as 0, and every acknowledged commit lost).
  auto sync_directory = [](const std::filesystem::path& dir) {
    int fd = open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (fd < 0 || fsync(fd) != 0) {
      SPDLOG_ERROR("Fail to sync directory {}, errno: {}", dir.string(), errno);
      exit(1);
    }
    close(fd);
  };
  auto work_dir = std::filesystem::absolute(config.work_dir).lexically_normal();
  if (work_dir.filename().empty()) work_dir = work_dir.parent_path();
  if (std::filesystem::create_directory(work_dir)) {
    sync_directory(work_dir.parent_path());
  }
  const bool durable_epoch_file_existed =
      std::filesystem::exists(DurableEpochNumberFileName);
  durable_epoch_fd_ =
      open(DurableEpochNumberFileName.c_str(), O_RDWR | O_CREAT, 0644);
  if (durable_epoch_fd_ < 0) {
    SPDLOG_ERROR("Fail to open durable epoch file {}, errno: {}",
                 DurableEpochNumberFileName, errno);
    exit(1);
  }
  if (!durable_epoch_file_existed) sync_directory(work_dir);
  LineairDB::Util::SetUpSPDLog();
  switch (config.logger) {
    case Config::Logger::ThreadLocalLogger:
      logger_ = std::make_unique<ThreadLocalLogger>(config);
      break;
    default:
      logger_ = std::make_unique<ThreadLocalLogger>(config);
      break;
  }
}
Logger::~Logger() {
  if (durable_epoch_fd_ >= 0) {
    close(durable_epoch_fd_);
  }
}

void Logger::RememberMe(const EpochNumber epoch) { logger_->RememberMe(epoch); }
void Logger::HoldIfUnregistered(const EpochNumber global_epoch) {
  logger_->HoldIfUnregistered(global_epoch);
}
void Logger::Enqueue(const WriteSetType& ws_ref, EpochNumber epoch,
                     bool entrusting) {
  logger_->Enqueue(ws_ref, epoch, entrusting);
}
void Logger::FlushLogs(const EpochNumber stable_epoch) {
  logger_->FlushLogs(stable_epoch);
}

void Logger::TruncateLogs(const EpochNumber checkpoint_completed_epoch) {
  logger_->TruncateLogs(checkpoint_completed_epoch);
}

EpochNumber Logger::FlushDurableEpoch() {
  auto min_flushed_epoch = logger_->GetMinDurableEpochForAllThreads();
  // The durable epoch never decreases. A thread may register a flushed epoch
  // below it (Database::Impl::EndTransaction holds the durable epoch below
  // the epoch of a handler transaction until its record is written); that
  // only keeps the durable epoch where it is.
  const EpochNumber current = durable_epoch_.load();
  if (min_flushed_epoch == EpochFramework::THREAD_OFFLINE ||
      min_flushed_epoch <= current) {
    return current;
  }

  // The number is published (and callbacks released by it) only after it is
  // synced to its file: a reader of GetDurableEpoch() must not see a value
  // that a crash could still take back.
  char buf[20];
  std::fill_n(buf, 20, ' ');
  std::string val_str = std::to_string(min_flushed_epoch);
  std::copy(val_str.begin(), val_str.end(), buf);

  ssize_t written = pwrite(durable_epoch_fd_, buf, 20, 0);
  if (written < 0) {
    SPDLOG_ERROR("Fail to write durable epoch number, errno: {}", errno);
    exit(1);
  }

  if (fdatasync(durable_epoch_fd_) != 0) {
    SPDLOG_ERROR("Fail to sync durable epoch file, errno: {}", errno);
    exit(1);
  }

  durable_epoch_.store(min_flushed_epoch);
  return min_flushed_epoch;
}

EpochNumber Logger::GetDurableEpoch() { return durable_epoch_.load(); }
void Logger::SetDurableEpoch(const EpochNumber e) { durable_epoch_.store(e); }

EpochNumber Logger::GetDurableEpochFromLog() {
  std::ifstream file(DurableEpochNumberFileName,
                     std::ios::binary | std::ios::ate);
  EpochNumber epoch;
  auto filesize = file.tellg();

  if (0 < filesize) {
    file.seekg(0, std::ios::beg);
    file >> epoch;
  } else {
    epoch = 0;
  }

  return epoch;
}

static inline std::vector<std::string> glob(const std::string& pat);

void Logger::ReplaceLogsWithRecoverySet(const WriteSetType& recovery_set) {
  // After WAL recovery, the recovered state is written as the only log of
  // the earlier runs, and the earlier thread logs are removed, before this
  // run writes any record. Without this, (1) this run's threads, whose log
  // file names restart at thread0.log and which open them truncating, erase
  // the earlier runs' records on their first write, so a later recovery
  // loses them; and (2) records of epochs above the durable epoch, which this
  // recovery rightly skipped, stay in files this run does not reopen, and a
  // later recovery replays them once the durable epoch has passed them.
  // Absent keys are written too, as tombstones: with checkpoints, a key the
  // checkpoint holds and a later record deleted must stay deleted at the
  // next recovery.
  LogRecords records;
  for (const auto& snapshot : recovery_set) {
    LogRecord record;
    const auto tid = snapshot.data_item_copy.transaction_id.load();
    record.epoch = tid.epoch;  // at most the durable epoch
    if (record.epoch == 0) record.epoch = 1;  // records have epochs >= 1
    LogRecord::KeyValuePair kvp;
    kvp.key = snapshot.key;
    kvp.buffer = snapshot.data_item_copy.buffer.toString();
    kvp.tid = tid;
    kvp.table_name = snapshot.table_name;
    record.key_value_pairs.emplace_back(std::move(kvp));
    records.emplace_back(std::move(record));
  }

  // Not matched by "thread*" until renamed, so a crash before the rename
  // leaves the earlier logs as they were.
  const std::string working = WorkingDir + "/recovered.working.log";
  const std::string recovered = WorkingDir + "/thread_recovered.log";
  auto sync = [](const std::string& path, int flags) {
    int fd = open(path.c_str(), flags);
    if (fd < 0 || fsync(fd) != 0) {
      SPDLOG_ERROR("Fail to sync {0}, errno: {1}", path, errno);
      exit(EXIT_FAILURE);
    }
    close(fd);
  };
  if (records.empty()) {
    // Nothing recovered: no file to write, and the earlier logs (holding no
    // record of a durable epoch) are only removed.
    for (const auto& filename : glob(WorkingDir + "/thread*")) {
      std::filesystem::remove(filename);
    }
    sync(WorkingDir, O_RDONLY | O_DIRECTORY);
    return;
  }
  {
    std::ofstream file(working,
                       std::ios::out | std::ios::binary | std::ios::trunc);
    msgpack::pack(file, records);
    file.flush();
    if (!file.good()) {
      SPDLOG_ERROR("Fail to write the recovered state to {0}", working);
      exit(EXIT_FAILURE);
    }
  }
  sync(working, O_RDONLY);
  if (rename(working.c_str(), recovered.c_str()) != 0) {
    SPDLOG_ERROR("Fail to rename {0}, errno: {1}", working, errno);
    exit(EXIT_FAILURE);
  }
  sync(WorkingDir, O_RDONLY | O_DIRECTORY);

  // The recovered state is now in thread_recovered.log alone; the records
  // of epochs at most the durable epoch in the other files are in it, and
  // the others must not be read again.
  for (const auto& filename : glob(WorkingDir + "/thread*")) {
    if (filename == recovered) continue;
    std::filesystem::remove(filename);
  }
  sync(WorkingDir, O_RDONLY | O_DIRECTORY);
}

static inline std::vector<std::string> glob(const std::string& pat) {
  using namespace std;
  glob_t glob_result;
  ::glob(pat.c_str(), GLOB_TILDE, NULL, &glob_result);
  vector<string> ret;
  for (unsigned int i = 0; i < glob_result.gl_pathc; ++i) {
    ret.push_back(string(glob_result.gl_pathv[i]));
  }
  globfree(&glob_result);
  return ret;
}

WriteSetType Logger::GetRecoverySetFromLogs(const EpochNumber durable_epoch,
                                            WriteSetType base) {
  SPDLOG_DEBUG("Replay the logs in epoch 0-{0}", durable_epoch);
  SPDLOG_DEBUG("Check WorkingDirectory {0}", WorkingDir);

  auto logfiles = glob(WorkingDir + "/thread*");
  const std::string checkpoint_filename = WorkingDir + "/checkpoint.log";
  bool checkpoint_file_exists = false;
  {
    std::ifstream ifs(checkpoint_filename);
    checkpoint_file_exists = ifs.is_open();
  }
  if (checkpoint_file_exists) logfiles.push_back(checkpoint_filename);
  WriteSetType recovery_set = std::move(base);

  // A key is identified by its table and its name: keys of the same name in
  // different tables are different keys.
  std::unordered_map<std::string, size_t> position;
  auto position_key = [](const std::string& table, const std::string& key) {
    return std::to_string(table.size()) + ":" + table + key;
  };
  for (size_t i = 0; i < recovery_set.size(); i++) {
    position[position_key(recovery_set[i].table_name, recovery_set[i].key)] = i;
  }

  for (auto filename : logfiles) {
    std::ifstream file(filename, std::ifstream::in | std::ifstream::binary);
    if (!file.good()) {
      SPDLOG_ERROR(
          "  Stop recovery procedure: file {0} is broken. Some records may not "
          "be recovered.",
          filename);
      exit(EXIT_FAILURE);
    };

    std::string buffer((std::istreambuf_iterator<char>(file)),
                       std::istreambuf_iterator<char>());
    if (buffer.empty()) continue;
    SPDLOG_DEBUG(" Start recovery from {0}", filename);

    LogRecords log_records;
    size_t offset = 0;
    for (;;) {
      if (offset == buffer.size()) break;
      // An unreadable record ends the reading of this file only. A process
      // crash can cut the last write to a file, leaving a torn tail there;
      // the records before it, and the other files, are still to be read
      // (the torn tail cannot hold a record of a durable epoch, since the
      // durable epoch is raised only after a flush has completed).
      bool readable = true;
      try {
        auto oh = msgpack::unpack(buffer.data(), buffer.size(), offset);
        auto obj = oh.get();
        obj.convert(log_records);
      } catch (const std::bad_cast& e) {
        SPDLOG_ERROR(
            "  Unreadable record in file {0}: the rest of this file is "
            "skipped.",
            filename);
        SPDLOG_DEBUG("Error code: {0}", e.what());
        readable = false;
      } catch (...) {
        SPDLOG_ERROR(
            "  Unreadable record in file {0}: the rest of this file is "
            "skipped.",
            filename);
        readable = false;
      }
      if (!readable) break;

      for (auto& log_record : log_records) {
        assert(0 < log_record.epoch);
        if (filename != checkpoint_filename &&
            log_record.epoch > durable_epoch) {
          continue;
        }
        for (auto& kvp : log_record.key_value_pairs) {
          const std::byte* kvp_value_ptr =
              kvp.buffer.empty()
                  ? nullptr
                  : reinterpret_cast<const std::byte*>(kvp.buffer.data());
          const size_t kvp_value_size = kvp.buffer.size();
          const auto [it, inserted] = position.emplace(
              position_key(kvp.table_name, kvp.key), recovery_set.size());
          if (inserted) {
            SPDLOG_DEBUG(
                "    insert-> key {0}, version {1} in epoch {2} in table {3}",
                kvp.key, kvp.tid.tid, kvp.tid.epoch, kvp.table_name);
            Snapshot snapshot = {kvp.key, kvp_value_ptr,  kvp_value_size,
                                 nullptr, kvp.table_name, kvp.tid};
            recovery_set.emplace_back(std::move(snapshot));
            continue;
          }
          auto& item = recovery_set[it->second];
          if (item.data_item_copy.transaction_id.load() < kvp.tid) {
            item.data_item_copy.Reset(kvp_value_ptr, kvp_value_size, kvp.tid);
            SPDLOG_DEBUG(
                "    update-> key {0}, version {1} in epoch {2} in table {3}",
                kvp.key, kvp.tid.tid, kvp.tid.epoch, kvp.table_name);
          }
        }
      }
    }

    SPDLOG_DEBUG(" Close filename {0}", filename);
  }
  return recovery_set;
}

}  // namespace Recovery
}  // namespace LineairDB
