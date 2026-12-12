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
#ifndef LINEAIRDB_DATABASE_IMPL_H
#define LINEAIRDB_DATABASE_IMPL_H

#include <lineairdb/config.h>
#include <lineairdb/database.h>
#include <lineairdb/transaction.h>
#include <lineairdb/tx_status.h>

#include <functional>
#include <utility>

#include "callback/callback_manager.h"
#include "recovery/checkpoint_manager.hpp"
#include "recovery/logger.h"
#include "table/table.h"
#include "table/table_dictionary.hpp"
#include "thread_pool/thread_pool.h"
#include "transaction_impl.h"
#include "util/backoff.hpp"
#include "util/completion_counter.h"
#include "util/epoch_framework.hpp"
#include "util/logger.hpp"
#include "util/reclaimer.h"

namespace LineairDB {
class Database::Impl {
  friend class Transaction::Impl;

 public:
  inline static Database::Impl* CurrentDBInstance;

  Impl(const Config& c = Config())
      : config_(c),
        logger_(config_),
        callback_manager_(config_),
        epoch_framework_(config_.epoch_duration_ms, EventsOnEpochIsUpdated(),
                         BeforeEpochAdvances()),
        reclaimer_(epoch_framework_),
        checkpoint_manager_(config_, table_dictionary_, epoch_framework_),
        thread_pool_(config_.max_thread) {
    if (Database::Impl::CurrentDBInstance == nullptr) {
      Database::Impl::CurrentDBInstance = this;
      SPDLOG_INFO("LineairDB instance has been constructed.");
    } else {
      SPDLOG_ERROR(
          "It is prohibited to allocate two LineairDB::Database instance at "
          "the same time.");
      exit(EXIT_FAILURE);
    }
    if (!config_.anonymous_table_name.empty()) {
      CreateTable(config_.anonymous_table_name);
    } else {
      SPDLOG_ERROR("Anonymous table name is not set.");
      exit(EXIT_FAILURE);
    }
    if (config_.enable_recovery) {
      Recovery();
    }
    epoch_framework_.Start();
  }

  ~Impl() {
    destructing_.store(true);
    Fence();
    thread_pool_.StopAcceptingTransactions();
    epoch_framework_.Sync();
    checkpoint_manager_.Stop();
    epoch_framework_.Stop();
    if (!checkpoint_manager_.IsWAL() && checkpoint_manager_.IsCheckpoint() &&
        config_.enable_graceful_shutdown_checkpoint) {
      // Fence() above did not wait for the callbacks: under checkpoints
      // alone they wait for a checkpoint, and the next one could be a period
      // away. The final checkpoint, written by Stop() above, holds every
      // committed transaction, so their callbacks run now. (They were
      // destroyed unrun.) Without the final checkpoint closing acts as a
      // crash, and the callbacks not yet run are not run.
      const EpochNumber durable = DurableEpoch();
      thread_pool_.EnqueueForAllThreads(
          [&, durable]() { callback_manager_.ExecuteCallbacks(durable); });
      callback_manager_.WaitForAllCallbacksToBeExecuted();
    }
    while (!thread_pool_.IsEmpty()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    thread_pool_.Shutdown();
    SPDLOG_DEBUG(
        "Epoch number and Durable epoch number are ended at {0}, and {1}, "
        "respectively.",
        epoch_framework_.GetGlobalEpoch(), logger_.GetDurableEpoch());
    SPDLOG_INFO("LineairDB instance has been destructed.");
    assert(Database::Impl::CurrentDBInstance == this);
    Database::Impl::CurrentDBInstance = nullptr;
  }

  void ExecuteTransaction(ProcedureType proc, CallbackType clbk,
                          std::optional<CallbackType> prclbk) {
    // Counted from submission until the job has finished (see Fence()).
    auto* submitted = executing_.Start();
    for (;;) {
      bool success = thread_pool_.Enqueue(
          [&, transaction_procedure = proc, callback = clbk,
           precommit_clbk = prclbk, submitted]() {
            if (checkpoint_manager_.IsWAL()) {
              logger_.HoldIfUnregistered(epoch_framework_.GetGlobalEpoch());
            }
            epoch_framework_.MakeMeOnline();
            Transaction tx(this);

            transaction_procedure(tx);
            if (tx.IsAborted()) {
              if (precommit_clbk)
                precommit_clbk.value()(LineairDB::TxStatus::Aborted);
              callback(LineairDB::TxStatus::Aborted);
              epoch_framework_.MakeMeOffline();
              CompletionCounter::Finish(submitted);
              return;
            }

            bool committed = tx.Precommit();
            if (committed) {
              tx.tx_pimpl_->PostProcessing(TxStatus::Committed);

              if (precommit_clbk.has_value()) {
                precommit_clbk.value()(TxStatus::Committed);
              }
              const auto current_epoch =
                  epoch_framework_.GetMyThreadLocalEpoch();
              callback_manager_.Enqueue(callback, current_epoch);
              if (checkpoint_manager_.IsWAL()) {
                logger_.Enqueue(tx.tx_pimpl_->write_set_, current_epoch);
              }
            } else {
              tx.tx_pimpl_->PostProcessing(TxStatus::Aborted);
              if (precommit_clbk.has_value()) {
                precommit_clbk.value()(TxStatus::Aborted);
              }
              callback(LineairDB::TxStatus::Aborted);
            }

            epoch_framework_.MakeMeOffline();
            CompletionCounter::Finish(submitted);
          });
      if (success) break;
    }
  }

  Transaction& BeginTransaction() {
    epoch_framework_.MakeMeOnline();
    return *(new Transaction(this));
  }

  bool EndTransaction(Transaction& tx, CallbackType clbk) {
    if (tx.IsAborted()) {
      clbk(TxStatus::Aborted);
      delete &tx;
      epoch_framework_.MakeMeOffline();
      return false;
    }

    if (checkpoint_manager_.IsWAL()) {
      // Hold the durable epoch below this transaction's epoch until its log
      // record is in its file. This thread is not in the pool, so no flush
      // job counts it; its record is written below, after the commit has
      // made the transaction's writes visible and after its callback is
      // queued. Without the hold, the durable epoch could reach the
      // transaction's epoch in between: a crash would then recover others
      // that read from it without it, and its callback could report
      // Committed for a record not yet written. The epoch is at least this
      // thread's local epoch, so one less holds it. The hold is released
      // once the record is synced (by the epoch thread; see
      // ThreadLocalLogger::Enqueue), or after the commit fails.
      logger_.RememberMe(epoch_framework_.GetMyThreadLocalEpoch() - 1);
    }
    bool committed = tx.Precommit();
    if (committed) {
      tx.tx_pimpl_->PostProcessing(TxStatus::Committed);

      tx.tx_pimpl_->current_status_ = TxStatus::Committed;
      const auto current_epoch = epoch_framework_.GetMyThreadLocalEpoch();
      callback_manager_.Enqueue(std::move(clbk), current_epoch, true);

      if (checkpoint_manager_.IsWAL()) {
        logger_.Enqueue(tx.tx_pimpl_->write_set_, current_epoch, true);
      }

    } else {
      tx.tx_pimpl_->PostProcessing(TxStatus::Aborted);
      clbk(TxStatus::Aborted);
    }
    if (checkpoint_manager_.IsWAL() && !committed) {
      // Release the hold. A committed transaction's record went to
      // Enqueue(), which releases it once the record is synced.
      logger_.RememberMe(EpochFramework::THREAD_OFFLINE);
    }
    epoch_framework_.MakeMeOffline();

    if (checkpoint_manager_.IsCheckpoint()) {
      auto checkpoint_completed =
          checkpoint_manager_.GetCheckpointCompletedEpoch();
      if (checkpoint_completed > 0) {
        logger_.TruncateLogs(checkpoint_completed);
      }
    }
    delete &tx;
    return committed;
  }

  void RequestCallbacks() {
    // Only callbacks of durable transactions may run: the global epoch is
    // not the durable epoch, and a transaction of an epoch above the durable
    // one can still be lost by a crash.
    callback_manager_.ExecuteCallbacks(DurableEpoch());
  }

  /**
   * The durable epoch: every committed transaction of an epoch at most this
   * one survives a crash (or, without durability, has ended along with every
   * transaction of its epoch). Callbacks are released up to it.
   *  - WAL (with or without checkpoints): the durable epoch of the logs.
   *  - Checkpoint: a completed checkpoint of version V holds the transactions
   *    of the epochs below V, so the durable epoch is V - 1.
   *  - None: when the global epoch is G, no thread is online at an epoch
   *    below G - 1, so every transaction of an epoch up to G - 2 has ended.
   */
  EpochNumber DurableEpoch() {
    if (checkpoint_manager_.IsWAL()) return logger_.GetDurableEpoch();
    if (checkpoint_manager_.IsCheckpoint()) {
      const auto completed = checkpoint_manager_.GetCheckpointCompletedEpoch();
      return completed > 0 ? completed - 1 : 0;
    }
    const auto global = epoch_framework_.GetGlobalEpoch();
    return global >= 2 ? global - 2 : 0;
  }

  EpochNumber GetMyThreadLocalEpoch() {
    return epoch_framework_.GetMyThreadLocalEpoch();
  }

  /**
   * Ensures that (1) every transaction submitted by ExecuteTransaction()
   * before the call has ended, (2) the callback of every committed
   * transaction, of either interface, queued before the call has run, and
   * (3) every index update of these transactions has been applied and is
   * visible to later operations.
   *
   * (1) and (2) are waited for by counting (per thread, see
   * CompletionCounter): executing_ counts a pool transaction from its
   * submission until its job has finished, and the callback manager counts a
   * committed transaction's callback from its queueing until it has
   * returned. Waiting for the queues to look empty does not suffice: a
   * thread that has run its marker can steal a transaction from another
   * queue and still be running it, and a callback taken out of a queue may
   * not have run yet. Transactions submitted and callbacks queued after the
   * call are not waited for, so Fence() returns while other threads keep
   * submitting.
   */
  void Fence() {
    executing_.WaitForAllStarted();

    const bool skip_checkpoint_wait = destructing_.load() &&
                                      !checkpoint_manager_.IsWAL() &&
                                      checkpoint_manager_.IsCheckpoint();
    if (!skip_checkpoint_wait) {
      callback_manager_.WaitForAllCallbacksToBeExecuted();
    }

    // Every transaction counted above ran at an epoch at most the global
    // epoch now; after two advances the index manager's stable epoch has
    // reached it, so waiting for the index applies their insertions.
    epoch_framework_.Sync();
    table_dictionary_.ForEachTable(
        [](Table& table) { table.WaitForIndexIsLinearizable(); });
  }

  const Config& GetConfig() const { return config_; }

  // NOTE: Called by a special thread managed by EpochFramework, before the
  // global epoch advances to new_epoch (see CPRManager::RotateDirtySets).
  std::function<void(EpochNumber)> BeforeEpochAdvances() {
    return [&](EpochNumber new_epoch) {
      if (checkpoint_manager_.IsCheckpoint()) {
        checkpoint_manager_.RotateDirtySets(new_epoch);
      }
    };
  }

  // NOTE: Called by a special thread managed by EpochFramework.
  std::function<void(EpochNumber)> EventsOnEpochIsUpdated() {
    return [&](EpochNumber old_epoch) {
      // Logging
      if (checkpoint_manager_.IsWAL()) {
        thread_pool_.EnqueueForAllThreads(
            [&, old_epoch]() { logger_.FlushLogs(old_epoch); });
      }

      if (checkpoint_manager_.IsWAL()) logger_.FlushDurableEpoch();
      const EpochNumber durable = DurableEpoch();

      // Execute Callbacks
      thread_pool_.EnqueueForAllThreads(
          [&, durable]() { callback_manager_.ExecuteCallbacks(durable); });

      if (checkpoint_manager_.IsCheckpoint()) {
        auto checkpoint_completed =
            checkpoint_manager_.GetCheckpointCompletedEpoch();
        if (checkpoint_completed > 0) {
          thread_pool_.EnqueueForAllThreads([&, checkpoint_completed]() {
            logger_.TruncateLogs(checkpoint_completed);
          });
        }
      }
    };
  }

  void WaitForCheckpoint() {
    // Under None and WAL no checkpoint is ever taken: there is none to wait
    // for (the completed epoch would never change).
    if (!checkpoint_manager_.IsCheckpoint()) return;
    const auto start = checkpoint_manager_.GetCheckpointCompletedEpoch();
    Util::RetryWithExponentialBackoff([&]() {
      const auto current = checkpoint_manager_.GetCheckpointCompletedEpoch();
      return start != current;
    });
  }

  bool IsNeedToCheckpointing(const EpochNumber epoch) {
    return checkpoint_manager_.IsNeedToCheckpointing(epoch);
  }

  bool CreateTable(const std::string_view table_name) {
    return table_dictionary_.CreateTable(table_name, epoch_framework_, config_);
  }

  std::optional<Table*> GetTable(const std::string_view table_name) {
    return table_dictionary_.GetTable(table_name);
  }

 private:
  void Recovery() {
    SPDLOG_INFO("Start recovery process");
    EpochNumber highest_epoch = 1;

    // With checkpoints, the latest checkpoint first; with the WAL, the
    // records of the durable epochs on top of it. Under CheckpointAndWAL a
    // commit is acknowledged once its log record is durable, which may be
    // long before the next checkpoint: recovering from the checkpoint alone
    // lost such commits. A checkpoint of version V holds the epochs below V
    // and tags its entries {V, 0}; the logs keep the records of epoch V and
    // later (TruncateLogs), whose versions are above {V, 0}, so the largest
    // version per key gives the state after every transaction of an epoch up
    // to the larger of V - 1 and the logs' durable epoch.
    WriteSetType recovery_sets;
    if (checkpoint_manager_.IsCheckpoint()) {
      const auto durable_epoch = checkpoint_manager_.RecoverDurableEpoch();
      SPDLOG_DEBUG("  Durable epoch is resumed from {0}", durable_epoch);
      highest_epoch = std::max(highest_epoch, durable_epoch);
      recovery_sets = checkpoint_manager_.GetRecoverySetFromLogs();
    }
    if (checkpoint_manager_.IsWAL()) {
      const auto durable_epoch = logger_.GetDurableEpochFromLog();
      SPDLOG_DEBUG("  Durable epoch is resumed from {0}", durable_epoch);
      logger_.SetDurableEpoch(durable_epoch);
      [[maybe_unused]] auto enqueued = thread_pool_.EnqueueForAllThreads(
          [&]() { logger_.RememberMe(durable_epoch); });
      assert(enqueued);
      thread_pool_.WaitForQueuesToBecomeEmpty();

      highest_epoch = std::max(highest_epoch, durable_epoch);
      recovery_sets = logger_.GetRecoverySetFromLogs(durable_epoch,
                                                     std::move(recovery_sets));
      logger_.ReplaceLogsWithRecoverySet(recovery_sets);
    }

    epoch_framework_.MakeMeOnline();
    epoch_framework_.SetMyThreadLocalEpoch(highest_epoch);

    for (auto& recovery_set : recovery_sets) {
      // The global epoch resumes above every recovered version, tombstones
      // included: a later write must get a larger version than a deletion
      // the logs still hold.
      highest_epoch =
          std::max(highest_epoch,
                   recovery_set.data_item_copy.transaction_id.load().epoch);
      // Skip deleted entries (tombstones with size=0)
      if (!recovery_set.data_item_copy.IsInitialized()) continue;
      CreateTable(recovery_set.table_name);
      auto table = GetTable(recovery_set.table_name);
      if (!table.has_value()) {
        SPDLOG_CRITICAL(
            "Recovery failed: Table {0} could not be found or created.",
            recovery_set.table_name);
        exit(EXIT_FAILURE);
      }

      table.value()->GetPrimaryIndex().Put(
          recovery_set.key, std::move(recovery_set.data_item_copy));
    }
    epoch_framework_.MakeMeOffline();

    // One above: every transaction of this run then has an epoch, and so a
    // version, above every recovered one (a blank item, such as a deleted
    // key's, starts from version 0).
    SPDLOG_DEBUG("  Global epoch is resumed from {0}", highest_epoch + 1);
    epoch_framework_.SetGlobalEpoch(highest_epoch + 1);
    SPDLOG_INFO("Finish recovery process");
  }

 private:
  Config config_;
  Recovery::Logger logger_;
  Callback::CallbackManager callback_manager_;
  EpochFramework epoch_framework_;
  // Destroyed after the tables and the thread pool, declared later.
  Reclaimer reclaimer_;
  TableDictionary table_dictionary_;
  CompletionCounter executing_;
  Recovery::CPRManager checkpoint_manager_;
  std::atomic<bool> destructing_{false};
  ThreadPool thread_pool_;
};

}  // namespace LineairDB
#endif /** LINEAIRDB_DATABASE_IMPL_H **/
