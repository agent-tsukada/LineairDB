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

#ifndef LINEAIRDB_TWO_PHASE_LOCKING_NWR_H
#define LINEAIRDB_TWO_PHASE_LOCKING_NWR_H

#include <lineairdb/tx_status.h>

#include <atomic>
#include <cstddef>
#include <cstring>
#include <set>
#include <vector>

#include "concurrency_control/concurrency_control_base.h"
#include "concurrency_control/pivot_object.hpp"
#include "index/concurrent_table.h"
#include "types/data_item.hpp"
#include "types/definitions.h"

namespace LineairDB {

namespace ConcurrencyControl {

enum class DeadLockAvoidanceType { NoWait, WaitDie, WoundWait };

template <DeadLockAvoidanceType deadlock_avoidance_type =
              DeadLockAvoidanceType::NoWait>
class TwoPhaseLockingImpl final : public ConcurrencyControlBase {
 public:
  TwoPhaseLockingImpl(TransactionReferences&& tx)
      : ConcurrencyControlBase(std::forward<TransactionReferences&&>(tx)) {}

  ~TwoPhaseLockingImpl() final override{};

  const DataItem Read(const std::string_view,
                      DataItem* index_leaf) final override {
    assert(index_leaf != nullptr);
    auto& rw_lock = index_leaf->GetRWLockRef();

    auto lock_acquired = rw_lock.TryLock(
        std::remove_reference<decltype(rw_lock)>::type::LockType::Shared);

    if (!lock_acquired) {
      if constexpr (deadlock_avoidance_type == DeadLockAvoidanceType::NoWait) {
        Abort();
        return {};
      } else {
        SPDLOG_ERROR(
            "Selected deadlock-avoidance algorithm is not implemented.");
        exit(EXIT_FAILURE);
      }
    }
    read_lock_set_.emplace(index_leaf);
    DataItem snapshot_item = *index_leaf;

    return snapshot_item;
  };
  /**
   * Takes the item's exclusive lock (no-wait). The value is not written to
   * the item here: it stays in the transaction's write set and is installed
   * by Precommit(), at the commit epoch, as Silo does. Other transactions
   * cannot see the difference (the lock keeps them out until the commit),
   * and the checkpoint's before-image and the version are then taken at the
   * epoch the transaction commits in, not the one it began in.
   */
  void Write(const std::string_view, const std::byte* const, const size_t,
             DataItem* index_leaf) final override {
    assert(index_leaf != nullptr);

    auto& rw_lock = index_leaf->GetRWLockRef();
    using LockType = std::remove_reference<decltype(rw_lock)>::type::LockType;

    // Upgrade only a shared lock this transaction holds on this very item.
    // Looking for the key in the read set is not enough: the same key in
    // another table is another item, and upgrading a lock not held would fail,
    // or take over another reader's lock.
    bool lock_acquired = false;
    auto held = read_lock_set_.find(index_leaf);
    if (held != read_lock_set_.end()) {
      lock_acquired = rw_lock.TryLock(LockType::Upgrade);
      if (lock_acquired) read_lock_set_.erase(held);
    } else {
      lock_acquired = rw_lock.TryLock(LockType::Exclusive);
    }
    if (!lock_acquired) {
      if constexpr (deadlock_avoidance_type == DeadLockAvoidanceType::NoWait) {
        Abort();
        return;
      } else {
        SPDLOG_ERROR(
            "Selected deadlock-avoidance algorithm is not implemented.");
        exit(EXIT_FAILURE);
      }
    }
    write_lock_set_.push_back(index_leaf);
  };

  void Abort() final override {
    if (tx_ref_.current_status_ref_ == TxStatus::Aborted) {
      // User abort or Sysabort on the commit request: the caller unlocks.
      return;
    }
    // Sysabort on acquiring lockings
    tx_ref_.current_status_ref_ = TxStatus::Aborted;
    PostProcessing(TxStatus::Aborted);
  };

  bool Precommit() final override {
    // Every lock is held: this is the transaction's place in the serial
    // order. Its epoch is read now, not at its start: a later transaction
    // that conflicts with it takes the conflicting lock after this one
    // releases it, and so reads a global epoch at least this one. Serial
    // order then never goes against epoch order, which recovery (the largest
    // version per key wins; a durable epoch keeps a prefix) relies on.
    tx_ref_.epoch_framework_ref_.MakeMeOffline();
    tx_ref_.epoch_framework_ref_.MakeMeOnline();
    const EpochNumber my_epoch =
        tx_ref_.epoch_framework_ref_.GetMyThreadLocalEpoch();

    for (auto& snapshot : tx_ref_.write_set_ref_) {
      auto* item = snapshot.index_cache;
      assert(item != nullptr);
      // The item's version is that of the previous writer, which committed
      // at an epoch at most my_epoch (it released the lock before this
      // transaction took it). The first version of an epoch is {e, 2}, as
      // under Silo: {e, 0} would tie with a checkpoint's tag.
      const auto current_tid = item->transaction_id.load();
      TransactionId new_tid;
      if (current_tid.epoch == my_epoch) {
        new_tid = {my_epoch, current_tid.tid + 2};
      } else {
        new_tid = {my_epoch, 2};
      }
      snapshot.data_item_copy.transaction_id.store(new_tid);
    }

    // Before-images for a checkpoint round, then the install.
    tx_ref_.checkpoint_manager_ref_.OnPrecommit(tx_ref_.write_set_ref_,
                                                my_epoch);
    for (auto& snapshot : tx_ref_.write_set_ref_) {
      *snapshot.index_cache = snapshot.data_item_copy;
    }
    return true;
  };

  void PostProcessing(TxStatus status) final override {
    if (status == TxStatus::Aborted) {
      tx_ref_.checkpoint_manager_ref_.OnAbort(tx_ref_.write_set_ref_);
    }
    UnlockAll();
  }

 private:
  void UnlockAll() {
    for (auto* item : read_lock_set_) {
      item->GetRWLockRef().UnLock();
    }
    for (auto* item : write_lock_set_) {
      item->GetRWLockRef().UnLock();
    }
    read_lock_set_.clear();
    write_lock_set_.clear();
  }

 private:
  std::vector<DataItem*> write_lock_set_;
  std::set<DataItem*> read_lock_set_;
};

using TwoPhaseLocking = TwoPhaseLockingImpl<DeadLockAvoidanceType::NoWait>;

}  // namespace ConcurrencyControl
}  // namespace LineairDB
#endif /* LINEAIRDB_TWO_PHASE_LOCKING_NWR_H */
