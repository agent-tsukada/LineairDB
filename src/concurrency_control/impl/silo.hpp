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

#ifndef LINEAIRDB_SILO_H
#define LINEAIRDB_SILO_H

#include <lineairdb/tx_status.h>

#include <atomic>
#include <cstddef>
#include <cstring>
#include <vector>

#include "concurrency_control/concurrency_control_base.h"
#include "types/data_item.hpp"
#include "types/definitions.h"

namespace LineairDB {

namespace ConcurrencyControl {

class Silo final : public ConcurrencyControlBase {
 private:
  struct ValidationItem {
    const DataItem* item_p_cache;
    TransactionId transaction_id;
  };

  std::vector<ValidationItem> validation_set_;

 public:
  Silo(TransactionReferences&& tx)
      : ConcurrencyControlBase(std::forward<TransactionReferences&&>(tx)){};
  ~Silo() final override{};

  const DataItem Read(const std::string_view,
                      DataItem* index_leaf) final override {
    assert(index_leaf != nullptr);

    DataItem snapshot;
    for (;;) {
      auto tx_id = index_leaf->transaction_id.load();

      if (tx_id.tid & 1u) {  // locked
                             // WANTFIX user-space adaptive mutex locking may
                             // improve the performance
        std::this_thread::yield();
        continue;
      }

      snapshot = *index_leaf;

      // The copy's loads (relaxed) come before the version is read again: a
      // writer that changed the value between the two reads of the version
      // is then seen, and the possibly torn copy discarded (a seqlock).
      std::atomic_thread_fence(std::memory_order_acquire);
      if (index_leaf->transaction_id.load() == tx_id) {
        validation_set_.push_back({index_leaf, tx_id});
        return snapshot;
      }
    }
  };
  void Write(const std::string_view, const std::byte* const, const size_t,
             DataItem*) final override{};
  void Abort() final override{};
  bool Precommit() final override {
    /** Sorting write set to prevent deadlock **/
    std::sort(tx_ref_.write_set_ref_.begin(), tx_ref_.write_set_ref_.end(),
              Snapshot::Compare);

    /** Acquire Lock **/
    for (auto& snapshot : tx_ref_.write_set_ref_) {
      auto* item = snapshot.index_cache;
      assert(item != nullptr);
      __builtin_prefetch(item, 1, 3);

      for (;;) {
        auto current = item->transaction_id.load();
        if (current.tid & 1llu) {
          // WANTFIX user-space adaptive mutex locking may
          // improve the performance
          std::this_thread::yield();
          continue;
        }
        auto desired = current;
        desired.tid |= 1llu;
        bool lock_acquired =
            item->transaction_id.compare_exchange_weak(current, desired);
        if (lock_acquired) {
          snapshot.data_item_copy.transaction_id.store(desired);
          // If this item is in readset, add 1 (lockflag) into snapshot for
          // validation
          for (auto& read_item : validation_set_) {
            if (read_item.item_p_cache == item) {
              read_item.transaction_id.tid++;
              break;
            }
          }
          break;
        }
      }
    }
    tx_ref_.epoch_framework_ref_.MakeMeOffline();
    tx_ref_.epoch_framework_ref_.MakeMeOnline();

    /** Validation Phase **/
    if (!AntiDependencyValidation()) {
      // if validation failed, unlock all objects
      for (auto& snapshot : tx_ref_.write_set_ref_) {
        auto current = snapshot.index_cache->transaction_id.load();
        current.tid--;
        snapshot.index_cache->transaction_id.store(current);
      }
      return false;
    }

    // The checkpoint sees the transaction at the epoch it commits in, the
    // one read just above (and given to its version in PostProcessing()),
    // not the one it began in: a round of version V must take the
    // before-image of every item written by a transaction of epoch V or
    // later. With the begin epoch, a transaction that began before the round
    // but read a value written in it would be checkpointed without its
    // source, and the checkpoint would not be a consistent prefix.
    tx_ref_.checkpoint_manager_ref_.OnPrecommit(
        tx_ref_.write_set_ref_,
        tx_ref_.epoch_framework_ref_.GetMyThreadLocalEpoch());

    /** Buffer Update **/
    for (auto& snapshot : tx_ref_.write_set_ref_) {
      *snapshot.index_cache = snapshot.data_item_copy;
    }

    return true;
  };

  void PostProcessing(TxStatus status) final override {
    if (status == TxStatus::Committed) {
      const EpochNumber current_epoch =
          tx_ref_.epoch_framework_ref_.GetMyThreadLocalEpoch();

      /** Unlock **/
      for (auto& snapshot : tx_ref_.write_set_ref_) {
        auto* item = snapshot.index_cache;
        auto current_tid = snapshot.data_item_copy.transaction_id.load();
        EpochNumber written_in_epoch = current_tid.epoch;

        TransactionId unlocked_id;
        if (current_epoch != written_in_epoch) {
          unlocked_id = {current_epoch, 2};
        } else {
          unlocked_id = {current_epoch, current_tid.tid + 1};
        }
        item->transaction_id.store(unlocked_id);
        snapshot.data_item_copy.transaction_id.store(unlocked_id);
      }
    }
  }

 private:
  bool AntiDependencyValidation() {
    for (auto& validation_item : validation_set_) {
      auto* item = validation_item.item_p_cache;
      auto tx_id = item->transaction_id.load();
      if (tx_id != validation_item.transaction_id) {
        return false;
      }
    }
    return true;
  }
};

}  // namespace ConcurrencyControl
}  // namespace LineairDB
#endif /* LINEAIRDB_SILO_H */
