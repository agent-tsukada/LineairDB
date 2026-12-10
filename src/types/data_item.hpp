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

#ifndef LINEAIRDB_DATA_ITEM_HPP
#define LINEAIRDB_DATA_ITEM_HPP

#include <atomic>
#include <cstddef>
#include <cstring>
#include <msgpack.hpp>
#include <thread>
#include <type_traits>

#include "concurrency_control/pivot_object.hpp"
#include "data_buffer.hpp"
#include "lock/impl/readers_writers_lock.hpp"
#include "types/transaction_id.hpp"
#include "util/logger.hpp"

namespace LineairDB {

struct DataItem {
  std::atomic<TransactionId> transaction_id;
  DataBuffer buffer;  // empty: the key is absent ("uninitialized")
  std::atomic<NWRPivotObject> pivot_object;         // for NWR
  Lock::ReadersWritersLockBO readers_writers_lock;  // for 2PL
  std::atomic<EpochNumber> dirty_epoch{0};
  // Set once the key's insertion into the range index has been registered
  // (see HashTableWithPrecisionLockingIndex::RegisterInsertion). A property
  // of the item in the index, not copied with its value.
  std::atomic<bool> range_indexed{false};

  // CPR per-item stable copy (see CPRManager::ProtectStableCopy).
  // stable_version == 0 means none held; otherwise it names the checkpoint
  // version whose before-image stable_buffer holds.
  DataBuffer stable_buffer;
  bool stable_buffer_initialized{false};
  std::atomic<EpochNumber> stable_version{0};

  // The value's bytes and size, for an item no one else writes (a
  // transaction's copy) or under the item's lock.
  const std::byte* value() const { return buffer.data(); }
  size_t size() const { return buffer.size(); }
  bool IsInitialized() const { return !buffer.IsEmpty(); }

  DataItem() : transaction_id(0), pivot_object(NWRPivotObject()) {}
  DataItem(const std::byte* v, size_t s, TransactionId tid = 0)
      : transaction_id(tid), pivot_object(NWRPivotObject()) {
    Reset(v, s);
  }
  DataItem(const DataItem& rhs)
      : transaction_id(rhs.transaction_id.load()),
        pivot_object(NWRPivotObject()) {
    buffer.Reset(rhs.buffer);
  }
  // Copies rhs's version and value. Used both to take an optimistic copy of
  // an item that a writer may be replacing (the version check that follows
  // decides whether the copy is used) and to install a value under the
  // item's lock.
  DataItem& operator=(const DataItem& rhs) {
    transaction_id.store(rhs.transaction_id.load());
    buffer.Reset(rhs.buffer);
    return *this;
  }

  void Reset(const std::byte* v, const size_t s, TransactionId tid = 0) {
    buffer.Reset(v, s);
    if (!tid.IsEmpty()) transaction_id.store(tid);
  }

  void ExclusiveLockSilo() {
    for (;;) {
      auto current = transaction_id.load();
      if (current.tid & 1u) {
        std::this_thread::yield();
        continue;
      }
      auto desired = current;
      desired.tid |= 1u;
      if (transaction_id.compare_exchange_weak(current, desired)) {
        break;
      }
    }
  }

  void ExclusiveUnlockSilo() {
    for (;;) {
      auto current = transaction_id.load();
      auto desired = current;
      desired.tid &= ~1u;
      if (transaction_id.compare_exchange_weak(current, desired)) {
        break;
      }
    }
  }

  void ExclusiveLock2PL() { GetRWLockRef().Lock(); }

  void ExclusiveUnlock2PL() { GetRWLockRef().UnLock(); }

  decltype(readers_writers_lock)& GetRWLockRef() {
    return readers_writers_lock;
  };
};
}  // namespace LineairDB
#endif /* LINEAIRDB_DATA_ITEM_HPP */
