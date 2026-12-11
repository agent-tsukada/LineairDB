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

#ifndef LINEAIRDB_INDEX_PRECISION_LOCKING_INDEX_H
#define LINEAIRDB_INDEX_PRECISION_LOCKING_INDEX_H

#include <atomic>
#include <cassert>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include "types/definitions.h"
#include "util/epoch_framework.hpp"
#include "util/thread_key_storage.h"

namespace LineairDB {
namespace Index {

/**
 * @brief
 * Range-index with phantom avoidance via precision locking [1].
 * We named it PrecisionLockingIndex.
 * It consists of a sorted set of keys, an insertion set (L_u), and a predicate
 * set (L_p).
 * @note
 * The sorted set holds every key that has ever been made present, deleted or
 * not: it is a superset of the present keys. Whether a listed key is present
 * is decided by reading its data item through the concurrency control, whose
 * validation covers a concurrent deletion like any other write. Keys only
 * ever enter the set, so the order in which their insertions are applied does
 * not matter, and an aborted transaction's insertion leaves at most a key
 * whose item is absent.
 *
 * The special thread updates the sorted set periodically (per epoch). It
 * means that other worker threads fetch the (maybe stale) set. To prevent
 * phantoms caused by the stale set, we use L_u and L_p. Insertions (the first
 * write of a value to a key not yet registered) and scans are grouped as L_u
 * and L_p for each epoch, respectively. Insertions in L_u will be applied as a
 * batch by the special thread. If a transaction detects that an insertion it
 * makes into L_u satisfies some predicate in L_p of another transaction, or
 * that its scan's predicate covers an insertion in L_u of another
 * transaction, it fails because a phantom may exist.
 *
 * Transactions are told apart by an identifier that is never reused (0 means
 * no transaction): an address could be reused by the next transaction on the
 * same thread, which would then take the previous one's insertions for its
 * own.
 *
 * @ref [1] https://dl.acm.org/doi/pdf/10.1145/582318.582340
 *
 */
class PrecisionLockingIndex {
 public:
  PrecisionLockingIndex(LineairDB::EpochFramework&);
  ~PrecisionLockingIndex();
  std::optional<size_t> Scan(const std::string_view begin,
                             const std::optional<std::string_view> end,
                             std::function<bool(std::string_view)> operation,
                             const TransactionIdentifier owner = 0);
  bool Insert(const std::string_view key,
              const TransactionIdentifier owner = 0);

  /**
   * @brief Keeps a predicate of owner in force, whatever the epoch, until
   * Unpin(owner). A scan's predicate is otherwise dropped about two epochs
   * after the scan, by the epoch of the scanning thread; a transaction pins
   * its scans' predicates while it is still online at that epoch, before it
   * goes offline to take its commit epoch, and unpins them once its commit
   * or abort is done.
   */
  void Pin(const std::string_view begin,
           const std::optional<std::string_view> end,
           const TransactionIdentifier owner);
  void Unpin(const TransactionIdentifier owner);
  void WaitForIndexIsLinearizable();

 private:
  bool IsInPredicateSet(const std::string_view, const TransactionIdentifier);
  bool IsOverlapWithInsertion(const std::string_view,
                              const std::optional<std::string_view>,
                              const TransactionIdentifier);

  struct Predicate {
    std::string begin;
    std::optional<std::string> end;
    TransactionIdentifier owner;
    Predicate(std::string_view b, std::optional<std::string_view> e,
              TransactionIdentifier o)
        : begin(b), end(e), owner(o) {}
  };
  struct InsertionEvent {
    std::string key;
    TransactionIdentifier owner;
    InsertionEvent(std::string_view k, TransactionIdentifier o)
        : key(k), owner(o) {}
  };
  using PredicateList = std::map<EpochNumber, std::vector<Predicate>>;
  using InsertionSet = std::map<EpochNumber, std::vector<InsertionEvent>>;
  using ROWEXRangeIndexContainer = std::set<std::string>;

  PredicateList predicate_list_;
  // Pinned predicates (see Pin()), one slot per thread: a thread runs one
  // transaction at a time, which pins and unpins on its own thread, so
  // pinning touches no lock shared with other scans. A registration reads
  // every slot under the slot's mutex.
  struct PinSlot {
    std::mutex latch;
    TransactionIdentifier owner = 0;
    std::vector<Predicate> predicates;
  };
  ThreadKeyStorage<PinSlot> pins_;
  std::shared_mutex plock_;
  InsertionSet insertion_set_;
  std::shared_mutex ulock_;
  ROWEXRangeIndexContainer container_;

  EpochFramework& epoch_manager_ref_;
  std::atomic<bool> manager_stop_flag_;
  std::atomic<EpochNumber> last_processed_epoch_{0};
  std::thread manager_;
};
}  // namespace Index
}  // namespace LineairDB

#endif /*  LINEAIRDB_INDEX_PRECISION_LOCKING_INDEX_H*/
