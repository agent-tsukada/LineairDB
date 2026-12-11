/*
 *   Copyright (c) 2022 Nippon Telegraph and Telephone Corporation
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

#ifndef LINEAIRDB_INDEX_PRECISION_LOCKING_INDEX_HPP
#define LINEAIRDB_INDEX_PRECISION_LOCKING_INDEX_HPP

#include <cassert>
#include <functional>
#include <optional>
#include <string_view>

#include "point_index/mpmc_concurrent_set_impl.hpp"
#include "range_index/precision_locking.h"

namespace LineairDB {

namespace Index {

template <typename T>
class HashTableWithPrecisionLockingIndex {
 public:
  /**
   * @brief
   * The point index maps every key ever touched to its item; entries are
   * never removed, and an absent key has an uninitialized item. The range
   * index lists every key that has ever been made present (a superset of the
   * present keys; see PrecisionLockingIndex). A key enters the range index
   * when a value is first written to it: RegisterInsertion() registers the
   * insertion, checked against the scans' predicates, and marks the item so
   * that later writes skip the registration.
   */
  HashTableWithPrecisionLockingIndex(Config c, EpochFramework& e)
      : point_index_(c.rehash_threshold), range_index_(e) {}

  T* Get(const std::string_view key) { return point_index_.Get(key); }

  /**
   * @brief Returns the item of key, creating a blank (absent) one if there is
   * none. The range index is not touched: a key with a blank item is not
   * present.
   */
  T* GetOrPutBlank(const std::string_view key) {
    auto* item = point_index_.Get(key);
    if (item != nullptr) return item;
    auto* new_entry = new T();
    if (!point_index_.Put(key, new_entry)) delete new_entry;  // already there
    item = point_index_.Get(key);
    assert(item != nullptr);
    return item;
  }

  /**
   * @brief Registers that key, whose item is item, may become present, unless
   * this has been done already. Returns false if a scan of another
   * transaction covers the key: the caller must abort, or a phantom may
   * arise.
   * @note The mark is set only after the registration has succeeded, so a
   * marked item's key is in the range index or has a pending insertion.
   */
  bool RegisterInsertion(const std::string_view key, T* item,
                         const TransactionIdentifier owner) {
    if (item->range_indexed.load(std::memory_order_acquire)) return true;
    if (!range_index_.Insert(key, owner)) return false;
    item->range_indexed.store(true, std::memory_order_release);
    return true;
  }

  /**
   * @note return false if a phantom anomaly has detected.
   */
  bool Put(const std::string_view key, T&& rhs) { return Put(key, rhs); }
  bool Put(const std::string_view key, const T& rhs) {
    bool r_success = range_index_.Insert(key);
    if (!r_success) return false;
    auto* value = new T(rhs);
    bool p_success = point_index_.Put(key, value);
    if (!p_success) delete value;
    auto* item = point_index_.Get(key);
    assert(item != nullptr);
    item->range_indexed.store(true, std::memory_order_release);
    return true;
  }

  /**
   * @brief Scan without values; that is, an interface to collect only keys from
   * range index.
   * @return std::optional<size_t> returns std::nullopt if a phantom anomaly has
   * detected.
   */
  std::optional<size_t> Scan(const std::string_view begin,
                             const std::optional<std::string_view> end,
                             std::function<bool(std::string_view)> operation,
                             const TransactionIdentifier owner = 0) {
    return range_index_.Scan(begin, end, operation, owner);
  };

  /**
   * @brief Scan with key and values
   */
  std::optional<size_t> Scan(
      const std::string_view begin, const std::optional<std::string_view> end,
      std::function<bool(std::string_view, T&)> operation) {
    return Scan(begin, end, [&](std::string_view key) {
      auto* value = Get(key);
      return operation(key, *value);
    });
  };

  void ForEach(std::function<bool(std::string_view, T&)> f) {
    point_index_.ForEach(f);
  };

  void WaitForIndexIsLinearizable() {
    range_index_.WaitForIndexIsLinearizable();
  }
  void PinPredicate(const std::string_view begin,
                    const std::optional<std::string_view> end,
                    const TransactionIdentifier owner) {
    range_index_.Pin(begin, end, owner);
  }
  void UnpinPredicates(const TransactionIdentifier owner) {
    range_index_.Unpin(owner);
  }

 private:
  MPMCConcurrentSetImpl<T> point_index_;
  PrecisionLockingIndex range_index_;
};

}  // namespace Index

}  // namespace LineairDB

#endif /* LINEAIRDB_INDEX_PRECISION_LOCKING_INDEX_HPP */
