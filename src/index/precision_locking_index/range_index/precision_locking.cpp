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

#include "precision_locking.h"

#include <atomic>
#include <cassert>
#include <functional>
#include <string_view>

#include "types/data_item.hpp"
#include "types/definitions.h"

namespace LineairDB {
namespace Index {

PrecisionLockingIndex::PrecisionLockingIndex(LineairDB::EpochFramework& e)
    : epoch_manager_ref_(e), manager_stop_flag_(false), manager_([&]() {
        while (manager_stop_flag_.load() != true) {
          epoch_manager_ref_.Sync();
          const auto global = epoch_manager_ref_.GetGlobalEpoch();
          const auto stable_epoch = global >= 2 ? global - 2 : 0;

          {
            std::lock_guard<decltype(plock_)> p_guard(plock_);
            std::lock_guard<decltype(ulock_)> u_guard(ulock_);
            {
              // Clear predicate list
              auto it = predicate_list_.begin();
              if (it != predicate_list_.end() && it->first <= stable_epoch) {
                const auto beg = it;
                while (it != predicate_list_.end() &&
                       it->first <= stable_epoch) {
                  it++;
                }
                predicate_list_.erase(beg, it);
              }
            }
            {
              // Apply the insertions of stable epochs to the sorted set, then
              // clear them. Whether the inserting transaction committed does
              // not matter: the set is a superset of the present keys.
              auto it = insertion_set_.begin();
              while (it != insertion_set_.end() && it->first <= stable_epoch) {
                for (const auto& event : it->second) {
                  container_.insert(event.key);
                }
                it = insertion_set_.erase(it);
              }
              last_processed_epoch_.store(stable_epoch,
                                          std::memory_order_release);
            }
          }
        }
      }){};

PrecisionLockingIndex::~PrecisionLockingIndex() {
  manager_stop_flag_.store(true);
  manager_.join();
};

std::optional<size_t> PrecisionLockingIndex::Scan(
    const std::string_view b, const std::optional<std::string_view> e,
    std::function<bool(std::string_view)> operation,
    const TransactionIdentifier owner) {
  size_t hit = 0;
  const auto begin = std::string(b);
  auto end = begin;
  if (e.has_value()) {
    end = std::string(e.value());
    if (end < begin) return std::nullopt;
  }

  std::lock_guard<decltype(plock_)> p_guard(plock_);
  std::shared_lock<decltype(ulock_)> u_guard(ulock_);
  if (IsOverlapWithInsertion(b, e, owner)) {
    return std::nullopt;
  }

  {
    auto it = container_.lower_bound(begin);
    auto it_end = container_.end();
    if (e.has_value()) {
      it_end = container_.upper_bound(end);
    }
    for (; it != it_end; it++) {
      hit++;
      auto cancel = operation(*it);
      if (cancel) break;
    }
  }

  const auto epoch = epoch_manager_ref_.GetMyThreadLocalEpoch();
  predicate_list_[epoch].emplace_back(b, e, owner);

  return hit;
};

bool PrecisionLockingIndex::Insert(const std::string_view key,
                                   const TransactionIdentifier owner) {
  // plock_ is held (shared) until the insertion is registered, so that the
  // check and the registration are one step for any scan.
  std::shared_lock<decltype(plock_)> p_guard(plock_);
  if (IsInPredicateSet(key, owner)) {
    return false;
  }

  const auto epoch = epoch_manager_ref_.GetMyThreadLocalEpoch();
  std::lock_guard<decltype(ulock_)> u_guard(ulock_);
  insertion_set_[epoch].emplace_back(key, owner);

  return true;
};

// A registration checks the predicate list and then the pins, holding plock_
// shared throughout, so the manager cannot drop a predicate in between. A
// pin is made while the scanning thread is still online at the scan's epoch,
// so before the manager can drop the scan's predicate; a registration that
// finds the predicate gone therefore sees the pin.
void PrecisionLockingIndex::Pin(const std::string_view begin,
                                const std::optional<std::string_view> end,
                                const TransactionIdentifier owner) {
  auto* slot = pins_.Get();
  std::lock_guard<std::mutex> guard(slot->latch);
  if (slot->owner != owner) slot->predicates.clear();
  slot->owner = owner;
  slot->predicates.emplace_back(begin, end, owner);
}

void PrecisionLockingIndex::Unpin(const TransactionIdentifier owner) {
  auto* slot = pins_.Get();
  std::lock_guard<std::mutex> guard(slot->latch);
  if (slot->owner != owner) return;
  slot->owner = 0;
  slot->predicates.clear();
}

bool PrecisionLockingIndex::IsInPredicateSet(
    const std::string_view key, const TransactionIdentifier owner) {
  auto covers = [&](const Predicate& predicate) {
    // Skip predicates from the same transaction (self-conflict)
    if (owner != 0 && predicate.owner == owner) return false;
    const bool is_after_begin = predicate.begin <= key;
    const bool is_before_end =
        predicate.end.has_value() ? key <= predicate.end.value() : true;
    return is_after_begin && is_before_end;
  };
  for (auto it = predicate_list_.begin(); it != predicate_list_.end(); it++) {
    for (const auto& predicate : it->second) {
      if (covers(predicate)) return true;
    }
  }
  bool pinned = false;
  pins_.ForEach([&](PinSlot* slot) {
    if (pinned) return;
    std::lock_guard<std::mutex> guard(slot->latch);
    for (const auto& predicate : slot->predicates) {
      if (covers(predicate)) {
        pinned = true;
        return;
      }
    }
  });
  return pinned;
}

bool PrecisionLockingIndex::IsOverlapWithInsertion(
    const std::string_view begin, const std::optional<std::string_view> end,
    const TransactionIdentifier owner) {
  for (auto it = insertion_set_.begin(); it != insertion_set_.end(); it++) {
    for (const auto& event : it->second) {
      // Skip insertions from the same transaction (self-conflict)
      if (owner != 0 && event.owner == owner) continue;
      const bool is_after_begin = begin <= event.key;
      const bool is_before_end =
          end.has_value() ? event.key <= end.value() : true;
      if (is_after_begin && is_before_end) {
        return true;
      }
    }
  }
  return false;
}

void PrecisionLockingIndex::WaitForIndexIsLinearizable() {
  // Wait until the manager thread processes all pending insert/delete events
  // and updates the container. This ensures that all index updates are visible.
  const auto target_epoch = epoch_manager_ref_.GetGlobalEpoch();
  const auto stable_epoch_target = target_epoch >= 2
                                       ? target_epoch - 2
                                       : 0;  // It assumes EpochManager#Sync()

  while (last_processed_epoch_.load(std::memory_order_acquire) <
         stable_epoch_target) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

}  // namespace Index
}  // namespace LineairDB
