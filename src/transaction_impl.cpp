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

#include "transaction_impl.h"

#include <lineairdb/transaction.h>

#include <algorithm>
#include <memory>
#include <set>
#include <utility>
#include <vector>

#include "concurrency_control/concurrency_control_base.h"
#include "concurrency_control/impl/silo.hpp"
#include "concurrency_control/impl/two_phase_locking.hpp"
#include "database_impl.h"
#include "types/snapshot.hpp"

namespace LineairDB {

namespace {
std::atomic<TransactionIdentifier> next_transaction_identifier{1};

// Identifiers are handed to each thread in ranges, so that beginning a
// transaction does not touch a counter shared by all threads.
TransactionIdentifier NewTransactionIdentifier() {
  constexpr TransactionIdentifier kRange = 1024;
  thread_local TransactionIdentifier next = 0, limit = 0;
  if (next == limit) {
    next = next_transaction_identifier.fetch_add(kRange,
                                                 std::memory_order_relaxed);
    limit = next + kRange;
  }
  return next++;
}
}  // namespace

Transaction::Impl::Impl(Database::Impl* db_pimpl) noexcept
    : current_status_(TxStatus::Running),
      id_(NewTransactionIdentifier()),
      db_pimpl_(db_pimpl),
      config_ref_(db_pimpl_->GetConfig()),
      current_table_(nullptr) {
  TransactionReferences&& tx = {read_set_, write_set_,
                                db_pimpl_->epoch_framework_, current_status_,
                                db_pimpl_->checkpoint_manager_};

  // WANTFIX for performance
  // Here we allocate one (derived) concurrency control instance per
  // transactions. It may be worse on performance because of heap
  // memory allocation. Need to re-implement with composition or templates.
  switch (config_ref_.concurrency_control_protocol) {
    case Config::ConcurrencyControl::Silo:
      concurrency_control_ = std::make_unique<ConcurrencyControl::Silo>(
          std::forward<TransactionReferences>(tx));
      break;
    case Config::ConcurrencyControl::TwoPhaseLocking:
      concurrency_control_ =
          std::make_unique<ConcurrencyControl::TwoPhaseLocking>(
              std::forward<TransactionReferences>(tx));
      break;

    default:
      concurrency_control_ = std::make_unique<ConcurrencyControl::Silo>(
          std::forward<TransactionReferences>(tx));

      break;
  }
}

Transaction::Impl::~Impl() noexcept = default;

TxStatus Transaction::Impl::GetCurrentStatus() { return current_status_; }

const std::pair<const std::byte* const, const size_t> Transaction::Impl::Read(
    const std::string_view key) {
  if (IsAborted()) return {nullptr, 0};

  EnsureCurrentTable();

  for (auto& snapshot : write_set_) {
    if (snapshot.key == key &&
        snapshot.table_name == current_table_->GetTableName()) {
      return std::make_pair(snapshot.data_item_copy.value(),
                            snapshot.data_item_copy.size());
    }
  }

  for (auto& snapshot : read_set_) {
    if (snapshot.key == key &&
        snapshot.table_name == current_table_->GetTableName()) {
      return std::make_pair(snapshot.data_item_copy.value(),
                            snapshot.data_item_copy.size());
    }
  }

  auto* index_leaf = current_table_->GetPrimaryIndex().GetOrInsert(key);
  Snapshot snapshot = {key, nullptr, 0, index_leaf,
                       current_table_->GetTableName()};

  snapshot.data_item_copy = concurrency_control_->Read(key, index_leaf);
  auto& ref = read_set_.emplace_back(std::move(snapshot));
  if (ref.data_item_copy.IsInitialized()) {
    return {ref.data_item_copy.value(), ref.data_item_copy.size()};
  } else {
    return {nullptr, 0};
  }
}

void Transaction::Impl::Write(const std::string_view key,
                              const std::byte value[], const size_t size) {
  if (IsAborted()) return;

  // TODO: if `size` is larger than Config.internal_buffer_size,
  // then we have to abort this transaction or throw exception
  EnsureCurrentTable();

  for (auto& snapshot : write_set_) {
    if (snapshot.key != key ||
        snapshot.table_name != current_table_->GetTableName())
      continue;
    if (!RegisterInsertion(key, snapshot.index_cache, value, size)) return;
    snapshot.data_item_copy.Reset(value, size);
    return;
  }

  auto* index_leaf = current_table_->GetPrimaryIndex().GetOrInsert(key);
  if (!RegisterInsertion(key, index_leaf, value, size)) return;

  concurrency_control_->Write(key, value, size, index_leaf);
  if (IsAborted()) return;
  write_set_.emplace_back(key, value, size, index_leaf,
                          current_table_->GetTableName());
}

// A value written to a key makes the key present; the first time, its
// insertion into the range index is registered and checked against other
// transactions' scans. A conflict aborts this transaction. Writing no value
// (a deletion) registers nothing: a scan reads every key it lists, and the
// read's validation sees the deletion.
//
// A key this transaction registers inside a range it has itself scanned is
// read first, into the read set. Its own scan's predicate does not stop it,
// and once it has registered the key, others write the key without checking
// the predicates: a writer that then committed before this transaction would
// be serialized before it, and its value should have been in the scan. The
// read's validation sees that write. (Read before registering: a writer
// between the two would itself register, and hit the scan's predicate.)
bool Transaction::Impl::RegisterInsertion(const std::string_view key,
                                          DataItem* item,
                                          const std::byte value[],
                                          const size_t size) {
  if (value == nullptr || size == 0) return true;
  if (!item->range_indexed.load(std::memory_order_acquire) &&
      IsInOwnScannedRange(key)) {
    auto has = [&](const auto& set) {
      for (const auto& snapshot : set) {
        if (snapshot.key == key &&
            snapshot.table_name == current_table_->GetTableName()) {
          return true;
        }
      }
      return false;
    };
    // Under 2PL a key already in the write set is locked exclusively by this
    // transaction: no one else writes it before this one ends (and reading it
    // would fail on that very lock).
    const bool locked_by_me = config_ref_.concurrency_control_protocol ==
                                  Config::ConcurrencyControl::TwoPhaseLocking &&
                              has(write_set_);
    if (!locked_by_me && !has(read_set_)) {
      Snapshot snapshot = {key, nullptr, 0, item,
                           current_table_->GetTableName()};
      snapshot.data_item_copy = concurrency_control_->Read(key, item);
      if (IsAborted()) return false;
      read_set_.emplace_back(std::move(snapshot));
    }
  }
  if (current_table_->GetPrimaryIndex().RegisterInsertion(key, item, id_)) {
    return true;
  }
  Abort();
  return false;
}

bool Transaction::Impl::IsInOwnScannedRange(const std::string_view key) const {
  for (const auto& range : scanned_ranges_) {
    if (range.table != current_table_) continue;
    if (key < range.begin) continue;
    if (range.end.has_value() && range.end.value() < key) continue;
    return true;
  }
  return false;
}

void Transaction::Impl::UnpinScannedRanges() {
  if (!predicates_pinned_) return;
  std::vector<Table*> tables;
  for (const auto& range : scanned_ranges_) {
    if (std::find(tables.begin(), tables.end(), range.table) != tables.end())
      continue;
    tables.push_back(range.table);
    range.table->GetPrimaryIndex().UnpinPredicates(id_);
  }
  predicates_pinned_ = false;
}

void Transaction::Impl::Insert(const std::string_view key,
                               const std::byte value[], const size_t size) {
  if (IsAborted()) return;
  EnsureCurrentTable();

  // Insert fails if the key exists as this transaction sees it: its own
  // writes and deletions first, then the database by a read, which enters
  // the read set and is validated at commit (as in Update()).
  const auto existing = Read(key);
  if (IsAborted()) return;
  if (existing.first != nullptr) {
    Abort();
    return;
  }

  Write(key, value, size);
}

void Transaction::Impl::Update(const std::string_view key,
                               const std::byte value[], const size_t size) {
  if (IsAborted()) return;
  EnsureCurrentTable();

  // If key exists in this transaction's write_set_ (e.g., Insert() then
  // Update() in the same transaction), Update() should succeed even if the
  // index entry has not been updated yet.
  for (auto& snapshot : write_set_) {
    if (snapshot.key == key &&
        snapshot.table_name == current_table_->GetTableName()) {
      // If the key was deleted within this transaction, Update should fail.
      if (!snapshot.data_item_copy.IsInitialized()) {
        Abort();
        return;
      }
      Write(key, value, size);
      return;
    }
  }

  auto* index_leaf = current_table_->GetPrimaryIndex().Get(key);
  if (index_leaf == nullptr) {
    Abort();
    return;
  }

  // The existence check is a Read, so that it enters the read set and is
  // validated at commit. Looking at the item directly is not validated: a
  // concurrent Delete() that commits after the look and before this
  // transaction's commit would go unseen, and the key would come back with
  // this Update's value.
  const auto existing = Read(key);
  if (existing.first == nullptr) {
    Abort();
    return;
  }

  // After validation, delegate to Write
  Write(key, value, size);
}

void Transaction::Impl::Delete(const std::string_view key) {
  if (IsAborted()) return;
  EnsureCurrentTable();

  // Delete() writes "absent" to the data item of an existing key. The range
  // index keeps the key: it lists every key that has been present, and a
  // scan reads each listed key, skipping absent ones (see
  // PrecisionLockingIndex).
  this->Update(key, nullptr, 0);
}

const std::optional<size_t> Transaction::Impl::Scan(
    const std::string_view begin, const std::optional<std::string_view> end,
    std::function<bool(std::string_view,
                       const std::pair<const void*, const size_t>)>
        operation,
    Transaction::ScanOption option) {
  // An aborted transaction scans nothing (and registers no predicate that
  // would make others abort), as its other operations do nothing.
  if (IsAborted()) return std::nullopt;
  EnsureCurrentTable();

  // Note: In this Scan implementation, nullptr indicates that the key is
  // deleted or does not exist. SQL NULL values should be handled within the
  // byte array value, not by nullptr.

  // Step 1: Collect keys from index
  std::set<std::string> index_keys;
  auto index_result = current_table_->GetPrimaryIndex().Scan(
      begin, end,
      [&](std::string_view key) {
        index_keys.insert(std::string(key));
        return false;  // Continue to collect all keys
      },
      id_);

  if (!index_result.has_value()) {
    Abort();
    return std::nullopt;
  }
  scanned_ranges_.push_back({current_table_, std::string(begin),
                             end.has_value()
                                 ? std::make_optional(std::string(end.value()))
                                 : std::nullopt});

  // Step 2: Collect keys from write_set
  std::set<std::string> write_set_keys;
  for (const auto& snapshot : write_set_) {
    if (snapshot.table_name != current_table_->GetTableName()) continue;
    if (snapshot.key < begin) continue;
    if (end.has_value() && snapshot.key > end.value()) continue;
    write_set_keys.insert(snapshot.key);
  }

  // Step 3: Merge keys and sort them based on ScanOption::order
  std::set<std::string> all_keys;
  all_keys.insert(index_keys.begin(), index_keys.end());
  all_keys.insert(write_set_keys.begin(), write_set_keys.end());

  std::vector<std::string> ordered_keys(all_keys.begin(), all_keys.end());
  const bool is_desc =
      option.order == Transaction::ScanOption::Order::ALPHABETICAL_DESC;
  auto key_comparator = [is_desc](const std::string& lhs,
                                  const std::string& rhs) {
    return is_desc ? lhs > rhs : lhs < rhs;
  };
  std::sort(ordered_keys.begin(), ordered_keys.end(), key_comparator);

  // Step 4: Process keys in selected order
  size_t total_count = 0;
  auto process_key = [&](const std::string& key) -> std::optional<bool> {
    if (IsAborted()) return std::nullopt;

    // Check if key is in write_set
    // if the key exists, use write_set data (without Transaction#Read)
    bool found_in_write_set = false;
    for (const auto& snapshot : write_set_) {
      if (snapshot.table_name != current_table_->GetTableName()) continue;
      if (snapshot.key != key) continue;

      found_in_write_set = true;

      // If the key is deleted within this transaction, break the loop
      if (!snapshot.data_item_copy.IsInitialized()) {
        break;
      }

      std::pair<const void*, const size_t> value_pair = {
          snapshot.data_item_copy.value(), snapshot.data_item_copy.size()};
      bool stop_scan = operation(key, value_pair);
      total_count++;
      return stop_scan;
    }

    // If not in write_set, invoke Transaction#Read to get the value
    if (!found_in_write_set) {
      const auto read_result = Read(key);
      // The pair "nullptr, 0" means deleted (or uninitialized) data. See
      // include/lineairdb/transaction.h
      const bool is_uninitialized =
          read_result.first == nullptr && read_result.second == 0;

      // If the data item exists, continue scanning with the data
      if (!is_uninitialized) {
        bool stop_scan = operation(key, read_result);
        total_count++;
        return stop_scan;
      }
    }

    return false;
  };

  auto process_keys_in_order =
      [&](const std::vector<std::string>& keys) -> std::optional<size_t> {
    for (const auto& key : keys) {
      auto result = process_key(key);
      if (!result.has_value()) return std::nullopt;
      if (result.value()) return total_count;
    }
    return total_count;
  };

  // TODO: we now only consider the insertion, but we should consider the case
  // for deletions in write_set, when the lineairdb supports delete operation as
  // the public interface of transaction.h.
  const auto count = process_keys_in_order(ordered_keys);
  // The read of the last key can abort the transaction (under 2PL, when its
  // lock is taken); the check at the next key does not come.
  if (IsAborted()) return std::nullopt;
  return count;
};

void Transaction::Impl::Abort() {
  if (!IsAborted()) {
    current_status_ = TxStatus::Aborted;
    concurrency_control_->Abort();
    concurrency_control_->PostProcessing(TxStatus::Aborted);
  }
}
// A scan's predicate is dropped about two epochs after the scan, by the epoch
// of the scanning thread (see PrecisionLockingIndex). The commit takes the
// thread offline to read its commit epoch; a thread delayed there could have
// its scans' predicates dropped before its commit point, and an insertion
// they should have stopped could then commit before it, unseen by its scans.
// So they are pinned here, while this thread is still online at the epoch of
// the scans (which keeps them in place until now), and unpinned once the
// commit or the abort is done.
bool Transaction::Impl::Precommit() {
  if (IsAborted()) return false;
  for (const auto& range : scanned_ranges_) {
    range.table->GetPrimaryIndex().PinPredicate(
        range.begin,
        range.end.has_value()
            ? std::make_optional<std::string_view>(range.end.value())
            : std::nullopt,
        id_);
    predicates_pinned_ = true;
  }
  return concurrency_control_->Precommit();
}

void Transaction::Impl::PostProcessing(TxStatus status) {
  if (status == TxStatus::Aborted) current_status_ = TxStatus::Aborted;
  concurrency_control_->PostProcessing(status);
  UnpinScannedRanges();
}

void Transaction::Impl::EnsureCurrentTable() {
  if (current_table_ == nullptr) {
    current_table_ =
        db_pimpl_->GetTable(config_ref_.anonymous_table_name).value();
  }
}

bool Transaction::Impl::SetTable(const std::string_view table_name) {
  auto table = db_pimpl_->GetTable(table_name);
  if (!table.has_value()) {
    return false;  // Table not found
  }
  current_table_ = table.value();
  return true;
}

TxStatus Transaction::GetCurrentStatus() {
  return tx_pimpl_->GetCurrentStatus();
}
const std::pair<const std::byte* const, const size_t> Transaction::Read(
    const std::string_view key) {
  return tx_pimpl_->Read(key);
}
void Transaction::Write(const std::string_view key, const std::byte value[],
                        const size_t size) {
  tx_pimpl_->Write(key, value, size);
}
void Transaction::Insert(const std::string_view key, const std::byte value[],
                         const size_t size) {
  tx_pimpl_->Insert(key, value, size);
}
void Transaction::Update(const std::string_view key, const std::byte value[],
                         const size_t size) {
  tx_pimpl_->Update(key, value, size);
}
void Transaction::Delete(const std::string_view key) { tx_pimpl_->Delete(key); }
const std::optional<size_t> Transaction::Scan(
    const std::string_view begin, const std::optional<std::string_view> end,
    std::function<bool(std::string_view,
                       const std::pair<const void*, const size_t>)>
        operation,
    Transaction::ScanOption option) {
  return tx_pimpl_->Scan(begin, end, operation, option);
};
void Transaction::Abort() { tx_pimpl_->Abort(); }
bool Transaction::SetTable(const std::string_view table_name) {
  return tx_pimpl_->SetTable(table_name);
}
bool Transaction::Precommit() { return tx_pimpl_->Precommit(); }

Transaction::Transaction(void* db_pimpl) noexcept
    : tx_pimpl_(
          std::make_unique<Impl>(reinterpret_cast<Database::Impl*>(db_pimpl))) {
}
Transaction::~Transaction() noexcept = default;

}  // namespace LineairDB
