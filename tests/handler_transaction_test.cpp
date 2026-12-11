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

#include <lineairdb/config.h>
#include <lineairdb/database.h>
#include <lineairdb/transaction.h>
#include <lineairdb/tx_status.h>

#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "test_helper.hpp"

class HandlerTransactionTest : public ::testing::Test {
 protected:
  LineairDB::Config config_;
  std::unique_ptr<LineairDB::Database> db_;
  virtual void SetUp() {
    std::filesystem::remove_all(config_.work_dir);
    config_.checkpoint_period = 1;
    config_.max_thread = 4;
    db_ = std::make_unique<LineairDB::Database>(config_);
  }
};

TEST_F(HandlerTransactionTest, ExecuteTransaction) {
  int value_of_alice = 1;
  auto* db = db_.get();
  {
    auto& tx = db->BeginTransaction();
    tx.Write("alice", reinterpret_cast<std::byte*>(&value_of_alice),
             sizeof(int));
    db->EndTransaction(tx, [](auto status) {
      ASSERT_EQ(LineairDB::TxStatus::Committed, status);
    });
  }
  db->Fence();
  {
    auto& tx = db->BeginTransaction();
    auto alice = tx.Read("alice");
    ASSERT_NE(alice.first, nullptr);
    ASSERT_EQ(value_of_alice, *reinterpret_cast<const int*>(alice.first));

    db->EndTransaction(tx, [](auto status) {
      ASSERT_EQ(LineairDB::TxStatus::Committed, status);
    });
  }
}

TEST_F(HandlerTransactionTest, ExecuteTransactionWithTemplates) {
  int value_of_alice = 1;
  auto* db = db_.get();
  {
    auto& tx = db->BeginTransaction();
    tx.Write<int>("alice", value_of_alice);
    db->EndTransaction(tx, [](auto status) {
      ASSERT_EQ(LineairDB::TxStatus::Committed, status);
    });
  }
  db->Fence();
  {
    auto& tx = db->BeginTransaction();
    auto alice = tx.Read<int>("alice");
    ASSERT_TRUE(alice.has_value());
    ASSERT_EQ(value_of_alice, alice.value());
    db->EndTransaction(tx, [](auto status) {
      ASSERT_EQ(LineairDB::TxStatus::Committed, status);
    });
  }
}

TEST_F(HandlerTransactionTest, UserAbort) {
  auto* db = db_.get();
  {
    auto& tx = db->BeginTransaction();
    tx.Abort();
    db->EndTransaction(tx, [&](auto status) {
      ASSERT_EQ(LineairDB::TxStatus::Aborted, status);
    });
  }
}

TEST_F(HandlerTransactionTest, IsCommittedIsFalseUnlessCommitted) {
  // Assertions after EndTransaction(): a transaction left open would keep
  // the database from closing.
  auto& tx = db_->BeginTransaction();
  const bool running = tx.IsRunning();
  const bool committed_while_running = tx.IsCommitted();
  tx.Abort();
  const bool aborted = tx.IsAborted();
  const bool committed_after_abort = tx.IsCommitted();
  db_->EndTransaction(tx, [](auto) {});
  ASSERT_TRUE(running);
  ASSERT_FALSE(committed_while_running);
  ASSERT_TRUE(aborted);
  ASSERT_FALSE(committed_after_abort);
}

TEST_F(HandlerTransactionTest, ACallbackMayRequestCallbacks) {
  // A callback that calls RequestCallbacks() on its pool thread runs the
  // thread's other ready callbacks, each once. (The queue's front entry was
  // run in place, so the nested call ran it again and popped it from under
  // the outer loop: a callback ran twice and the process aborted.)
  db_.reset(nullptr);
  std::filesystem::remove_all(config_.work_dir);
  LineairDB::Config config;
  config.max_thread = 1;
  config.enable_recovery = false;
  config.durability = LineairDB::Config::DurabilityStrategy::None;
  db_ = std::make_unique<LineairDB::Database>(config);

  constexpr int N = 3;
  std::array<std::atomic<int>, N> runs{};
  std::atomic<bool> reentered{false};
  for (int i = 0; i < N; i++) {
    db_->ExecuteTransaction(
        [i](LineairDB::Transaction& tx) {
          tx.Write<int>("r" + std::to_string(i), i);
        },
        [&, i](LineairDB::TxStatus) {
          runs[i]++;
          if (!reentered.exchange(true)) db_->RequestCallbacks();
        });
  }
  db_->Fence();
  for (int i = 0; i < N; i++) ASSERT_EQ(runs[i].load(), 1) << "callback " << i;
}

TEST_F(HandlerTransactionTest, RequestCallbacksWaitsForDurability) {
  // With checkpoints only and no checkpoint completing, no commit is durable:
  // RequestCallbacks() must not report one as Committed.
  db_.reset(nullptr);
  std::filesystem::remove_all(config_.work_dir);
  LineairDB::Config config;
  config.durability = LineairDB::Config::DurabilityStrategy::Checkpoint;
  config.checkpoint_period = 3600 * 1000;  // no round within the test
  config.enable_recovery = false;
  db_ = std::make_unique<LineairDB::Database>(config);

  // Get the first round behind: with no round yet, the first tick that sees
  // a write starts one at once. The next is then an hour away.
  {
    auto& tx = db_->BeginTransaction();
    tx.Write<int>("bob", 1);
    ASSERT_TRUE(db_->EndTransaction(tx, [](auto) {}));
  }
  db_->WaitForCheckpoint();

  std::atomic<bool> called{false};
  {
    auto& tx = db_->BeginTransaction();
    tx.Write<int>("alice", 1);
    ASSERT_TRUE(db_->EndTransaction(tx, [&](auto) { called.store(true); }));
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
  while (std::chrono::steady_clock::now() < deadline) {
    db_->RequestCallbacks();
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  const bool called_before_closing = called.load();
  // Closing the database writes a final checkpoint, and then runs the
  // callback; `called` must outlive it.
  db_.reset(nullptr);
  ASSERT_FALSE(called_before_closing);
  ASSERT_TRUE(called.load());
}

TEST_F(HandlerTransactionTest, CallbacksRunWhenTheDatabaseIsClosed) {
  // With checkpoints only, a callback waits for a checkpoint; closing the
  // database writes a final one, which holds every committed transaction, so
  // their callbacks run before the destructor returns. (They were destroyed
  // unrun: Fence() in the destructor skips the callbacks, and the jobs that
  // run them were refused once the pool stopped taking transactions.)
  db_.reset(nullptr);
  std::filesystem::remove_all(config_.work_dir);
  LineairDB::Config config;
  config.durability = LineairDB::Config::DurabilityStrategy::Checkpoint;
  config.checkpoint_period = 3600 * 1000;  // no round within the test
  config.enable_recovery = false;
  db_ = std::make_unique<LineairDB::Database>(config);
  {
    auto& tx = db_->BeginTransaction();
    tx.Write<int>("bob", 1);
    ASSERT_TRUE(db_->EndTransaction(tx, [](auto) {}));
  }
  db_->WaitForCheckpoint();

  std::atomic<int> handler_calls{0}, pool_calls{0};
  std::atomic<bool> all_committed{true};
  {
    auto& tx = db_->BeginTransaction();
    tx.Write<int>("alice", 1);
    ASSERT_TRUE(db_->EndTransaction(tx, [&](auto status) {
      if (status != LineairDB::TxStatus::Committed) all_committed = false;
      handler_calls++;
    }));
  }
  db_->ExecuteTransaction(
      [](LineairDB::Transaction& tx) { tx.Write<int>("carol", 1); },
      [&](auto status) {
        if (status != LineairDB::TxStatus::Committed) all_committed = false;
        pool_calls++;
      });
  db_.reset(nullptr);
  ASSERT_EQ(handler_calls.load(), 1);
  ASSERT_EQ(pool_calls.load(), 1);
  ASSERT_TRUE(all_committed.load());
}

TEST_F(HandlerTransactionTest,
       CallbacksRunWhilePoolTransactionsKeepCommitting) {
  // A handler transaction's callback runs while another thread keeps
  // submitting transactions to the pool, without RequestCallbacks(). (The
  // callbacks of handler transactions were run only by a pool thread whose
  // own callbacks were all done, which under such a load is never.)
  db_.reset(nullptr);
  std::filesystem::remove_all(config_.work_dir);
  LineairDB::Config config;
  config.max_thread = 2;
  config.enable_recovery = false;
  db_ = std::make_unique<LineairDB::Database>(config);

  std::atomic<bool> stop{false};
  std::thread load([&]() {
    for (uint64_t n = 0; !stop.load(); n++) {
      db_->ExecuteTransaction(
          [n](LineairDB::Transaction& tx) {
            tx.Write<uint64_t>("load" + std::to_string(n % 64), n);
          },
          [](auto) {});
      std::this_thread::sleep_for(std::chrono::microseconds(20));
    }
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));

  std::atomic<bool> called{false};
  bool committed = false;
  for (int attempt = 0; attempt < 10 && !committed; attempt++) {
    auto& tx = db_->BeginTransaction();
    tx.Write<int>("handler", 1);
    committed = db_->EndTransaction(tx, [&](auto status) {
      if (status == LineairDB::TxStatus::Committed) called.store(true);
    });
  }
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!called.load() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool called_during_load = called.load();
  stop.store(true);
  load.join();
  db_->Fence();
  ASSERT_TRUE(committed);
  ASSERT_TRUE(called_during_load);
}
