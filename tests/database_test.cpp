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

#include "lineairdb/database.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "lineairdb/config.h"
#include "lineairdb/transaction.h"
#include "lineairdb/tx_status.h"
#include "test_helper.hpp"
class DatabaseTest : public ::testing::Test {
 protected:
  LineairDB::Config config_;
  std::unique_ptr<LineairDB::Database> db_;
  virtual void SetUp() {
    std::filesystem::remove_all(config_.work_dir);
    config_.max_thread = 4;
    config_.checkpoint_period = 1;
    config_.epoch_duration_ms = 100;
    db_ = std::make_unique<LineairDB::Database>(config_);
  }
};

TEST_F(DatabaseTest, Instantiate) {}

TEST_F(DatabaseTest, InstantiateWithConfig) {
  db_.reset(nullptr);
  LineairDB::Config conf;
  conf.checkpoint_period = 1;
  ASSERT_NO_THROW(db_ = std::make_unique<LineairDB::Database>(conf));
}
TEST_F(DatabaseTest, ExecuteTransaction) {
  int value_of_alice = 1;
  TestHelper::DoTransactions(
      db_.get(),
      {[&](LineairDB::Transaction& tx) {
         tx.Write("alice", reinterpret_cast<std::byte*>(&value_of_alice),
                  sizeof(int));
       },
       [&](LineairDB::Transaction& tx) {
         auto alice = tx.Read("alice");
         ASSERT_NE(alice.first, nullptr);
         ASSERT_EQ(value_of_alice, *reinterpret_cast<const int*>(alice.first));
         ASSERT_EQ(size_t(0), tx.Read("bob").second);
       }});
}

TEST_F(DatabaseTest, ExecuteTransactionWithTemplates) {
  int value_of_alice = 1;
  TestHelper::DoTransactions(db_.get(),
                             {[&](LineairDB::Transaction& tx) {
                                tx.Write<int>("alice", value_of_alice);
                              },
                              [&](LineairDB::Transaction& tx) {
                                auto alice = tx.Read<int>("alice");
                                ASSERT_EQ(value_of_alice, alice.value());
                                ASSERT_FALSE(tx.Read<int>("bob").has_value());
                              }});
}

TEST_F(DatabaseTest, LargeSizeBuffer) {
  constexpr size_t Size = 2048;
  LineairDB::Config conf;
  conf.checkpoint_period = 1;
  conf.max_thread = 1;
  conf.durability = LineairDB::Config::DurabilityStrategy::WAL;

  std::array<std::byte, Size> alice;

  ::testing::FLAGS_gtest_death_test_style = "threadsafe";

  TestHelper::DoTransactions(
      db_.get(),
      {[&](LineairDB::Transaction& tx) { tx.Write("alice", &alice[0], Size); },
       [&](LineairDB::Transaction& tx) {
         ASSERT_TRUE(tx.Read<decltype(alice)>("alice").has_value());
       }});
}

TEST_F(DatabaseTest, Scan) {
  int alice = 1;
  int bob = 2;
  int carol = 3;
  TestHelper::RetryTransactionUntilCommit(db_.get(), [&](auto& tx) {
    tx.template Write<decltype(alice)>("alice", alice);
    tx.template Write<decltype(bob)>("bob", bob);
    tx.template Write<decltype(carol)>("carol", carol);
  });
  TestHelper::DoTransactions(
      db_.get(), {[&](LineairDB::Transaction& tx) {
                    // Scan
                    auto count = tx.Scan<decltype(alice)>(
                        "alice", "carol", [&](auto key, auto value) {
                          if (key == "alice") {
                            EXPECT_EQ(alice, value);
                          }
                          if (key == "bob") {
                            EXPECT_EQ(bob, value);
                          }
                          if (key == "carol") {
                            EXPECT_EQ(carol, value);
                          }
                          return false;
                        });
                    if (count.has_value()) {
                      ASSERT_EQ(count.value(), size_t(3));
                    }
                  },
                  [&](LineairDB::Transaction& tx) {
                    // Cancel
                    auto count = tx.Scan<decltype(alice)>(
                        "alice", "carol", [&](auto key, auto value) {
                          if (key == "alice") {
                            EXPECT_EQ(alice, value);
                          }
                          return true;
                        });
                    if (count.has_value()) {
                      ASSERT_EQ(count.value(), size_t(1));
                    };
                  }});
}

TEST_F(DatabaseTest, SaveAsString) {
  TestHelper::DoTransactions(db_.get(),
                             {[&](LineairDB::Transaction& tx) {
                                tx.Write<std::string_view>("alice", "value");
                              },
                              [&](LineairDB::Transaction& tx) {
                                auto alice = tx.Read<std::string_view>("alice");
                                ASSERT_TRUE(alice.has_value());
                                ASSERT_TRUE(alice.value() == "value");
                              }});
}

TEST_F(DatabaseTest, DeleteRemovesKeyAcrossTransactions) {
  int value_of_alice = 123;
  TestHelper::DoTransactions(db_.get(),
                             {[&](LineairDB::Transaction& tx) {
                                tx.Write<int>("alice", value_of_alice);
                              },
                              [&](LineairDB::Transaction& tx) {
                                auto alice = tx.Read<int>("alice");
                                ASSERT_TRUE(alice.has_value());
                                ASSERT_EQ(value_of_alice, alice.value());
                                tx.Delete("alice");
                              },
                              [&](LineairDB::Transaction& tx) {
                                auto alice = tx.Read<int>("alice");
                                ASSERT_FALSE(alice.has_value());
                              }});
}

TEST_F(DatabaseTest, UserAbort) {
  TestHelper::DoTransactions(db_.get(),
                             {[&](LineairDB::Transaction& tx) {
                                int value_of_alice = 1;
                                tx.Write<int>("alice", value_of_alice);
                                tx.Abort();
                              },
                              [&](LineairDB::Transaction& tx) {
                                auto alice = tx.Read<int>("alice");
                                ASSERT_FALSE(alice.has_value());  // Opacity
                                tx.Abort();
                              }});
}

TEST_F(DatabaseTest, ReadYourOwnWrites) {
  int value_of_alice = 1;
  TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                               tx.Write<int>("alice", value_of_alice);
                               auto alice = tx.Read<int>("alice");
                               ASSERT_EQ(value_of_alice, alice.value());
                             }});
}

TEST_F(DatabaseTest, ThreadSafetyInsertions) {
  TransactionProcedure insertTenTimes([](LineairDB::Transaction& tx) {
    int value = 0xBEEF;
    for (size_t idx = 0; idx <= 10; idx++) {
      tx.Write<int>("alice" + std::to_string(idx), value);
    }
  });

  ASSERT_NO_THROW({
    TestHelper::DoTransactionsOnMultiThreads(
        db_.get(),
        {insertTenTimes, insertTenTimes, insertTenTimes, insertTenTimes});
  });
  db_->Fence();

  TestHelper::DoTransactions(
      db_.get(), {[](LineairDB::Transaction& tx) {
        for (size_t idx = 0; idx <= 10; idx++) {
          auto alice = tx.Read<int>("alice" + std::to_string(idx));
          ASSERT_TRUE(alice.has_value());
          auto current_value = alice.value();
          ASSERT_EQ(0xBEEF, current_value);
        }
      }});
}

TEST_F(DatabaseTest, NoConfigTransaction) {
  // NOTE: this test will take default 5 seconds for checkpointing
  db_.reset(nullptr);
  db_ = std::make_unique<LineairDB::Database>();
  int value_of_alice = 1;
  TestHelper::DoTransactions(
      db_.get(),
      {[&](LineairDB::Transaction& tx) {
         tx.Write("alice", reinterpret_cast<std::byte*>(&value_of_alice),
                  sizeof(int));
       },
       [&](LineairDB::Transaction& tx) {
         auto alice = tx.Read("alice");
         ASSERT_NE(alice.first, nullptr);
         ASSERT_EQ(value_of_alice, *reinterpret_cast<const int*>(alice.first));
         ASSERT_EQ(size_t(0), tx.Read("bob").second);
       }});
}

TEST_F(DatabaseTest, FenceReturnsWhileAnotherThreadKeepsSubmitting) {
  // Fence() waits for what was submitted before it, not for what another
  // thread submits meanwhile. (Its counts had to be seen balanced, which
  // under a steady load of committing transactions is never.)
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

  std::atomic<bool> mine{false};
  db_->ExecuteTransaction(
      [](LineairDB::Transaction& tx) { tx.Write<int>("mine", 1); },
      [&](auto status) {
        if (status == LineairDB::TxStatus::Committed) mine.store(true);
      });
  std::atomic<bool> fenced{false};
  bool mine_at_fence = false;
  std::thread fencer([&]() {
    db_->Fence();
    mine_at_fence = mine.load();
    fenced.store(true);
  });
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!fenced.load() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const bool fenced_during_load = fenced.load();
  stop.store(true);
  load.join();
  fencer.join();
  ASSERT_TRUE(fenced_during_load);
  ASSERT_TRUE(mine_at_fence);
}

TEST_F(DatabaseTest, WaitForCheckpointReturnsWhenNoCheckpointIsTaken) {
  // Under None and WAL no checkpoint is taken: WaitForCheckpoint() returns
  // at once. (It waited forever for the completed checkpoint's epoch to
  // change.)
  for (const auto durability : {LineairDB::Config::DurabilityStrategy::None,
                                LineairDB::Config::DurabilityStrategy::WAL}) {
    db_.reset();
    std::filesystem::remove_all(config_.work_dir);
    config_.durability = durability;
    db_ = std::make_unique<LineairDB::Database>(config_);
    TestHelper::DoTransactions(
        db_.get(), {[](LineairDB::Transaction& tx) { tx.Write<int>("k", 1); }});

    std::atomic<bool> returned{false};
    std::thread waiter([&]() {
      db_->WaitForCheckpoint();
      returned.store(true);
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!returned.load() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (!returned.load()) {
      // The waiter cannot be joined, nor the database destroyed under it.
      std::fprintf(stderr, "WaitForCheckpoint() did not return\n");
      std::fflush(stderr);
      std::_Exit(EXIT_FAILURE);
    }
    waiter.join();
  }
}

TEST_F(DatabaseTest, CallbacksRunWhileThePoolIsSaturated) {
  // With every pool thread always finding a transaction to run, the jobs
  // that flush the logs and run the callbacks still run. (They ran only when
  // a thread's own queue of transactions looked empty: under the WAL the
  // durable epoch fell behind, and few callbacks ran until the load
  // stopped.)
  db_.reset(nullptr);
  std::filesystem::remove_all(config_.work_dir);
  LineairDB::Config config;
  config.max_thread = 2;
  config.enable_recovery = false;
  config.durability = LineairDB::Config::DurabilityStrategy::WAL;
  db_ = std::make_unique<LineairDB::Database>(config);

  std::atomic<int> in_flight{0};
  std::atomic<uint64_t> done{0}, callbacks{0};
  std::atomic<bool> stop{false};
  std::thread client([&]() {
    for (uint64_t n = 0; !stop.load();) {
      if (in_flight.load() >= 64) {
        std::this_thread::yield();
        continue;
      }
      in_flight++;
      db_->ExecuteTransaction(
          [&, n](LineairDB::Transaction& tx) {
            tx.Write<uint64_t>("s" + std::to_string(n % 64), n);
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            done++;
            in_flight--;
          },
          [&](auto) { callbacks++; });
      n++;
    }
  });
  std::this_thread::sleep_for(std::chrono::seconds(2));
  const uint64_t done_during_load = done.load();
  const uint64_t callbacks_during_load = callbacks.load();
  stop.store(true);
  client.join();
  db_->Fence();
  ASSERT_GT(done_during_load, 0u);
  ASSERT_GE(callbacks_during_load * 2, done_during_load);
}
