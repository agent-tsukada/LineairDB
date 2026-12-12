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

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "../test_helper.hpp"
#include "gtest/gtest.h"
#include "util/logger.hpp"

class ConcurrencyControlTest
    : public ::testing::TestWithParam<LineairDB::Config::ConcurrencyControl> {
 protected:
  LineairDB::Config config_;
  std::unique_ptr<LineairDB::Database> db_;
  virtual void SetUp() {
    config_.concurrency_control_protocol = ConcurrencyControlTest::GetParam();
    config_.enable_recovery = false;
    config_.durability = LineairDB::Config::DurabilityStrategy::None;
    // NOTE: The testcase AvoidingReadOnlyAnomaly requires to be executed on 3
    // threads in parallel.
    if (config_.max_thread < 3) {
      config_.max_thread = 4;
    }
    db_ = std::make_unique<LineairDB::Database>(config_);
  }
  virtual void TearDown() { std::filesystem::remove_all(config_.work_dir); }
};

const std::array<std::string, 2> Protocols{"Silo", "2PL"};
INSTANTIATE_TEST_SUITE_P(
    ForEachProtocol, ConcurrencyControlTest,
    ::testing::Values(LineairDB::Config::ConcurrencyControl::Silo,
                      LineairDB::Config::ConcurrencyControl::TwoPhaseLocking),
    [](const testing::TestParamInfo<LineairDB::Config::ConcurrencyControl>&
           param) { return Protocols[param.index]; });

TEST_P(ConcurrencyControlTest, Instantiate) {}

TEST_P(ConcurrencyControlTest, IncrementOnMultiThreads) {
  int initial_value = 1;
  TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                               tx.Write<int>("alice", initial_value);
                             }});
  db_->Fence();

  TransactionProcedure increment([](LineairDB::Transaction& tx) {
    auto alice = tx.Read<int>("alice");
    if (!alice.has_value()) return tx.Abort();
    int current_value = alice.value();
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    current_value++;
    tx.Write<int>("alice", current_value);
  });

  int committed_count = TestHelper::DoTransactionsOnMultiThreads(
      db_.get(), {increment, increment, increment, increment});
  db_->Fence();

  TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                               auto alice = tx.Read<int>("alice");
                               ASSERT_TRUE(alice.has_value());
                               auto expected_value =
                                   initial_value + committed_count;
                               auto current_value = alice.value();
                               ASSERT_EQ(expected_value, current_value);
                             }});
}

TEST_P(ConcurrencyControlTest, AvoidingDeadLock) {
  TransactionProcedure readX_writeY([](LineairDB::Transaction& tx) {
    tx.Read<int>("x");
    tx.Write<int>("y", 0xDEADBEEF);
  });
  TransactionProcedure readY_writeX([](LineairDB::Transaction& tx) {
    tx.Read<int>("y");
    tx.Write<int>("x", 0xDEADBEEF);
  });

  TestHelper::DoTransactionsOnMultiThreads(
      db_.get(), {readX_writeY, readX_writeY, readY_writeX, readY_writeX});
}

TEST_P(ConcurrencyControlTest, AvoidingDirtyReadAnomaly) {
  TransactionProcedure insertTenTimes([](LineairDB::Transaction& tx) {
    int value = 0xBEEF;
    for (size_t idx = 0; idx <= 10; idx++) {
      tx.Write<int>("alice" + std::to_string(idx), value);
    }
    tx.Abort();
  });

  TransactionProcedure readTenTimes([](LineairDB::Transaction& tx) {
    for (size_t idx = 0; idx <= 10; idx++) {
      auto result = tx.Read<int>("alice" + std::to_string(idx));
      ASSERT_FALSE(result.has_value());
    }
  });
  ASSERT_NO_THROW({
    TestHelper::DoTransactionsOnMultiThreads(
        db_.get(),
        {insertTenTimes, insertTenTimes, readTenTimes, readTenTimes});
  });
}

TEST_P(ConcurrencyControlTest, RepeatableRead) {
  TransactionProcedure updateTenTimes([](LineairDB::Transaction& tx) {
    int value = 0xBEEF;
    for (size_t idx = 0; idx <= 10; idx++) {
      tx.Write<int>("alice", value + idx);
    }
  });
  TransactionProcedure repeatableRead([](LineairDB::Transaction& tx) {
    auto first_result = tx.Read<int>("alice");
    if (first_result.has_value()) {
      auto first_value = first_result.value();
      for (size_t idx = 0; idx <= 10; idx++) {
        auto result = tx.Read<int>("alice");
        if (!result.has_value()) return tx.Abort();
        ASSERT_EQ(result.value(), first_value);
      }
    }
  });
  ASSERT_NO_THROW({
    TestHelper::DoTransactionsOnMultiThreads(
        db_.get(),
        {updateTenTimes, updateTenTimes, repeatableRead, repeatableRead});
  });
}

TEST_P(ConcurrencyControlTest, ConcurrentDeleteAndRead) {
  constexpr size_t kMaxRetry = 100;
  size_t retry = 0;
  bool alice_deleted = false;

  TransactionProcedure deleter([](LineairDB::Transaction& tx) {
    auto alice = tx.Read<int>("alice");
    if (!alice.has_value()) return tx.Abort();
    tx.Delete("alice");
  });

  TransactionProcedure reader([](LineairDB::Transaction& tx) {
    [[maybe_unused]] auto alice = tx.Read<int>("alice");
  });

  while (!alice_deleted && retry <= kMaxRetry) {
    /** initialize **/
    int initial_value = 1;
    TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                                 tx.Write<int>("alice", initial_value);
                               }});
    db_->Fence();

    ASSERT_NO_THROW({
      TestHelper::DoTransactionsOnMultiThreads(
          db_.get(), {deleter, deleter, reader, reader});
    });
    db_->Fence();

    /** validation **/
    TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                                 auto alice = tx.Read<int>("alice");
                                 alice_deleted = !alice.has_value();
                               }});
    if (!alice_deleted) {
      SPDLOG_DEBUG(
          "ConcurrentDeleteAndRead: alice still visible after attempt #{0}. "
          "Retrying...",
          retry + 1);
      retry++;
    }
  }

  ASSERT_TRUE(alice_deleted)
      << "alice still existed after " << kMaxRetry << " retries.";
}

TEST_P(ConcurrencyControlTest, UpdateRacingCommittedDelete) {
  // A updates alice; before A commits, B deletes alice and commits. A must
  // not then commit and bring alice back: the outcome must be that of a
  // serial order (A then B: alice absent; A alone: 2; B alone: absent).
  TestHelper::DoTransactions(db_.get(), {[](LineairDB::Transaction& tx) {
                               tx.Write<int>("alice", 1);
                             }});
  db_->Fence();
  // Let the range index apply the write before the delete looks for it.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  std::promise<void> updated, deleted;
  auto updated_future = updated.get_future();
  auto deleted_future = deleted.get_future();
  bool a_committed = false;
  std::thread a([&]() {
    auto& tx = db_->BeginTransaction();
    tx.Update<int>("alice", 2);
    updated.set_value();
    deleted_future.wait();
    a_committed = db_->EndTransaction(tx, [](auto) {});
  });
  updated_future.wait();
  bool b_committed;
  {
    auto& tx = db_->BeginTransaction();
    tx.Delete("alice");
    b_committed = db_->EndTransaction(tx, [](auto) {});
  }
  deleted.set_value();
  a.join();
  db_->Fence();

  std::optional<int> alice;
  TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                               auto result = tx.Read<int>("alice");
                               if (result.has_value()) alice = result.value();
                             }});
  if (a_committed && !b_committed) {
    ASSERT_TRUE(alice.has_value());
    ASSERT_EQ(alice.value(), 2);
  } else if (b_committed) {
    // B alone, or A then B (A's write before B's delete).
    ASSERT_FALSE(alice.has_value());
  }
}

TEST_P(ConcurrencyControlTest, BlindWriteAfterAnAbortedWriterIsKept) {
  // P reads z; Q overwrites z and commits; P writes w without reading it and
  // fails its validation. T then writes w without reading it, in the same
  // epoch, and commits. Nothing that committed wrote w after T, so w must be
  // T's value. (SiloNWR left the aborted P recorded as the epoch's first
  // writer of w and dropped T's write as if P had overwritten it.)
  TestHelper::DoTransactions(db_.get(), {[](LineairDB::Transaction& tx) {
                               tx.Write<int>("w", 0);
                               tx.Write<int>("z", 0);
                             }});
  db_->Fence();
  // Let the epoch of these writes pass, so that P's write is the first of w
  // in its epoch.
  std::this_thread::sleep_for(std::chrono::milliseconds(150));

  {
    auto& p = db_->BeginTransaction();
    p.Read<int>("z");
    std::thread q([&]() {
      auto& tx = db_->BeginTransaction();
      tx.Write<int>("z", 7);
      db_->EndTransaction(tx, [](auto) {});
    });
    q.join();
    p.Write<int>("w", 1);
    db_->EndTransaction(p, [](auto) {});
  }
  bool t_committed;
  {
    auto& t = db_->BeginTransaction();
    t.Write<int>("w", 3);
    t_committed = db_->EndTransaction(t, [](auto) {});
  }
  db_->Fence();

  std::optional<int> w;
  TestHelper::DoTransactions(
      db_.get(), {[&](LineairDB::Transaction& tx) { w = tx.Read<int>("w"); }});
  // T began after P had ended, so T comes after P whatever P's outcome.
  if (t_committed) {
    ASSERT_TRUE(w.has_value());
    ASSERT_EQ(w.value(), 3);
  }
}

TEST_P(ConcurrencyControlTest, BlindWritesAfterAReaderOfTheOldAndTheNew) {
  // One after another on one thread, most likely in one epoch:
  //   T1: Write(x, 1)                  (and Write(v, 1) in the second round)
  //   TR: Read(y) -> 0, Read(x) -> 1   (Read(v) -> 1 in the second round)
  //   T3: Write(y, 3)
  //   T2: Write(x, 2), Write(y, 2)
  // If all commit with TR's reads as shown, x = 1 and y = 3 afterwards (T2's
  // writes dropped) has no serial order: x = 1 puts T2 before T1; TR read
  // T1's write, so T1 is before TR; TR read y = 0 although T2 wrote y, so TR
  // is before T2. (SiloNWR committed both rounds.)
  for (const bool through_v : {false, true}) {
    const std::string n = through_v ? "2" : "1";
    const std::string x = "x" + n, y = "y" + n, v = "v" + n;
    TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                                 for (const auto& k : {x, y, v}) {
                                   tx.Write<int>(k, 0);
                                 }
                               }});
    db_->Fence();
    // Let the epoch of these writes pass.
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    std::optional<int> read_y, read_second;
    {
      auto& tx = db_->BeginTransaction();
      tx.Write<int>(x, 1);
      if (through_v) tx.Write<int>(v, 1);
      db_->EndTransaction(tx, [](auto) {});
    }
    {
      auto& tx = db_->BeginTransaction();
      read_y = tx.Read<int>(y);
      read_second = tx.Read<int>(through_v ? v : x);
      db_->EndTransaction(tx, [](auto) {});
    }
    {
      auto& tx = db_->BeginTransaction();
      tx.Write<int>(y, 3);
      db_->EndTransaction(tx, [](auto) {});
    }
    {
      auto& tx = db_->BeginTransaction();
      tx.Write<int>(x, 2);
      tx.Write<int>(y, 2);
      db_->EndTransaction(tx, [](auto) {});
    }
    db_->Fence();
    std::optional<int> final_x, final_y;
    TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                                 final_x = tx.Read<int>(x);
                                 final_y = tx.Read<int>(y);
                               }});
    const bool reads_old_and_new = read_y == 0 && read_second == 1;
    const bool writes_dropped = final_x == 1 && final_y == 3;
    ASSERT_FALSE(reads_old_and_new && writes_dropped)
        << (through_v ? "through v" : "through x");
  }
}

TEST_P(ConcurrencyControlTest, ScanThenWriteOfANewKeyInTheRange) {
  // S scans [a, z] and finds nothing, then writes m (a key never present);
  // before S commits, W writes m and commits. If both commit, no serial
  // order explains the outcome: m ends with S's value, which puts S after W,
  // and then S's scan should have seen W's m. (S's own write registered m,
  // and W's write, finding m registered, was not checked against S's scan.)
  constexpr int Rounds = 10;
  for (int i = 0; i < Rounds; i++) {
    const std::string p = "scan" + std::to_string(i);
    const std::string a = p + "a", m = p + "m", z = p + "z";
    auto& s = db_->BeginTransaction();
    size_t rows = 0;
    s.Scan(a, z,
           [&](std::string_view, const std::pair<const void*, const size_t>) {
             rows++;
             return false;
           });
    s.Write<int>(m, 1);
    bool w_committed = false;
    std::thread w([&]() {
      auto& tx = db_->BeginTransaction();
      tx.Write<int>(m, 2);
      w_committed = db_->EndTransaction(tx, [](auto) {});
    });
    w.join();
    const bool s_committed = db_->EndTransaction(s, [](auto) {});
    db_->Fence();
    std::optional<int> final_m;
    TestHelper::DoTransactions(db_.get(), {[&](LineairDB::Transaction& tx) {
                                 final_m = tx.Read<int>(m);
                               }});
    ASSERT_FALSE(s_committed && w_committed && rows == 0 && final_m == 1);
  }
}

TEST_P(ConcurrencyControlTest, ScanReturnsNulloptWhenItsLastReadAborts) {
  // Under 2PL the read of the last key of the range fails on the lock that
  // another transaction holds, and the scanning transaction aborts. Scan()
  // returned the count of the keys before it, not std::nullopt.
  TestHelper::DoTransactions(db_.get(), {[](LineairDB::Transaction& tx) {
                               tx.Write<int>("last_a", 1);
                               tx.Write<int>("last_b", 2);
                             }});
  db_->Fence();
  std::atomic<bool> locked{false};
  std::atomic<bool> release{false};
  std::thread holder([&]() {
    auto& tx = db_->BeginTransaction();
    tx.Write<int>("last_b", 3);  // under 2PL, takes last_b's lock
    locked.store(true);
    while (!release.load()) std::this_thread::yield();
    db_->EndTransaction(tx, [](auto) {});
  });
  while (!locked.load()) std::this_thread::yield();
  auto& s = db_->BeginTransaction();
  const auto rows =
      s.Scan("last_a", "last_b",
             [](std::string_view, const std::pair<const void*, const size_t>) {
               return false;
             });
  const bool aborted = s.IsAborted();
  db_->EndTransaction(s, [](auto) {});
  release.store(true);
  holder.join();
  if (GetParam() == LineairDB::Config::ConcurrencyControl::TwoPhaseLocking) {
    ASSERT_TRUE(aborted);
  }
  if (aborted) {
    ASSERT_EQ(rows, std::nullopt);
  } else {
    ASSERT_EQ(rows, std::optional<size_t>(2));
  }
}

TEST_P(ConcurrencyControlTest, ScanByAnAbortedTransactionReturnsNullopt) {
  // An aborted transaction's Scan() of a range without keys returned 0, and
  // left its range in the index, so that an insertion into the range by
  // another transaction aborted.
  auto& tx = db_->BeginTransaction();
  tx.Abort();
  const auto rows =
      tx.Scan("aborted_a", "aborted_z",
              [](std::string_view, const std::pair<const void*, const size_t>) {
                return false;
              });
  db_->EndTransaction(tx, [](auto) {});
  ASSERT_EQ(rows, std::nullopt);

  bool inserted = false;
  std::thread other([&]() {
    auto& in = db_->BeginTransaction();
    in.Insert<int>("aborted_m", 1);
    inserted = db_->EndTransaction(in, [](auto) {});
  });
  other.join();
  ASSERT_TRUE(inserted);
}

TEST_P(ConcurrencyControlTest, ReadInOneTableThenWriteTheSameKeyInAnother) {
  // The same key in two tables is two items. Reading it in one table and
  // then writing it in the other, with no other transaction running, must
  // commit (2PL took the write for a read-modify-write of the item read and
  // tried to upgrade a lock it did not hold).
  ASSERT_TRUE(db_->CreateTable("t1"));
  ASSERT_TRUE(db_->CreateTable("t2"));
  db_->Fence();
  auto& tx = db_->BeginTransaction();
  ASSERT_TRUE(tx.SetTable("t1"));
  tx.Read<int>("k");
  ASSERT_TRUE(tx.SetTable("t2"));
  tx.Write<int>("k", 1);
  ASSERT_TRUE(db_->EndTransaction(tx, [](auto) {}));
}

TEST_P(ConcurrencyControlTest, ReadersOfAValueThatChangesSize) {
  // Writers replace a value by one of another size while readers read it.
  // A reader must never see a mix of the two, and (under AddressSanitizer)
  // must never read memory the writer has freed: Silo's optimistic read
  // copies the value while a writer may be installing a new one.
  const std::string small(8, 'a');
  const std::string large(4096, 'b');
  auto write = [&](const std::string& v) {
    return [&, v](LineairDB::Transaction& tx) {
      tx.Write("k", reinterpret_cast<const std::byte*>(v.data()), v.size());
    };
  };
  TestHelper::DoTransactions(db_.get(), {write(small)});
  db_->Fence();

  std::atomic<bool> stop{false};
  std::atomic<size_t> torn{0};
  std::vector<std::thread> threads;
  for (int w = 0; w < 2; w++) {
    threads.emplace_back([&, w]() {
      for (int i = 0; !stop.load(); i++) {
        auto& tx = db_->BeginTransaction();
        const auto& v = (i + w) % 2 == 0 ? large : small;
        tx.Write("k", reinterpret_cast<const std::byte*>(v.data()), v.size());
        db_->EndTransaction(tx, [](auto) {});
      }
    });
  }
  for (int r = 0; r < 2; r++) {
    threads.emplace_back([&]() {
      while (!stop.load()) {
        auto& tx = db_->BeginTransaction();
        auto [bytes, size] = tx.Read("k");
        std::string seen;
        if (bytes != nullptr) {
          seen.assign(reinterpret_cast<const char*>(bytes), size);
        }
        if (db_->EndTransaction(tx, [](auto) {}) && seen != small &&
            seen != large) {
          torn++;
        }
      }
    });
  }
  std::this_thread::sleep_for(std::chrono::seconds(1));
  stop = true;
  for (auto& t : threads) t.join();
  ASSERT_EQ(0u, torn.load());
}

TEST_P(ConcurrencyControlTest, AvoidingWriteSkewAnomaly) {
  /** initialize **/
  TestHelper::DoTransactions(db_.get(), {[](LineairDB::Transaction& tx) {
                               tx.Write<int>("alice", 0);
                               tx.Write<int>("bob", 1);
                             }});

  TransactionProcedure readAliceWriteBob([](LineairDB::Transaction& tx) {
    auto result = tx.Read<int>("alice");
    if (!result.has_value()) return tx.Abort();
    tx.Write<int>("bob", result.value() += 1);
  });
  TransactionProcedure readBobWriteAlice([](LineairDB::Transaction& tx) {
    auto result = tx.Read<int>("bob");
    if (!result.has_value()) return tx.Abort();
    tx.Write<int>("alice", result.value() += 1);
  });

  TestHelper::DoTransactionsOnMultiThreads(
      db_.get(), {readAliceWriteBob, readAliceWriteBob, readAliceWriteBob,
                  readAliceWriteBob, readBobWriteAlice, readBobWriteAlice,
                  readBobWriteAlice, readBobWriteAlice});

  db_->Fence();

  /** validation **/
  TestHelper::DoTransactions(db_.get(), {[](LineairDB::Transaction& tx) {
                               auto alice = tx.Read<int>("alice");
                               auto bob = tx.Read<int>("bob");
                               ASSERT_TRUE(alice.has_value());
                               ASSERT_TRUE(bob.has_value());
                               ASSERT_EQ(1,
                                         std::abs(alice.value() - bob.value()));
                             }});
}

TEST_P(ConcurrencyControlTest, AvoidingReadOnlyAnomaly) {
  // Reference: Example 1.3 in
  // https://www.cse.iitb.ac.in/infolab/Data/Courses/CS632/2009/Papers/p492-fekete.pdf

  std::atomic<bool> waits(true);

  /** T1: r1(y0) w1(y1) **/
  TransactionProcedure T1([&](LineairDB::Transaction& tx) {
    auto y = tx.Read<int>("y");
    if (!y.has_value()) return tx.Abort();
    EXPECT_TRUE(y.has_value());
    EXPECT_EQ(0, y.value());

    while (waits) {
      std::this_thread::yield();
    }

    tx.Write<int>("y", 20);
  });
  /** T2: r2(x0) r2(y0) w2(x2) **/
  TransactionProcedure T2([&](LineairDB::Transaction& tx) {
    auto x = tx.Read<int>("x");
    auto y = tx.Read<int>("y");
    if (!(x.has_value() && y.has_value())) return tx.Abort();
    EXPECT_EQ(0, x.value());
    EXPECT_EQ(0, y.value());

    waits.store(false);
    std::this_thread::yield();
    tx.Write<int>("x", -11);
  });

  /** T3: r3(x0) r3(y1) **/
  std::atomic<int> x_value_read_by_t3(0);
  std::atomic<int> y_value_read_by_t3(0);
  TransactionProcedure T3([&](LineairDB::Transaction& tx) {
    while (waits) {
      std::this_thread::yield();
    }
    std::this_thread::yield();
    auto x = tx.Read<int>("x");
    auto y = tx.Read<int>("y");
    if (!(x.has_value() && y.has_value())) return tx.Abort();
    if (y.value() != 20) return tx.Abort();
    x_value_read_by_t3.store(x.value());
    y_value_read_by_t3.store(y.value());
  });

  size_t committed = 0;
  size_t retry = 0;
  while (committed != 3) {
    waits.store(true);
    /** initialize **/
    TestHelper::DoTransactions(db_.get(), {[](LineairDB::Transaction& tx) {
                                 tx.Write<int>("x", 0);
                                 tx.Write<int>("y", 0);
                               }});

    committed =
        TestHelper::DoTransactionsOnMultiThreads(db_.get(), {T1, T2, T3});
    if (committed == 3) {
      auto x = x_value_read_by_t3.load();
      auto y = y_value_read_by_t3.load();
      ASSERT_EQ(x, -11);
      ASSERT_EQ(y, 20);
    } else {
      SPDLOG_DEBUG("Only {0} transactions has committed. Retrying testcase...",
                   committed);
      retry++;
      if (100 < retry) {
        SPDLOG_WARN(
            "The testcase for the read only anomaly has finished by timeout,"
            "and it is not tested correctly.");
        break;
      }
    }
  }
}

TEST_P(ConcurrencyControlTest, Recoverability) {
  std::atomic<size_t> transaction_id(0);
  std::vector<std::pair<size_t, size_t>> committed_values;
  std::vector<std::pair<size_t, size_t>> read_values;
  std::mutex v_latch;

  /**
   * This test checks both the commit order and reads-from relationship.
   * Briefly, we check that $ci < cj$ holds for all $r_j(x_i)$.
   * Note that the commit points in LineairDB are determined by the epoch
   * framework; it is **not** the order of callbacks. Transactions belonging to
   * the same epoch are committed at the same time when the epoch becomes
   * stable, so the order of the callbacks may interleave. Here we align the
   * order of the callback queue by limiting the number of workers in the
   * thread-pool.
   * TODO: Multi-threaded testing for recoverability.
   * We need the interface to fetch the commit order correctly.
   */
  LineairDB::Config config = db_->GetConfig();
  config.max_thread = 1;
  config.epoch_duration_ms = 1;
  db_.reset(nullptr);
  db_ = std::make_unique<LineairDB::Database>(config);

  std::atomic<bool> recoverability_failure = false;
  constexpr auto UNCOMMITTED = ~0llu;
  while (transaction_id.load() < 1000) {
    auto my_tid = transaction_id.fetch_add(1);

    // writer
    db_->ExecuteTransaction(
        [&, my_tid](LineairDB::Transaction& tx) {
          tx.Write<size_t>("alice", my_tid);
          {
            std::lock_guard<std::mutex> global_latch(v_latch);
            committed_values.push_back(std::make_pair(UNCOMMITTED, my_tid));
          }
        },
        [&, my_tid](auto status) {
          if (status == LineairDB::TxStatus::Committed) {
            {
              std::lock_guard<std::mutex> global_latch(v_latch);
              for (auto& pair : committed_values) {
                if (pair.second == my_tid) {
                  pair.first = my_tid;
                  break;
                }
              }
            }
          }
        });

    // reader
    db_->ExecuteTransaction(
        [&, my_tid](auto& tx) {
          auto result = tx.template Read<size_t>("alice");
          if (result.has_value()) {
            {
              std::lock_guard<std::mutex> global_latch(v_latch);
              read_values.push_back(std::make_pair(my_tid, result.value()));
            }
          } else {
            tx.Abort();
          }
        },
        [&, my_tid](auto status) {
          if (status == LineairDB::TxStatus::Committed) {
            {
              std::lock_guard<std::mutex> global_latch(v_latch);
              size_t my_read_value = 0;
              for (auto& pair : read_values) {
                if (pair.first == my_tid) {
                  my_read_value = pair.second;
                  break;
                }
              }

              for (auto& pair : committed_values) {
                if (pair.second == my_read_value) {
                  if (pair.first == UNCOMMITTED) {
                    recoverability_failure = true;
                  }
                  break;
                }
              }
            }
          }
        });
  }
  db_->Fence();
  ASSERT_FALSE(recoverability_failure);
}