#include <lineairdb/config.h>
#include <lineairdb/database.h>
#include <lineairdb/transaction.h>
#include <lineairdb/tx_status.h>

#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include "../test_helper.hpp"
#include "gtest/gtest.h"

class PrecisionLockingIndexTest : public ::testing::Test {
 protected:
  LineairDB::Config config_;
  std::unique_ptr<LineairDB::Database> db_;
  virtual void SetUp() {
    config_.enable_recovery = false;
    config_.durability = LineairDB::Config::DurabilityStrategy::None;
    db_ = std::make_unique<LineairDB::Database>(config_);
  }
};

TEST_F(PrecisionLockingIndexTest, InsertAndScanConflictWithinSameTransaction) {
  db_->CreateTable("users");
  auto& tx = db_->BeginTransaction();
  tx.SetTable("users");

  constexpr int erin = 4;
  tx.Write<int>("erin", erin);

  tx.Scan("erin", std::nullopt, [&](auto, auto) { return false; });
  const bool committed = db_->EndTransaction(tx, [](auto status) {
    ASSERT_EQ(status, LineairDB::TxStatus::Committed);
  });
  ASSERT_TRUE(committed);
}

TEST_F(PrecisionLockingIndexTest, InsertAfterFailedInsertDueToScan) {
  /**
   * Test scenario: Insert can succeed even after a previous Insert failed due
   * to concurrent Scan (phantom avoidance). This verifies that the insertion
   * failure does not permanently prevent future insertions.
   *
   * 1. Thread A: Scan that creates a predicate
   * 2. Thread B: Insert fails because it conflicts with Thread A's Scan
   * 3. -- Fence --
   * 4. Thread C: Insert should succeed
   *
   */
  const std::string test_key = "concurrent_insert_test_key";
  std::atomic<bool> scan_started(false);
  std::atomic<bool> first_insert_completed(false);
  std::atomic<bool> first_insert_succeeded(false);
  std::atomic<bool> second_insert_succeeded(false);

  // Thread 1: Perform a scan that may conflict with Insert
  std::thread scan_thread([&]() {
    scan_started.store(true);

    auto& tx = db_->BeginTransaction();
    tx.Scan<int>(test_key, std::nullopt,
                 [](std::string_view, int) { return false; });

    while (!first_insert_completed.load()) {
      std::this_thread::yield();
    }
    db_->EndTransaction(tx, [](auto) {});
  });

  // Thread 2: Try to insert while scan is active (may fail due to phantom
  // avoidance)
  std::thread first_insert_thread([&]() {
    // Wait for scan to start
    while (!scan_started.load()) {
      std::this_thread::yield();
    }

    auto& tx = db_->BeginTransaction();
    tx.Insert<int>(test_key, 100);
    db_->EndTransaction(tx, [&](auto status) {
      first_insert_completed.store(true);
      if (status == LineairDB::TxStatus::Committed) {
        first_insert_succeeded.store(true);
      }
    });
  });

  // 3. Fence
  first_insert_thread.join();
  scan_thread.join();
  db_->Fence();

  // Thread 3: Insert should now succeed, regardless of whether the first Insert
  // failed
  std::thread second_insert_thread([&]() {
    auto& tx = db_->BeginTransaction();
    tx.Insert<int>(test_key, 200);
    db_->EndTransaction(tx, [&](auto status) {
      if (status == LineairDB::TxStatus::Committed) {
        second_insert_succeeded.store(true);
      }
    });
    db_->Fence();
  });

  second_insert_thread.join();

  // Verify that at least one Insert succeeded (first or second)
  ASSERT_TRUE(first_insert_succeeded.load() || second_insert_succeeded.load())
      << "At least one Insert should have succeeded. "
      << "first_succeeded=" << first_insert_succeeded.load()
      << ", second_succeeded=" << second_insert_succeeded.load();

  // Verify the entry is accessible
  {
    auto& tx = db_->BeginTransaction();
    auto result = tx.Read<int>(test_key);
    ASSERT_TRUE(result.has_value())
        << "Entry should be readable after Insert operations";
    db_->EndTransaction(tx, [](auto status) {
      ASSERT_EQ(status, LineairDB::TxStatus::Committed);
    });
  }

  // Verify the entry can be found in Scan
  {
    bool found_in_scan = false;
    auto& tx = db_->BeginTransaction();
    tx.Scan<int>(test_key, std::nullopt, [&](std::string_view key, int) {
      if (key == test_key) {
        found_in_scan = true;
      }
      return false;
    });
    db_->EndTransaction(tx, [](auto status) {
      ASSERT_EQ(status, LineairDB::TxStatus::Committed);
    });

    ASSERT_TRUE(found_in_scan)
        << "Entry should be found in Scan, proving it's properly indexed";
  }
}

// Regression test: Fence() must not underflow at DB startup.
//
// Background:
//   latest_callbacked_epoch_ is initialized to 1. At startup with a low
//   global epoch, the Fence() spin-wait:
//
//     while (latest_callbacked_epoch_.load() < current_epoch) { ... }
//
//   could underflow if current_epoch were computed as 0 (unsigned wrap),
//   causing an infinite spin. This test verifies the guard condition works.
//
// Note:
//   This test uses the default epoch duration (40ms) so that Sync() — which
//   needs 2 epoch advances — completes quickly (~80ms). An artificially long
//   epoch (e.g. 10000ms) would cause Fence() and destructor Sync() to take
//   tens of seconds, leading to parallel CI timeouts.
TEST_F(PrecisionLockingIndexTest, FenceAtStartupDoesNotUnderflow) {
  db_.reset(nullptr);
  LineairDB::Config config;
  config.enable_recovery = false;
  config.durability = LineairDB::Config::DurabilityStrategy::None;
  auto db = std::make_unique<LineairDB::Database>(config);

  // Verification: Verify that calling Fence() at startup under low epoch
  // does not underflow and hang.
  db->Fence();
}

TEST_F(PrecisionLockingIndexTest, ConcurrentInsertMustAbortDuringScan) {
  db_.reset(nullptr);
  LineairDB::Config config;
  config.enable_recovery = false;
  config.durability = LineairDB::Config::DurabilityStrategy::None;
  config.epoch_duration_ms =
      2000;  // 2 seconds is enough to keep operations in the same epoch
  auto db = std::make_unique<LineairDB::Database>(config);

  db->CreateTable("users");
  const std::string test_key = "concurrent_insert_test_key";
  std::atomic<bool> scan_started(false);
  std::atomic<bool> insert_completed(false);
  std::atomic<bool> insert_succeeded(false);

  std::thread scan_thread([&]() {
    auto& tx = db->BeginTransaction();
    tx.SetTable("users");
    tx.Scan<int>(test_key, std::nullopt,
                 [](std::string_view, int) { return false; });
    scan_started.store(true);

    while (!insert_completed.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    db->EndTransaction(tx, [](auto) {});
  });

  std::thread insert_thread([&]() {
    while (!scan_started.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    auto& tx = db->BeginTransaction();
    tx.SetTable("users");
    tx.Insert<int>(test_key, 100);
    db->EndTransaction(tx, [&](auto status) {
      if (status == LineairDB::TxStatus::Committed) {
        insert_succeeded.store(true);
      }
      insert_completed.store(true);
    });
  });

  insert_thread.join();
  scan_thread.join();

  EXPECT_FALSE(insert_succeeded.load())
      << "The insert transaction should have aborted due to the concurrent "
         "scan predicate";
}
TEST_F(PrecisionLockingIndexTest, WriteOfNewKeyMustNotCommitAPhantom) {
  // T1 scans an empty range and then writes x; T2 reads x (absent) and
  // writes a new key inside T1's range with Write() (an upsert). If both
  // commit, T1 must precede T2 (its scan missed m5) and T2 must precede T1
  // (it read x as absent): no serial order. One of them must abort, as it
  // does when T2 uses Insert().
  std::atomic<int> phase{0};
  bool t1_committed = false;
  bool t2_committed = false;
  std::thread t1([&] {
    auto& tx = db_->BeginTransaction();
    tx.Scan<int>("m0", "m9", [](std::string_view, int) { return false; });
    phase.store(1);
    while (phase.load() != 2) std::this_thread::yield();
    tx.Write<int>("x", 1);
    t1_committed = db_->EndTransaction(tx, [](auto) {});
  });
  std::thread t2([&] {
    while (phase.load() != 1) std::this_thread::yield();
    auto& tx = db_->BeginTransaction();
    tx.Read<int>("x");
    tx.Write<int>("m5", 5);
    t2_committed = db_->EndTransaction(tx, [](auto) {});
    phase.store(2);
  });
  t1.join();
  t2.join();
  ASSERT_FALSE(t1_committed && t2_committed);
}

TEST_F(PrecisionLockingIndexTest, ScanAfterAnInsertionOnTheSameThread) {
  // Two handler transactions in a row on one thread. The second must not
  // take the first's pending insertion for its own: its scan either sees b
  // or fails (a phantom check), but never misses b and commits.
  for (int round = 0; round < 20; round++) {
    const std::string b = "b" + std::to_string(round);
    {
      auto& tx = db_->BeginTransaction();
      tx.Insert<int>(b, 1);
      ASSERT_TRUE(db_->EndTransaction(tx, [](auto) {}));
    }
    bool seen = false;
    auto& tx = db_->BeginTransaction();
    auto count = tx.Scan<int>("a", "c", [&](std::string_view key, int) {
      if (key == b) seen = true;
      return false;
    });
    const bool committed = db_->EndTransaction(tx, [](auto) {});
    if (count.has_value() && committed) {
      ASSERT_TRUE(seen) << b << " committed before the scan began";
    }
    // Let this round's scan predicate expire before the next insertion.
    db_->Fence();
  }
}
