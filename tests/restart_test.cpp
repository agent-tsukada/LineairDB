// Recovery after crashes and restarts. Each run is a process of its own, as
// a real restart is: LineairDB numbers its thread log files per process, so
// restarting a Database within one process writes to other files and does
// not show what a restart does; and a crash is a process leaving by _exit,
// since destroying a Database writes a final checkpoint.

#include <lineairdb/config.h>
#include <lineairdb/database.h>
#include <lineairdb/transaction.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <optional>
#include <string>
#include <thread>

#include "gtest/gtest.h"

class RestartTest
    : public ::testing::TestWithParam<LineairDB::Config::ConcurrencyControl> {
 protected:
  LineairDB::Config config_;
  virtual void SetUp() {
    config_.work_dir = "lineairdb_logs_restart_" +
                       std::to_string(static_cast<int>(GetParam()));
    std::filesystem::remove_all(config_.work_dir);
    config_.max_thread = 4;
    config_.concurrency_control_protocol = GetParam();
    config_.durability = LineairDB::Config::DurabilityStrategy::WAL;
    config_.enable_recovery = true;
  }
  virtual void TearDown() { std::filesystem::remove_all(config_.work_dir); }

  // Runs `run` in a child process and returns its exit status (or -1).
  // The child leaves by _exit, so a Database it has not destroyed is
  // left as a crash leaves it.
  int InChild(std::function<int(void)> run) {
    std::fflush(stdout);
    std::fflush(stderr);
    pid_t pid = fork();
    if (pid == 0) _exit(run());
    int status = 0;
    if (waitpid(pid, &status, 0) != pid || !WIFEXITED(status)) return -1;
    return WEXITSTATUS(status);
  }

  static std::optional<int> ReadOnCaller(LineairDB::Database& db,
                                         const std::string& key) {
    std::optional<int> value;
    auto& tx = db.BeginTransaction();
    auto result = tx.Read<int>(key);
    if (result.has_value()) value = result.value();
    db.EndTransaction(tx, [](auto) {});
    return value;
  }

  static void WriteOnCaller(LineairDB::Database& db, const std::string& key,
                            int value) {
    auto& tx = db.BeginTransaction();
    tx.Write<int>(key, value);
    db.EndTransaction(tx, [](auto) {});
  }

  static void WaitForDurability(LineairDB::Database& db) {
    db.Fence();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
};

TEST_P(RestartTest, DurableWriteSurvivesTwoRestarts) {
  for (bool crash : {false, true}) {
    std::filesystem::remove_all(config_.work_dir);
    auto shutdown = [crash](LineairDB::Database* db) {
      if (crash) _exit(0);  // checked by the parent: status 0
      delete db;
    };
    // Run 1: k = 1, durable.
    ASSERT_EQ(0, InChild([&]() {
                auto* db = new LineairDB::Database(config_);
                WriteOnCaller(*db, "k", 1);
                WaitForDurability(*db);
                shutdown(db);
                return 0;
              }));
    // Run 2: k recovered; j = 1, durable.
    ASSERT_EQ(0, InChild([&]() {
                auto* db = new LineairDB::Database(config_);
                if (ReadOnCaller(*db, "k") != std::optional<int>(1)) _exit(2);
                WriteOnCaller(*db, "j", 1);
                WaitForDurability(*db);
                shutdown(db);
                return 0;
              }));
    // Run 3: both recovered.
    ASSERT_EQ(0, InChild([&]() {
                auto* db = new LineairDB::Database(config_);
                int status = 0;
                if (ReadOnCaller(*db, "k") != std::optional<int>(1))
                  status |= 1;
                if (ReadOnCaller(*db, "j") != std::optional<int>(1))
                  status |= 2;
                _exit(status);
                return status;
              }))
        << (crash ? "with crashes" : "with clean shutdowns");
  }
}

TEST_P(RestartTest, RecoveredStateIsKeptByTheNextRecovery) {
  // Run 1 writes z on a short-lived thread and crashes at once, most often
  // before z is durable. Whatever run 2 recovers of z, run 3 must recover
  // the same (run 2 does not write z): a write a recovery left out must not
  // come back later, and one it kept must not be lost.
  ASSERT_EQ(0, InChild([&]() {
              auto* db = new LineairDB::Database(config_);
              db->ExecuteTransaction(
                  [](LineairDB::Transaction& tx) { tx.Write<int>("base", 1); },
                  [](auto) {});
              WaitForDurability(*db);
              std::atomic<bool> done{false};
              std::thread writer([&]() {
                WriteOnCaller(*db, "z", 1);
                done = true;
              });
              while (!done.load()) std::this_thread::yield();
              _exit(0);  // crash; the writer has returned from EndTransaction
              return 0;
            }));
  // Run 2: report what was recovered; write other keys for some epochs;
  // crash.
  const int seen = InChild([&]() {
    auto* db = new LineairDB::Database(config_);
    int status = 0;
    if (ReadOnCaller(*db, "base") == std::optional<int>(1)) status |= 1;
    if (ReadOnCaller(*db, "z") == std::optional<int>(1)) status |= 2;
    const auto until =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(300);
    for (int i = 0; std::chrono::steady_clock::now() < until; i++) {
      db->ExecuteTransaction(
          [i](LineairDB::Transaction& tx) {
            tx.Write<int>("w" + std::to_string(i % 50), i);
          },
          [](auto) {});
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    WaitForDurability(*db);
    _exit(status);
    return status;
  });
  ASSERT_GE(seen, 0);
  ASSERT_TRUE(seen & 1) << "base, durable in run 1, not recovered in run 2";
  // Run 3: the same as run 2.
  const int seen_again = InChild([&]() {
    auto* db = new LineairDB::Database(config_);
    int status = 0;
    if (ReadOnCaller(*db, "base") == std::optional<int>(1)) status |= 1;
    if (ReadOnCaller(*db, "z") == std::optional<int>(1)) status |= 2;
    _exit(status);
    return status;
  });
  ASSERT_EQ(seen, seen_again)
      << "run 2 recovered base " << ((seen & 1) ? "present" : "absent")
      << ", z " << ((seen & 2) ? "present" : "absent") << "; run 3 base "
      << ((seen_again & 1) ? "present" : "absent") << ", z "
      << ((seen_again & 2) ? "present" : "absent");
}

TEST_P(RestartTest, AcknowledgedCommitSurvivesUnderCheckpointAndWAL) {
  // The default durability. A commit acknowledged (its callback reports
  // Committed) between two checkpoint rounds must survive a crash.
  config_.durability = LineairDB::Config::DurabilityStrategy::CheckpointAndWAL;
  config_.checkpoint_period = 60 * 1000;  // no round after the first
  const int acknowledged = InChild([&]() {
    auto* db = new LineairDB::Database(config_);
    // The first round starts as soon as there is a write; get it behind.
    WriteOnCaller(*db, "warmup", 1);
    db->WaitForCheckpoint();
    std::atomic<int> status{-1};
    db->ExecuteTransaction(
        [](LineairDB::Transaction& tx) { tx.Write<int>("k", 42); },
        [&](LineairDB::TxStatus s) { status = static_cast<int>(s); });
    for (int i = 0; i < 2000 && status.load() < 0; i++) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    _exit(status.load() == static_cast<int>(LineairDB::TxStatus::Committed)
              ? 1
              : 0);  // crash
    return 0;
  });
  ASSERT_EQ(1, acknowledged) << "the commit was not acknowledged within 2 s";
  ASSERT_EQ(0, InChild([&]() {
              auto* db = new LineairDB::Database(config_);
              _exit(ReadOnCaller(*db, "k") == std::optional<int>(42) ? 0 : 1);
              return 0;
            }));
}

TEST_P(RestartTest, RecoveryRestoresTheValueCommittedLast) {
  // A begins and stays open across epochs; B writes x and commits; then A
  // writes x and commits. Whatever the protocol made of it, the value after
  // a crash and recovery must be the value the database held before.
  const int before = InChild([&]() {
    auto* db = new LineairDB::Database(config_);
    std::atomic<int> phase{0};
    std::thread a([&]() {
      auto& tx = db->BeginTransaction();
      phase = 1;
      while (phase.load() != 2) std::this_thread::yield();
      tx.Write<int>("x", 1);
      db->EndTransaction(tx, [](auto) {});
    });
    while (phase.load() != 1) std::this_thread::yield();
    std::this_thread::sleep_for(std::chrono::milliseconds(150));  // epochs on
    WriteOnCaller(*db, "x", 2);
    phase = 2;
    a.join();
    WaitForDurability(*db);
    const auto x = ReadOnCaller(*db, "x");
    _exit(x.has_value() ? x.value() : 0);  // crash
    return 0;
  });
  ASSERT_TRUE(before == 1 || before == 2) << before;
  ASSERT_EQ(before, InChild([&]() {
              auto* db = new LineairDB::Database(config_);
              const auto x = ReadOnCaller(*db, "x");
              _exit(x.has_value() ? x.value() : 0);
              return 0;
            }));
}

TEST_P(RestartTest, CheckpointIsAConsistentPrefix) {
  // Checkpoints only. TB begins before a round starts; TA writes y = 5 in the
  // round's epoch; TB reads y and writes x = y. The checkpoint must not hold
  // TB's x = 5 without TA's y = 5, which TB read; and TA, if acknowledged,
  // must be in it.
  config_.durability = LineairDB::Config::DurabilityStrategy::Checkpoint;
  config_.checkpoint_period = 0;
  for (int trial = 0; trial < 3; trial++) {
    std::filesystem::remove_all(config_.work_dir);
    const int acknowledged = InChild([&]() {
      auto* db = new LineairDB::Database(config_);
      {
        auto& tx = db->BeginTransaction();
        tx.Write<int>("x", 0);
        tx.Write<int>("y", 0);
        tx.Write<int>("d", 0);
        db->EndTransaction(tx, [](auto) {});
      }
      db->WaitForCheckpoint();
      db->WaitForCheckpoint();
      std::this_thread::sleep_for(std::chrono::milliseconds(300));  // idle
      std::atomic<int> a_status{-1};
      std::atomic<bool> b_began{false}, go{false};
      std::thread b([&]() {
        auto& tx = db->BeginTransaction();
        b_began = true;
        while (!go.load()) std::this_thread::yield();
        auto y = tx.Read<int>("y");
        tx.Write<int>("x", y.has_value() ? y.value() : -2);
        db->EndTransaction(tx, [](auto) {});
      });
      while (!b_began.load()) std::this_thread::yield();
      WriteOnCaller(*db, "d", 1);  // starts a round at the next tick
      std::this_thread::sleep_for(std::chrono::milliseconds(60));
      std::thread a([&]() {
        auto& tx = db->BeginTransaction();
        tx.Write<int>("y", 5);
        db->EndTransaction(tx, [&](auto s) { a_status = static_cast<int>(s); });
      });
      a.join();
      go = true;
      b.join();
      db->WaitForCheckpoint();
      for (int i = 0; i < 60 && a_status.load() < 0; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      _exit(a_status.load() == static_cast<int>(LineairDB::TxStatus::Committed)
                ? 1
                : 0);  // crash
      return 0;
    });
    ASSERT_GE(acknowledged, 0);
    const int recovered = InChild([&]() {
      auto* db = new LineairDB::Database(config_);
      const auto x = ReadOnCaller(*db, "x");
      const auto y = ReadOnCaller(*db, "y");
      int status = 0;
      if (x == std::optional<int>(5) && y == std::optional<int>(0)) status |= 1;
      if (y == std::optional<int>(0)) status |= 2;
      _exit(status);
      return 0;
    });
    ASSERT_GE(recovered, 0);
    ASSERT_FALSE(recovered & 1)
        << "the checkpoint holds x = 5, read from y = 5, but y = 0";
    if (acknowledged == 1) {
      ASSERT_FALSE(recovered & 2) << "y = 5 was acknowledged, then lost";
    }
  }
}

const std::array<std::string, 3> RestartProtocols{"Silo", "SiloNWR", "2PL"};
INSTANTIATE_TEST_SUITE_P(
    ForEachProtocol, RestartTest,
    ::testing::Values(LineairDB::Config::ConcurrencyControl::Silo,
                      LineairDB::Config::ConcurrencyControl::SiloNWR,
                      LineairDB::Config::ConcurrencyControl::TwoPhaseLocking),
    [](const testing::TestParamInfo<LineairDB::Config::ConcurrencyControl>&
           param) { return RestartProtocols[param.index]; });
