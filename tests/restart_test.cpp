// WAL across more than one restart. Each run is a process of its own, as a
// real restart is: LineairDB numbers its thread log files per process, so
// restarting a Database within one process writes to other files and does
// not show what a restart does.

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

const std::array<std::string, 3> RestartProtocols{"Silo", "SiloNWR", "2PL"};
INSTANTIATE_TEST_SUITE_P(
    ForEachProtocol, RestartTest,
    ::testing::Values(LineairDB::Config::ConcurrencyControl::Silo,
                      LineairDB::Config::ConcurrencyControl::SiloNWR,
                      LineairDB::Config::ConcurrencyControl::TwoPhaseLocking),
    [](const testing::TestParamInfo<LineairDB::Config::ConcurrencyControl>&
           param) { return RestartProtocols[param.index]; });
