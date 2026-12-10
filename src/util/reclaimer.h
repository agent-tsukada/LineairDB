/*
 *   Copyright (c) 2020 Nippon Telegraph and Telephone Corporation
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
#ifndef LINEAIRDB_UTIL_RECLAIMER_H
#define LINEAIRDB_UTIL_RECLAIMER_H

#include <atomic>
#include <deque>

#include "types/definitions.h"
#include "util/epoch_framework.hpp"
#include "util/thread_key_storage.h"

namespace LineairDB {

/**
 * @brief
 * Epoch-based reclamation of value blocks (see DataBuffer).
 *
 * A transaction reads an item's value optimistically while it is online:
 * it may hold a pointer to a block that a committing writer replaces in the
 * meantime (when a value outgrows its block). A replaced block is therefore
 * not freed at once but retired,
 * with the global epoch read after the replacement, and freed once the
 * global epoch is two above it. A reader online at epoch l keeps the global
 * epoch at most l + 1 (EpochFramework::MakeMeOnline), and a reader that
 * loaded the block before its replacement went online at an epoch at most
 * the one retired with; so when the global epoch has gone two above, that
 * reader has gone offline, and with it every pointer it held.
 *
 * Readers that are not online read values only under the item's lock (the
 * checkpoint's drain), and a writer replaces a block only under that lock.
 *
 * One reclaimer exists per database; DataBuffer finds it through Current().
 * With none (no database running), a block is freed at once.
 */
class Reclaimer {
 public:
  explicit Reclaimer(EpochFramework& epochs);
  ~Reclaimer();  // frees every retired block: no transaction runs any more

  void Retire(void* block);
  static Reclaimer* Current() { return current_.load(); }

 private:
  struct Retired {
    EpochNumber epoch;
    void* block;
  };
  struct List {
    std::deque<Retired> entries;
  };

  EpochFramework& epochs_;
  ThreadKeyStorage<List> lists_;
  static std::atomic<Reclaimer*> current_;
};

}  // namespace LineairDB
#endif /* LINEAIRDB_UTIL_RECLAIMER_H */
