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
#include "util/reclaimer.h"

#include <new>

#include "types/data_buffer.hpp"

namespace LineairDB {

std::atomic<Reclaimer*> Reclaimer::current_{nullptr};

Reclaimer::Reclaimer(EpochFramework& epochs) : epochs_(epochs) {
  current_.store(this);
}

Reclaimer::~Reclaimer() {
  current_.store(nullptr);
  lists_.ForEach([](List* list) {
    for (auto& retired : list->entries) ::operator delete(retired.block);
    list->entries.clear();
  });
}

void Reclaimer::Retire(void* block) {
  auto* list = lists_.Get();
  // Read after the block was replaced (sequentially consistent, as the
  // replacement and the readers' loads are; see DataBuffer).
  const EpochNumber now = epochs_.GetGlobalEpoch();
  list->entries.push_back({now, block});
  while (!list->entries.empty() && list->entries.front().epoch + 2 <= now) {
    ::operator delete(list->entries.front().block);
    list->entries.pop_front();
  }
}

void RetireValueBlock(void* block) {
  if (auto* reclaimer = Reclaimer::Current()) {
    reclaimer->Retire(block);
  } else {
    ::operator delete(block);
  }
}

}  // namespace LineairDB
