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
#ifndef LINEAIRDB_DATA_BUFFER_HPP
#define LINEAIRDB_DATA_BUFFER_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <string>

namespace LineairDB {

// Hands a block no longer referenced by any DataBuffer to the reclaimer,
// which frees it once no transaction can still be reading it (see
// util/reclaimer.h); frees it at once if no database is running.
void RetireValueBlock(void* block);

/**
 * @brief
 * A value: its bytes and its size, in a block of some capacity.
 *
 * An item's value is copied by Silo's optimistic read while a committing
 * writer may be writing a new one; the reader checks the item's version
 * afterwards and retries if it changed, so a torn copy is never used. For
 * the copy to be well defined in C++, every access that can meet a
 * concurrent one is atomic: the block pointer, the size, and the bytes,
 * copied as relaxed atomic 8-byte words (the capacity is a multiple of 8).
 * A value that fits the block is written in place; a larger one gets a new
 * block, and the old block is retired, not freed: a reader may still be
 * copying it, and it is freed once no transaction can be (see Reclaimer).
 * Before, the buffer was written with memcpy while readers copied it (a data
 * race), and freed when a larger value came, under a reader still copying it
 * (a read of freed memory).
 *
 * A value of size 0 is an absent one: "uninitialized".
 */
struct DataBuffer {
  struct Block {
    size_t capacity;  // bytes, a multiple of 8; fixed for the block
    std::atomic<size_t> size;
    uint64_t* words() { return reinterpret_cast<uint64_t*>(this + 1); }
    const uint64_t* words() const {
      return reinterpret_cast<const uint64_t*>(this + 1);
    }
  };

  DataBuffer() = default;
  DataBuffer(const DataBuffer&) = delete;
  DataBuffer& operator=(const DataBuffer&) = delete;
  // No one can read a buffer being destroyed: its block is freed at once.
  ~DataBuffer() { ::operator delete(block_.load(std::memory_order_relaxed)); }

  // Replaces the value by a copy of v (absent if v is null or s is 0). The
  // caller is this buffer's only writer (it holds the item's lock, or the
  // buffer is its own copy); readers may run concurrently.
  void Reset(const std::byte* v, const size_t s) {
    if (v == nullptr || s == 0) {
      SetAbsent();
      return;
    }
    Block* b = Reserve(s);
    const size_t n = s / 8;
    for (size_t i = 0; i < n; i++) {
      uint64_t w;
      std::memcpy(&w, v + i * 8, 8);
      __atomic_store_n(&b->words()[i], w, __ATOMIC_RELAXED);
    }
    if (s % 8 != 0) {
      uint64_t w = 0;
      std::memcpy(&w, v + n * 8, s % 8);
      __atomic_store_n(&b->words()[n], w, __ATOMIC_RELAXED);
    }
    b->size.store(s, std::memory_order_relaxed);
  }

  // Replaces the value by a copy of rhs's. rhs may be an item's buffer that a
  // writer is changing: the copy may then be torn, and the caller must check
  // the item's version afterwards, as Silo's read does.
  void Reset(const DataBuffer& rhs) {
    // Sequentially consistent, as is the replacement in Reserve(): the
    // reclaimer's argument orders a reader's load of a block, and its
    // earlier reading of the global epoch, before the replacing writer's
    // later reading of it.
    const Block* src = rhs.block_.load(std::memory_order_seq_cst);
    if (src == nullptr) {
      SetAbsent();
      return;
    }
    size_t s = src->size.load(std::memory_order_relaxed);
    if (s > src->capacity) s = src->capacity;  // never past the block
    if (s == 0) {
      SetAbsent();
      return;
    }
    Block* b = Reserve(s);
    const size_t words = (s + 7) / 8;
    for (size_t i = 0; i < words; i++) {
      __atomic_store_n(&b->words()[i],
                       __atomic_load_n(&src->words()[i], __ATOMIC_RELAXED),
                       __ATOMIC_RELAXED);
    }
    b->size.store(s, std::memory_order_relaxed);
  }

  void Reset(const std::string& rhs) {
    Reset(reinterpret_cast<const std::byte*>(rhs.data()), rhs.size());
  }

  bool IsEmpty() const { return size() == 0; }

  // The bytes and the size of the value, for a buffer no one writes
  // meanwhile: a transaction's own copy, or an item's under its lock.
  const std::byte* data() const {
    const Block* b = block_.load(std::memory_order_acquire);
    if (b == nullptr || b->size.load(std::memory_order_relaxed) == 0)
      return nullptr;
    return reinterpret_cast<const std::byte*>(b->words());
  }
  size_t size() const {
    const Block* b = block_.load(std::memory_order_acquire);
    return b == nullptr ? 0 : b->size.load(std::memory_order_relaxed);
  }
  std::string toString() const {
    const auto* d = data();
    if (d == nullptr) return std::string();
    return std::string(reinterpret_cast<const char*>(d), size());
  }

 private:
  void SetAbsent() {
    Block* b = block_.load(std::memory_order_relaxed);
    if (b != nullptr) b->size.store(0, std::memory_order_relaxed);
  }

  // The block to write a value of s bytes into: the current one if it fits,
  // else a new one, published (empty) in its place, the old one retired.
  Block* Reserve(const size_t s) {
    Block* b = block_.load(std::memory_order_relaxed);
    if (b != nullptr && s <= b->capacity) return b;
    const size_t capacity = (s + 7) / 8 * 8;
    void* raw = ::operator new(sizeof(Block) + capacity);
    Block* nb = new (raw) Block{capacity, {0}};
    block_.store(nb, std::memory_order_seq_cst);
    if (b != nullptr) RetireValueBlock(b);
    return nb;
  }

  std::atomic<Block*> block_{nullptr};
};
static_assert(sizeof(DataBuffer::Block) % 8 == 0);
}  // namespace LineairDB
#endif /* LINEAIRDB_DATA_BUFFER_HPP */
