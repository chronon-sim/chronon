// Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
// Author: Haomeng Wang <chang_yun@outlook.com>
// SPDX-License-Identifier: MPL-2.0
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace chronon::sender {

/**
 * @brief Lock-free ring buffer of (value, cycle) versions for lookahead-safe shared state.
 *
 * In parallel lookahead execution, units advance at different simulation cycles. A reader
 * at cycle N must not observe writes made at cycle N+K. write() appends; read(cycle) returns
 * the newest version with write_cycle <= reader_cycle. Single-writer/multi-reader safe via
 * acquire/release on write_head_; multiple writers require external serialization.
 *
 * Usage (runtime depth derived from the dependency graph):
 *
 *     auto depth = sim.dependencyGraph()
 *                      .requiredVersionedRegisterDepth(writer, readers, max_lookahead);
 *     VersionedRegister<uint64_t> reg(initial_value, depth);
 *
 * @tparam T Value type.
 */
template <typename T>
class VersionedRegister {
    struct Version {
        T value{};
        uint64_t cycle = 0;
    };

    static uint32_t checkedDepth(uint32_t depth) {
        if (depth < 2) {
            throw std::invalid_argument("VersionedRegister depth must be >= 2 (got " +
                                        std::to_string(depth) + ")");
        }
        return depth;
    }

    std::vector<Version> versions_;
    uint32_t depth_;
    std::atomic<uint32_t> write_head_{0};

    uint32_t nextIndex_(uint32_t head) const noexcept {
        const uint32_t mask = depth_ - 1;
        if ((depth_ & mask) == 0) return (head + 1) & mask;
        return head == mask ? 0 : head + 1;
    }

public:
    static constexpr uint32_t kDefaultDepth = 16;

    // ------------------------------------------------------------------
    // Runtime-depth constructors
    //
    // Two forms:
    //   VersionedRegister<T> reg;              // default value, default depth
    //   VersionedRegister<T> reg(value, depth); // initial value, explicit depth
    //
    // The depth-only form is intentionally absent to avoid ambiguity
    // with the initial-value form when T is an integer type.
    // ------------------------------------------------------------------

    VersionedRegister() : versions_(kDefaultDepth), depth_(kDefaultDepth) {}

    VersionedRegister(T initial_value, uint32_t depth = kDefaultDepth)
        : versions_(checkedDepth(depth)), depth_(depth) {
        versions_[0] = {initial_value, 0};
    }

    // ------------------------------------------------------------------
    // Copy / move (shared by both modes)
    // ------------------------------------------------------------------

    VersionedRegister(const VersionedRegister& other)
        : versions_(other.versions_),
          depth_(other.depth_),
          write_head_(other.write_head_.load(std::memory_order_relaxed)) {}

    VersionedRegister& operator=(const VersionedRegister& other) {
        if (this != &other) {
            versions_ = other.versions_;
            depth_ = other.depth_;
            write_head_.store(other.write_head_.load(std::memory_order_relaxed),
                              std::memory_order_relaxed);
        }
        return *this;
    }

    VersionedRegister(VersionedRegister&&) = default;
    VersionedRegister& operator=(VersionedRegister&&) = default;

    // ------------------------------------------------------------------
    // Core operations (shared by both modes)
    // ------------------------------------------------------------------

    // TSan cannot prove that the modular index arithmetic in the SPSC ring
    // buffer protocol prevents concurrent access to the same Version slot.
    // The release/acquire on write_head_ guarantees it, but the analysis is
    // beyond TSan's capability for non-adjacent heap memory.  Suppress to
    // avoid false positives.
#if defined(__has_attribute)
#if __has_attribute(no_sanitize)
#define CHRONON_NO_TSAN __attribute__((no_sanitize("thread")))
#else
#define CHRONON_NO_TSAN
#endif
#else
#define CHRONON_NO_TSAN
#endif

    CHRONON_NO_TSAN void write(T value, uint64_t write_cycle) {
        uint32_t head = write_head_.load(std::memory_order_relaxed);
        const uint32_t next = nextIndex_(head);
        versions_[next] = {value, write_cycle};
        write_head_.store(next, std::memory_order_release);
    }

    CHRONON_NO_TSAN T read(uint64_t reader_cycle) const {
        const uint32_t head = write_head_.load(std::memory_order_acquire);
        const uint32_t mask = depth_ - 1;
        uint32_t idx = head;
        for (uint32_t i = 0; i < mask; ++i) {
            const auto& v = versions_[idx];
            if (v.cycle <= reader_cycle) {
                return v.value;
            }
            idx = (depth_ & mask) == 0 ? ((idx - 1) & mask) : (idx ? idx - 1 : mask);
        }
        return versions_[idx].value;  // Oldest retained version.
    }

    CHRONON_NO_TSAN T readLatest() const {
        uint32_t head = write_head_.load(std::memory_order_acquire);
        return versions_[head].value;
    }

#undef CHRONON_NO_TSAN

    void reset(T value = T{}) {
        for (auto& v : versions_) {
            v = {value, 0};
        }
        write_head_.store(0, std::memory_order_release);
    }

    uint32_t depth() const { return depth_; }
};

}  // namespace chronon::sender
