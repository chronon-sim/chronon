// Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
// SPDX-License-Identifier: MPL-2.0

#pragma once

// Included by MessageQueue.hpp after IMessageQueue, LockFreeMessageQueue,
// and LockFreeQueueAdapter are defined, inside chronon::sender.

namespace queue_detail {

#if defined(__SANITIZE_THREAD__)
inline constexpr bool kThreadSanitizerBuild = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
inline constexpr bool kThreadSanitizerBuild = true;
#else
inline constexpr bool kThreadSanitizerBuild = false;
#endif
#else
inline constexpr bool kThreadSanitizerBuild = false;
#endif

inline constexpr std::memory_order kTsanAcquireOrRelaxed =
    kThreadSanitizerBuild ? std::memory_order_acquire : std::memory_order_relaxed;

inline void acquirePayloadFence() noexcept {
#if defined(__SANITIZE_THREAD__)
    // GCC TSan does not instrument std::atomic_thread_fence (-Wtsan);
    // TSan builds pair release publications with kTsanAcquireOrRelaxed loads.
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#else
    std::atomic_thread_fence(std::memory_order_acquire);
#endif
#else
    std::atomic_thread_fence(std::memory_order_acquire);
#endif
}

struct PopEvent {
    uint64_t cycle;
    uint64_t arrive_cycle;
};

// The consumer can reuse an acquired tail until it exhausts that publication.
inline bool hasPublishedHead(uint64_t head, const std::atomic<uint64_t>& published,
                             uint64_t& cached_tail) noexcept {
    if (head < cached_tail) return true;
    const auto tail = published.load(kTsanAcquireOrRelaxed);
    if (head == tail) return false;
    acquirePayloadFence();
    cached_tail = tail;
    return true;
}

struct PopHistoryWriter {
    PopEvent* events;
    const std::atomic<uint64_t>* published_head;
    uint64_t* cached_head;
    std::atomic<uint64_t>* overflows;

    void record(uint64_t ticket, size_t mask, PopEvent event) const {
        if (ticket - *cached_head > mask) {
            const auto head = published_head->load(kTsanAcquireOrRelaxed);
            if (ticket - head > mask) {
                overflows->fetch_add(1, std::memory_order_relaxed);
                std::terminate();
            }
            // Acquire the producer's last read before reusing a history slot.
            acquirePayloadFence();
            *cached_head = head;
        }
        events[ticket & mask] = event;
    }
};

}  // namespace queue_detail

/**
 * DirectSPSCQueueAdapter - registered-edge SPSC backend.
 *
 * Unlike LockFreeQueueAdapter, the physical queue and the admission ledger
 * share one monotonic producer ticket. A successful release-store of
 * tail_ticket_ therefore both publishes the payload and accounts for the
 * architectural push, avoiding the second locked RMW in the legacy adapter.
 * InPort may also push and consume the stored envelope directly, avoiding the
 * extra by-value virtual-interface hops on the common one-message path.
 *
 * The consumer still publishes each pop in three ordered stages required by
 * same-cycle registered-edge admission:
 *   1. arrival metadata, 2. reusable queue head, 3. admission credit.
 * A pop at cycle C is consequently not admission credit until cycle C + 1.
 */
template <typename T>
class DirectSPSCQueueAdapter final : public IMessageQueue<T> {
private:
    struct Entry {
        T data;
        uint64_t arrive_cycle;
        uint32_t sender_id;
    };

    using PopEvent = queue_detail::PopEvent;

public:
    explicit DirectSPSCQueueAdapter(size_t capacity = LockFreeMessageQueue<T>::USABLE_CAPACITY,
                                    size_t min_usable_capacity = 0, bool track_admission = true)
        : ring_capacity_(LockFreeMessageQueue<T>::physicalCapacityForConfiguration(
              capacity, min_usable_capacity)),
          ring_mask_(ring_capacity_ - 1),
          usable_capacity_(ring_capacity_),
          buffer_(ring_capacity_),
          user_capacity_(capacity == std::numeric_limits<size_t>::max()
                             ? usable_capacity_
                             : std::min(capacity, usable_capacity_)),
          track_admission_(track_admission),
          // At most one pop event exists for each payload publication that has
          // not yet been observed by the producer. A history ring equal to the
          // payload ring is therefore sufficient and keeps bounded lanes compact.
          pop_history_(ring_capacity_),
          pop_history_mask_(pop_history_.size() - 1) {}

    /** Initialization-only: enable simulated-cycle admission credit tracking. */
    void enableAdmissionTracking() noexcept {
        if (track_admission_) return;
        const uint64_t head = committedHead_();
        if (head != 0) {
            // Untracked pops advanced head without recording arrivals. Start a
            // new admission baseline as for clear(), preserving queued entries.
            // Workers are stopped here, so publish the next even sequence directly.
            clear_tail_baseline_.store(head, std::memory_order_relaxed);
            clear_sequence_.fetch_add(2, std::memory_order_release);
        }
        track_admission_ = true;
    }
    bool tracksAdmission() const noexcept { return track_admission_; }

    bool push(T data, uint64_t arrive_cycle) override {
        return pushDirect(std::move(data), arrive_cycle);
    }

    /** Producer-only direct path used by InPort after backend selection. */
    bool pushDirect(T&& data, uint64_t arrive_cycle, uint32_t sender_id = 0) {
        const uint64_t tail = committedTail_();

        // cached_head_ticket_ is conservative: only refresh the cross-core
        // consumer head when the cached value makes the physical ring full.
        if (tail - cached_head_ticket_ >= usable_capacity_) {
            const uint64_t head = head_ticket_.load(queue_detail::kTsanAcquireOrRelaxed);
            if (tail - head >= usable_capacity_) {
                return false;
            }
            // Consumer freed at least one slot; acquire so its prior reads of
            // the recycled ring slot happen-before our upcoming write.
            queue_detail::acquirePayloadFence();
            cached_head_ticket_ = head;
        }

        Entry& entry = buffer_[tail & ring_mask_];
        entry.data = std::move(data);
        entry.arrive_cycle = arrive_cycle;
        entry.sender_id = sender_id;

        // This single publication is both queue visibility and the admission
        // push ticket observed by admissionOccupancy().
        tail_ticket_.store(tail + 1, std::memory_order_release);
        return true;
    }

    /**
     * Consumer-only ready-entry view. The returned pointer remains owned by
     * the consumer until consumePeeked() publishes the new head. This split
     * lets typed InPort paths decide cancellation before constructing a large
     * optional return object.
     */
    T* peekReady(uint64_t current_cycle) {
        const uint64_t head = consumerHead_();

        if (!queue_detail::hasPublishedHead(head, tail_ticket_, cached_tail_ticket_))
            return nullptr;

        Entry& entry = buffer_[head & ring_mask_];
        if (entry.arrive_cycle > current_cycle) {
            return nullptr;
        }

        return &entry.data;
    }

    /** Publish consumption of the ready entry returned by peekReady(). */
    void consumePeeked(uint64_t current_cycle) {
        const uint64_t head = consumerHead_();
        const bool track_admission = track_admission_;
        if (track_admission) {
            const uint64_t arrive_cycle = buffer_[head & ring_mask_].arrive_cycle;
            recordPopArrivalForAdmission_(current_cycle, arrive_cycle);
        }
        head_ticket_.store(head + 1, std::memory_order_release);
        if (track_admission) {
            recordPopCreditForAdmission_();
        }
    }

    /**
     * Consumer-only direct path. The visitor runs while the slot is owned by
     * the consumer and may move from or discard the payload. Returning true
     * means one ready entry was consumed, even if the visitor discarded it.
     */
    template <typename Visitor>
    bool consumeReady(uint64_t current_cycle, Visitor&& visitor) {
        T* data = peekReady(current_cycle);
        if (!data) {
            return false;
        }
        std::forward<Visitor>(visitor)(*data);
        consumePeeked(current_cycle);
        return true;
    }

    std::optional<T> tryPop(uint64_t current_cycle) override {
        std::optional<T> result;
        consumeReady(current_cycle, [&result](T& data) { result.emplace(std::move(data)); });
        return result;
    }

    std::vector<T> popAll(uint64_t current_cycle) override {
        std::vector<T> result;
        popAllInto(result, current_cycle);
        return result;
    }

    void popAllInto(std::vector<T>& out, uint64_t current_cycle) override {
        out.clear();
        while (auto value = tryPop(current_cycle)) {
            out.push_back(std::move(*value));
        }
    }

    bool hasReady(uint64_t current_cycle) const override {
        auto min = minArrivalCycle();
        return min.has_value() && *min <= current_cycle;
    }

    std::optional<uint64_t> minArrivalCycle() const override {
        const uint64_t head = consumerHead_();
        if (head == tail_ticket_.load(queue_detail::kTsanAcquireOrRelaxed)) {
            return std::nullopt;
        }
        // Non-empty: acquire producer writes published before tail_ticket_.
        queue_detail::acquirePayloadFence();
        return buffer_[head & ring_mask_].arrive_cycle;
    }

    std::optional<std::pair<uint64_t, uint32_t>> peekHead() const {
        const uint64_t head = consumerHead_();
        if (!queue_detail::hasPublishedHead(head, tail_ticket_, cached_tail_ticket_))
            return std::nullopt;
        const Entry& entry = buffer_[head & ring_mask_];
        return std::make_pair(entry.arrive_cycle, entry.sender_id);
    }

    bool empty() const override { return consumerHead_() == committedTail_(); }

    bool full() const override { return size() >= user_capacity_; }

    size_t size() const override {
        const uint64_t head = consumerHead_();
        const uint64_t tail = committedTail_();
        return tail >= head ? static_cast<size_t>(tail - head) : 0;
    }

    /// Producer-side preflight must never inspect a consumer's private cursor.
    size_t producerSize() const {
        const uint64_t head = committedHead_();
        const uint64_t tail = committedTail_();
        return tail >= head ? static_cast<size_t>(tail - head) : 0;
    }

    size_t capacity() const noexcept override { return user_capacity_; }
    size_t storageCapacity() const noexcept override { return usable_capacity_; }

    size_t available() const override {
        const size_t current_size = size();
        return current_size < user_capacity_ ? user_capacity_ - current_size : 0;
    }

    size_t admissionOccupancy(uint64_t send_cycle) const override {
        for (;;) {
            const uint64_t clear_sequence = beginAdmissionRead_();
            const uint64_t pushed = committedTail_() - producer_clear_tail_baseline_;
            uint64_t pop_head = producer_pop_head_;
            size_t popped_before = popped_before_front_;
            retireAdmissionHistoryBefore_(send_cycle, clear_sequence, pop_head, popped_before);
            const size_t occupancy =
                pushed > popped_before ? static_cast<size_t>(pushed - popped_before) : 0;
            if (clear_sequence_.load(std::memory_order_relaxed) == clear_sequence) {
                commitAdmissionCursor_(pop_head, popped_before);
                return occupancy;
            }
        }
    }

    std::optional<uint64_t> admissionMinArrivalCycle(uint64_t send_cycle) const override {
        for (;;) {
            const uint64_t clear_sequence = beginAdmissionRead_();

            // As in LockFreeQueueAdapter, observe the queue head before the
            // history tail so a concurrent pop is represented by one or both,
            // never by neither. Producer owns buffer_ writes, so reading
            // buffer_[head].arrive_cycle needs no acquire on head_ticket_.
            std::optional<uint64_t> min;
            const uint64_t head = head_ticket_.load(queue_detail::kTsanAcquireOrRelaxed);
            if (head != committedTail_()) {
                min = buffer_[head & ring_mask_].arrive_cycle;
            }
            if (clear_sequence != 0) {
                // After a clear(), head_ticket_ can advance ahead of
                // pop_arrival_tail_, so order head before pop_arrival_tail_.
                queue_detail::acquirePayloadFence();
            }

            uint64_t pop_head = producer_pop_head_;
            size_t popped_before = popped_before_front_;
            retireAdmissionHistoryBefore_(send_cycle, clear_sequence, pop_head, popped_before);

            const uint64_t arrival_tail =
                pop_arrival_tail_.load(queue_detail::kTsanAcquireOrRelaxed);
            // When tracking admission since construction without a clear, every pop
            // release-stores pop_arrival_tail_ before head_ticket_, so
            // arrival_tail >= head. Observing arrival_tail < head detects load
            // reordering or a concurrent clear() without an unconditional acquire.
            if (clear_sequence == 0 && track_admission_ && arrival_tail < head) {
                continue;
            }
            if (pop_head < arrival_tail) {
                queue_detail::acquirePayloadFence();
                for (uint64_t pos = pop_head; pos < arrival_tail; ++pos) {
                    const PopEvent& event = pop_history_[pos & pop_history_mask_];
                    if (event.cycle == send_cycle &&
                        (!min.has_value() || event.arrive_cycle < *min)) {
                        min = event.arrive_cycle;
                    }
                }
            }
            if (clear_sequence_.load(std::memory_order_relaxed) == clear_sequence) {
                commitAdmissionCursor_(pop_head, popped_before);
                return min;
            }
        }
    }

    void setCapacity(size_t capacity) override {
        user_capacity_ = std::min(capacity, usable_capacity_);
    }

    void clear() override {
        // Consumer-side clear. The tail baseline replaces resetting a shared
        // push counter, so post-clear producer publications remain monotonic.
        clear_sequence_.fetch_add(1, std::memory_order_acq_rel);
        const uint64_t tail = tail_ticket_.load(std::memory_order_acquire);
        head_ticket_.store(tail, std::memory_order_release);
        cached_tail_ticket_ = tail;
        clear_tail_baseline_.store(tail, std::memory_order_release);

        const uint64_t discard_before = pop_arrival_tail_.load(std::memory_order_relaxed);
        pop_discard_before_.store(discard_before, std::memory_order_release);
        clear_sequence_.fetch_add(1, std::memory_order_release);
    }

private:
    uint64_t committedHead_() const noexcept {
        return head_ticket_.load(std::memory_order_relaxed);
    }

    uint64_t committedTail_() const noexcept {
        return tail_ticket_.load(std::memory_order_relaxed);
    }

    uint64_t consumerHead_() const noexcept { return committedHead_(); }

    uint64_t beginAdmissionRead_() const {
        uint64_t sequence = clear_sequence_.load(queue_detail::kTsanAcquireOrRelaxed);
        // Fast path: queue has never been cleared (steady state).
        if (sequence == 0 && producer_clear_sequence_ == 0) [[likely]] {
            return 0;
        }
        while ((sequence & 1U) != 0) {
            sequence = clear_sequence_.load(queue_detail::kTsanAcquireOrRelaxed);
        }

        if (sequence != producer_clear_sequence_) {
            queue_detail::acquirePayloadFence();
            const uint64_t discard_before =
                pop_discard_before_.load(queue_detail::kTsanAcquireOrRelaxed);
            const uint64_t next_pop_head = std::max(producer_pop_head_, discard_before);
            if (next_pop_head != producer_pop_head_) {
                producer_pop_head_ = next_pop_head;
                pop_history_head_.store(producer_pop_head_, std::memory_order_release);
            }
            producer_clear_tail_baseline_ =
                clear_tail_baseline_.load(queue_detail::kTsanAcquireOrRelaxed);
            popped_before_front_ = 0;
            producer_clear_sequence_ = sequence;
        }
        return sequence;
    }

    void retireAdmissionHistoryBefore_(uint64_t cycle, uint64_t clear_sequence, uint64_t& pop_head,
                                       size_t& popped_before) const {
        if (clear_sequence != 0) {
            const uint64_t discard_before =
                pop_discard_before_.load(queue_detail::kTsanAcquireOrRelaxed);
            pop_head = std::max(pop_head, discard_before);
        }

        const uint64_t credit_tail = pop_credit_tail_.load(queue_detail::kTsanAcquireOrRelaxed);
        if (pop_head < credit_tail) {
            // Acquire consumer PopEvent writes published before pop_credit_tail_.
            queue_detail::acquirePayloadFence();
            while (pop_head < credit_tail) {
                const PopEvent& event = pop_history_[pop_head & pop_history_mask_];
                if (event.cycle >= cycle) {
                    break;
                }
                ++popped_before;
                ++pop_head;
            }
        }
    }

    void commitAdmissionCursor_(uint64_t pop_head, size_t popped_before) const {
        if (pop_head != producer_pop_head_) {
            producer_pop_head_ = pop_head;
            popped_before_front_ = popped_before;
            pop_history_head_.store(producer_pop_head_, std::memory_order_release);
        }
    }

    queue_detail::PopHistoryWriter historyWriter_() noexcept {
        return {pop_history_.data(), &pop_history_head_, &cached_pop_history_head_,
                &admission_history_overflow_events_};
    }

    void recordPopArrivalForAdmission_(uint64_t cycle, uint64_t arrive_cycle) {
        const uint64_t tail = pop_arrival_tail_.load(std::memory_order_relaxed);
        historyWriter_().record(tail, pop_history_mask_, {cycle, arrive_cycle});
        pop_arrival_tail_.store(tail + 1, std::memory_order_release);
    }

    void recordPopCreditForAdmission_() {
        const uint64_t arrival_tail = pop_arrival_tail_.load(std::memory_order_relaxed);
        pop_credit_tail_.store(arrival_tail, std::memory_order_release);
    }

    const size_t ring_capacity_;
    const size_t ring_mask_;
    const size_t usable_capacity_;
    std::vector<Entry> buffer_;
    size_t user_capacity_;
    bool track_admission_ = true;
    std::vector<PopEvent> pop_history_;
    size_t pop_history_mask_;

    // Absolute tickets remove modulo ABA and let tail_ticket_ double as the
    // producer's admission publication. Group private cursors with the
    // publication written by the same thread.
    alignas(64) std::atomic<uint64_t> head_ticket_{0};
    mutable uint64_t cached_tail_ticket_ = 0;
    uint64_t cached_pop_history_head_ = 0;
    alignas(64) std::atomic<uint64_t> tail_ticket_{0};
    uint64_t cached_head_ticket_ = 0;

    alignas(64) mutable std::atomic<uint64_t> pop_history_head_{0};
    mutable uint64_t producer_pop_head_ = 0;
    mutable uint64_t producer_clear_sequence_ = 0;
    mutable uint64_t producer_clear_tail_baseline_ = 0;
    mutable size_t popped_before_front_ = 0;

    alignas(64) std::atomic<uint64_t> pop_arrival_tail_{0};
    std::atomic<uint64_t> pop_credit_tail_{0};
    std::atomic<uint64_t> admission_history_overflow_events_{0};

    // Producer admission queries read these clear-only fields for every
    // first send in a simulated cycle. Isolate them from the consumer's hot
    // pop-arrival/credit publications to avoid cross-core false sharing.
    alignas(64) std::atomic<uint64_t> clear_sequence_{0};
    std::atomic<uint64_t> pop_discard_before_{0};
    std::atomic<uint64_t> clear_tail_baseline_{0};
};
