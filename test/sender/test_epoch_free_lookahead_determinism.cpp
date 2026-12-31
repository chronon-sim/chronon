// Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
// Author: Haomeng Wang <chang_yun@outlook.com>
// SPDX-License-Identifier: MPL-2.0
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

// test_epoch_free_lookahead_determinism.cpp
//
// Correctness gate for the epoch-free lookahead scheduler. Run-ahead is bounded
// by lookahead_floor_ + max_lookahead_cycles, and MPSC delivery relies on
// per-connection consumer-driven draining.
//
// The topology is the heterogeneous-delay feedback loop from
// test_mpsc_mixed_delay_determinism.cpp — the case most sensitive to a message
// arriving one cycle early/late. We assert the epoch-free path reproduces the
// sequential reference bit-for-bit across worker counts and across a
// max_lookahead sweep (including 1, the tightest gate), AND that it actually
// engaged (epochFreeRunCount() > 0) rather than selecting Sequential. This
// also provides scheduler-level coverage for the
// worker-local predecessor-progress cache in both the fixed-layout and dynamic
// EpochFree driver; test_predecessor_cycle_cache.cpp owns its direct semantics.

#include <array>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <numeric>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "observe/EventCounter.hpp"
#include "observe/ObservationManager.hpp"
#include "observe/ObservationYAMLConfig.hpp"
#include "observe/ThreadContextManager.hpp"
#include "sender/core/TickSimulation.hpp"
#include "sender/core/TickableUnit.hpp"

using namespace chronon::sender;
namespace observe = chronon::observe;

namespace {

int g_pass = 0;
int g_fail = 0;

void check(bool cond, const std::string& msg) {
    if (cond) {
        ++g_pass;
        std::cout << "  [PASS] " << msg << "\n";
    } else {
        ++g_fail;
        std::cout << "  [FAIL] " << msg << "\n";
    }
}

// Same node as the mixed-delay test: folds (value, arrival cycle) into an
// accumulator with non-elidable work, so the checksum is sensitive to WHICH
// simulated cycle each message arrives at.
class Node : public TickableUnit, public observe::ObservableUnit {
public:
    OutPort<uint64_t> out;
    InPort<uint64_t> in{this, "in"};

    // out_rate is the OutPort's per-cycle send cap. The node sends once per tick,
    // so a cap of 1 doesn't change behavior but lets the epoch-free headroom gate
    // bound run-ahead; UNLIMITED leaves the source uncapped (gate must veto).
    Node(std::string name, uint64_t seed, uint32_t work, size_t out_rate = 1)
        : TickableUnit(std::move(name)), out(this, "out", out_rate), acc_(seed), work_(work) {}

    void tick() override {
        ++ticks_;
        for (uint64_t v : in.receiveAll(localCycle())) {
            acc_ ^= (v * 1000003ULL) ^ (localCycle() * 2654435761ULL);
        }
        uint64_t a = acc_;
        for (uint32_t i = 0; i < work_; ++i)
            a = a * 6364136223846793005ULL + 1442695040888963407ULL;
        acc_ = a;
        if (out.canSend()) (void)out.send(acc_);
    }

    uint64_t checksum() const { return acc_; }
    uint64_t getObserveCycle() const noexcept override { return localCycle(); }

private:
    observe::EventCounter ticks_{this, "ticks", "Executed ticks"};
    uint64_t acc_;
    uint32_t work_;
};

class CounterSink : public TickableUnit, public observe::ObservableUnit {
public:
    CounterSink() : TickableUnit("sink") {}

    InPort<uint64_t> in{this, "in"};

    void tick() override {
        ++ticks_;
        for (uint64_t value : in.receiveAll(localCycle())) {
            checksum_ ^= value + localCycle() * 1000003ULL;
        }
    }

    uint64_t checksum() const noexcept { return checksum_; }
    uint64_t getObserveCycle() const noexcept override { return localCycle(); }

private:
    observe::EventCounter ticks_{this, "ticks", "Executed ticks"};
    uint64_t checksum_ = 0;
};

class TerminatorNode : public TickableUnit {
public:
    explicit TerminatorNode(uint64_t stop_cycle)
        : TickableUnit("terminator"), stop_cycle_(stop_cycle) {}

    void tick() override {
        if (localCycle() >= stop_cycle_) {
            requestTermination(TerminationReason::Completed, 0, "done");
        }
    }

private:
    uint64_t stop_cycle_;
};

class LaggingUnit : public TickableUnit {
public:
    explicit LaggingUnit(uint32_t work) : TickableUnit("lagging"), work_(work) {}

    void tick() override {
        uint64_t v = localCycle() + 1;
        for (uint32_t i = 0; i < work_; ++i) {
            v = v * 6364136223846793005ULL + 1442695040888963407ULL;
        }
        sink_ ^= v;
    }

private:
    uint32_t work_;
    uint64_t sink_ = 0;
};

class EmptyUnit : public TickableUnit {
public:
    explicit EmptyUnit(std::string name) : TickableUnit(std::move(name)) {}

    void tick() override {}
};

struct RunResult {
    uint64_t checksum;
    uint64_t epoch_free_runs;
    uint64_t rebalances;
    bool parallel;
};

// A and B fan in to C with delays (dA, dB); C -> D -> {A, B} closes a feedback
// loop so producer rates are coupled.
RunResult runOnce(uint32_t dA, uint32_t dB, size_t num_threads, bool lookahead, bool epoch_free,
                  uint32_t max_lookahead, uint64_t cycles, size_t out_rate = 1,
                  bool scheduler_timeline = false, bool dynamic_rebalance = false,
                  std::optional<size_t> edge_capacity = std::nullopt,
                  std::optional<size_t> edge_rate = std::nullopt) {
    TickSimulationConfig cfg;
    cfg.num_threads = num_threads;
    cfg.enable_parallel = (num_threads > 1);
    cfg.enable_lookahead = lookahead;
    cfg.enable_dynamic_rebalance = dynamic_rebalance;
    cfg.enable_epoch_free_lookahead = epoch_free;
    cfg.max_lookahead_cycles = max_lookahead;
    cfg.epoch_size = 64;
    cfg.timeline_trace.enabled = scheduler_timeline;
    cfg.timeline_trace.end_cycle = cycles;

    TickSimulation sim(cfg);
    constexpr uint32_t kWork = 1500;  // spread the 4 units across workers
    auto* A = sim.createUnit<Node>("A", 11, kWork, out_rate);
    auto* B = sim.createUnit<Node>("B", 22, kWork, out_rate);
    auto* C = sim.createUnit<Node>("C", 33, kWork, out_rate);
    auto* D = sim.createUnit<Node>("D", 44, kWork, out_rate);
    auto connect = [&](auto& out, auto& in, uint32_t delay) {
        auto* conn = sim.connect(out, in, delay);
        if (edge_capacity.has_value() || edge_rate.has_value()) {
            conn->configureRegisteredEdge(edge_capacity, edge_rate);
        }
    };
    connect(A->out, C->in, dA);  // mixed-delay MPSC fan-in into C
    connect(B->out, C->in, dB);
    connect(C->out, D->in, 1);
    connect(D->out, A->in, 1);  // feedback couples A, B, C rates
    connect(D->out, B->in, 1);
    sim.initialize();
    sim.run(cycles);
    return {A->checksum() ^ B->checksum() ^ C->checksum() ^ D->checksum(), sim.epochFreeRunCount(),
            sim.rebalanceCount(), sim.useParallelExecution()};
}

void verify_scheduler_timeline_does_not_veto_epoch_free(uint64_t cycles, unsigned hw) {
    if (hw < 2) return;
    const uint64_t ref = runOnce(2, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                                 /*max_lookahead=*/100, cycles)
                             .checksum;

    RunResult traced = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                               /*max_lookahead=*/64, cycles, /*out_rate=*/1,
                               /*scheduler_timeline=*/true);
    check(traced.checksum == ref, "scheduler timeline epoch-free == ref");
    check(traced.epoch_free_runs > 0, "scheduler timeline does not veto epoch-free");
}

void verify_run_until_termination_uses_epoch_free(unsigned hw) {
    if (hw < 2) return;
    TickSimulationConfig cfg;
    cfg.num_threads = 2;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = false;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;
    cfg.timeline_trace.enabled = true;
    cfg.timeline_trace.end_cycle = 256;

    TickSimulation sim(cfg);
    sim.createUnit<TerminatorNode>(100);
    constexpr uint32_t kWork = 1500;
    auto* A = sim.createUnit<Node>("A", 11, kWork);
    auto* B = sim.createUnit<Node>("B", 22, kWork);
    auto* C = sim.createUnit<Node>("C", 33, kWork);
    auto* D = sim.createUnit<Node>("D", 44, kWork);
    sim.connect(A->out, B->in, 1);
    sim.connect(B->out, C->in, 1);
    sim.connect(C->out, D->in, 1);
    sim.connect(D->out, A->in, 1);
    sim.initialize();

    uint64_t executed = sim.runUntilTermination(1000);
    check(sim.wasTerminationRequested(), "runUntilTermination receives unit termination");
    check(executed < 1000, "runUntilTermination stops before max cycles");
    check(sim.epochFreeRunCount() > 0, "runUntilTermination uses epoch-free with timeline");
}

void verify_run_until_termination_default_max_after_warmup(unsigned hw) {
    if (hw < 2) return;
    TickSimulationConfig cfg;
    cfg.num_threads = 2;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = false;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;
    cfg.epoch_size = 16;

    TickSimulation sim(cfg);
    sim.createUnit<TerminatorNode>(20);
    constexpr uint32_t kWork = 1500;
    auto* A = sim.createUnit<Node>("A", 11, kWork);
    auto* B = sim.createUnit<Node>("B", 22, kWork);
    auto* C = sim.createUnit<Node>("C", 33, kWork);
    auto* D = sim.createUnit<Node>("D", 44, kWork);
    sim.connect(A->out, B->in, 1);
    sim.connect(B->out, C->in, 1);
    sim.connect(C->out, D->in, 1);
    sim.connect(D->out, A->in, 1);
    sim.initialize();

    sim.run(10);
    const uint64_t warm_cycle = sim.currentCycle();
    const uint64_t warm_epoch_free_runs = sim.epochFreeRunCount();
    uint64_t executed = sim.runUntilTermination();

    check(executed > 0, "default-max runUntilTermination advances after warmup");
    check(executed < 1000, "default-max runUntilTermination stops at unit termination");
    check(sim.currentCycle() > warm_cycle, "default-max runUntilTermination updates current cycle");
    check(sim.wasTerminationRequested(), "default-max runUntilTermination receives termination");
    check(sim.epochFreeRunCount() > warm_epoch_free_runs,
          "default-max runUntilTermination uses epoch-free after warmup");
}

void verify_run_until_termination_accounts_nonzero_worker(unsigned hw) {
    if (hw < 2) return;
    TickSimulationConfig cfg;
    cfg.num_threads = 2;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_weighted_partitioning = false;
    cfg.enable_dynamic_rebalance = false;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;
    cfg.epoch_size = 16;

    TickSimulation sim(cfg);
    auto* lagging = sim.createUnit<LaggingUnit>(200000);
    auto* terminator = sim.createUnit<TerminatorNode>(100);
    sim.createUnit<EmptyUnit>("empty0");
    sim.createUnit<EmptyUnit>("empty1");
    sim.createUnit<EmptyUnit>("empty2");
    sim.createUnit<EmptyUnit>("empty3");
    sim.initialize();

    check(sim.assignedThread(lagging) != sim.assignedThread(terminator),
          "termination regression places lagging and terminating units on different streams");

    const uint64_t executed = sim.runUntilTermination(1000);

    check(sim.wasTerminationRequested(), "nonzero-worker termination requested");
    const auto& request = sim.terminationRequest();
    const uint64_t covered_cycle = request.cycle + 1;
    check(sim.epochFreeRunCount() > 0, "nonzero-worker termination uses epoch-free");
    check(executed >= covered_cycle, "epoch-free return covers nonzero-worker stop cycle");
    check(sim.currentCycle() >= covered_cycle, "currentCycle covers nonzero-worker stop cycle");
}

void verify(uint32_t dA, uint32_t dB, uint64_t cycles, unsigned hw) {
    const std::string base = "dA=" + std::to_string(dA) + " dB=" + std::to_string(dB);
    const uint64_t ref = runOnce(dA, dB, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                                 /*max_lookahead=*/100, cycles)
                             .checksum;

    for (uint32_t la : {1u, 64u, 100u}) {
        for (size_t nw : {2u, 4u}) {
            if (nw > hw) continue;  // can't engage the persistent path past core count
            const std::string label =
                base + " nw=" + std::to_string(nw) + " la=" + std::to_string(la);

            RunResult ef = runOnce(dA, dB, nw, /*lookahead=*/true, /*epoch_free=*/true, la, cycles);
            check(ef.checksum == ref, label + " epoch-free == ref");
            check(ef.epoch_free_runs > 0, label + " epoch-free actually engaged");
            check(ef.parallel, label + " selected epoch-free execution");
        }
    }
}

// The fan-in ports into C have unlimited model capacity, while their direct
// MPSC lanes retain 4096-entry physical rings. If max_lookahead_cycles could
// exceed that ring, epoch-free execution might overrun transport storage. The
// scheduler adds per-edge headroom dependencies when possible and resizes
// lock-free buffers for long-delay edges. Unproven edge rates veto epoch-free.
void verify_transport_headroom(uint64_t cycles, unsigned hw) {
    if (hw < 2) return;
    const uint64_t ref = runOnce(2, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                                 /*max_lookahead=*/100, cycles)
                             .checksum;

    // (1) Rate-1 source, but max_lookahead (5000) exceeds the 4095-slot ring.
    //     Per-edge headroom deps should keep epoch-free without globally
    //     shrinking the lookahead floor.
    RunResult far = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                            /*max_lookahead=*/5000, cycles, /*out_rate=*/1);
    check(far.checksum == ref, "transport-clamp(lookahead) epoch-free == ref");
    check(far.epoch_free_runs > 0,
          "transport-clamp keeps epoch-free past configured ring capacity");

    // (1b) Each DFF edge has zero-slack reverse credit. This closed feedback
    //      graph forms one indivisible cluster, with no independent work left.
    const uint64_t ref_cap1 =
        runOnce(1, 1, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                /*max_lookahead=*/100, cycles, /*out_rate=*/1, /*scheduler_timeline=*/false,
                /*dynamic_rebalance=*/false, /*edge_capacity=*/1, /*edge_rate=*/1)
            .checksum;
    RunResult cap1 = runOnce(1, 1, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                             /*max_lookahead=*/64, cycles, /*out_rate=*/1,
                             /*scheduler_timeline=*/false, /*dynamic_rebalance=*/false,
                             /*edge_capacity=*/1, /*edge_rate=*/1);
    check(cap1.checksum == ref_cap1, "transport-capacity-one epoch-free == ref");
    check(cap1.epoch_free_runs == 0 && !cap1.parallel,
          "closed capacity-one feedback uses one sequential cluster");

    // (2) Default/unlimited source rate is not provable for bounded registered
    //     headroom, so epoch-free must be vetoed unless the edge declares a rate.
    const size_t kUnlimited = OutPort<uint64_t>::UNLIMITED_CAPACITY;
    RunResult uncapped = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                                 /*max_lookahead=*/64, cycles, /*out_rate=*/kUnlimited);
    check(uncapped.checksum == ref, "transport unproven default-rate == ref");
    check(uncapped.epoch_free_runs == 0, "transport unproven default-rate vetoes epoch-free");
    check(!uncapped.parallel, "transport unproven default-rate selects sequential");
    RunResult declared = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                                 /*max_lookahead=*/64, cycles, /*out_rate=*/kUnlimited,
                                 /*scheduler_timeline=*/false, /*dynamic_rebalance=*/false,
                                 /*edge_capacity=*/128, /*edge_rate=*/1);
    check(declared.checksum == ref, "transport declared edge rate == ref");
    check(declared.epoch_free_runs > 0, "transport declared edge rate keeps epoch-free");

    // (3) Long edge delay: the consumer can't drain not-yet-due entries, so even a
    //     small max_lookahead exceeds the default ring headroom. The scheduler
    //     should grow that ring and retain epoch-free execution.
    const uint64_t ref_d =
        runOnce(5000, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                /*max_lookahead=*/100, cycles)
            .checksum;
    RunResult long_delay = runOnce(5000, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                                   /*max_lookahead=*/64, cycles);
    check(long_delay.checksum == ref_d, "transport-resize(delay) epoch-free == ref");
    check(long_delay.epoch_free_runs > 0, "transport-resize keeps epoch-free for long edge delay");
}

// Pure single-producer cycle A->B->C->D->A (delay 1). Every InPort has exactly
// one producer, so each cross-thread edge is optimized as an SPSC lock-free ring
// (no MPSC fan-in) — this exercises the SPSC branch of the headroom gate.
RunResult runCycle(size_t num_threads, bool epoch_free, uint32_t max_lookahead, uint64_t cycles) {
    TickSimulationConfig cfg;
    cfg.num_threads = num_threads;
    cfg.enable_parallel = (num_threads > 1);
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = false;
    cfg.enable_epoch_free_lookahead = epoch_free;
    cfg.max_lookahead_cycles = max_lookahead;
    cfg.epoch_size = 64;

    TickSimulation sim(cfg);
    constexpr uint32_t kWork = 1500;
    auto* A = sim.createUnit<Node>("A", 11, kWork);
    auto* B = sim.createUnit<Node>("B", 22, kWork);
    auto* C = sim.createUnit<Node>("C", 33, kWork);
    auto* D = sim.createUnit<Node>("D", 44, kWork);
    sim.connect(A->out, B->in, 1);
    sim.connect(B->out, C->in, 1);
    sim.connect(C->out, D->in, 1);
    sim.connect(D->out, A->in, 1);  // close the cycle; one producer per port -> SPSC
    sim.initialize();
    sim.run(cycles);
    return {A->checksum() ^ B->checksum() ^ C->checksum() ^ D->checksum(), sim.epochFreeRunCount(),
            sim.rebalanceCount(), sim.useParallelExecution()};
}

// The SPSC lock-free ring (USABLE_CAPACITY, 4096) is bounded even for unlimited
// ports, so the gate must cover SPSC edges too — not just MPSC direct lanes.
void verify_spsc_gate(uint64_t cycles, unsigned hw) {
    if (hw < 4) return;
    const uint64_t ref =
        runCycle(/*threads=*/1, /*epoch_free=*/false, /*max_lookahead=*/100, cycles).checksum;

    // Small lookahead fits the SPSC ring -> engages, matches the reference.
    RunResult ok = runCycle(/*threads=*/4, /*epoch_free=*/true, /*max_lookahead=*/64, cycles);
    check(ok.checksum == ref, "spsc-gate epoch-free == ref (engaged)");
    check(ok.epoch_free_runs > 0, "spsc-gate epoch-free engages within SPSC ring");

    // Lookahead beyond the SPSC ring -> clamp, stay epoch-free, still matches.
    RunResult clamped =
        runCycle(/*threads=*/4, /*epoch_free=*/true, /*max_lookahead=*/5000, cycles);
    check(clamped.checksum == ref, "spsc-clamp epoch-free == ref");
    check(clamped.epoch_free_runs > 0, "spsc-clamp keeps epoch-free past configured SPSC ring");
}

void verify_dynamic_rebalance_uses_epoch_free(uint64_t cycles, unsigned hw) {
    if (hw < 2) return;
    const uint64_t ref = runOnce(2, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                                 /*max_lookahead=*/100, cycles)
                             .checksum;

    RunResult dynamic = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                                /*max_lookahead=*/64, cycles, /*out_rate=*/1,
                                /*scheduler_timeline=*/false, /*dynamic_rebalance=*/true);
    check(dynamic.checksum == ref, "dynamic-rebalance epoch-free == ref");
    check(dynamic.epoch_free_runs > 0, "dynamic rebalance keeps epoch-free enabled");
}

void verify_dynamic_rebalance_clamps_headroom(uint64_t cycles, unsigned hw) {
    if (hw < 2) return;
    const uint64_t ref = runOnce(2, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                                 /*max_lookahead=*/100, cycles)
                             .checksum;

    RunResult far = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                            /*max_lookahead=*/5000, cycles, /*out_rate=*/1,
                            /*scheduler_timeline=*/false, /*dynamic_rebalance=*/true);
    check(far.checksum == ref, "dynamic-rebalance transport-clamp epoch-free == ref");
    check(far.epoch_free_runs > 0, "dynamic rebalance keeps epoch-free with clamped lookahead");

    const uint64_t ref_d =
        runOnce(5000, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                /*max_lookahead=*/100, cycles)
            .checksum;
    RunResult unsafe = runOnce(5000, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                               /*max_lookahead=*/64, cycles, /*out_rate=*/1,
                               /*scheduler_timeline=*/false, /*dynamic_rebalance=*/true);
    check(unsafe.checksum == ref_d, "dynamic-rebalance headroom resize == ref");
    check(unsafe.epoch_free_runs > 0, "dynamic rebalance keeps epoch-free for long delay");

    const size_t kUnlimited = OutPort<uint64_t>::UNLIMITED_CAPACITY;
    RunResult uncapped = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                                 /*max_lookahead=*/64, cycles, /*out_rate=*/kUnlimited,
                                 /*scheduler_timeline=*/false, /*dynamic_rebalance=*/true);
    check(uncapped.checksum == ref, "dynamic-rebalance unproven default-rate == ref");
    check(uncapped.epoch_free_runs == 0,
          "dynamic rebalance unproven default-rate vetoes epoch-free");
    check(!uncapped.parallel,
          "dynamic rebalance unproven default-rate selects sequential execution");
    RunResult declared = runOnce(2, 5, /*threads=*/2, /*lookahead=*/true, /*epoch_free=*/true,
                                 /*max_lookahead=*/64, cycles, /*out_rate=*/kUnlimited,
                                 /*scheduler_timeline=*/false, /*dynamic_rebalance=*/true,
                                 /*edge_capacity=*/128, /*edge_rate=*/1);
    check(declared.checksum == ref, "dynamic-rebalance declared edge rate == ref");
    check(declared.epoch_free_runs > 0, "dynamic rebalance declared edge rate keeps epoch-free");
}

observe::ObservationYAMLConfig observationConfig(const std::filesystem::path& output,
                                                 bool counters_enabled, uint64_t period) {
    observe::ObservationYAMLConfig cfg;
    cfg.enabled = true;
    cfg.output_dir = output.string();
    cfg.queue_capacity = 256 * 1024;
    cfg.counters.enabled = counters_enabled;
    cfg.counters.csv_output = counters_enabled;
    cfg.counters.periodic_dump_cycles = period;
    cfg.counters.dump_on_shutdown = true;
    cfg.timeline.enabled = false;
    cfg.unified_logging.enabled = false;
    return cfg;
}

std::set<uint64_t> readCounterCycles(const std::filesystem::path& csv) {
    std::ifstream input(csv);
    std::set<uint64_t> cycles;
    std::string line;
    if (!std::getline(input, line)) return cycles;
    while (std::getline(input, line)) {
        const size_t comma = line.find(',');
        const std::string cycle = line.substr(0, comma);
        if (!cycle.empty()) cycles.insert(std::stoull(cycle));
    }
    return cycles;
}

std::vector<uint64_t> readCounterColumn(const std::filesystem::path& csv,
                                        const std::string& column) {
    std::ifstream input(csv);
    std::string line;
    if (!std::getline(input, line)) return {};

    size_t column_index = SIZE_MAX;
    size_t index = 0;
    size_t begin = 0;
    while (begin <= line.size()) {
        const size_t end = line.find(',', begin);
        if (line.substr(begin, end - begin) == column) {
            column_index = index;
            break;
        }
        if (end == std::string::npos) break;
        begin = end + 1;
        ++index;
    }
    if (column_index == SIZE_MAX) return {};

    std::vector<uint64_t> values;
    while (std::getline(input, line)) {
        index = 0;
        begin = 0;
        while (begin <= line.size()) {
            const size_t end = line.find(',', begin);
            if (index == column_index) {
                values.push_back(std::stoull(line.substr(begin, end - begin)));
                break;
            }
            if (end == std::string::npos) break;
            begin = end + 1;
            ++index;
        }
    }
    return values;
}

void verify_idle_and_active_owner_samples(unsigned hw) {
    if (hw < 2) return;
    struct Actor final : TickableUnit, observe::ObservableUnit {
        using TickableUnit::TickableUnit;
        std::optional<observe::CounterId> ticks;
        void tick() override {
            if (ticks) observationContext()->count(*ticks);
        }
    };

    namespace fs = std::filesystem;
    const auto output = fs::temp_directory_path() / "chronon-periodic-idle-active";
    auto& manager = observe::ObservationManager::instance();
    manager.reset();
    auto observation = observationConfig(output, true, 2);
    observation.service_buffer_bytes = 65536;
    manager.initialize(observation);
    {
        TickSimulationConfig cfg;
        cfg.num_threads = 2;
        cfg.enable_dynamic_rebalance = false;
        cfg.max_lookahead_cycles = 200;
        cfg.initial_partition_sync_cost_ns = 0;
        TickSimulation sim(cfg);
        std::array<Actor*, 4> actors{};
        for (size_t i = 0; i < actors.size(); ++i) {
            auto* actor = actors[i] = sim.createUnit<Actor>("actor" + std::to_string(i));
            actor->setObservationContext(manager.createContextForUnit(
                actor->name(), [actor] { return actor->localCycle(); }));
        }
        sim.initialize();
        check(sim.useParallelExecution(), "mixed activity uses static epoch-free execution");

        // Observe two owners sharing one worker to isolate its publication order.
        // A single idle hop across all samples would enqueue 84,000 bytes,
        // forcing the 64 KiB reorder arena to flush half-filled CSV rows.
        std::array<std::vector<Actor*>, 2> workers;
        for (auto* actor : actors) workers.at(sim.assignedThread(actor)).push_back(actor);
        const auto& pair = workers[0].size() >= 2 ? workers[0] : workers[1];
        pair[0]->sleepForever();
        for (auto* actor : {pair[0], pair[1]}) {
            auto& counters = actor->observationContext()->counters();
            actor->ticks = counters.addCounter("ticks");
            for (int i = 1; i < 100; ++i) counters.addCounter("other" + std::to_string(i));
        }
        manager.reregisterAllCounters();
        manager.startBackend();
        check(sim.run(200) == 200, "mixed activity reaches its exact sample boundary");
        manager.stopBackend();

        const auto csv = manager.backend()->outputDir() / "counters.csv";
        std::set<uint64_t> boundaries;
        for (uint64_t cycle = 2; cycle <= 200; cycle += 2) boundaries.insert(cycle);
        check(readCounterCycles(csv) == boundaries, "all nominal sample cycles reach the CSV");
        check(readCounterColumn(csv, pair[0]->name() + ".ticks") == std::vector<uint64_t>(100, 0),
              "idle owner contributes one value per boundary");
        check(readCounterColumn(csv, pair[1]->name() + ".ticks") == std::vector<uint64_t>(100, 2),
              "active owner contributes two ticks per boundary");
    }
    manager.reset();
    fs::remove_all(output);
}

void verify_remaining_schedulers_use_spsc_periodic_snapshots(unsigned hw) {
    namespace fs = std::filesystem;
    struct Mode {
        const char* name;
        bool parallel;
        bool direct_run;
        bool idle;
    };
    const std::array modes{
        Mode{"sequential", false, false, false}, Mode{"sequential-run", false, true, false},
        Mode{"epoch-free", hw >= 2, false, false}, Mode{"epoch-free-idle", hw >= 2, false, true}};
    for (const auto& mode : modes) {
        const fs::path output =
            fs::temp_directory_path() / (std::string("chronon-periodic-") + mode.name);
        fs::remove_all(output);
        auto& manager = observe::ObservationManager::instance();
        manager.reset();
        auto obs_config = observationConfig(output, true, 37);
        obs_config.unified_logging.enabled = true;
        manager.initialize(obs_config);

        TickSimulationConfig cfg;
        cfg.num_threads = 2;
        cfg.enable_parallel = mode.parallel;
        cfg.enable_lookahead = true;
        cfg.enable_epoch_free_lookahead = true;
        cfg.enable_dynamic_rebalance = false;
        cfg.max_lookahead_cycles = 64;
        cfg.initial_partition_sync_cost_ns = 0.0;
        TickSimulation sim(cfg);
        std::array<Node*, 4> nodes{
            sim.createUnit<Node>("A", 11, 1500), sim.createUnit<Node>("B", 22, 1500),
            sim.createUnit<Node>("C", 33, 1500), sim.createUnit<Node>("D", 44, 1500)};
        if (mode.idle) {
            for (Node* node : nodes) node->sleepForever();
        }
        for (Node* node : nodes) {
            auto* context = manager.createContextForUnit(
                node->name(), [node]() noexcept { return node->localCycle(); });
            node->setObservationContext(context);
        }
        sim.initialize();
        check(sim.useParallelExecution() == mode.parallel,
              std::string(mode.name) + " selected the expected scheduler");
        manager.reregisterAllCounters();
        nodes.front()->info<"runtime observation after counter registration">();
        manager.startBackend();

        const uint64_t cycles = mode.direct_run ? 296 : 300;
        const size_t shared_before = manager.sharedQueue()->bytesWritten();
        const uint64_t executed =
            mode.direct_run ? sim.run(cycles) : sim.runUntilTermination(cycles);
        const size_t shared_after = manager.sharedQueue()->bytesWritten();
        manager.dumpFinalCounterSnapshot(executed);
        manager.stopBackend();

        std::set<uint64_t> expected;
        for (uint64_t boundary = 37; boundary <= cycles; boundary += 37) {
            expected.insert(boundary);
        }
        if (cycles % 37 != 0) expected.insert(cycles);
        const fs::path csv = output / "latest" / "counters.csv";
        check(readCounterCycles(csv) == expected,
              std::string(mode.name) + " uses nominal periodic counter boundaries");
        check(shared_after == shared_before,
              std::string(mode.name) + " periodic counters bypass the shared pull queue");
        for (const char* node : {"A", "B", "C", "D"}) {
            const auto values = readCounterColumn(csv, std::string(node) + ".ticks");
            const uint64_t expected_ticks = mode.idle ? 0 : cycles;
            check(std::accumulate(values.begin(), values.end(), uint64_t{0}) == expected_ticks,
                  std::string(mode.name) + " preserves interval deltas for " + node);
            check(values.size() == expected.size(),
                  std::string(mode.name) + " emits every crossed periodic boundary for " + node);
        }
        const auto runtime_stats = readCounterColumn(csv, "A.obs_info_emitted");
        check(runtime_stats.size() == expected.size(),
              std::string(mode.name) + " includes observation stats created after registration");
        manager.reset();
        fs::remove_all(output);
    }
}

void verify_epoch_free_pushes_periodic_snapshots_without_reentry(unsigned hw,
                                                                 bool dynamic_rebalance) {
    if (hw < 2) return;
    namespace fs = std::filesystem;
    const fs::path output =
        fs::temp_directory_path() / (dynamic_rebalance ? "chronon-epoch-free-dynamic-periodic-test"
                                                       : "chronon-epoch-free-periodic-test");
    fs::remove_all(output);

    auto& manager = observe::ObservationManager::instance();
    manager.reset();
    manager.initialize(observationConfig(output, true, 37));

    TickSimulationConfig cfg;
    cfg.num_threads = 2;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = dynamic_rebalance;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;

    TickSimulation sim(cfg);
    constexpr uint32_t kWork = 1500;
    auto* A = sim.createUnit<Node>("A", 11, kWork);
    auto* B = sim.createUnit<Node>("B", 22, kWork);
    auto* C = sim.createUnit<Node>("C", 33, kWork);
    auto* D = sim.createUnit<Node>("D", 44, kWork);
    sim.connect(A->out, C->in, 2);
    sim.connect(B->out, C->in, 5);
    sim.connect(C->out, D->in, 1);
    sim.connect(D->out, A->in, 1);
    sim.connect(D->out, B->in, 1);

    for (Node* node : {A, B, C, D}) {
        auto* context = manager.createContextForUnit(
            node->name(), [node]() noexcept { return node->localCycle(); });
        node->setObservationContext(context);
    }
    sim.initialize();
    manager.reregisterAllCounters();
    manager.startBackend();

    constexpr uint64_t cycles = 300;
    const size_t shared_bytes_before = manager.sharedQueue()->bytesWritten();
    const uint64_t executed = sim.runUntilTermination(cycles);
    const size_t shared_bytes_after_run = manager.sharedQueue()->bytesWritten();
    manager.dumpFinalCounterSnapshot(executed);
    manager.stopBackend();

    const uint64_t reference =
        runOnce(2, 5, /*threads=*/1, /*lookahead=*/false, /*epoch_free=*/false,
                /*max_lookahead=*/64, cycles)
            .checksum;
    const uint64_t digest = A->checksum() ^ B->checksum() ^ C->checksum() ^ D->checksum();
    const std::string mode = dynamic_rebalance ? "dynamic" : "static";
    check(digest == reference,
          "periodic observation " + mode + " epoch-free digest == sequential reference");
    check(sim.epochFreeRunCount() == 1,
          "periodic observation " + mode + " keeps one epoch-free scheduler invocation");
    check(shared_bytes_after_run == shared_bytes_before,
          mode + " epoch-free counters bypass the mutex-protected shared queue");

    const auto snapshot_cycles = readCounterCycles(output / "latest" / "counters.csv");
    std::set<uint64_t> expected;
    for (uint64_t boundary = 37; boundary < cycles; boundary += 37) {
        expected.insert(boundary);
    }
    expected.insert(cycles);
    if (snapshot_cycles != expected) {
        std::cout << "    observed counter cycles:";
        for (uint64_t cycle : snapshot_cycles) std::cout << ' ' << cycle;
        std::cout << "\n";
    }
    check(snapshot_cycles == expected, mode +
                                           " epoch-free pushes periodic and final snapshots "
                                           "without truncation");
    for (const char* node : {"A", "B", "C", "D"}) {
        const auto values =
            readCounterColumn(output / "latest" / "counters.csv", std::string(node) + ".ticks");
        const uint64_t sum = std::accumulate(values.begin(), values.end(), uint64_t{0});
        check(sum == cycles,
              mode + " epoch-free preserves all interval counter deltas for " + node);
        check(
            values.size() == expected.size() &&
                std::all_of(values.begin(), values.end(), [](uint64_t value) { return value > 0; }),
            mode + " epoch-free emits every owner at every periodic boundary for " + node);
    }

    manager.reset();
    fs::remove_all(output);
}

void verify_periodic_snapshots_follow_dynamic_migration(unsigned hw) {
    if (hw < 3) return;
    namespace fs = std::filesystem;
    const fs::path output =
        fs::temp_directory_path() / "chronon-epoch-free-migration-periodic-test";
    fs::remove_all(output);

    auto& manager = observe::ObservationManager::instance();
    manager.reset();
    constexpr uint64_t period = 257;
    manager.initialize(observationConfig(output, true, period));

    TickSimulationConfig cfg;
    cfg.num_threads = 3;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = true;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;
    cfg.rebalance_check_interval_cycles = 64;
    cfg.rebalance_imbalance_threshold = 1.05;
    cfg.rebalance_min_gain = 0.0;
    cfg.rebalance_cooldown_cycles = 0;
    cfg.initial_partition_sync_cost_ns = 0.0;

    TickSimulation sim(cfg);
#ifdef CHRONON_SANITIZER_BUILD
    constexpr std::array<uint32_t, 4> work{6000, 300, 300, 4000};
    constexpr uint64_t cycles = 8192;
#else
    constexpr std::array<uint32_t, 4> work{12000, 300, 300, 8000};
    constexpr uint64_t cycles = 16384;
#endif
    auto* H0 = sim.createUnit<Node>("heavy0", 11, work[0]);
    auto* H1 = sim.createUnit<Node>("heavy1", 22, work[1]);
    auto* H2 = sim.createUnit<Node>("heavy2", 33, work[2]);
    auto* H3 = sim.createUnit<Node>("heavy3", 44, work[3]);
    auto* sink = sim.createUnit<CounterSink>();
    sim.connect(H0->out, sink->in, 1);
    sim.connect(H1->out, sink->in, 1);
    sim.connect(H2->out, sink->in, 1);
    sim.connect(H3->out, sink->in, 1);

    for (observe::ObservableUnit* unit :
         {static_cast<observe::ObservableUnit*>(H0), static_cast<observe::ObservableUnit*>(H1),
          static_cast<observe::ObservableUnit*>(H2), static_cast<observe::ObservableUnit*>(H3),
          static_cast<observe::ObservableUnit*>(sink)}) {
        auto* tickable = dynamic_cast<TickableUnit*>(unit);
        auto* context = manager.createContextForUnit(
            tickable->name(), [tickable]() noexcept { return tickable->localCycle(); });
        unit->setObservationContext(context);
    }
    sim.initialize();
    manager.reregisterAllCounters();
    manager.startBackend();

    const size_t shared_bytes_before = manager.sharedQueue()->bytesWritten();
    const uint64_t executed = sim.runUntilTermination(cycles);
    const size_t shared_bytes_after_run = manager.sharedQueue()->bytesWritten();
    manager.dumpFinalCounterSnapshot(executed);
    manager.stopBackend();

    check(sim.epochFreeRunCount() == 1,
          "periodic counter migration keeps one epoch-free scheduler invocation");
    check(sim.rebalanceCount() > 0,
          "periodic counter migration test moves ownership between workers");
    check(shared_bytes_after_run == shared_bytes_before,
          "migrated periodic counters bypass the mutex-protected shared queue");

    const fs::path csv = output / "latest" / "counters.csv";
    std::set<uint64_t> expected;
    for (uint64_t boundary = period; boundary < cycles; boundary += period) {
        expected.insert(boundary);
    }
    expected.insert(cycles);
    check(readCounterCycles(csv) == expected,
          "migration preserves every nominal periodic counter boundary");
    for (const char* unit : {"heavy0", "heavy1", "heavy2", "heavy3", "sink"}) {
        const auto values = readCounterColumn(csv, std::string(unit) + ".ticks");
        const uint64_t sum = std::accumulate(values.begin(), values.end(), uint64_t{0});
        check(sum == cycles,
              std::string("migration preserves all interval counter deltas for ") + unit);
        check(
            values.size() == expected.size() &&
                std::all_of(values.begin(), values.end(), [](uint64_t value) { return value > 0; }),
            std::string("migration emits every owner at every boundary for ") + unit);
    }

    manager.reset();
    fs::remove_all(output);
}

void verify_disabled_counters_add_no_boundaries(unsigned hw) {
    if (hw < 2) return;
    auto& manager = observe::ObservationManager::instance();
    manager.reset();
    manager.initialize(observationConfig({}, false, 7));

    TickSimulationConfig cfg;
    cfg.num_threads = 2;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = false;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;

    TickSimulation sim(cfg);
    constexpr uint32_t kWork = 1500;
    auto* A = sim.createUnit<Node>("A", 11, kWork);
    auto* B = sim.createUnit<Node>("B", 22, kWork);
    auto* C = sim.createUnit<Node>("C", 33, kWork);
    auto* D = sim.createUnit<Node>("D", 44, kWork);
    sim.connect(A->out, C->in, 2);
    sim.connect(B->out, C->in, 5);
    sim.connect(C->out, D->in, 1);
    sim.connect(D->out, A->in, 1);
    sim.connect(D->out, B->in, 1);
    sim.initialize();
    sim.runUntilTermination(100);
    check(sim.epochFreeRunCount() == 1, "disabled counters add no scheduler boundaries");
    manager.reset();
}

void verify_final_snapshot_survives_worker_termination(unsigned hw) {
    if (hw < 2) return;
    namespace fs = std::filesystem;
    const fs::path output = fs::temp_directory_path() / "chronon-epoch-free-final-snapshot-test";
    fs::remove_all(output);

    auto& manager = observe::ObservationManager::instance();
    manager.reset();
    manager.initialize(observationConfig(output, true, 0));

    TickSimulationConfig cfg;
    cfg.num_threads = 2;
    cfg.enable_parallel = true;
    cfg.enable_lookahead = true;
    cfg.enable_dynamic_rebalance = false;
    cfg.enable_epoch_free_lookahead = true;
    cfg.max_lookahead_cycles = 64;

    TickSimulation sim(cfg);
    sim.createUnit<TerminatorNode>(113);
    constexpr uint32_t kWork = 1500;
    auto* A = sim.createUnit<Node>("A", 11, kWork);
    auto* B = sim.createUnit<Node>("B", 22, kWork);
    auto* C = sim.createUnit<Node>("C", 33, kWork);
    auto* D = sim.createUnit<Node>("D", 44, kWork);
    sim.connect(A->out, B->in, 1);
    sim.connect(B->out, C->in, 1);
    sim.connect(C->out, D->in, 1);
    sim.connect(D->out, A->in, 1);

    for (Node* node : {A, B, C, D}) {
        auto* context = manager.createContextForUnit(
            node->name(), [node]() noexcept { return node->localCycle(); });
        node->setObservationContext(context);
    }
    sim.initialize();
    manager.reregisterAllCounters();
    manager.startBackend();

    const uint64_t executed = sim.runUntilTermination(1000);
    manager.dumpFinalCounterSnapshot(executed);
    manager.stopBackend();

    const auto snapshot_cycles = readCounterCycles(output / "latest" / "counters.csv");
    check(sim.wasTerminationRequested(), "worker requests termination with observation active");
    check(snapshot_cycles.contains(executed),
          "final partial snapshot is drained after worker termination");

    manager.reset();
    fs::remove_all(output);
}

void verify_periodic_snapshots_retry_under_congestion(unsigned hw) {
    struct NoisyActor final : TickableUnit, observe::ObservableUnit {
        using TickableUnit::TickableUnit;
        std::optional<observe::CounterId> ticks;
        void tick() override {
            if (ticks) observationContext()->count(*ticks);
            for (int i = 0; i < 4; ++i) {
                info<"periodic congestion padding payload for retry validation">();
            }
        }
    };

    struct Mode {
        const char* name;
        bool parallel;
        bool dynamic_rebalance;
    };
    const std::array modes{
        Mode{"sequential", false, false},
        Mode{"epoch-free-static", hw >= 2, false},
        Mode{"epoch-free-dynamic", hw >= 2, true},
    };

    namespace fs = std::filesystem;
    for (const auto& mode : modes) {
        if (mode.dynamic_rebalance && !mode.parallel) continue;
        const auto output =
            fs::temp_directory_path() / (std::string("chronon-periodic-retry-") + mode.name);
        fs::remove_all(output);

        auto& manager = observe::ObservationManager::instance();
        manager.reset();
        auto obs_cfg = observationConfig(output, true, 2);
        obs_cfg.queue_capacity = 4096;
        obs_cfg.unified_logging.enabled = true;
        obs_cfg.unified_logging.info_channel.enabled = true;
        obs_cfg.backpressure = observe::BackpressurePolicy::SpinWait;
        manager.initialize(obs_cfg);
        const uint64_t dropped_before =
            observe::ThreadContextManager::instance().totalDroppedCount();

        {
            TickSimulationConfig cfg;
            cfg.num_threads = mode.parallel ? 2 : 1;
            cfg.enable_parallel = mode.parallel;
            cfg.enable_lookahead = true;
            cfg.enable_epoch_free_lookahead = true;
            cfg.enable_dynamic_rebalance = mode.dynamic_rebalance;
            cfg.max_lookahead_cycles = 64;
            cfg.initial_partition_sync_cost_ns = 0.0;
            TickSimulation sim(cfg);

            std::vector<NoisyActor*> actors;
            const size_t actor_count = mode.parallel ? 4 : 1;
            for (size_t i = 0; i < actor_count; ++i) {
                auto* actor = sim.createUnit<NoisyActor>("noisy" + std::to_string(i));
                actor->setObservationContext(manager.createContextForUnit(
                    actor->name(), [actor]() noexcept { return actor->localCycle(); }));
                actors.push_back(actor);
            }
            sim.initialize();
            check(sim.useParallelExecution() == mode.parallel,
                  std::string(mode.name) + " congestion retry selected expected scheduler");

            for (auto* actor : actors) {
                auto& counters = actor->observationContext()->counters();
                actor->ticks = counters.addCounter("ticks");
                for (int i = 1; i < 80; ++i) {
                    counters.addCounter("pad" + std::to_string(i));
                }
            }
            manager.reregisterAllCounters();
            manager.startBackend();

            constexpr uint64_t cycles = 200;
            check(sim.run(cycles) == cycles,
                  std::string(mode.name) + " congestion retry completed all cycles");
            if (mode.parallel) {
                check(sim.epochFreeRunCount() > 0,
                      std::string(mode.name) + " congestion retry used epoch-free execution");
            }
            manager.stopBackend();

            const auto csv = manager.backend()->outputDir() / "counters.csv";
            std::set<uint64_t> expected_cycles;
            for (uint64_t c = 2; c <= cycles; c += 2) {
                expected_cycles.insert(c);
            }
            check(readCounterCycles(csv) == expected_cycles,
                  std::string(mode.name) + " congestion retry emits every nominal boundary");
            for (auto* actor : actors) {
                check(readCounterColumn(csv, actor->name() + ".ticks") ==
                          std::vector<uint64_t>(cycles / 2, 2),
                      std::string(mode.name) +
                          " congestion retry preserves per-interval delta for " + actor->name());
            }
            check(observe::ThreadContextManager::instance().totalDroppedCount() == dropped_before,
                  std::string(mode.name) + " congestion retry records no false drops");
        }

        manager.reset();
        fs::remove_all(output);
    }
}

void verify_periodic_snapshots_exhausted_throws(unsigned hw) {
    struct HeavyActor final : TickableUnit, observe::ObservableUnit {
        using TickableUnit::TickableUnit;
        void tick() override {}
    };

    struct Mode {
        const char* name;
        bool parallel;
        bool dynamic_rebalance;
    };
    const std::array modes{
        Mode{"sequential", false, false},
        Mode{"epoch-free-static", hw >= 2, false},
        Mode{"epoch-free-dynamic", hw >= 2, true},
    };

    namespace fs = std::filesystem;
    for (const auto& mode : modes) {
        if (mode.dynamic_rebalance && !mode.parallel) continue;
        const auto output =
            fs::temp_directory_path() / (std::string("chronon-periodic-exhausted-") + mode.name);
        fs::remove_all(output);

        auto& manager = observe::ObservationManager::instance();
        manager.reset();
        auto obs_cfg = observationConfig(output, true, 2);
        obs_cfg.queue_capacity = 4096;
        manager.initialize(obs_cfg);

        {
            TickSimulationConfig cfg;
            cfg.num_threads = mode.parallel ? 2 : 1;
            cfg.enable_parallel = mode.parallel;
            cfg.enable_lookahead = true;
            cfg.enable_epoch_free_lookahead = true;
            cfg.enable_dynamic_rebalance = mode.dynamic_rebalance;
            cfg.max_lookahead_cycles = 16;
            cfg.initial_partition_sync_cost_ns = 0.0;
            TickSimulation sim(cfg);

            std::vector<HeavyActor*> actors;
            const size_t actor_count = mode.parallel ? 4 : 1;
            for (size_t i = 0; i < actor_count; ++i) {
                auto* actor = sim.createUnit<HeavyActor>("heavy" + std::to_string(i));
                actor->setObservationContext(manager.createContextForUnit(
                    actor->name(), [actor]() noexcept { return actor->localCycle(); }));
                actors.push_back(actor);
            }
            sim.initialize();
            check(sim.useParallelExecution() == mode.parallel,
                  std::string(mode.name) + " exhaustion selected expected scheduler");

            auto& counters = actors.front()->observationContext()->counters();
            for (int i = 0; i < 520; ++i) {
                counters.addCounter("c" + std::to_string(i));
            }
            manager.reregisterAllCounters();
            manager.startBackend();

            bool threw_expected = false;
            try {
                (void)sim.run(4);
            } catch (const std::runtime_error& err) {
                threw_expected =
                    std::string(err.what()).find("periodic counter snapshot queue exhausted") !=
                    std::string::npos;
            }
            check(threw_expected,
                  std::string(mode.name) + " oversize periodic snapshot throws queue exhausted");
            manager.stopBackend();
        }

        manager.reset();
        fs::remove_all(output);
    }
}

}  // namespace

int main(int argc, char** argv) {
    std::cout << "=== Epoch-free lookahead determinism test ===\n";
    unsigned hw = std::thread::hardware_concurrency();
    if (hw == 0) hw = 2;
    std::cout << "  (hardware_concurrency = " << hw << ")\n";

    if (argc >= 2) {
        const std::string mode = argv[1];
        if (mode == "retry") {
            verify_periodic_snapshots_retry_under_congestion(hw);
            std::cout << "\n=== Results: " << g_pass << " passed, " << g_fail << " failed ===\n";
            return g_fail == 0 ? 0 : 1;
        }
        if (mode == "exhausted") {
            verify_periodic_snapshots_exhausted_throws(hw);
            std::cout << "\n=== Results: " << g_pass << " passed, " << g_fail << " failed ===\n";
            return g_fail == 0 ? 0 : 1;
        }
        std::cerr << "Unknown mode: " << mode << "\n";
        return 2;
    }

    const uint64_t cycles = 1500;

    verify(1, 1, cycles, hw);
    verify(1, 3, cycles, hw);
    verify(3, 1, cycles, hw);
    verify(1, 8, cycles, hw);
    verify(2, 5, cycles, hw);

    verify_transport_headroom(cycles, hw);
    verify_spsc_gate(cycles, hw);
    verify_dynamic_rebalance_uses_epoch_free(cycles, hw);
    verify_dynamic_rebalance_clamps_headroom(cycles, hw);
    verify_scheduler_timeline_does_not_veto_epoch_free(cycles, hw);
    verify_run_until_termination_uses_epoch_free(hw);
    verify_run_until_termination_default_max_after_warmup(hw);
    verify_run_until_termination_accounts_nonzero_worker(hw);
    verify_idle_and_active_owner_samples(hw);
    verify_remaining_schedulers_use_spsc_periodic_snapshots(hw);
    verify_epoch_free_pushes_periodic_snapshots_without_reentry(hw, false);
    verify_epoch_free_pushes_periodic_snapshots_without_reentry(hw, true);
    verify_periodic_snapshots_follow_dynamic_migration(hw);
    verify_disabled_counters_add_no_boundaries(hw);
    verify_final_snapshot_survives_worker_termination(hw);

    std::cout << "\n=== Results: " << g_pass << " passed, " << g_fail << " failed ===\n";
    return g_fail == 0 ? 0 : 1;
}
