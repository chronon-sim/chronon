// Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
// Author: Haomeng Wang <chang_yun@outlook.com>
// SPDX-License-Identifier: MPL-2.0
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

/// @file
/// Core TickSimulation methods: initialization, run entry points,
/// sequential/parallel dispatch, dependency analysis, and utilities.

#include "TickSimulation.hpp"

#include <algorithm>
#include <exception>
#include <numeric>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>

#include "../../observe/ObservableUnit.hpp"
#include "../../observe/ObservationManager.hpp"
#include "TickSimulationCycleUtils.hpp"

namespace chronon::sender {

// ---------------------------------------------------------------------------
// Initialization
// ---------------------------------------------------------------------------

void TickSimulation::initialize() {
    if (finalized_) throw std::logic_error("cannot initialize a finalized simulation");
    if (initialized_) return;
    if (initialization_started_)
        throw std::logic_error("simulation initialization already started or failed");
    initialization_started_ = true;
    observe::ObservationManager::instance().registerSimulation(this);
    observation_registered_ = true;

    if (clock_mode_) {
        // Clock topology already validates zero-delay cycles and fixes the
        // canonical unit order. Build the final dependency graph just once.
        prepareClockTopology_();
        buildDependencyGraph();
    } else {
        buildDependencyGraph(false);
        validateNoZeroDelayCycles_();
        // Topologically reorder so zero-delay producers tick before same-cycle
        // consumers. Full-graph SCC condensation handles registered feedback;
        // creation order is a tie-break only. Rebuild after finalizing indices.
        reorderUnitsTopologically_();
        buildDependencyGraph();
    }

    // Remap pre-computed costs to the new index order.
    // setPrecomputedUnitCosts() stores costs in creation order (by unit
    // id), so we permute the cost vector to match the reordered indices.
    if (has_precomputed_costs_ && precomputed_unit_costs_.size() == unit_ptrs_.size()) {
        std::vector<double> remapped(unit_ptrs_.size());
        for (size_t i = 0; i < unit_ptrs_.size(); ++i) {
            uint32_t orig_idx = unit_ptrs_[i]->id();
            if (orig_idx < precomputed_unit_costs_.size()) {
                remapped[i] = precomputed_unit_costs_[orig_idx];
            }
        }
        precomputed_unit_costs_ = std::move(remapped);
    }

    // Delay-zero connectivity remains distinct from additional scheduler
    // co-location constraints, which are built after capacities are final.
    has_tight_connections_ = hasTightConnections();

    auto& obs_mgr = observe::ObservationManager::instance();
    if (obs_mgr.isEnabled()) {
        // Standalone callers may have started observation before initialization.
        // Preserve their active scheduler and I/O jobs; attach only before startup.
        if (auto* backend = obs_mgr.backend(); backend && !backend->isRunning())
            backend->attachScheduler(hostServices());
        observe_ctx_ = obs_mgr.createContextForUnit(
            "simulation",
            [this]() {
                if (clock_mode_)
                    return static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::steady_clock::now().time_since_epoch())
                            .count());
                return current_cycle_;
            },
            0);
        if (clock_mode_ && observe_ctx_) observe_ctx_->useThreadCycleOverride(false);
        if (clock_mode_) {
            for (auto* unit : unit_ptrs_) {
                auto* observable = dynamic_cast<observe::ObservableUnit*>(unit);
                if (!observable) continue;
                auto* context = observable->observationContext();
                if (!context) {
                    context = obs_mgr.createContextForUnit(unit->fullPath(),
                                                           [unit] { return unit->localCycle(); });
                    observable->setObservationContext(context);
                }
                if (context) {
                    obs_mgr.bindClockSource(*context, unit->clockDomain());
                    context->setClockLifecycle(SimTime{}, 1);
                }
            }
        }
    }

    termination_ctrl_.setStopSource(&*stop_source_);

    // Initialize units BEFORE selectExecutionMode_() so tick() is callable
    // during cost profiling.
    for (auto& unit : units_) {
        unit->setTerminationController(&termination_ctrl_);
        unit->initialize();
        if (clock_mode_) {
            auto* observable = dynamic_cast<observe::ObservableUnit*>(unit.get());
            if (observable && observable->observationContext())
                observable->observationContext()->setClockLifecycle({});
        }
        unit->state_ = UnitState::Initialized;
    }

    // Validate all explicit fan-in depths before applying any override. A
    // connection's capacity configures the shared destination, not a private lane.
    std::unordered_map<void*, size_t> destination_depths;
    for (auto* connection : connections_) {
        if (auto depth = connection->destinationDepthOverride()) {
            auto [entry, inserted] = destination_depths.emplace(connection->destPortPtr(), *depth);
            if (!inserted && entry->second != *depth)
                throw std::invalid_argument("conflicting destination depths for input port " +
                                            std::string(connection->destinationPortName()));
        }
    }
    for (auto* connection : connections_) connection->prepareRegisteredCapacity();

    // Unit::initialize() may finalize Port capacities. Discover transparent
    // transports only after those model-visible settings are stable, but
    // before thread assignment chooses physical queue adapters and computes
    // cross-thread headroom dependencies.
    transparent_broadcast_connection_count_ = optimizeTransparentBroadcasts_();

    if (config_.enable_parallel) buildSchedulingClusters_();

    selectExecutionMode_();
    initClusterActivityScheduling_();

    // Counter snapshot ownership follows stable scheduler clusters rather
    // than worker IDs, so runtime cluster migration does not invalidate the
    // precomputed lock-free snapshot plans.
    size_t max_counter_owner = 0;
    bool has_counter_owner = false;
    for (size_t i = 0; i < unit_ptrs_.size(); ++i) {
        // Pure sequential configurations do not build scheduler clusters. All
        // their counters still have one real writer, represented by owner 0.
        const size_t owner =
            i < unit_to_cluster_.size() ? unit_to_cluster_[i] : (clock_mode_ ? i : 0);
        auto* observable = dynamic_cast<observe::ObservableUnit*>(unit_ptrs_[i]);
        if (observable && observable->observationContext()) {
            observable->observationContext()->setCounterOwnerId(owner);
            max_counter_owner = std::max(max_counter_owner, owner);
            has_counter_owner = true;
        }
    }
    counter_owner_ids_.resize(has_counter_owner ? max_counter_owner + 1 : 0);
    std::iota(counter_owner_ids_.begin(), counter_owner_ids_.end(), size_t{0});

    // Any connection still carrying a thread_queue_id after queue
    // optimization is genuinely MPSC; record its InPort for progress coverage
    // and transport-overflow diagnostics.
    collectMultiProducerPorts_();

    const size_t progress_size = units_.size();
    unit_progress_ = std::make_unique<std::atomic<uint64_t>[]>(progress_size);
    for (size_t i = 0; i < progress_size; ++i) {
        unit_progress_[i].store(unit_ptrs_[i]->localCycle(), std::memory_order_relaxed);
    }

    // Progress state exists only for the epoch-free scheduler. Sequential
    // execution does not publish or consume cluster progress.
    if (config_.enable_lookahead && shouldUseParallelExecution_() && has_thread_assignment_ &&
        !thread_units_.empty()) {
        initProgressSync();
        if (!multi_producer_ports_.empty()) installMultiProducerProgress_();
    }

    // Barrier-based fallbacks no longer exist. Resolve the complete epoch-free
    // safety gate once initialization has wired queue and producer progress;
    // unsupported topologies execute on the sequential reference path.
    // Keep the already-selected adapters: Unit::initialize() may have queued
    // data, and every parallel-safe adapter is also safe for one-thread use.
    if (shouldUseParallelExecution_() && !epochFreeLookaheadEligible_()) {
        parallel_fallback_reason_ = epochFreeVetoReason_();
        execution_mode_ = ExecutionMode::Sequential;
    }

    traceExecutionMode_();

    timeline_trace_.start(thread_units_, unit_ptrs_);
    initTimelineTraceScratch_();

    if (clock_mode_) {
        try {
            initializeClockRuntime_();
        } catch (...) {
            clock_failed_ = true;
            throw;
        }
    }
    initialized_ = true;
}

// ---------------------------------------------------------------------------
// Run entry points
// ---------------------------------------------------------------------------

uint64_t TickSimulation::run(uint64_t num_cycles) {
    if (clock_mode_) {
        throw std::logic_error(
            "multiclock run limits require runDomainCycles, runUntilTime or runClockEvents");
    }
    if (!initialized_) {
        initialize();
    }

    return shouldUseParallelExecution_() ? advanceInitializedTicks_<true>(num_cycles)
                                         : advanceInitializedTicks_<false>(num_cycles);
}

uint64_t TickSimulation::runUntilTermination(uint64_t max_cycles) {
    if (clock_mode_) {
        throw std::logic_error(
            "multiclock termination: use runClockEvents or runUntilTime (both honor termination)");
    }
    if (!initialized_) {
        initialize();
    }

    if (units_.empty()) {
        return 0;
    }

    uint64_t executed = 0;

    const bool use_parallel = shouldUseParallelExecution_();

    while (executed < max_cycles) {
        if (termination_ctrl_.isTerminationRequested()) {
            break;
        }

        uint64_t step_cycles = max_cycles - executed;
        if (!use_parallel) {
            step_cycles = std::min(step_cycles, std::max<uint64_t>(1, config_.epoch_size));
        }
        const uint64_t step_executed =
            use_parallel ? runEpochFree(step_cycles) : runSequential(step_cycles);

        executed += step_executed;
        current_cycle_ += step_executed;

        if (step_executed < step_cycles) {
            break;
        }
    }

    if (!termination_ctrl_.isTerminationRequested() && executed >= max_cycles) {
        termination_ctrl_.requestTermination(TerminationReason::MaxCyclesReached, 0, current_cycle_,
                                             "", "Maximum cycle limit reached");
    }

    return executed;
}

// ---------------------------------------------------------------------------
// Execution mode selection
// ---------------------------------------------------------------------------

void TickSimulation::resolveSolver_() {
    switch (config_.partition_solver) {
        case TickSimulationConfig::PartitionSolverType::Weighted:
            partition_solver_ = &WeightedPartitioner::partition;
            break;
        case TickSimulationConfig::PartitionSolverType::SA:
            partition_solver_ = &SimulatedAnnealingPartitioner::partition;
            break;
    }
}

void TickSimulation::selectExecutionMode_() {
    execution_mode_ = ExecutionMode::Sequential;
    parallel_beneficial_ = false;
    parallel_fallback_reason_.clear();

    if (clock_mode_) {
        selectClockExecutionMode_();
        return;
    }

    if (!(config_.enable_parallel && units_.size() > 1)) {
        optimizeAllQueuesForSingleThread();
        return;
    }

    // Compatibility switches that previously selected a barrier-based
    // scheduler now select the remaining safe fallback: Sequential.
    if (!config_.enable_lookahead) {
        parallel_fallback_reason_ = "enable_lookahead=false";
        optimizeAllQueuesForSingleThread();
        return;
    }
    if (!config_.enable_epoch_free_lookahead) {
        parallel_fallback_reason_ = "enable_epoch_free_lookahead=false";
        optimizeAllQueuesForSingleThread();
        return;
    }
    if (config_.max_lookahead_cycles == 0) {
        parallel_fallback_reason_ = "max_lookahead_cycles=0";
        optimizeAllQueuesForSingleThread();
        return;
    }

    if (config_.enable_weighted_partitioning && units_.size() >= 4) {
        if (has_precomputed_costs_) {
            assignThreadsFromPrecomputedCosts_();
        } else {
            assignThreadsDeterministic_();
        }
        parallel_beneficial_ = parallelBeneficialWeighted_();
    } else if (clusters_.numClusters() < unit_ptrs_.size()) {
        buildClusterAffinity();
    } else {
        buildThreadAssignment();
        parallel_beneficial_ = parallelBeneficialFromThreadAssignment_();
    }

    if (parallel_beneficial_) {
        execution_mode_ = ExecutionMode::EpochFree;
    } else {
        // Even when parallel was requested, fall back to the single-thread
        // queue/counter optimizations.
        parallel_fallback_reason_ = "parallel execution not beneficial";
        optimizeAllQueuesForSingleThread();
    }
}

void TickSimulation::traceExecutionMode_() {
    if (observe_ctx_) {
        observe::log_info<
            "Execution policy: mode={} (parallel_requested={}, tight_connections={}, "
            "parallel_beneficial={})">(
            observe_ctx_, shouldUseParallelExecution_() ? "epoch-free" : "sequential",
            config_.enable_parallel ? "yes" : "no", has_tight_connections_ ? "yes" : "no",
            parallel_beneficial_ ? "yes" : "no");
    }
    warnParallelFallbackIfNeeded_();
}

void TickSimulation::warnParallelFallbackIfNeeded_() {
    if (parallel_fallback_warned_) return;
    if (!config_.enable_parallel || units_.size() <= 1 || shouldUseParallelExecution_()) return;
    if (!observe_ctx_) return;

    parallel_fallback_warned_ = true;
    const uint64_t units = static_cast<uint64_t>(units_.size());
    const uint64_t threads = static_cast<uint64_t>(config_.num_threads);
    const char* reason = parallel_fallback_reason_.empty() ? "parallel execution unavailable"
                                                           : parallel_fallback_reason_.c_str();
    observe::log_warn<
        "parallel execution requested but falling back to sequential "
        "(reason={}, units={}, num_threads={}, tight_connections={}, parallel_beneficial={})">(
        observe_ctx_, reason, units, threads, has_tight_connections_ ? "yes" : "no",
        parallel_beneficial_ ? "yes" : "no");
}

// ---------------------------------------------------------------------------
// Sequential / parallel dispatch
// ---------------------------------------------------------------------------

template <bool PushPeriodicCounters>
uint64_t TickSimulation::runSequentialImpl_(uint64_t num_cycles) {
    // In single-thread mode, per-cycle execution avoids lookahead
    // bookkeeping overhead without changing execution semantics.
    auto* services = host_services_.get();
    auto& service_cursor = sequential_service_cursor_;
    observe::ThreadContext* counter_producer = nullptr;
    uint64_t next_counter_cycle = UINT64_MAX;
    const uint64_t run_target = current_cycle_ + num_cycles;
    if constexpr (PushPeriodicCounters) {
        auto& obs_mgr = observe::ObservationManager::instance();
        counter_producer = obs_mgr.periodicCounterProducer();
        next_counter_cycle =
            detail::nextPeriodicCycle(current_cycle_, obs_mgr.periodicDumpCycles());
    }
    try {
        for (uint64_t i = 0; i < num_cycles; ++i) {
            if (services && (i & 63u) == 0) services->poll(service_cursor);
            for (auto* unit : unit_ptrs_) {
                executeUnitCycle_(unit, unit->localCycle());
            }
            if constexpr (PushPeriodicCounters) {
                const uint64_t completed_cycle = current_cycle_ + i + 1;
                if (counter_producer && next_counter_cycle <= run_target &&
                    completed_cycle >= next_counter_cycle) {
                    auto& obs_mgr = observe::ObservationManager::instance();
                    while (!obs_mgr.pushPeriodicCounterSnapshots(
                        next_counter_cycle, counter_owner_ids_, *counter_producer)) {
                        if (services) {
                            services->poll(service_cursor);
                        }
                        obs_mgr.verifyPeriodicCounterSnapshotProgress(
                            next_counter_cycle, counter_owner_ids_, *counter_producer);
                        std::this_thread::yield();
                    }
                    next_counter_cycle =
                        detail::nextPeriodicCycle(completed_cycle, obs_mgr.periodicDumpCycles());
                }
            }
        }
    } catch (...) {
        throwTickException();
    }
    return num_cycles;
}

uint64_t TickSimulation::runSequential(uint64_t num_cycles) {
    if (observe::ObservationManager::instance().periodicCounterSnapshotsEnabled()) {
        return runSequentialImpl_<true>(num_cycles);
    }
    return runSequentialImpl_<false>(num_cycles);
}

bool TickSimulation::epochFreeLookaheadEligible_() const {
    return config_.enable_parallel && config_.enable_lookahead &&
           config_.enable_epoch_free_lookahead && config_.max_lookahead_cycles > 0 &&
           !has_tight_inter_cluster_ && !has_zero_delay_cross_thread_cycle_ &&
           thread_progress_count_ > 0 && thread_units_.size() <= pool_.available_parallelism() &&
           allMultiProducerPortsHaveProgress_() && crossThreadHeadroomAllowsEpochFree_();
}

std::string TickSimulation::epochFreeVetoReason_() const {
    if (!config_.enable_parallel) return "enable_parallel=false";
    if (!config_.enable_lookahead) return "enable_lookahead=false";
    if (!config_.enable_epoch_free_lookahead) {
        return "enable_epoch_free_lookahead=false";
    }
    if (config_.max_lookahead_cycles == 0) {
        return "max_lookahead_cycles=0";
    }
    if (has_tight_inter_cluster_) return "zero-delay inter-cluster dependency";
    if (has_zero_delay_cross_thread_cycle_) return "zero-delay cross-thread cycle";
    if (thread_progress_count_ == 0) return "cluster progress unavailable";
    if (thread_units_.size() > pool_.available_parallelism()) {
        return "worker count exceeds pool parallelism";
    }
    if (!allMultiProducerPortsHaveProgress_()) {
        return "MPSC producer progress unresolved";
    }
    if (!crossThreadHeadroomAllowsEpochFree_()) {
        if (has_zero_delay_cross_thread_cycle_) {
            return "zero-delay cross-thread cycle";
        }
        if (crossThreadHeadroomLimit_() == 0) {
            return "cross-thread buffer headroom unproven";
        }
        return "cross-thread buffer headroom gate rejected";
    }
    return "unknown";
}

uint64_t TickSimulation::runEpochFree(uint64_t num_cycles) {
    ++epoch_free_run_count_;
    if (config_.enable_dynamic_rebalance) {
        return executeRunEpochFreeDynamic_(num_cycles);
    }
    return executeRunEpochFree_(num_cycles);
}

// ---------------------------------------------------------------------------
// Dependency analysis and topological ordering
// ---------------------------------------------------------------------------

void TickSimulation::buildDependencyGraph(bool calculate_lookahead) {
    std::vector<Unit*> unit_as_base;
    unit_as_base.reserve(unit_ptrs_.size());
    for (auto* unit : unit_ptrs_) {
        unit_as_base.push_back(static_cast<Unit*>(unit));
    }

    if (calculate_lookahead)
        dep_graph_.build(unit_as_base, connections_);
    else
        dep_graph_.buildTopology_(unit_as_base, connections_);
}

void TickSimulation::reorderUnitsTopologically_() {
    const auto* graph = dep_graph_.graph();
    if (!graph || graph->numNodes() <= 1) {
        return;
    }

    const size_t n = graph->numNodes();

    auto sccs = tarjanSCC(*graph);

    size_t num_sccs = sccs.numComponents();
    DirectedGraph condensed(num_sccs);
    for (size_t u = 0; u < n; ++u) {
        for (const auto& e : graph->neighbors(u)) {
            size_t src_scc = sccs.component[u];
            size_t dst_scc = sccs.component[e.to];
            if (src_scc != dst_scc) {
                condensed.addEdge(src_scc, dst_scc, e.weight);
            }
        }
    }

    auto topo = topologicalSort(condensed);

    std::vector<TickableUnit*> new_order;
    new_order.reserve(n);

    for (size_t scc_idx : topo.order) {
        auto& members = sccs.components[scc_idx];
        std::sort(members.begin(), members.end(),
                  [this](size_t a, size_t b) { return unit_ptrs_[a]->id() < unit_ptrs_[b]->id(); });

        // Full-graph SCCs can contain registered feedback, e.g. A->B delay=0
        // and B->A delay=1. Preserve the same-cycle direction by ordering the
        // SCC with its acyclic zero-delay subgraph, then use creation order as
        // the stable tie-break for unrelated members.
        if (members.size() > 1) {
            std::vector<size_t> local_index(n, SIZE_MAX);
            for (size_t i = 0; i < members.size(); ++i) {
                local_index[members[i]] = i;
            }

            DirectedGraph zero_delay_subgraph(members.size());
            for (size_t i = 0; i < members.size(); ++i) {
                for (const auto& e : graph->neighbors(members[i])) {
                    if (e.weight == 0 && e.to < local_index.size() &&
                        local_index[e.to] != SIZE_MAX) {
                        zero_delay_subgraph.addEdge(i, local_index[e.to], 0);
                    }
                }
            }

            auto zero_topo = topologicalSort(zero_delay_subgraph);
            if (!zero_topo.has_cycle) {
                std::vector<size_t> ordered_members;
                ordered_members.reserve(members.size());
                for (size_t local : zero_topo.order) {
                    ordered_members.push_back(members[local]);
                }
                members = std::move(ordered_members);
            }
        }

        for (size_t node_idx : members) {
            new_order.push_back(unit_ptrs_[node_idx]);
        }
    }

    unit_ptrs_ = std::move(new_order);
}

bool TickSimulation::hasTightConnections() const {
    for (const auto* conn : connections_) {
        if (conn->delay() == 0) {
            return true;
        }
    }
    return false;
}

// ---------------------------------------------------------------------------
// Utilities
// ---------------------------------------------------------------------------

void TickSimulation::throwTickException() {
    try {
        throw;  // Inspect the current exception's type.
    } catch (const TickException&) {
        throw;
    } catch (const std::exception& e) {
        throw TickException("unknown", 0, e.what());
    } catch (...) {
        throw TickException("unknown", 0, "unknown exception");
    }
}

std::string TickSimulation::buildUnitNameList_(const std::vector<size_t>& unit_indices) const {
    std::string result;
    for (size_t i = 0; i < unit_indices.size(); ++i) {
        if (i > 0) result += ", ";
        result += unit_ptrs_[unit_indices[i]]->name();
    }
    return result;
}

bool TickSimulation::parallelBeneficialFromThreadAssignment_() const noexcept {
    size_t max_thread_units = 0;
    size_t active_threads = 0;
    for (const auto& tu : thread_units_) {
        max_thread_units = std::max(max_thread_units, tu.size());
        if (!tu.empty()) {
            active_threads++;
        }
    }

    const bool balanced = (max_thread_units * 2 <= units_.size());
    const bool enough_work_per_active_thread =
        active_threads > 0 && (units_.size() >= active_threads * 3);
    return balanced && enough_work_per_active_thread;
}

PartitionResult TickSimulation::runPartitionSolver_(const PartitionInput& input) {
    return partition_solver_(input);
}

// ---------------------------------------------------------------------------
// Queue optimization
// ---------------------------------------------------------------------------

void TickSimulation::optimizeAllQueuesForSingleThread() {
    // Detect multi-producer fan-in even in single-thread execution. Independent
    // topology-keyed lanes keep merge order identical to multi-thread runs.
    std::unordered_map<void*, std::vector<ConnectionBase*>> port_to_connections;
    for (auto* conn : connections_) {
        if (conn->dependencyOnlyTransport()) continue;
        void* key = conn->destPortPtr();
        port_to_connections[key].push_back(conn);
    }

    for (auto& [dst_port_key, conns] : port_to_connections) {
        (void)dst_port_key;
        if (conns.empty()) continue;
        if (conns.size() == 1) {
            // Preserve the same cycle-start admission contract as SPSC/MPSC.
            // The adapter bypasses this ledger for unbounded destinations.
            conns[0]->optimizeForSameThread(/*cycle_strict_admission=*/true);
            continue;
        }
        // Multi-producer fan-in: one direct lane per Connection; the receiver
        // merges by arrival cycle and stable conn_id.
        for (auto* conn : conns) {
            conn->optimizeForMPSC();
        }
        // Synthesize a producer key per connection (conn_id + 1), so each
        // registered edge gets its own direct SPSC lane.
        for (auto* conn : conns) {
            const size_t pseudo_thread_id = static_cast<size_t>(conn->connId()) + 1;
            const size_t queue_id = conn->registerProducerThread(pseudo_thread_id);
            if (queue_id != SIZE_MAX) {
                conn->setThreadQueueId(queue_id);
            }
        }
    }

    // Safe because localCycle() is single-threaded in this mode;
    // cross-thread visibility for lookahead is handled by unit_progress_.
    for (auto* unit : unit_ptrs_) {
        unit->useFastCycleCounter();
    }

    if (observe_ctx_) {
        observe::log_info<"Optimized {} connections and {} units for single-thread execution">(
            observe_ctx_, connections_.size(), unit_ptrs_.size());
    }
}

void TickSimulation::optimizeConnectionQueuesForThreads() {
    if (clusters_.numClusters() == 0) {
        return;
    }

    if (force_stable_connection_queues_) {
        optimizeConnectionQueuesForDynamicRebalance_();
        return;
    }

    if (config_.enable_dynamic_rebalance) {
        optimizeConnectionQueuesForDynamicRebalance_();
        return;
    }

    std::unordered_map<Unit*, size_t> unit_to_idx;
    for (size_t i = 0; i < unit_ptrs_.size(); ++i) {
        unit_to_idx[static_cast<Unit*>(unit_ptrs_[i])] = i;
    }

    auto getClusterForUnit = [&](Unit* unit) -> size_t {
        auto it = unit_to_idx.find(unit);
        if (it == unit_to_idx.end()) return SIZE_MAX;
        size_t cluster = unit_to_cluster_[it->second];
        return cluster < cluster_to_thread_.size() ? cluster : SIZE_MAX;
    };

    auto getThreadForUnit = [&](Unit* unit) -> size_t {
        const size_t cluster = getClusterForUnit(unit);
        if (cluster == SIZE_MAX) return SIZE_MAX;
        return cluster_to_thread_[cluster];
    };

    // Group by destination PORT (not unit): each InPort is analyzed
    // separately to determine SPSC vs MPSC.
    std::unordered_map<void*, std::vector<ConnectionBase*>> port_to_connections;
    for (auto* conn : connections_) {
        if (conn->dependencyOnlyTransport()) continue;
        void* key = conn->destPortPtr();
        port_to_connections[key].push_back(conn);
    }

    size_t same_thread_count = 0, spsc_count = 0, mpsc_count = 0;

    for (auto& [dst_port_key, conns] : port_to_connections) {
        (void)dst_port_key;
        if (conns.empty()) continue;

        Unit* dst = conns[0]->destination();
        size_t dst_thread = getThreadForUnit(dst);
        if (dst_thread == SIZE_MAX) continue;

        std::set<size_t> src_threads;
        for (auto* conn : conns) {
            Unit* src = conn->source();
            size_t src_thread = getThreadForUnit(src);
            if (src_thread != SIZE_MAX) {
                src_threads.insert(src_thread);
            }
        }

        if (src_threads.empty()) continue;

        bool all_same_thread = (src_threads.size() == 1 && *src_threads.begin() == dst_thread);
        bool single_source_thread = (src_threads.size() == 1);

        if (all_same_thread) {
            if (conns.size() == 1) {
                // Keep bounded admission independent of partition placement.
                // SingleThreadQueueAdapter enables the ledger only for finite
                // destinations, so unbounded local edges retain the fast path.
                conns[0]->optimizeForSameThread(/*cycle_strict_admission=*/true);
                same_thread_count += 1;
            } else {
                // Multi-producer fan-in (even on one thread): route through
                // direct lanes so receiver-side merge order remains topology-
                // stable and matches the multi-thread case byte-for-byte.
                for (auto* conn : conns) {
                    conn->optimizeForMPSC();
                }
                for (auto* conn : conns) {
                    const size_t pseudo_thread_id = static_cast<size_t>(conn->connId()) + 1;
                    const size_t queue_id = conn->registerProducerThread(pseudo_thread_id);
                    if (queue_id != SIZE_MAX) {
                        conn->setThreadQueueId(queue_id);
                    }
                }
                mpsc_count += conns.size();
            }
        } else if (single_source_thread) {
            if (conns.size() == 1) {
                conns[0]->optimizeForSPSC();
                spsc_count += 1;
            } else {
                // Cross-thread, single producer thread, multiple Connections:
                // use MPSC + one queue per Connection so admission order is
                // topology-stable.
                for (auto* conn : conns) {
                    conn->optimizeForMPSC();
                }
                for (auto* conn : conns) {
                    const size_t pseudo_thread_id = static_cast<size_t>(conn->connId()) + 1;
                    const size_t queue_id = conn->registerProducerThread(pseudo_thread_id);
                    if (queue_id != SIZE_MAX) {
                        conn->setThreadQueueId(queue_id);
                    }
                }
                mpsc_count += conns.size();
            }
        } else {
            // Cross-thread MPSC: keying each Connection on a distinct
            // pseudo thread id (conn_id + 1) makes admission order a
            // function of topology, not runtime thread->queue placement.
            for (auto* conn : conns) {
                conn->optimizeForMPSC();
            }
            for (auto* conn : conns) {
                const size_t pseudo_thread_id = static_cast<size_t>(conn->connId()) + 1;
                const size_t queue_id = conn->registerProducerThread(pseudo_thread_id);
                if (queue_id != SIZE_MAX) {
                    conn->setThreadQueueId(queue_id);
                }
            }
            mpsc_count += conns.size();
        }
    }

    const size_t unproven_headroom_count = prepareEpochFreeHeadroom_();

    if (observe_ctx_) {
        observe::log_info<
            "Queue optimization: {} same-thread, {} SPSC, {} MPSC, {} unproven registered "
            "headroom connections">(observe_ctx_, same_thread_count, spsc_count, mpsc_count,
                                    unproven_headroom_count);
    }
}

void TickSimulation::optimizeConnectionQueuesForDynamicRebalance_() {
    std::unordered_map<void*, std::vector<ConnectionBase*>> port_to_connections;
    for (auto* conn : connections_) {
        if (conn->dependencyOnlyTransport()) continue;
        void* key = conn->destPortPtr();
        port_to_connections[key].push_back(conn);
    }

    size_t spsc_count = 0, mpsc_count = 0;

    for (auto& [dst_port_key, conns] : port_to_connections) {
        (void)dst_port_key;
        if (conns.empty()) continue;

        if (conns.size() == 1) {
            // Dynamic rebalance cannot use same-thread queues; migration can
            // turn an initially local edge into a cross-thread edge with
            // future-cycle messages still pending.
            conns[0]->optimizeForSPSC();
        } else {
            // Multi-producer fan-in remains topology-keyed: one direct lane
            // per Connection, ordered by stable conn_id.
            for (auto* conn : conns) {
                conn->optimizeForMPSC();
            }
            for (auto* conn : conns) {
                const size_t pseudo_thread_id = static_cast<size_t>(conn->connId()) + 1;
                const size_t queue_id = conn->registerProducerThread(pseudo_thread_id);
                if (queue_id != SIZE_MAX) {
                    conn->setThreadQueueId(queue_id);
                }
            }
        }
        if (conns.size() == 1) {
            spsc_count += 1;
        } else {
            mpsc_count += conns.size();
        }
    }

    const size_t unproven_headroom_count = prepareEpochFreeHeadroom_();

    if (observe_ctx_) {
        observe::log_info<
            "Queue optimization: dynamic-stable, {} SPSC, {} MPSC, {} unproven registered "
            "headroom connections, no same-thread queues">(observe_ctx_, spsc_count, mpsc_count,
                                                           unproven_headroom_count);
    }
}

// ---------------------------------------------------------------------------
// Thread assignment (topology-aware, no cost profiling)
// ---------------------------------------------------------------------------

void TickSimulation::buildThreadAssignment() {
    size_t num_threads = normalizeThreadCount(config_.num_threads);
    config_.num_threads = num_threads;

    // Topology-aware thread assignment minimizes cross-thread edges by
    // weighting adjacency as 1/delay (higher = tighter coupling).
    cluster_to_thread_.resize(unit_ptrs_.size());
    thread_units_.resize(num_threads);

    std::unordered_map<Unit*, size_t> unit_ptr_to_idx;
    for (size_t i = 0; i < unit_ptrs_.size(); ++i) {
        unit_ptr_to_idx[static_cast<Unit*>(unit_ptrs_[i])] = i;
    }

    std::vector<std::vector<std::pair<size_t, double>>> adj(unit_ptrs_.size());
    for (auto* conn : connections_) {
        Unit* src = conn->source();
        Unit* dst = conn->destination();
        if (!src || !dst) continue;
        auto si = unit_ptr_to_idx.find(src);
        auto di = unit_ptr_to_idx.find(dst);
        if (si == unit_ptr_to_idx.end() || di == unit_ptr_to_idx.end()) continue;
        double weight = 1.0 / std::max(conn->delay(), 1u);
        adj[si->second].push_back({di->second, weight});
        adj[di->second].push_back({si->second, weight});
    }

    std::vector<bool> assigned(unit_ptrs_.size(), false);
    std::vector<size_t> thread_load(num_threads, 0);
    size_t max_per_thread = (unit_ptrs_.size() + num_threads - 1) / num_threads;

    for (size_t round = 0; round < unit_ptrs_.size(); ++round) {
        size_t best_unit = SIZE_MAX;
        size_t best_thread = 0;
        double best_score = -1.0;

        for (size_t i = 0; i < unit_ptrs_.size(); ++i) {
            if (assigned[i]) continue;

            std::vector<double> thread_score(num_threads, 0.0);
            for (auto& [neighbor, weight] : adj[i]) {
                if (assigned[neighbor]) {
                    thread_score[cluster_to_thread_[neighbor]] += weight;
                }
            }

            for (size_t t = 0; t < num_threads; ++t) {
                if (thread_load[t] >= max_per_thread) continue;
                double score = thread_score[t];
                // 0.001*free-slots tiebreak favours less-loaded threads.
                score += 0.001 * (max_per_thread - thread_load[t]);
                if (score > best_score) {
                    best_score = score;
                    best_unit = i;
                    best_thread = t;
                }
            }
        }

        if (best_unit == SIZE_MAX) break;

        assigned[best_unit] = true;
        cluster_to_thread_[best_unit] = best_thread;
        thread_units_[best_thread].push_back(best_unit);
        thread_load[best_thread]++;
    }

    optimizeConnectionQueuesForThreads();

    // Each Unit has exactly one scheduler owner; inter-cluster visibility is
    // published through the separate progress atomics.
    for (auto* unit : unit_ptrs_) {
        unit->useFastCycleCounter();
    }

    has_thread_assignment_ = true;

    buildCrossThreadDependencies();

    if (observe_ctx_) {
        observe::log_info<"Thread assignment: {} units across {} threads">(
            observe_ctx_, unit_ptrs_.size(), num_threads);
        for (size_t t = 0; t < num_threads; ++t) {
            std::string names = buildUnitNameList_(thread_units_[t]);
            observe::log_info<"  Thread {}: {} units [{}]">(observe_ctx_, t,
                                                            thread_units_[t].size(), names.c_str());
        }

        size_t total_deps = 0;
        uint32_t global_min_delay = UINT32_MAX;
        for (size_t t = 0; t < thread_cross_deps_temp_.size(); ++t) {
            total_deps += thread_cross_deps_temp_[t].size();
            for (const auto& dep : thread_cross_deps_temp_[t]) {
                global_min_delay = std::min(global_min_delay, dep.min_delay);
            }
        }
        observe::log_info<"  Cross-thread deps: {}, min delay: {} (progress-based sync)">(
            observe_ctx_, total_deps, global_min_delay == UINT32_MAX ? 0u : global_min_delay);

        for (auto* conn : connections_) {
            Unit* src = conn->source();
            Unit* dst = conn->destination();
            if (!src || !dst) continue;

            auto src_it = unit_ptr_to_idx.find(src);
            auto dst_it = unit_ptr_to_idx.find(dst);
            if (src_it == unit_ptr_to_idx.end() || dst_it == unit_ptr_to_idx.end()) continue;

            size_t src_cluster = unit_to_cluster_[src_it->second];
            size_t dst_cluster = unit_to_cluster_[dst_it->second];
            size_t src_thread = cluster_to_thread_[src_cluster];
            size_t dst_thread = cluster_to_thread_[dst_cluster];
            if (src_thread == dst_thread) continue;

            observe::log_info<"    {} -> {} (delay={}, C{}:T{} -> C{}:T{})">(
                observe_ctx_, src->name().c_str(), dst->name().c_str(), conn->delay(), src_cluster,
                src_thread, dst_cluster, dst_thread);
        }
    }
}

}  // namespace chronon::sender
