// Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
// Author: Haomeng Wang <chang_yun@outlook.com>
// SPDX-License-Identifier: MPL-2.0
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "CategoryPatternMatcher.hpp"
#include "Counter.hpp"
#include "CounterRegistry.hpp"
#include "ObservableUnit.hpp"
#include "ObservationBackend.hpp"
#include "ObservationContext.hpp"
#include "ObservationQueue.hpp"
#include "ObservationYAMLConfig.hpp"
#include "ObserveApi.hpp"
#include "SourceNameRegistry.hpp"
#include "Types.hpp"

namespace chronon::observe {

class ThreadContext;

/**
 * @brief Central singleton coordinating observability setup.
 *
 * Initializes infrastructure from YAML configuration, creates and configures
 * per-unit ObservationContexts, resolves category patterns, and manages backend
 * lifecycle.
 *
 * @code
 *   auto& obs = ObservationManager::instance();
 *   obs.initialize(config);
 *   auto* ctx = obs.createContextForUnit("my_unit", cycle_provider);
 *   unit->setObservationContext(ctx);
 *   sim.initialize();  // Attach the backend and initialize unit counters.
 *   obs.reregisterAllCounters();
 *   obs.startBackend();
 *   // ... run simulation ...
 *   obs.stopBackend();
 *   obs.shutdown();
 * @endcode
 */
class ObservationManager {
public:
    static ObservationManager& instance();

    /**
     * @brief Initialize from YAML config.
     *
     * Creates the shared queue and backend; does not start the backend yet.
     */
    void initialize(const ObservationYAMLConfig& config);

    bool isEnabled() const noexcept { return enabled_; }
    bool isInitialized() const noexcept { return initialized_; }

    /**
     * @brief Create an ObservationContext for a unit.
     *
     * The context is configured with global YAML settings, per-unit overrides,
     * and category temporal filters.
     *
     * @return Non-owning pointer; ObservationManager owns the context.
     */
    ObservationContext* createContextForUnit(const std::string& unit_name,
                                             std::function<uint64_t()> cycle_provider,
                                             uint32_t thread_id = 0);

    /**
     * @brief Re-register all counters from all contexts.
     *
     * PRECONDITION: all units have been created and their Counters initialized.
     * Counters are added after context creation, so this must be re-run to make
     * them visible for periodic dumps.
     */
    void reregisterAllCounters();

    void bindClockSource(ObservationContext& context, const ClockDomain& clock);
    void configureClockObservation(const ClockDomain& reference, size_t lookahead);
    bool clockMode() const noexcept { return clock_reference_.has_value(); }
    void sampleClockOwner(size_t owner, SimTime exclusive_limit);
    uint64_t clockRunRevision() const noexcept { return clock_run_revision_; }
    SimTime clockRunBoundary() const noexcept { return clock_run_boundary_; }
    void markClockFinalized() noexcept {
        clock_final_revision_.reset();
        clock_finalized_ = true;
    }
    uint64_t clockSafeFrontier(uint64_t exclusive_ns) const;
    void setClockRunBoundary(SimTime time, uint64_t revision, bool after_edge) noexcept {
        clock_run_boundary_ = time;
        clock_run_revision_ = revision;
        clock_final_after_edge_ = after_edge;
        clock_finalized_ = false;
    }

    void startBackend();
    /// Drains remaining events before stopping.
    /// Rethrows output failures after completing I/O and unfreezing source registration.
    void stopBackend();
    bool isBackendRunning() const noexcept;

    /// True when the backend writes a unified Perfetto timeline (timeline.pftrace).
    bool timelineEnabled() const noexcept;

    /**
     * @brief Hand recorded timeline streams to the backend for timeline.pftrace.
     *
     * The streams are written during stopBackend(), after the final event drain.
     * @return false when the backend is not running or has no timeline sink —
     *         the caller should fall back to standalone output.
     */
    bool submitTimeline(TimelineStreamData&& data);

    /// Shared queue used for counter snapshots and lookahead commits.
    ObservationQueue* sharedQueue() noexcept { return shared_queue_.get(); }

    ObservationBackend* backend() noexcept { return backend_.get(); }

    const std::string& outputDir() const noexcept { return config_.output_dir; }
    const ObservationYAMLConfig& config() const noexcept { return config_; }

    CounterRegistry& counterRegistry() noexcept { return counter_registry_; }

    /**
     * @brief Emit the final COUNTER_SNAPSHOT records at @p cycle.
     *
     * Uses the registration-based pull model: reads from registered counter
     * addresses rather than iterating context storage. Thread-safe.
     */
    void dumpFinalCounterSnapshot(uint64_t cycle);

    /**
     * Return the calling scheduler worker's lock-free observation producer
     * context. Called once before a worker enters its execution loop.
     * @throws std::runtime_error if the bounded producer pool is exhausted.
     */
    ThreadContext* periodicCounterProducer();

    /**
     * Push counters owned by scheduler clusters to the worker's SPSC queue.
     *
     * No manager or queue mutex is taken. The caller must be the sole writer
     * of every supplied cluster and must not race manager reconfiguration.
     */
    bool pushPeriodicCounterSnapshots(uint64_t cycle, std::span<const size_t> cluster_ids,
                                      ThreadContext& producer) noexcept;

    /**
     * Validate that a failed periodic snapshot push is transiently waiting on
     * an active backend consumer rather than permanently blocked.
     * @throws std::runtime_error if the backend failed, stopped, or any
     *         unpushed owner snapshot exceeds the producer queue capacity.
     */
    void verifyPeriodicCounterSnapshotProgress(uint64_t cycle, std::span<const size_t> cluster_ids,
                                               ThreadContext& producer);

    /// Return the next nominal periodic cycle for a stable scheduler cluster.
    uint64_t nextPeriodicCounterCycle(size_t cluster_id, uint64_t run_start,
                                      uint64_t period) const noexcept;

    /// @return Dump interval in cycles (0 = disabled).
    uint64_t periodicDumpCycles() const noexcept { return config_.counters.periodic_dump_cycles; }

    /// True only when periodic counter records have an enabled consumer.
    /// The configuration is immutable while a simulation is running, so this
    /// control-plane query needs no synchronization.
    bool periodicCounterSnapshotsEnabled() const noexcept {
        if (!enabled_ || !config_.counters.enabled || config_.counters.periodic_dump_cycles == 0) {
            return false;
        }
        const bool timeline_counters = config_.timeline.enabled && config_.timeline.counters;
        return config_.counters.csv_output || timeline_counters;
    }

    bool dumpOnShutdown() const noexcept { return config_.counters.dump_on_shutdown; }

    /**
     * @brief Register a unit name and obtain its source_id.
     * @return 1-based source ID (0 reserved for "unknown").
     */
    uint16_t registerSourceName(const std::string& name);

    /// Lock-free lookup; returns empty view if not found.
    std::string_view getSourceName(uint16_t source_id) const noexcept;

    /// Stops the backend and releases all resources; initialize() must be called again to reuse.
    /// Releases all resources, then rethrows any backend output failure.
    void shutdown();

    /// Equivalent to shutdown() plus full state clear; intended for tests.
    void reset();

    void printReport(std::ostream& out) const;

    size_t contextCount() const noexcept;

private:
    friend class chronon::sender::TickSimulation;
    // TickSimulation owns the backend lease; model code cannot replace it.
    void acquireSession(const ObservationYAMLConfig& config, const void* owner);
    void releaseSession(const void* owner);
    bool ownsSession(const void* owner) const noexcept { return session_owner_ == owner; }
    void registerSimulation(const void* simulation);
    void unregisterSimulation() noexcept;

    ObservationManager();
    ~ObservationManager();

    ObservationManager(const ObservationManager&) = delete;
    ObservationManager& operator=(const ObservationManager&) = delete;

    void applyConfigToContext(ObservationContext& ctx, const std::string& unit_name);
    void configureUnified(ObservationContext& ctx, const UnifiedLoggingConfig& unified_config);
    CategoryMask resolvePattern(const std::string& pattern);

    /// PRECONDITION: mutex_ held.
    void shutdownLocked_();
    void initializeLocked_(const ObservationYAMLConfig& config);

    bool enabled_ = false;
    bool initialized_ = false;
    ObservationYAMLConfig config_;

    std::unique_ptr<ObservationQueue> shared_queue_;
    std::unique_ptr<ObservationBackend> backend_;

    std::vector<std::unique_ptr<ObservationContext>> contexts_;

    std::vector<std::optional<ClockDomain>> clock_sources_;
    std::optional<ClockDomain> clock_reference_;
    SimTime clock_run_boundary_;
    bool clock_final_after_edge_ = false;
    bool clock_finalized_ = false;
    uint64_t clock_final_sequence_ = 0;
    uint64_t clock_run_revision_ = 0;
    std::optional<uint64_t> clock_final_revision_;
    CounterRegistry counter_registry_;
    SourceNameRegistry source_registry_;

    mutable std::mutex mutex_;
    const void* session_owner_ = nullptr;
    // Only exclusivity needs tracking. Avoid allocating a process-wide registry
    // on the otherwise observation-free simulation initialization path.
    size_t initialized_simulation_count_ = 0;
};

}  // namespace chronon::observe
