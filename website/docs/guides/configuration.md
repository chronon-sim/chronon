---
sidebar_label: "Configuration Guide"
---

# Configuration Guide

## Execution settings

Use one spelling for each setting in new models:

| Concept | C++ | YAML / CLI |
|---|---|---|
| Execution policy | `config.setExecutionPolicy(ExecutionPolicy::Auto)` | `execution_policy: auto` |
| Forced sequential execution | `ExecutionPolicy::Sequential` | `execution_policy: sequential` |
| Polling interval | `config.setPollingIntervalCycles(64)` | `polling_interval_cycles: 64` / `--polling-interval-cycles 64` |
| Worker count | `config.num_threads = 4` | `num_workers: 4` / `--threads 4` |

C++ and YAML retain their historical worker defaults (hardware concurrency and
four workers respectively). Explicit counts make the intent portable. Legacy
execution booleans, `epoch_size` and `--epoch-size` remain accepted for existing
models; their conflict rules live in [the compatibility reference](api-contracts#compatibility-names).
New documentation and examples use the canonical names. Removing old spellings
requires a separately announced compatibility change; this release does not emit
compiler deprecation warnings or change their behavior.

For YAML applications, include `chronon/Chronon.hpp`; it supplies parameters,
factories, `SimulationBuilder` and `SimulationApp` in `chronon`.

## Parameter System

### ParameterSet

Define parameters with automatic registration and YAML support:

```cpp
struct CPUParams : public ParameterSet {
    Param<uint32_t> fetch_width{this, "fetch_width", 4, "Fetch width per cycle"};
    Param<uint32_t> rob_size{this, "rob_size", 128, "Reorder buffer size"};
    Param<bool> enable_smt{this, "enable_smt", false, "Enable SMT"};
    Param<double> frequency{this, "frequency", 3.0, "Frequency in GHz"};
};
```

### Param Template

```cpp
template<typename T>
class Param : public ParamBase {
public:
    Param(ParameterSet* owner, const std::string& name,
          T default_value, const std::string& description = "");

    operator const T&() const;    // Implicit read
    const T& value() const;       // Explicit read
    Param& operator=(const T& v); // Assignment
};
```

### Usage

```cpp
void MyUnit::tick() {
    uint32_t width = params_->fetch_width;  // Implicit conversion

    if (params_->enable_smt.value()) {
        // SMT logic
    }
}
```

## Factory System

### AutoRegisteredUnit

Automatic factory registration via CRTP:

```cpp
class MyUnit : public AutoRegisteredUnit<MyUnit> {
public:
    using ParameterSet = MyUnitParams;
    static constexpr const char* unit_type_name = "MyUnit";
    static constexpr const char* unit_description = "My unit";

    // CHRONON_UNIT_CONSTRUCTOR generates factory constructor
    CHRONON_UNIT_CONSTRUCTOR(MyUnit, ParameterSet,
        params->width, params->depth)
    (uint32_t width = 4, uint32_t depth = 8)
        : AutoRegisteredUnit("my_unit")
        , width_(width), depth_(depth) {}
};
```

### Usage

```cpp
// Direct C++ instantiation
auto* unit = sim.createUnit<MyUnit>(8, 16);
auto* unit2 = sim.createUnit<MyUnit>();  // Defaults

// YAML factory instantiation (automatic)
// type: MyUnit, params: {width: 8, depth: 16}
```

For factory-created units, the simulation owns each `ParameterSet` and keeps it
alive until all unit destructors have finished. Destroying a simulation releases
its parameters without affecting other simulations or unregistering factories.
Failed unit creation and failed YAML builds also release the parameters they no
longer need.

Direct C++ code can transfer the same ownership explicitly with
`sim.createUnitWithParameters<MyUnit>(std::make_unique<MyUnitParams>())`.
Passing a raw parameter pointer to `createUnit` keeps ownership with the caller,
who must keep the parameters alive through unit destruction.

## SimulationApp

Unified entry point with CLI support:

```cpp
#include "chronon/Chronon.hpp"

int main(int argc, char* argv[]) {
    return chronon::SimulationApp("CPU Simulator")
        .setDefaultConfig("config.yaml")
        .setConfigSearchPaths({".", "../configs"})
        .setVersion("0.5.1")
        .onPostBuild([](auto& result) {
            // Custom setup after build
        })
        .run(argc, argv);
}
```

### CLI Options

| Option | Description |
|--------|-------------|
| `[config.yaml]` | Configuration file |
| `-c, --config <path>` | Configuration file |
| `-p, --param KEY=VALUE` | Override YAML value |
| `-o, --output-dir <path>` | Override output directory |
| `-n, --run-cycles <N>` | Override run cycles |
| `-t, --threads <N>` | Override thread count |
| `--polling-interval-cycles <N>` | Set host/Sequential polling interval |
| `--epoch-size <N>` | Compatibility alias for the polling interval |
| `--no-observe` | Disable observation |
| `-v, --verbose` | Verbose output |

### Examples

```bash
./my_sim config.yaml
./my_sim --threads=4 --run-cycles=1000000
./my_sim -p simulation.num_workers=4
./my_sim -p simulation.observation.logging.debug.enabled=false
./my_sim -p simulation.observation.timeline.scheduler.enabled=true \
         -p simulation.observation.timeline.scheduler.end_cycle=2000
```

See [API Contracts and Migration](api-contracts.md) for configuration aliases,
instance ownership and observation capability limits.

## YAML Configuration

### Basic Structure

```yaml
simulation:
  name: my_simulation
  num_workers: 4
  execution_policy: auto  # Sequential fallback when parallel execution is unsafe or unhelpful
  polling_interval_cycles: 64 # Host predicate / Sequential polling interval
  run_cycles: 1000000

  unit:
    fetch:
      type: FetchUnit
      params:
        fetch_width: 4
      port:
        out_inst:
          to: decode.in_inst
          delay: 1

    decode:
      type: DecodeUnit
      params:
        decode_width: 4

    uart:
      type: UART
      tick_interval: 1000  # Optional: run tick() only on every 1000th local domain cycle
      params:
        poll_interval: 1
```

`tick_interval` is a unit-level scheduler hint, not a constructor parameter. It
defaults to `1`. Off-edge cycles skip the unit's `tick()` body but still advance
the unit's local cycle and scheduler progress. Port arrivals and explicit
`wakeAt()` calls can make a sleeping unit active again; the tick body still runs
only on an allowed interval edge. Applying `tick_interval` from YAML preserves
any constructor-established `sleepUntil()` or `sleepForever()` target; it only
seeds cycle 0 activity when the unit has not already deferred itself.

### Observation Configuration

Chronon uses a unified observation model where debug, info, warn, error, and timeline events have independent channel enable settings. Categories and temporal filters are shared across all channels. Log channels are text-only (`events.log`); timeline events go to `timeline.pftrace` and/or optional `trace.log`.

```yaml
simulation:
  observation:
    enabled: true
    output_dir: "out"
    queue_capacity: 262144

    counters:
      enabled: true
      csv_output: true
      periodic_dump_cycles: 10000
      dump_on_shutdown: true

    timeline:                  # Unified Perfetto timeline (timeline.pftrace)
      enabled: true            # Default true
      file: timeline.pftrace
      counters: true           # Counter snapshots -> counter tracks
      compress: true           # Deflate packet batches (compressed_packets)
      scheduler:               # Scheduler execution timeline (see below)
        enabled: false

    logging:
      enabled: true

      # Per-channel configuration
      debug:
        enabled: true
        file: debug.log        # Optional; empty = default events.log
      info:
        enabled: true
      warn:
        enabled: true
      error:
        enabled: true
      trace:
        enabled: true           # Gates unit timeline events
        text: false             # Optional cycle-ordered TSV mirror (independent of timeline.enabled)
        file: trace.log         # Filename when text: true

      # Shared temporal filters (apply to all channels)
      temporal:
        - range: [0, 100000]

      # Shared category patterns (apply to all channels)
      categories:
        - pattern: "icache_*"
          temporal:
            - range: [0, 50000]
        - pattern: "branch_pred"
          temporal:
            - periodic:
                window: 1000
                period: 10000
        - pattern: "flush"
```

`periodic_dump_cycles` never splits or pauses a run. Both execution paths use
the same owner-based push path: Sequential publishes at exact cycle boundaries,
while epoch-free workers align local cluster frontiers at each sampling boundary
and publish counters owned by their scheduler clusters. Records go
to the producer's lock-free SPSC observation queue. The CSV cycle is the
nominal boundary; lookahead workers may be sampled within one configured
run-ahead window of one another while alignment prevents idle clusters from
running ahead across subsequent sampling intervals. When periodic counters are
disabled, separate worker template instances compile the checks out of the
execution loop.

### Output Files

| File | Contents |
|------|----------|
| `events.log` | Text logs (debug/info/warn/error) |
| `timeline.pftrace` | Perfetto protobuf timeline: unit events and counter tracks |
| `trace.log` | Cycle-ordered TSV mirror of unit timeline events when `logging.trace.text` is enabled |
| `scheduler_timeline.pftrace` | Scheduler execution slices when scheduler timeline collection is enabled |
| `counters.csv` | Counter snapshots |

### Scheduler Timeline Trace

The scheduler timeline records Chronon scheduler streams, unit tick slices,
lazy idle fast-path slices, cross-thread spin waits, and epoch spans. It is
written as `scheduler_timeline.pftrace`, with one lane per worker stream
(`stream 0`, `stream 1`, ...) plus a `scheduler` lane for epoch and rebalance
spans. Slices carry `cycle` and `detail` debug annotations.

```yaml
simulation:
  observation:
    timeline:
      scheduler:
        enabled: false
        max_events: 1000000
        start_cycle: 0
        end_cycle: 2000
        trace_units: true
        trace_waits: true
        trace_epochs: true
        min_duration_ns: 0
```

| Field | Description |
|-------|-------------|
| `enabled` | Enable timeline collection. Disabled by default. |
| `max_events` | Event cap; additional events are reported as dropped. |
| `start_cycle`, `end_cycle` | Inclusive start and exclusive end cycle capture window. |
| `trace_units` | Record each unit tick as a duration slice. |
| `trace_waits` | Record spin waits on predecessor cluster progress atomics. |
| `trace_epochs` | Record progress-epoch spans on the scheduler lane. |
| `trace_thread_cpu_time` | Append per-thread CPU-time diagnostics to unit slice details. |
| `min_duration_ns` | Drop events below this duration. |

When observation is enabled, the file is placed in the timestamped observation
output directory. With `--no-observe`, it is written relative to the current
working directory. The default filename is `scheduler_timeline.pftrace`.

See [Scheduler Timeline Trace](scheduler-timeline.md) for event semantics and
Perfetto usage.

### Temporal Filters

| Type | Format | Description |
|------|--------|-------------|
| Range | `range: [start, end]` | Enable within cycle range |
| Periodic | `periodic: {window, period, offset}` | Enable first `window` cycles every `period` |

### Category Patterns

| Pattern | Matches |
|---------|---------|
| `"*"` | All categories |
| `"icache_*"` | `icache_hit`, `icache_miss`, etc. |
| `"*_miss"` | `icache_miss`, `dcache_miss`, etc. |
| `"branch"` | Exact match |

### Per-Unit Overrides

```yaml
simulation:
  observation:
    unit_overrides:
      fetch:
        logging:
          debug:
            enabled: true     # Enable debug for fetch only
          trace:
            enabled: true
          categories:
            - pattern: "*"    # Trace all categories for this unit
```

### Runtime Overrides

```bash
./my_sim config.yaml \
    -p simulation.num_workers=4 \
    -p simulation.observation.logging.debug.enabled=false
```

Type conversion:
- `true`, `false` → boolean
- All digits → integer
- Digits with `.` → double
- Otherwise → string

## Lifecycle Phases

Tree nodes progress through phases:

```
BUILDING → CONFIGURING → BINDING → FINALIZED
```

| Phase | Allowed Operations |
|-------|-------------------|
| BUILDING | Add children, modify params |
| CONFIGURING | Modify params, create resources |
| BINDING | Bind ports |
| FINALIZED | Read-only, run simulation |

## TreeNode Hierarchy

Path-based addressing with dot notation:

```
root
├── cpu                    → "cpu"
│   ├── core0              → "cpu.core0"
│   │   ├── fetch          → "cpu.core0.fetch"
│   │   └── decode         → "cpu.core0.decode"
│   └── core1              → "cpu.core1"
└── memory                 → "memory"
```

```cpp
node->getChild("cpu.core0.fetch")  // Traverses hierarchy
```


## Multiple clock domains and CDC

`SenderConfigLoader`, `SenderSimulationBuilder` and `SimulationApp` accept named
`simulation.clocks`, per-unit `clock` bindings, explicit typed `cdc: {type:
async_fifo}` connections and physical-time, event-batch or named-domain edge
limits under `simulation.run`. Existing single-clock `run_cycles` configuration
is unchanged. See [YAML and SimulationApp](./multiclock-cdc.md#yaml-and-simulationapp)
for the exact units, defaults, validation rules and runnable fast/slow example.
