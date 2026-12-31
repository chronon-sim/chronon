# Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
# Author: Haomeng Wang <chang_yun@outlook.com>
# SPDX-License-Identifier: MPL-2.0

# Sender Framework Tests

# Release and RelWithDebInfo normally define NDEBUG, which used to turn a
# substantial part of the sender suite into no-ops (and even remove calls such
# as assert(out.send(...))).  Assertions in test translation units must remain
# executable in every build type.
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-UNDEBUG)
endif()

# Test executables (prefixed with sender_ to avoid conflicts)
add_executable(sender_test_api_contracts test_api_contracts.cpp)
target_link_libraries(sender_test_api_contracts PRIVATE chronon::core chronon_compile_options)
add_test(NAME sender_api_contracts COMMAND sender_test_api_contracts)
set_tests_properties(sender_api_contracts PROPERTIES TIMEOUT 60 PROCESSORS 4)
add_dependencies(regress sender_test_api_contracts)

add_executable(sender_test_static_simulation_lifetime test_static_simulation_lifetime.cpp)
target_link_libraries(sender_test_static_simulation_lifetime PRIVATE chronon::core chronon_compile_options)
add_test(NAME sender_static_simulation_lifetime COMMAND sender_test_static_simulation_lifetime)
add_test(NAME sender_static_simulation_explicit_finalize COMMAND sender_test_static_simulation_lifetime explicit)
set_tests_properties(sender_static_simulation_lifetime PROPERTIES TIMEOUT 30)
set_tests_properties(sender_static_simulation_explicit_finalize PROPERTIES TIMEOUT 30)
add_dependencies(regress sender_test_static_simulation_lifetime)

add_executable(sender_test_scheduler_scratch test_scheduler_scratch.cpp)
target_link_libraries(sender_test_scheduler_scratch PRIVATE chronon::core chronon_compile_options)
add_test(NAME sender_scheduler_scratch COMMAND sender_test_scheduler_scratch)
set_tests_properties(sender_scheduler_scratch PROPERTIES TIMEOUT 120 PROCESSORS 4)
add_dependencies(regress sender_test_scheduler_scratch)

add_executable(sender_test_prepared_topology test_prepared_topology.cpp)
target_link_libraries(sender_test_prepared_topology PRIVATE chronon::core chronon_compile_options)
add_test(NAME sender_prepared_topology COMMAND sender_test_prepared_topology)
add_dependencies(regress sender_test_prepared_topology)

add_executable(sender_test_cluster_headroom test_cluster_headroom.cpp)
target_link_libraries(sender_test_cluster_headroom PRIVATE chronon::core chronon_compile_options)
foreach(mode pair fanin feedback transitive)
    add_test(NAME sender_cluster_headroom_${mode} COMMAND sender_test_cluster_headroom ${mode})
    set_tests_properties(sender_cluster_headroom_${mode} PROPERTIES TIMEOUT 120 PROCESSORS 8)
endforeach()
add_dependencies(regress sender_test_cluster_headroom)
add_executable(sender_test_cluster_headroom_clock test_cluster_headroom_clock.cpp)
target_link_libraries(sender_test_cluster_headroom_clock PRIVATE chronon::core chronon_compile_options)
add_test(NAME sender_cluster_headroom_clock COMMAND sender_test_cluster_headroom_clock)
set_tests_properties(sender_cluster_headroom_clock PROPERTIES TIMEOUT 120 PROCESSORS 4)
add_dependencies(regress sender_test_cluster_headroom_clock)

foreach(clock_test clock_time async_fifo_circuit multiclock multiclock_epoch_free multiclock_migration multiclock_scaling clock_trace_budget multiclock_observation)
    add_executable(sender_test_${clock_test} test_${clock_test}.cpp)
    target_link_libraries(sender_test_${clock_test} PRIVATE chronon::core chronon_compile_options)
    add_test(NAME sender_${clock_test} COMMAND sender_test_${clock_test})
    add_dependencies(regress sender_test_${clock_test})
endforeach()

add_executable(sender_test_multiclock_yaml test_multiclock_yaml.cpp)
target_link_libraries(sender_test_multiclock_yaml PRIVATE chronon::core yaml-cpp::yaml-cpp chronon_compile_options)
add_test(NAME sender_multiclock_yaml COMMAND sender_test_multiclock_yaml)
set_tests_properties(sender_multiclock_yaml PROPERTIES TIMEOUT 120 PROCESSORS 4)
add_dependencies(regress sender_test_multiclock_yaml)

# These tests create up to four persistent workers plus a trace backend. Account
# for that in CTest's job budget on small CI runners; do not trim the matrix.
set_tests_properties(sender_multiclock sender_multiclock_epoch_free sender_multiclock_migration
    PROPERTIES PROCESSORS 4)
if(CHRONON_ENABLE_ASAN OR CHRONON_ENABLE_TSAN OR CHRONON_ENABLE_COVERAGE)
    set_tests_properties(sender_multiclock_epoch_free PROPERTIES TIMEOUT 600)
else()
    set_tests_properties(sender_multiclock_epoch_free PROPERTIES TIMEOUT 300)
endif()
set_tests_properties(sender_multiclock_migration PROPERTIES TIMEOUT 45)
set_tests_properties(sender_multiclock_scaling PROPERTIES TIMEOUT 120 PROCESSORS 8)

set(CHRONON_TRACE_PROCESSOR "" CACHE FILEPATH "Optional real Perfetto Trace Processor for multiclock acceptance")
if(CHRONON_TRACE_PROCESSOR)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME multiclock_trace_processor
        COMMAND ${Python3_EXECUTABLE} ${chronon_SOURCE_DIR}/scripts/validate_clock_traces.py
            --trace-processor ${CHRONON_TRACE_PROCESSOR}
            --multiclock-binary $<TARGET_FILE:sender_test_multiclock>
            --recorder-binary $<TARGET_FILE:test_clock_trace>
            --epoch-free-binary $<TARGET_FILE:sender_test_multiclock_epoch_free>
            --scaling-binary $<TARGET_FILE:sender_test_multiclock_scaling>
            --check-prefix)
    set_tests_properties(multiclock_trace_processor PROPERTIES TIMEOUT 180)
endif()

add_executable(sender_test_factory_parameter_lifetime test_factory_parameter_lifetime.cpp)
target_link_libraries(sender_test_factory_parameter_lifetime
    PRIVATE chronon::core yaml-cpp::yaml-cpp chronon_compile_options)
foreach(mode success constructor deserialize builder overlapping nested initialized)
    add_test(NAME sender_factory_parameters_${mode}
        COMMAND sender_test_factory_parameter_lifetime ${mode})
    set_tests_properties(sender_factory_parameters_${mode} PROPERTIES TIMEOUT 45 LABELS "sender")
endforeach()
add_executable(sender_test_factory_parameter_allocation_failure
    test_factory_parameter_allocation_failure.cpp)
target_link_libraries(sender_test_factory_parameter_allocation_failure
    PRIVATE chronon::core yaml-cpp::yaml-cpp chronon_compile_options)
# Wrap operator new instead of replacing it: Clang TSan supplies strong
# new/delete definitions that cannot coexist with replacements in the test.
include(CheckLinkerFlag)
if(CMAKE_SIZEOF_VOID_P EQUAL 8)
    set(CHRONON_TEST_NEW_SYMBOL _Znwm)
    set(CHRONON_TEST_NEW_ARRAY_SYMBOL _Znam)
else()
    set(CHRONON_TEST_NEW_SYMBOL _Znwj)
    set(CHRONON_TEST_NEW_ARRAY_SYMBOL _Znaj)
endif()
check_linker_flag(CXX "LINKER:--wrap=${CHRONON_TEST_NEW_SYMBOL}" CHRONON_TEST_HAS_WRAP_NEW)
if(CHRONON_TEST_HAS_WRAP_NEW)
    target_link_options(sender_test_factory_parameter_allocation_failure
        PRIVATE "LINKER:--wrap=${CHRONON_TEST_NEW_SYMBOL}")
    target_compile_definitions(sender_test_factory_parameter_allocation_failure PRIVATE
        CHRONON_TEST_WRAP_NEW=__wrap_${CHRONON_TEST_NEW_SYMBOL}
        CHRONON_TEST_REAL_NEW=__real_${CHRONON_TEST_NEW_SYMBOL})
endif()
# Count actual staging allocation requests independently of recorder statistics.
# Preserve the sanitizer's allocators, just as the allocation-failure test does.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CHRONON_TEST_HAS_WRAP_NEW AND NOT BUILD_SHARED_LIBS)
    check_linker_flag(CXX "LINKER:--wrap=${CHRONON_TEST_NEW_ARRAY_SYMBOL}" CHRONON_TEST_HAS_WRAP_NEW_ARRAY)
    if(CHRONON_TEST_HAS_WRAP_NEW_ARRAY)
        target_link_options(sender_test_clock_trace_budget PRIVATE
            "LINKER:--wrap=${CHRONON_TEST_NEW_SYMBOL}"
            "LINKER:--wrap=${CHRONON_TEST_NEW_ARRAY_SYMBOL}")
        target_compile_definitions(sender_test_clock_trace_budget PRIVATE
            CHRONON_TEST_WRAP_NEW=__wrap_${CHRONON_TEST_NEW_SYMBOL}
            CHRONON_TEST_REAL_NEW=__real_${CHRONON_TEST_NEW_SYMBOL}
            CHRONON_TEST_WRAP_NEW_ARRAY=__wrap_${CHRONON_TEST_NEW_ARRAY_SYMBOL}
            CHRONON_TEST_REAL_NEW_ARRAY=__real_${CHRONON_TEST_NEW_ARRAY_SYMBOL})
    endif()
endif()
add_test(NAME sender_factory_parameters_allocation_failure
    COMMAND sender_test_factory_parameter_allocation_failure)
set_tests_properties(sender_factory_parameters_allocation_failure PROPERTIES TIMEOUT 45 LABELS "sender")
add_dependencies(regress sender_test_factory_parameter_lifetime
    sender_test_factory_parameter_allocation_failure)

add_executable(sender_test_scheduler_timeline_window test_scheduler_timeline_window.cpp)
target_link_libraries(sender_test_scheduler_timeline_window
    PRIVATE chronon::core chronon_compile_options)
# The event/cycle checks are portable. Static Linux builds with libstdc++ can
# additionally count clock reads and allocations without replacing sanitizer
# runtime functions. Probe the symbol so other standard libraries still build.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CHRONON_TEST_HAS_WRAP_NEW AND NOT BUILD_SHARED_LIBS)
    set(CHRONON_TEST_CLOCK_SYMBOL _ZNSt6chrono3_V212steady_clock3nowEv)
    include(CheckCXXSourceCompiles)
    check_cxx_source_compiles("
        extern \"C\" void ${CHRONON_TEST_CLOCK_SYMBOL}();
        int main() { ${CHRONON_TEST_CLOCK_SYMBOL}(); }
    " CHRONON_TEST_HAS_CLOCK_SYMBOL)
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CHRONON_TEST_HAS_WRAP_NEW AND
   NOT BUILD_SHARED_LIBS AND CHRONON_TEST_HAS_CLOCK_SYMBOL)
    target_link_options(sender_test_scheduler_timeline_window PRIVATE
        "LINKER:--wrap=${CHRONON_TEST_NEW_SYMBOL}"
        "LINKER:--wrap=${CHRONON_TEST_CLOCK_SYMBOL}" "LINKER:--wrap=clock_gettime")
    target_compile_definitions(sender_test_scheduler_timeline_window PRIVATE
        CHRONON_TEST_WRAP_NEW=__wrap_${CHRONON_TEST_NEW_SYMBOL}
        CHRONON_TEST_REAL_NEW=__real_${CHRONON_TEST_NEW_SYMBOL}
        CHRONON_TEST_WRAP_CLOCK=__wrap_${CHRONON_TEST_CLOCK_SYMBOL}
        CHRONON_TEST_REAL_CLOCK=__real_${CHRONON_TEST_CLOCK_SYMBOL})
endif()
foreach(mode static dynamic static_crossing dynamic_crossing idle_static idle_dynamic waits epochs empty zero_start dynamic_zero_start mixed_static mixed_dynamic markers)
    add_test(NAME sender_timeline_window_${mode} COMMAND sender_test_scheduler_timeline_window ${mode})
    set_tests_properties(sender_timeline_window_${mode} PROPERTIES TIMEOUT 45 LABELS "sender")
endforeach()
add_dependencies(regress sender_test_scheduler_timeline_window)

add_executable(sender_test_message_queue test_message_queue.cpp)
add_executable(sender_test_lockfree_message_queue test_lockfree_message_queue.cpp)
add_executable(sender_test_dependency_graph test_dependency_graph.cpp)
add_executable(sender_test_port_directory test_port_directory.cpp)
add_executable(sender_test_scheduler_timeline_trace test_scheduler_timeline_trace.cpp)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_definitions(sender_test_scheduler_timeline_trace PRIVATE CHRONON_TEST_WRAP_MUTEX=1)
    target_link_options(sender_test_scheduler_timeline_trace PRIVATE "-Wl,--wrap=pthread_mutex_lock")
endif()
add_executable(sender_test_termination test_termination.cpp)
add_executable(sender_test_port_flush_cancel test_port_flush_cancel.cpp)
add_executable(sender_test_connection_header_default test_connection_header_default.cpp)
add_executable(sender_test_connection_admission test_connection_admission.cpp)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    add_executable(sender_test_cpu_pipeline_flush_validation test_cpu_pipeline_flush_validation.cpp)
endif()
add_executable(sender_test_thread_queue_hardening test_thread_queue_hardening.cpp)
add_executable(sender_test_config_loader_tuning test_config_loader_tuning.cpp)
add_executable(sender_test_crash_handler test_crash_handler.cpp)
add_executable(sender_test_weighted_partitioner test_weighted_partitioner.cpp)
add_executable(sender_test_priority_arbiter test_priority_arbiter.cpp)
add_executable(sender_test_outport_per_cycle_capacity test_outport_per_cycle_capacity.cpp)
add_executable(sender_test_port_transaction test_port_transaction.cpp)
add_executable(sender_test_reliable_port_sender test_reliable_port_sender.cpp)
add_executable(sender_test_mpsc_kway_merge test_mpsc_kway_merge.cpp)
add_executable(sender_test_mpsc_deterministic_arbitration_atomic_publish test_mpsc_deterministic_arbitration_atomic_publish.cpp)
add_executable(sender_test_mpsc_shared_depth test_mpsc_shared_depth.cpp)

add_executable(sender_test_stage_selective_port test_stage_selective_port.cpp)
add_executable(sender_test_delay_one_broadcast_fabric test_delay_one_broadcast_fabric.cpp)
add_executable(sender_test_transparent_broadcast_transport test_transparent_broadcast_transport.cpp)
add_executable(sender_test_sa_partitioner test_sa_partitioner.cpp)
add_executable(sender_test_sa_integration test_sa_integration.cpp)
add_executable(sender_test_sa_critical_path test_sa_critical_path.cpp)
add_executable(sender_test_mpsc_weighted_no_message_loss test_mpsc_weighted_no_message_loss.cpp)
add_executable(sender_test_rebalance_calibration test_rebalance_calibration.cpp)
add_executable(sender_test_versioned_register test_versioned_register.cpp)
add_executable(sender_test_predecessor_cycle_cache test_predecessor_cycle_cache.cpp)
add_executable(sender_test_transitive_dependency_pruning test_transitive_dependency_pruning.cpp)
add_executable(sender_test_lookahead_floor_progress test_lookahead_floor_progress.cpp)
add_executable(sender_test_mpsc_mixed_delay_determinism test_mpsc_mixed_delay_determinism.cpp)
add_executable(sender_test_locality_partition test_locality_partition.cpp)
add_executable(sender_test_epoch_free_lookahead_determinism test_epoch_free_lookahead_determinism.cpp)
add_executable(sender_test_epoch_free_scheduler_equivalence test_epoch_free_scheduler_equivalence.cpp)
add_executable(sender_test_selective_flush_range test_selective_flush_range.cpp)
add_executable(sender_test_zero_delay_cycle_validation test_zero_delay_cycle_validation.cpp)
add_executable(sender_test_lazy_wakeup test_lazy_wakeup.cpp)

# Link against chronon library
target_link_libraries(sender_test_message_queue PRIVATE chronon::core)
target_link_libraries(sender_test_lockfree_message_queue PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_dependency_graph PRIVATE chronon::core)
target_link_libraries(sender_test_port_directory PRIVATE chronon::core)
target_link_libraries(sender_test_scheduler_timeline_trace PRIVATE chronon::core ZLIB::ZLIB)
target_link_libraries(sender_test_termination PRIVATE chronon::core)
target_link_libraries(sender_test_port_flush_cancel PRIVATE chronon::core)
target_link_libraries(sender_test_connection_admission PRIVATE chronon::core)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    target_link_libraries(sender_test_cpu_pipeline_flush_validation PRIVATE chronon::core chronon::observe)
endif()
target_link_libraries(sender_test_thread_queue_hardening PRIVATE chronon::core)
target_link_libraries(sender_test_config_loader_tuning PRIVATE chronon::core yaml-cpp::yaml-cpp)
target_link_libraries(sender_test_crash_handler PRIVATE chronon::core chronon::observe Threads::Threads)
target_link_libraries(sender_test_weighted_partitioner PRIVATE chronon::core)
target_link_libraries(sender_test_priority_arbiter PRIVATE chronon::core)
target_link_libraries(sender_test_outport_per_cycle_capacity PRIVATE chronon::core)
target_link_libraries(sender_test_port_transaction PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_reliable_port_sender PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_mpsc_kway_merge PRIVATE chronon::core)
target_link_libraries(sender_test_mpsc_deterministic_arbitration_atomic_publish PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_mpsc_shared_depth PRIVATE chronon::core Threads::Threads)

target_link_libraries(sender_test_stage_selective_port PRIVATE chronon::core)
target_link_libraries(sender_test_delay_one_broadcast_fabric PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_transparent_broadcast_transport PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_sa_partitioner PRIVATE chronon::core)
target_link_libraries(sender_test_sa_integration PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_sa_critical_path PRIVATE chronon::core)
target_link_libraries(sender_test_mpsc_weighted_no_message_loss PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_rebalance_calibration PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_versioned_register PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_predecessor_cycle_cache PRIVATE chronon::core)
target_link_libraries(sender_test_transitive_dependency_pruning PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_lookahead_floor_progress PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_mpsc_mixed_delay_determinism PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_locality_partition PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_epoch_free_lookahead_determinism PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_epoch_free_scheduler_equivalence PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_selective_flush_range PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_zero_delay_cycle_validation PRIVATE chronon::core Threads::Threads)
target_link_libraries(sender_test_lazy_wakeup PRIVATE chronon::core Threads::Threads)

# Include paths
target_include_directories(sender_test_message_queue PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_lockfree_message_queue PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_dependency_graph PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_port_directory PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_scheduler_timeline_trace PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_termination PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_port_flush_cancel PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_connection_header_default PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_connection_admission PRIVATE ${chronon_SOURCE_DIR}/src)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    target_include_directories(sender_test_cpu_pipeline_flush_validation PRIVATE ${chronon_SOURCE_DIR}/src ${chronon_SOURCE_DIR}/examples)
endif()
target_include_directories(sender_test_thread_queue_hardening PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_config_loader_tuning PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_crash_handler PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_weighted_partitioner PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_priority_arbiter PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_outport_per_cycle_capacity PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_port_transaction PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_reliable_port_sender PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_mpsc_kway_merge PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_mpsc_deterministic_arbitration_atomic_publish PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_mpsc_shared_depth PRIVATE ${chronon_SOURCE_DIR}/src)

target_include_directories(sender_test_stage_selective_port PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_delay_one_broadcast_fabric PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_transparent_broadcast_transport PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_sa_partitioner PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_sa_integration PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_sa_critical_path PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_mpsc_weighted_no_message_loss PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_rebalance_calibration PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_versioned_register PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_predecessor_cycle_cache PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_transitive_dependency_pruning PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_lookahead_floor_progress PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_mpsc_mixed_delay_determinism PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_locality_partition PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_epoch_free_lookahead_determinism PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_epoch_free_scheduler_equivalence PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_selective_flush_range PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_zero_delay_cycle_validation PRIVATE ${chronon_SOURCE_DIR}/src)
target_include_directories(sender_test_lazy_wakeup PRIVATE ${chronon_SOURCE_DIR}/src)

# C++20 required
target_compile_features(sender_test_message_queue PRIVATE cxx_std_20)
target_compile_features(sender_test_lockfree_message_queue PRIVATE cxx_std_20)
target_compile_features(sender_test_dependency_graph PRIVATE cxx_std_20)
target_compile_features(sender_test_port_directory PRIVATE cxx_std_20)
target_compile_features(sender_test_scheduler_timeline_trace PRIVATE cxx_std_20)
target_compile_features(sender_test_termination PRIVATE cxx_std_20)
target_compile_features(sender_test_port_flush_cancel PRIVATE cxx_std_20)
target_compile_features(sender_test_connection_header_default PRIVATE cxx_std_20)
target_compile_features(sender_test_connection_admission PRIVATE cxx_std_20)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    target_compile_features(sender_test_cpu_pipeline_flush_validation PRIVATE cxx_std_20)
endif()
target_compile_features(sender_test_thread_queue_hardening PRIVATE cxx_std_20)
target_compile_features(sender_test_config_loader_tuning PRIVATE cxx_std_20)
target_compile_features(sender_test_crash_handler PRIVATE cxx_std_20)
target_compile_features(sender_test_weighted_partitioner PRIVATE cxx_std_20)
target_compile_features(sender_test_priority_arbiter PRIVATE cxx_std_20)
target_compile_features(sender_test_outport_per_cycle_capacity PRIVATE cxx_std_20)
target_compile_features(sender_test_port_transaction PRIVATE cxx_std_20)
target_compile_features(sender_test_reliable_port_sender PRIVATE cxx_std_20)
target_compile_features(sender_test_mpsc_kway_merge PRIVATE cxx_std_20)
target_compile_features(sender_test_mpsc_deterministic_arbitration_atomic_publish PRIVATE cxx_std_20)
target_compile_features(sender_test_mpsc_shared_depth PRIVATE cxx_std_20)

target_compile_features(sender_test_stage_selective_port PRIVATE cxx_std_20)
target_compile_features(sender_test_delay_one_broadcast_fabric PRIVATE cxx_std_20)
target_compile_features(sender_test_transparent_broadcast_transport PRIVATE cxx_std_20)
target_compile_features(sender_test_sa_partitioner PRIVATE cxx_std_20)
target_compile_features(sender_test_sa_integration PRIVATE cxx_std_20)
target_compile_features(sender_test_sa_critical_path PRIVATE cxx_std_20)
target_compile_features(sender_test_mpsc_weighted_no_message_loss PRIVATE cxx_std_20)
target_compile_features(sender_test_rebalance_calibration PRIVATE cxx_std_20)
target_compile_features(sender_test_versioned_register PRIVATE cxx_std_20)
target_compile_features(sender_test_predecessor_cycle_cache PRIVATE cxx_std_20)
target_compile_features(sender_test_transitive_dependency_pruning PRIVATE cxx_std_20)
target_compile_features(sender_test_lookahead_floor_progress PRIVATE cxx_std_20)
target_compile_features(sender_test_mpsc_mixed_delay_determinism PRIVATE cxx_std_20)
target_compile_features(sender_test_locality_partition PRIVATE cxx_std_20)
target_compile_features(sender_test_epoch_free_lookahead_determinism PRIVATE cxx_std_20)
target_compile_features(sender_test_epoch_free_scheduler_equivalence PRIVATE cxx_std_20)
target_compile_features(sender_test_selective_flush_range PRIVATE cxx_std_20)
target_compile_features(sender_test_zero_delay_cycle_validation PRIVATE cxx_std_20)
target_compile_features(sender_test_lazy_wakeup PRIVATE cxx_std_20)

# Compiler flags (centralized via chronon_compile_options)
foreach(target sender_test_message_queue sender_test_lockfree_message_queue sender_test_dependency_graph sender_test_port_directory sender_test_scheduler_timeline_trace sender_test_termination sender_test_port_flush_cancel sender_test_connection_header_default sender_test_connection_admission sender_test_thread_queue_hardening sender_test_config_loader_tuning sender_test_crash_handler sender_test_weighted_partitioner sender_test_priority_arbiter sender_test_outport_per_cycle_capacity sender_test_mpsc_kway_merge sender_test_mpsc_deterministic_arbitration_atomic_publish sender_test_mpsc_shared_depth sender_test_stage_selective_port sender_test_delay_one_broadcast_fabric sender_test_transparent_broadcast_transport sender_test_sa_partitioner sender_test_sa_integration sender_test_sa_critical_path sender_test_mpsc_weighted_no_message_loss sender_test_rebalance_calibration sender_test_versioned_register sender_test_predecessor_cycle_cache sender_test_transitive_dependency_pruning sender_test_lookahead_floor_progress sender_test_mpsc_mixed_delay_determinism sender_test_locality_partition sender_test_epoch_free_lookahead_determinism sender_test_epoch_free_scheduler_equivalence sender_test_zero_delay_cycle_validation sender_test_lazy_wakeup)
    target_link_libraries(${target} PRIVATE chronon_compile_options)
endforeach()
target_link_libraries(sender_test_selective_flush_range PRIVATE chronon_compile_options)
target_link_libraries(sender_test_port_transaction PRIVATE chronon_compile_options)
target_link_libraries(sender_test_reliable_port_sender PRIVATE chronon_compile_options)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    target_link_libraries(sender_test_cpu_pipeline_flush_validation PRIVATE chronon_compile_options)
endif()

# Thread support (for message queue and termination tests)
find_package(Threads REQUIRED)
target_link_libraries(sender_test_message_queue PRIVATE Threads::Threads)
target_link_libraries(sender_test_termination PRIVATE Threads::Threads)

# Register tests with CTest
add_test(NAME sender_message_queue COMMAND sender_test_message_queue)
add_test(NAME sender_lockfree_message_queue COMMAND sender_test_lockfree_message_queue)
add_test(NAME sender_dependency_graph COMMAND sender_test_dependency_graph)
add_test(NAME sender_port_directory COMMAND sender_test_port_directory)
add_test(NAME sender_scheduler_timeline_trace COMMAND sender_test_scheduler_timeline_trace)
add_test(NAME sender_termination COMMAND sender_test_termination)
add_test(NAME sender_port_flush_cancel COMMAND sender_test_port_flush_cancel)
add_test(NAME sender_connection_header_default COMMAND sender_test_connection_header_default)
add_test(NAME sender_connection_admission COMMAND sender_test_connection_admission)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    add_test(NAME sender_cpu_pipeline_flush_validation COMMAND sender_test_cpu_pipeline_flush_validation)
endif()
add_test(NAME sender_thread_queue_hardening COMMAND sender_test_thread_queue_hardening)
add_test(NAME sender_config_loader_tuning COMMAND sender_test_config_loader_tuning)
add_test(NAME sender_crash_handler COMMAND sender_test_crash_handler)
add_test(NAME sender_weighted_partitioner COMMAND sender_test_weighted_partitioner)
add_test(NAME sender_priority_arbiter COMMAND sender_test_priority_arbiter)
add_test(NAME sender_outport_per_cycle_capacity COMMAND sender_test_outport_per_cycle_capacity)
add_test(NAME sender_port_transaction COMMAND sender_test_port_transaction)
add_test(NAME sender_reliable_port_sender COMMAND sender_test_reliable_port_sender)
add_test(NAME sender_mpsc_kway_merge COMMAND sender_test_mpsc_kway_merge)
add_test(NAME sender_mpsc_deterministic_arbitration_atomic_publish COMMAND sender_test_mpsc_deterministic_arbitration_atomic_publish)
add_test(NAME sender_mpsc_shared_depth COMMAND sender_test_mpsc_shared_depth)

add_test(NAME sender_stage_selective_port COMMAND sender_test_stage_selective_port)
add_test(NAME sender_delay_one_broadcast_fabric COMMAND sender_test_delay_one_broadcast_fabric)
add_test(NAME sender_transparent_broadcast_transport COMMAND sender_test_transparent_broadcast_transport)
add_test(NAME sender_sa_partitioner COMMAND sender_test_sa_partitioner)
add_test(NAME sender_sa_integration COMMAND sender_test_sa_integration)
add_test(NAME sender_sa_critical_path COMMAND sender_test_sa_critical_path)
add_test(NAME sender_mpsc_weighted_no_message_loss COMMAND sender_test_mpsc_weighted_no_message_loss)
add_test(NAME sender_rebalance_calibration COMMAND sender_test_rebalance_calibration)
add_test(NAME sender_versioned_register COMMAND sender_test_versioned_register)
add_test(NAME sender_predecessor_cycle_cache COMMAND sender_test_predecessor_cycle_cache)
add_test(NAME sender_transitive_dependency_pruning COMMAND sender_test_transitive_dependency_pruning)
add_test(NAME sender_lookahead_floor_progress COMMAND sender_test_lookahead_floor_progress)
add_test(NAME sender_epoch_free_lookahead_determinism COMMAND sender_test_epoch_free_lookahead_determinism)
set_tests_properties(sender_epoch_free_lookahead_determinism PROPERTIES RUN_SERIAL TRUE)
add_test(NAME sender_epoch_free_periodic_retry COMMAND sender_test_epoch_free_lookahead_determinism retry)
set_tests_properties(sender_epoch_free_periodic_retry PROPERTIES RUN_SERIAL TRUE TIMEOUT 120 LABELS "sender")
add_test(NAME sender_epoch_free_periodic_exhausted COMMAND sender_test_epoch_free_lookahead_determinism exhausted)
set_tests_properties(sender_epoch_free_periodic_exhausted PROPERTIES RUN_SERIAL TRUE TIMEOUT 120 LABELS "sender")
add_test(NAME sender_epoch_free_scheduler_equivalence COMMAND sender_test_epoch_free_scheduler_equivalence)
add_test(NAME sender_selective_flush_range COMMAND sender_test_selective_flush_range)
add_test(NAME sender_mpsc_mixed_delay_determinism COMMAND sender_test_mpsc_mixed_delay_determinism)
add_test(NAME sender_locality_partition COMMAND sender_test_locality_partition)
add_test(NAME sender_zero_delay_cycle_validation COMMAND sender_test_zero_delay_cycle_validation)
add_test(NAME sender_lazy_wakeup COMMAND sender_test_lazy_wakeup)

# Set test properties
set_tests_properties(sender_message_queue sender_dependency_graph sender_port_directory sender_scheduler_timeline_trace sender_termination sender_port_flush_cancel sender_connection_header_default sender_thread_queue_hardening sender_config_loader_tuning sender_crash_handler sender_weighted_partitioner sender_priority_arbiter sender_outport_per_cycle_capacity sender_mpsc_kway_merge sender_mpsc_deterministic_arbitration_atomic_publish sender_stage_selective_port sender_delay_one_broadcast_fabric sender_transparent_broadcast_transport sender_sa_partitioner sender_sa_integration sender_sa_critical_path sender_mpsc_weighted_no_message_loss sender_rebalance_calibration sender_versioned_register sender_predecessor_cycle_cache sender_transitive_dependency_pruning sender_lookahead_floor_progress sender_zero_delay_cycle_validation sender_lazy_wakeup
    PROPERTIES
    TIMEOUT 60
    LABELS "sender"
)
set_tests_properties(sender_port_transaction
    PROPERTIES
    TIMEOUT 60
    LABELS "sender"
)
set_tests_properties(sender_reliable_port_sender
    PROPERTIES
    TIMEOUT 120
    LABELS "sender"
)
if(CHRONON_ENABLE_OUTPORT_CANCELLATION)
    set_tests_properties(sender_cpu_pipeline_flush_validation
        PROPERTIES
        TIMEOUT 60
        LABELS "sender"
    )
endif()

# The lock-free queue stress test runs a multi-million-item SPSC race loop,
# which is slower under TSan/ASan; give it a larger timeout.
set_tests_properties(sender_lockfree_message_queue sender_mpsc_mixed_delay_determinism sender_mpsc_shared_depth sender_locality_partition sender_epoch_free_lookahead_determinism sender_epoch_free_scheduler_equivalence sender_selective_flush_range
    PROPERTIES
    TIMEOUT 120
    LABELS "sender"
)

add_executable(sender_test_mpsc_ingress_cache test_mpsc_ingress_cache.cpp)
target_link_libraries(sender_test_mpsc_ingress_cache PRIVATE chronon::core chronon_compile_options)
add_test(NAME sender_mpsc_ingress_cache COMMAND sender_test_mpsc_ingress_cache)
set_tests_properties(sender_mpsc_ingress_cache PROPERTIES TIMEOUT 60 PROCESSORS 4 LABELS "sender")
add_dependencies(regress sender_test_mpsc_ingress_cache)
