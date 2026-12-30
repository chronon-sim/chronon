// Copyright (c) 2026 EHTech (Beijing) Co., Ltd.
// Author: Haomeng Wang <chang_yun@outlook.com>
// SPDX-License-Identifier: MPL-2.0
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

/// @file ObservationBackendIO.cpp
/// @brief File I/O, text output formatting, Perfetto timeline output, counter
///        CSV writing, and output directory initialization for ObservationBackend.

#include <fmt/chrono.h>
#include <fmt/format.h>

#include <algorithm>
#include <bit>
#include <chrono>
#include <cstring>
#include <iostream>
#include <span>
#include <string>
#include <string_view>

#include "ArgFormat.hpp"
#include "FormatRegistry.hpp"
#include "ObservationBackend.hpp"
#include "ObserveApi.hpp"
#include "PipelineTraceFormat.hpp"

namespace chronon::observe {

namespace {

void appendInvisibleSortPrefix(std::string& out, uint32_t rank) {
    static constexpr std::string_view kDigit[4] = {
        "\xE2\x80\x8B",  // U+200B ZERO WIDTH SPACE
        "\xE2\x80\x8C",  // U+200C ZERO WIDTH NON-JOINER
        "\xE2\x80\x8D",  // U+200D ZERO WIDTH JOINER
        "\xE2\x81\xA0",  // U+2060 WORD JOINER
    };

    // Fixed-width, big-endian base-4 encoding: raw lexicographic sorting of
    // track names follows rank while the prefix remains invisible in the UI.
    for (int shift = 30; shift >= 0; shift -= 2) {
        out.append(kDigit[(rank >> shift) & 0x3U]);
    }
}

int32_t timelineTrackRank(uint32_t track_id, const TimelineTrackInfo& info) {
    constexpr int32_t kPipelineRankBase = 10'000;
    constexpr int32_t kLaneRankBase = 50'000'000;
    if (info.layout == TimelineTrackInfo::Layout::Pipeline) {
        return kPipelineRankBase + static_cast<int32_t>(track_id);
    }
    return kLaneRankBase + static_cast<int32_t>(track_id);
}

}  // namespace

// ---------------------------------------------------------------------------
// Text event formatting
// ---------------------------------------------------------------------------

void ObservationBackend::writeEventAsText_(const StructuredRecord* rec, const std::byte* args_data,
                                           size_t args_size, const char* level_str,
                                           LogFileSink& sink) {
    const FormatInfo& fmt_info = FormatRegistry::instance().getFormat(rec->format_id);
    if (fmt_info.format_string.empty()) {
        return;  // Invalid format ID
    }

    std::string_view source_name;
    if (rec->source_id > 0 && rec->source_id < source_name_cache_.size()) {
        source_name = source_name_cache_[rec->source_id];
    }

    if (clockMode()) {
        if (const auto* clock = sourceClock_(rec->source_id)) {
            const auto time = current_lifecycle_ ? SimTime(current_lifecycle_->numerator,
                                                           current_lifecycle_->denominator)
                                                 : clock->edge(rec->cycle);
            fmt::format_to(std::back_inserter(sink.buffer),
                           "[domain={} edge={} time={}/{}s] [{:>5}] {}: ", clock->id(), rec->cycle,
                           time.numerator(), time.denominator(), level_str, source_name);
            if (current_lifecycle_)
                fmt::format_to(std::back_inserter(sink.buffer), "[lifecycle={}] ",
                               current_lifecycle_->phase == 1 ? "initialize" : "finalize");
        } else {
            fmt::format_to(std::back_inserter(sink.buffer), "[host_ns={}] [{:>5}] {}: ", rec->cycle,
                           level_str, source_name);
        }
    } else if (!source_name.empty()) {
        fmt::format_to(std::back_inserter(sink.buffer), "[{:>10}] [{:>5}] {}: ", rec->cycle,
                       level_str, source_name);
    } else {
        fmt::format_to(std::back_inserter(sink.buffer), "[{:>10}] [{:>5}] ", rec->cycle, level_str);
    }

    reconstructMessageTo_(sink.buffer, fmt_info, rec, args_data, args_size);
    sink.buffer.push_back('\n');

    size_t approx_bytes = 25 + source_name.size() + fmt_info.format_string.size() + args_size * 2;
    local_bytes_written_ += approx_bytes;

    if (sink.buffer.size() >= TEXT_BUFFER_FLUSH_SIZE) {
        sink.flush();
    }
}

// ---------------------------------------------------------------------------
// Perfetto timeline output
// ---------------------------------------------------------------------------

uint64_t ObservationBackend::timelineTrackForSource_(uint16_t source_id) {
    if (source_id >= source_track_uuids_.size()) {
        source_track_uuids_.resize(static_cast<size_t>(source_id) + 1, 0);
    }
    uint64_t& uuid = source_track_uuids_[source_id];
    if (uuid == 0) {
        std::string_view name = "unknown";
        if (source_id > 0 && source_id < source_name_cache_.size()) {
            name = source_name_cache_[source_id];
        }
        uuid = timelineTrackForPath_(name);
    }
    return uuid;
}

uint64_t ObservationBackend::timelineTrackForPath_(std::string_view path) {
    return timelineTrackForPath_(path, -1);
}

uint64_t ObservationBackend::timelineTrackForPath_(std::string_view path,
                                                   int32_t sibling_order_rank) {
    auto it = timeline_path_uuids_.find(std::string(path));
    if (it != timeline_path_uuids_.end()) {
        return it->second;
    }

    uint64_t parent = sim_process_uuid_;
    std::string_view leaf = path;
    const size_t dot = path.rfind('.');
    if (dot != std::string_view::npos) {
        parent = timelineTrackForPath_(path.substr(0, dot));
        leaf = path.substr(dot + 1);
    }

    std::string ranked_leaf;
    std::string_view track_name = leaf;
    if (sibling_order_rank >= 0) {
        ranked_leaf.reserve(leaf.size() + 48);
        appendInvisibleSortPrefix(ranked_leaf, static_cast<uint32_t>(sibling_order_rank));
        ranked_leaf.append(leaf);
        track_name = ranked_leaf;
    }

    const uint64_t uuid = perfetto_writer_->addTrack(track_name, parent, sibling_order_rank);
    timeline_path_uuids_.emplace(std::string(path), uuid);
    return uuid;
}

void ObservationBackend::writeCounterToTimeline_(uint64_t cycle, std::string_view unit_name,
                                                 std::string_view counter_name, uint64_t value) {
    std::string key;
    key.reserve(unit_name.size() + 1 + counter_name.size());
    key.append(unit_name);
    key.push_back('.');
    key.append(counter_name);

    auto [it, inserted] = counter_track_uuids_.try_emplace(key, 0);
    if (inserted) {
        constexpr int32_t kCounterGroupRank = 100000000;
        std::string unit_key(unit_name);
        auto [group_it, group_inserted] = counter_group_uuids_.try_emplace(unit_key, 0);
        if (group_inserted) {
            const uint64_t unit_track = timelineTrackForPath_(unit_name);
            group_it->second =
                perfetto_writer_->addTrack("counters", unit_track, kCounterGroupRank);
        }
        it->second =
            perfetto_writer_->addCounterTrack(counter_name, /*unit_name=*/{}, group_it->second);
    }

    if (clockMode()) {
        for (const auto& [key, time, phase, sequence] : counter_times_)
            if (key == cycle) {
                cycle = time.floorNanoseconds();
                break;
            }
    }
    perfetto_writer_->counterValue(it->second, cycle, static_cast<int64_t>(value));
    if (cycle > timeline_max_cycle_) {
        timeline_max_cycle_ = cycle;
    }
    local_bytes_written_ += 24;
}

// ---------------------------------------------------------------------------
// Timeline lane events (TimelineRecord)
// ---------------------------------------------------------------------------

std::string_view ObservationBackend::timelineEventName_(uint16_t name_id) {
    if (name_id >= timeline_event_name_cache_.size()) {
        timeline_event_name_cache_.resize(static_cast<size_t>(name_id) + 1);
    }
    std::string_view& name = timeline_event_name_cache_[name_id];
    if (name.empty() && name_id != 0) {
        name = EventNameRegistry::instance().get(name_id);
    }
    return name;
}

std::string_view ObservationBackend::timelineAnnotationKey_(uint16_t key_id) {
    if (key_id >= timeline_annotation_key_cache_.size()) {
        timeline_annotation_key_cache_.resize(static_cast<size_t>(key_id) + 1);
    }
    std::string_view& key = timeline_annotation_key_cache_[key_id];
    if (key.empty() && key_id != 0) {
        key = AnnotationKeyRegistry::instance().get(key_id);
    }
    return key;
}

std::string_view ObservationBackend::timelineCategoryName_(uint8_t category_bit) {
    if (category_bit >= timeline_category_names_.size()) {
        return "timeline";
    }
    std::string_view& name = timeline_category_names_[category_bit];
    if (name.empty()) {
        name = CategoryRegistry::instance().nameForBit(category_bit);
        if (name.empty()) {
            name = "timeline";
        }
    }
    return name;
}

const ObservationBackend::PipelineSliceNames& ObservationBackend::pipelineSliceNames_(
    uint64_t payload, bool hex_name) {
    auto& cache = pipeline_slice_name_cache_[hex_name ? 1 : 0];
    if (cache.empty()) {
        cache.reserve(PIPELINE_SLICE_NAME_CACHE_MAX_ENTRIES);
    }
    auto it = cache.find(payload);
    if (it != cache.end()) {
        return it->second;
    }

    const uint64_t color_hash = pipelineColorHash(payload);
    const std::string visible_name =
        hex_name ? fmt::format("0x{:x}", payload) : fmt::format("{}", payload);
    PipelineSliceNames names{pipelineColorCategory(color_hash),
                             pipelineColoredEventName(visible_name, color_hash)};
    if (cache.size() >= PIPELINE_SLICE_NAME_CACHE_MAX_ENTRIES) {
        pipeline_slice_name_scratch_ = std::move(names);
        return pipeline_slice_name_scratch_;
    }

    auto [inserted, _] = cache.emplace(payload, std::move(names));
    return inserted->second;
}

uint64_t ObservationBackend::timelineSlotTrack_(uint32_t track_id, uint16_t slot) {
    if (track_id >= timeline_track_uuids_.size()) {
        timeline_track_uuids_.resize(static_cast<size_t>(track_id) + 1);
    }
    TimelineTrackUuids& uuids = timeline_track_uuids_[track_id];

    const TimelineTrackInfo& info = TimelineTrackRegistry::instance().get(track_id);
    const uint64_t parent = timelineTrackForSource_(info.source_id);

    if (info.lanes <= 1) {
        if (uuids.single == 0) {
            std::string_view name = info.name.empty() ? std::string_view("lane") : info.name;
            uuids.single =
                perfetto_writer_->addTrack(name, parent, timelineTrackRank(track_id, info));
        }
        return uuids.single;
    }

    if (uuids.group == 0) {
        uuids.group =
            perfetto_writer_->addTrack(info.name, parent, timelineTrackRank(track_id, info));
    }
    if (slot >= uuids.slots.size()) {
        uuids.slots.resize(static_cast<size_t>(slot) + 1, 0);
    }
    uint64_t& slot_uuid = uuids.slots[slot];
    if (slot_uuid == 0) {
        timeline_msg_buffer_.clear();
        fmt::format_to(std::back_inserter(timeline_msg_buffer_), "{}[{}]", info.name, slot);
        slot_uuid = perfetto_writer_->addTrack(
            std::string_view(timeline_msg_buffer_.data(), timeline_msg_buffer_.size()), uuids.group,
            static_cast<int32_t>(slot));
    }
    return slot_uuid;
}

void ObservationBackend::flushTraceCycle_() {
    if (!text_trace_) return;
    auto& trace = *text_trace_;
    // Registration of tracks can race between producers. Use unit names,
    // never track ids or the order in which workers happened to drain.
    const auto order = [this](uint16_t id) {
        return id < source_order_.size() ? source_order_[id] : static_cast<uint32_t>(id);
    };
    std::sort(trace.active_sources.begin(), trace.active_sources.end(),
              [&](auto a, auto b) { return order(a) < order(b); });
    for (auto id : trace.active_sources) {
        auto& lines = trace.by_source[id];
        trace.buffer.append(lines.data(), lines.data() + lines.size());
        lines.clear();
    }
    trace.active_sources.clear();
    trace.flushIfNeeded();
}

void ObservationBackend::writeTraceEvent_(
    const TimelineRecord& rec, const TimelineTrackInfo& track,
    std::span<const PerfettoTraceWriter::Annotation> annotations) {
    auto& trace = *text_trace_;
    const auto source = track.source_id;
    // Explicit clocks already have a total order by exact time and unit.
    // Local cycle numbers are not comparable across domains.
    if (!clockMode()) {
        if (rec.cycle != trace.cycle) {
            flushTraceCycle_();
            trace.cycle = rec.cycle;
        }
        if (source >= trace.by_source.size()) trace.by_source.resize(size_t{source} + 1);
        if (trace.by_source[source].size() == 0) trace.active_sources.push_back(source);
    }
    auto& buffer = clockMode() ? trace.buffer : trace.by_source[source];
    const auto before = buffer.size();
    auto out = std::back_inserter(buffer);
    std::string_view unit = "unknown";
    if (source > 0 && source < source_name_cache_.size()) unit = source_name_cache_[source];
    // One line per wire record, even for an unnamed span end. All variable
    // string fields are escaped so a newline cannot masquerade as an event.
    fmt::format_to(out, "{}\t{:?}\t{:?}\t{}\t{:?}\t", rec.cycle, unit, track.name, rec.slot,
                   timelineCategoryName_(rec.category_bit));
    const auto kind = static_cast<TimelineEventKind>(rec.kind);
    if (kind == TimelineEventKind::PipelineSlice) {
        if (rec.padding[0] & TIMELINE_FLAG_NAME_HEX)
            fmt::format_to(out, "pipeline\tid=0x{:x}", rec.payload);
        else
            fmt::format_to(out, "pipeline\tid={}", rec.payload);
    } else {
        const char* label = kind == TimelineEventKind::SpanBegin ? "begin"
                            : kind == TimelineEventKind::SpanEnd ? "end"
                                                                 : "instant";
        fmt::format_to(out, "{}\t{:?}\tflow={}", label, timelineEventName_(rec.name_id),
                       rec.payload);
    }
    using Kind = PerfettoTraceWriter::Annotation::Kind;
    for (const auto& arg : annotations) {
        fmt::format_to(out, "\t{:?}=", arg.name);
        switch (arg.kind) {
            case Kind::Uint:
                fmt::format_to(out, "{}", arg.bits);
                break;
            case Kind::Int:
                fmt::format_to(out, "{}", std::bit_cast<int64_t>(arg.bits));
                break;
            case Kind::Bool:
                fmt::format_to(out, "{}", arg.bits != 0);
                break;
            case Kind::Double:
                fmt::format_to(out, "{}", std::bit_cast<double>(arg.bits));
                break;
            case Kind::Pointer:
                fmt::format_to(out, "0x{:x}", arg.bits);
                break;
            case Kind::String:
                fmt::format_to(out, "{:?}", arg.string);
                break;
        }
    }
    buffer.push_back('\n');
    local_bytes_written_ += buffer.size() - before;
    if (clockMode()) trace.flushIfNeeded();
}

void ObservationBackend::processTimelineEvent_(const std::byte* data, size_t data_size) {
    if (data_size < sizeof(TimelineRecord)) {
        return;
    }
    TimelineRecord rec;
    std::memcpy(&rec, data, sizeof(TimelineRecord));
    if (data_size < sizeof(TimelineRecord) + rec.arg_count * TIMELINE_ARG_SIZE ||
        rec.arg_count > MAX_TIMELINE_ARGS) {
        return;
    }

    const auto& track = TimelineTrackRegistry::instance().get(rec.track_id);
    const auto source = track.source_id;
    const auto* clock = clockMode() ? sourceClock_(source) : nullptr;
    const auto exact_time =
        current_lifecycle_ ? SimTime(current_lifecycle_->numerator, current_lifecycle_->denominator)
        : clock            ? clock->edge(rec.cycle)
                           : SimTime{};
    const uint64_t timestamp = clock ? exact_time.floorNanoseconds() : rec.cycle;
    if (timestamp > timeline_max_cycle_) timeline_max_cycle_ = timestamp;

    const uint64_t span_key = (static_cast<uint64_t>(rec.track_id) << 16) | rec.slot;

    const auto kind = static_cast<TimelineEventKind>(rec.kind);

    // Decode typed args into writer annotations (keys resolved via registry).
    PerfettoTraceWriter::Annotation annotations[MAX_TIMELINE_ARGS + 5];
    const std::byte* arg_data = data + sizeof(TimelineRecord);
    for (size_t i = 0; i < rec.arg_count; ++i) {
        const TimelineArgValue arg = unpackTimelineArg(arg_data + i * TIMELINE_ARG_SIZE);
        annotations[i].name = timelineAnnotationKey_(arg.key_id);
        annotations[i].bits = arg.bits;
        switch (arg.kind) {
            case TimelineArgKind::Int:
                annotations[i].kind = PerfettoTraceWriter::Annotation::Kind::Int;
                break;
            case TimelineArgKind::Double:
                annotations[i].kind = PerfettoTraceWriter::Annotation::Kind::Double;
                break;
            case TimelineArgKind::Bool:
                annotations[i].kind = PerfettoTraceWriter::Annotation::Kind::Bool;
                break;
            case TimelineArgKind::Pointer:
                annotations[i].kind = PerfettoTraceWriter::Annotation::Kind::Pointer;
                break;
            case TimelineArgKind::String:
                annotations[i].kind = PerfettoTraceWriter::Annotation::Kind::String;
                annotations[i].string = AnnotationValueRegistry::instance().get(arg.bits);
                break;
            case TimelineArgKind::Uint:
            default:
                annotations[i].kind = PerfettoTraceWriter::Annotation::Kind::Uint;
                break;
        }
    }
    size_t annotation_count = rec.arg_count;
    if (clock) {
        using A = PerfettoTraceWriter::Annotation;
        annotations[annotation_count++] = {"domain_id", A::Kind::Uint, clock->id()};
        annotations[annotation_count++] = {"local_cycle", A::Kind::Uint, rec.cycle};
        annotations[annotation_count++] = {"time_num", A::Kind::Uint, exact_time.numerator()};
        annotations[annotation_count++] = {"time_den", A::Kind::Uint, exact_time.denominator()};
    }
    if (current_lifecycle_) {
        using A = PerfettoTraceWriter::Annotation;
        annotations[annotation_count++] = {
            "lifecycle", A::Kind::String, 0,
            current_lifecycle_->phase == 1 ? "initialize" : "finalize"};
    }
    const std::span<const PerfettoTraceWriter::Annotation> ann_span(annotations, annotation_count);
    if (text_trace_) writeTraceEvent_(rec, track, ann_span);
    if (!perfetto_writer_ || !perfetto_writer_->isOpen()) return;

    // Span ends address their begin's track via the open-span table; resolving
    // the track here would create tracks for orphan ends that get dropped.
    const uint64_t track_uuid =
        (kind == TimelineEventKind::SpanEnd) ? 0 : timelineSlotTrack_(rec.track_id, rec.slot);

    switch (kind) {
        case TimelineEventKind::PipelineSlice: {
            if (current_lifecycle_)
                throw std::logic_error("clock pipeline slices require an executing hardware edge");
            const auto& names =
                pipelineSliceNames_(rec.payload, (rec.padding[0] & TIMELINE_FLAG_NAME_HEX) != 0);
            perfetto_writer_->sliceBeginWithFlow(track_uuid, names.category, names.event_name,
                                                 timestamp, rec.payload, ann_span);
            const uint64_t end_cycle =
                clock ? clock->edge(rec.cycle + 1).floorNanoseconds() : rec.cycle + 1;
            perfetto_writer_->sliceEnd(track_uuid, end_cycle);
            if (end_cycle > timeline_max_cycle_) {
                timeline_max_cycle_ = end_cycle;
            }
            break;
        }

        case TimelineEventKind::Instant:
            perfetto_writer_->instant(track_uuid, timelineCategoryName_(rec.category_bit),
                                      timelineEventName_(rec.name_id), timestamp, rec.payload,
                                      ann_span);
            break;

        case TimelineEventKind::SpanBegin: {
            // Hardware slot reuse: a begin on an occupied slot implicitly
            // closes the previous span at this cycle.
            auto [it, inserted] = open_spans_.try_emplace(span_key, track_uuid);
            if (!inserted) {
                perfetto_writer_->sliceEnd(it->second, timestamp);
                it->second = track_uuid;
            }
            perfetto_writer_->sliceBegin(track_uuid, timelineCategoryName_(rec.category_bit),
                                         timelineEventName_(rec.name_id), timestamp, rec.payload,
                                         ann_span);
            break;
        }

        case TimelineEventKind::SpanEnd: {
            // Ends without a matching begin are dropped: this is what makes a
            // temporally suppressed begin suppress its end as well.
            auto it = open_spans_.find(span_key);
            if (it == open_spans_.end()) {
                break;
            }
            perfetto_writer_->sliceEnd(it->second, timestamp);
            open_spans_.erase(it);
            break;
        }

        default:
            break;
    }

    local_bytes_written_ += data_size;
}

/// Appends timeline streams submitted via submitTimeline() (e.g. the scheduler
/// execution timeline) and closes the Perfetto writer. Runs on the worker
/// thread during shutdown, after the final event drain.
void ObservationBackend::finalizeTimeline_() {
    if (!perfetto_writer_) {
        return;
    }

    // Close dangling spans (dropped or never-emitted ends) at the last cycle
    // seen, so the trace renders bounded slices instead of open-ended ones.
    for (const auto& [key, track_uuid] : open_spans_) {
        perfetto_writer_->sliceEnd(track_uuid, timeline_max_cycle_);
    }
    open_spans_.clear();

    std::vector<TimelineStreamData> pending;
    {
        std::lock_guard<std::mutex> lock(timeline_submit_mutex_);
        pending.swap(submitted_timelines_);
    }

    for (const auto& data : pending) {
        writeTimeline(*perfetto_writer_, data);
    }

    perfetto_writer_->flush();
    perfetto_writer_->close();
    timeline_sink_open_.store(false, std::memory_order_release);
}

// ---------------------------------------------------------------------------
// Format-string reconstruction
// ---------------------------------------------------------------------------

std::string ObservationBackend::reconstructMessage_(const FormatInfo& fmt_info,
                                                    const StructuredRecord* rec,
                                                    const std::byte* args_data, size_t args_size) {
    fmt::memory_buffer buf;
    buf.reserve(fmt_info.format_string.size() + args_size * 2);
    reconstructMessageTo_(buf, fmt_info, rec, args_data, args_size);
    return std::string(buf.data(), buf.size());
}

/// Lazy-compiles the format string into segments on first use, then iterates
/// segments instead of scanning char-by-char on every event.
void ObservationBackend::reconstructMessageTo_(fmt::memory_buffer& out, const FormatInfo& fmt_info,
                                               const StructuredRecord* rec,
                                               const std::byte* args_data, size_t args_size) {
    if (!fmt_info.compiled.compiled) {
        fmt_info.compiled.compile(fmt_info.format_string);
    }

    const auto& segments = fmt_info.compiled.segments;
    const std::string& fmt = fmt_info.format_string;
    const std::byte* arg_ptr = args_data;
    const std::byte* arg_end = args_data + args_size;
    size_t arg_index = 0;

    for (const auto& seg : segments) {
        if (seg.type == FormatSegment::Type::Literal) {
            out.append(fmt.data() + seg.start, fmt.data() + seg.start + seg.length);
        } else {
            if (arg_ptr < arg_end && arg_index < rec->arg_count) {
                ArgType arg_type = ArgType::None;
                if (arg_index < fmt_info.arg_count && arg_index < MAX_FORMAT_ARGS) {
                    arg_type = fmt_info.arg_types[arg_index];
                }
                const size_t bytes = argSize_(arg_type, arg_ptr, arg_end);
                if (bytes == 0 || bytes > static_cast<size_t>(arg_end - arg_ptr)) return;
                formatArgToFast_(out, arg_ptr, arg_type, seg.hex);
                arg_ptr += bytes;
                arg_index++;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Argument formatting
// ---------------------------------------------------------------------------

std::string ObservationBackend::formatArg_(const std::byte* data, ArgType type,
                                           std::string_view spec) {
    fmt::memory_buffer buf;
    formatArgTo_(buf, data, type, spec);
    return std::string(buf.data(), buf.size());
}

void ObservationBackend::formatArgTo_(fmt::memory_buffer& out, const std::byte* data, ArgType type,
                                      std::string_view spec) {
    bool hex = spec.find('x') != std::string_view::npos || spec.find('X') != std::string_view::npos;
    formatArgToFast_(out, data, type, hex);
}

/// Fast argument formatting with pre-computed hex flag -- avoids re-parsing
/// the format spec string on every call.
void ObservationBackend::formatArgToFast_(fmt::memory_buffer& out, const std::byte* data,
                                          ArgType type, bool hex) {
    switch (type) {
        case ArgType::Int8: {
            int8_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", static_cast<int>(val));
            } else {
                fmt::format_to(std::back_inserter(out), "{}", static_cast<int>(val));
            }
            return;
        }
        case ArgType::Int16: {
            int16_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", val);
            } else {
                fmt::format_to(std::back_inserter(out), "{}", val);
            }
            return;
        }
        case ArgType::Int32: {
            int32_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", val);
            } else {
                fmt::format_to(std::back_inserter(out), "{}", val);
            }
            return;
        }
        case ArgType::Int64: {
            int64_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", val);
            } else {
                fmt::format_to(std::back_inserter(out), "{}", val);
            }
            return;
        }
        case ArgType::UInt8: {
            uint8_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", static_cast<unsigned>(val));
            } else {
                fmt::format_to(std::back_inserter(out), "{}", static_cast<unsigned>(val));
            }
            return;
        }
        case ArgType::UInt16: {
            uint16_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", val);
            } else {
                fmt::format_to(std::back_inserter(out), "{}", val);
            }
            return;
        }
        case ArgType::UInt32: {
            uint32_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", val);
            } else {
                fmt::format_to(std::back_inserter(out), "{}", val);
            }
            return;
        }
        case ArgType::UInt64: {
            uint64_t val;
            std::memcpy(&val, data, sizeof(val));
            if (hex) {
                fmt::format_to(std::back_inserter(out), "{:x}", val);
            } else {
                fmt::format_to(std::back_inserter(out), "{}", val);
            }
            return;
        }
        case ArgType::Float: {
            float val;
            std::memcpy(&val, data, sizeof(val));
            fmt::format_to(std::back_inserter(out), "{}", val);
            return;
        }
        case ArgType::Double: {
            double val;
            std::memcpy(&val, data, sizeof(val));
            fmt::format_to(std::back_inserter(out), "{}", val);
            return;
        }
        case ArgType::Pointer: {
            const void* val;
            std::memcpy(&val, data, sizeof(val));
            fmt::format_to(std::back_inserter(out), "0x{:x}", reinterpret_cast<uintptr_t>(val));
            return;
        }
        case ArgType::SizedString: {
            uint16_t length;
            std::memcpy(&length, data, sizeof(length));
            const char* text = reinterpret_cast<const char*>(data + sizeof(length));
            out.append(text, text + length);
            return;
        }
        case ArgType::String: {
            const char* str = reinterpret_cast<const char*>(data);
            out.append(str, str + std::char_traits<char>::length(str));
            return;
        }
        case ArgType::Bool: {
            bool val;
            std::memcpy(&val, data, sizeof(val));
            const char* s = val ? "true" : "false";
            out.append(s, s + (val ? 4 : 5));
            return;
        }
        case ArgType::None:
        default:
            out.push_back('?');
            return;
    }
}

size_t ObservationBackend::argSize_(ArgType type, const std::byte* data, const std::byte* end) {
    return argSize(type, data, end);
}

// ---------------------------------------------------------------------------
// Buffer and file flushing
// ---------------------------------------------------------------------------

void ObservationBackend::flushAllTextBuffers_() {
    if (default_sink_) {
        default_sink_->flush();
    }
    for (auto& [name, sink] : custom_sinks_) {
        sink->flush();
    }
}

void ObservationBackend::flushCounterBuffer_() {
    if (counter_buffer_.size() > 0 && counter_file_.is_open()) {
        counter_file_.write(counter_buffer_.data(),
                            static_cast<std::streamsize>(counter_buffer_.size()));
        counter_buffer_.clear();
    }
}

void ObservationBackend::flush_() {
    flushAllTextBuffers_();

    flushCounterBuffer_();

    // Time-based OS flush: only call file.flush() periodically to reduce
    // syscall overhead.
    auto now = std::chrono::steady_clock::now();
    if (now - last_os_flush_time_ >= OS_FLUSH_INTERVAL) {
        if (counter_file_.is_open()) counter_file_.flush();
        if (text_trace_) text_trace_->flushIfNeeded(true);
        if (default_sink_) default_sink_->osFlush();
        for (auto& [name, sink] : custom_sinks_) {
            sink->osFlush();
        }
        if (perfetto_writer_) perfetto_writer_->flush();
        last_os_flush_time_ = now;
    }

    if (local_bytes_written_ > 0) {
        bytes_written_.fetch_add(local_bytes_written_, std::memory_order_relaxed);
        local_bytes_written_ = 0;
    }
}

// ---------------------------------------------------------------------------
// Counter CSV output
// ---------------------------------------------------------------------------

void ObservationBackend::finalizeCounterColumns_() {
    for (const auto& [key, value] : counter_first_batch_) {
        auto [it, inserted] = counter_col_index_.try_emplace(key, counter_columns_.size());
        if (inserted) {
            counter_columns_.push_back(key);
        }
    }

    resolveDerivedCounters_();
}

uint64_t ObservationBackend::counterTimeKey_(SimTime time, uint8_t phase, uint64_t sequence) {
    if (counter_times_.empty() || counter_times_.back().time != time ||
        counter_times_.back().phase != phase ||
        (phase && counter_times_.back().sequence != sequence)) {
        if (!counter_times_.empty() && time < counter_times_.back().time)
            throw std::logic_error("counter snapshot arrived behind the safe physical frontier");
        counter_times_.push_back({++counter_time_key_, time, phase, sequence});
        // Only the current row and its predecessor can be awaiting CSV flush.
        if (counter_times_.size() > 3) counter_times_.pop_front();
    }
    return counter_time_key_;
}

void ObservationBackend::formatCounterTime_(fmt::memory_buffer& buffer, uint64_t key) {
    if (clockMode()) {
        for (const auto& [candidate, time, phase, sequence] : counter_times_) {
            if (candidate == key) {
                fmt::format_to(std::back_inserter(buffer), "{},{},{}", time.numerator(),
                               time.denominator(),
                               phase == 2   ? "final_after"
                               : phase == 1 ? "final_before"
                                            : "periodic");
                return;
            }
        }
        throw std::logic_error("missing exact counter row time");
    }
    fmt::format_to(std::back_inserter(buffer), "{}", key);
}

void ObservationBackend::writeCounterCsvHeader_() {
    counter_file_.open(output_dir_ / "counters.csv");
    if (!counter_file_.is_open()) {
        return;
    }

    fmt::memory_buffer buf;
    fmt::format_to(std::back_inserter(buf), "{}",
                   clockMode() ? "time_num,time_den,sample" : "cycle");
    for (const auto& col : counter_columns_) {
        fmt::format_to(std::back_inserter(buf), ",{}", col);
    }
    for (const auto& rd : resolved_derived_) {
        fmt::format_to(std::back_inserter(buf), ",{}", rd.column_name);
    }
    buf.push_back('\n');
    counter_file_.write(buf.data(), static_cast<std::streamsize>(buf.size()));
}

void ObservationBackend::flushCounterRow_(uint64_t cycle) {
    if (!counter_file_.is_open() || counter_columns_.empty()) {
        return;
    }

    if (!resolved_derived_.empty()) {
        computeDerived_();
    }

    fmt::memory_buffer buf;
    formatCounterTime_(buf, cycle);
    for (size_t i = 0; i < counter_columns_.size(); ++i) {
        fmt::format_to(std::back_inserter(buf), ",{}", current_counter_row_[i]);
    }
    for (double v : current_derived_row_) {
        fmt::format_to(std::back_inserter(buf), ",{:.6f}", v);
    }
    buf.push_back('\n');
    counter_file_.write(buf.data(), static_cast<std::streamsize>(buf.size()));
    counter_file_.flush();

    local_bytes_written_ += buf.size();
}

/// Handles the single-batch edge case (only one dump cycle occurred) and
/// flushes the last pending row on shutdown.
void ObservationBackend::finalizeCounterCsv_() {
    if (!counter_csv_streaming_ && !counter_first_batch_.empty()) {
        finalizeCounterColumns_();
        writeCounterCsvHeader_();
        current_counter_row_.assign(counter_columns_.size(), 0);
        for (const auto& [k, v] : counter_first_batch_) {
            auto it = counter_col_index_.find(k);
            if (it != counter_col_index_.end()) {
                current_counter_row_[it->second] = v;
            }
        }
        flushCounterRow_(counter_first_cycle_);
        counter_first_batch_.clear();
    } else if (counter_csv_streaming_ && current_counter_cycle_ != UINT64_MAX) {
        flushCounterRow_(current_counter_cycle_);
    }

    if (config_.counter_csv_format == CounterCsvFormat::Long && !derived_counter_defs_.empty() &&
        long_current_cycle_ != UINT64_MAX && !long_cycle_values_.empty()) {
        emitLongDerivedValues_(long_current_cycle_);
        long_cycle_values_.clear();
        flushCounterBuffer_();
    }
}

// ---------------------------------------------------------------------------
// Derived counters
// ---------------------------------------------------------------------------

void ObservationBackend::setDerivedCounterDefs(std::vector<DerivedCounterDef> defs) {
    derived_counter_defs_ = std::move(defs);
}

void ObservationBackend::setCounterSnapshotPlans(std::vector<CounterSnapshotPlanMetadata> plans) {
    counter_snapshot_plans_ = std::move(plans);
}

void ObservationBackend::setCounterColumns(std::vector<CounterSnapshotEntryMetadata> columns) {
    counter_column_metadata_ = std::move(columns);
}

void ObservationBackend::prepareCounterSnapshotPlans_() {
    counter_snapshot_column_indices_.clear();
    counter_snapshot_column_indices_.resize(counter_snapshot_plans_.size());

    auto register_column = [this](const CounterSnapshotEntryMetadata& entry) {
        std::string key;
        key.reserve(entry.unit_name.size() + 1 + entry.counter_name.size());
        key.append(entry.unit_name);
        key.push_back('.');
        key.append(entry.counter_name);
        auto [it, inserted] = counter_col_index_.try_emplace(key, counter_columns_.size());
        if (inserted) counter_columns_.push_back(std::move(key));
        return it->second;
    };

    for (const auto& entry : counter_column_metadata_) {
        (void)register_column(entry);
    }

    for (size_t plan_id = 0; plan_id < counter_snapshot_plans_.size(); ++plan_id) {
        const auto& entries = counter_snapshot_plans_[plan_id].entries;
        auto& columns = counter_snapshot_column_indices_[plan_id];
        columns.reserve(entries.size());
        for (const auto& entry : entries) {
            columns.push_back(register_column(entry));
        }
    }

    if (config_.enable_counter_csv && config_.counter_csv_format == CounterCsvFormat::Pivoted &&
        !counter_columns_.empty()) {
        resolveDerivedCounters_();
        writeCounterCsvHeader_();
        current_counter_row_.assign(counter_columns_.size(), 0);
        counter_csv_streaming_ = true;
    }
}

void ObservationBackend::resolveDerivedCounters_() {
    resolved_derived_.clear();

    for (const auto& def : derived_counter_defs_) {
        std::vector<size_t> cols;
        cols.reserve(def.source_names.size());
        bool all_found = true;

        for (const auto& src_name : def.source_names) {
            std::string qualified;
            qualified.reserve(def.unit_name.size() + 1 + src_name.size());
            qualified.append(def.unit_name);
            qualified.push_back('.');
            qualified.append(src_name);

            auto it = counter_col_index_.find(qualified);
            if (it != counter_col_index_.end()) {
                cols.push_back(it->second);
            } else {
                std::cerr << "[observe] derived counter '" << def.unit_name << '.'
                          << def.derived_name << "': source '" << qualified << "' not found\n";
                all_found = false;
            }
        }

        if (all_found) {
            ResolvedDerived rd;
            rd.column_name.reserve(def.unit_name.size() + 1 + def.derived_name.size());
            rd.column_name.append(def.unit_name);
            rd.column_name.push_back('.');
            rd.column_name.append(def.derived_name);
            rd.source_cols = std::move(cols);
            rd.compute = def.compute;
            resolved_derived_.push_back(std::move(rd));
        }
    }

    current_derived_row_.resize(resolved_derived_.size(), 0.0);
}

void ObservationBackend::computeDerived_() {
    thread_local std::vector<uint64_t> vals;
    for (size_t i = 0; i < resolved_derived_.size(); ++i) {
        const auto& rd = resolved_derived_[i];
        vals.clear();
        for (size_t col : rd.source_cols) {
            vals.push_back(current_counter_row_[col]);
        }
        current_derived_row_[i] = rd.compute(std::span<const uint64_t>(vals));
    }
}

void ObservationBackend::emitLongDerivedValues_(uint64_t cycle) {
    std::vector<uint64_t> vals;
    for (const auto& def : derived_counter_defs_) {
        vals.clear();
        vals.reserve(def.source_names.size());
        for (const auto& src_name : def.source_names) {
            std::string qualified = def.unit_name + "." + src_name;
            auto it = long_cycle_values_.find(qualified);
            vals.push_back(it != long_cycle_values_.end() ? it->second : 0);
        }
        double result = def.compute(std::span<const uint64_t>(vals));
        formatCounterTime_(counter_buffer_, cycle);
        fmt::format_to(std::back_inserter(counter_buffer_), ",{},{},{:.6f}\n", def.unit_name,
                       def.derived_name, result);
    }
}

// ---------------------------------------------------------------------------
// Output directory initialization
// ---------------------------------------------------------------------------

/// Sets up the timestamped output directory, opens counter CSV, the Perfetto
/// timeline writer, and text log sinks.
void ObservationBackend::initializeOutputDir_() {
    auto now = std::chrono::system_clock::now();
    auto time = std::chrono::system_clock::to_time_t(now);
    std::string timestamp = fmt::format("{:%Y%m%d_%H%M%S}", *std::localtime(&time));

    output_dir_ = std::filesystem::path(config_.output_dir) / timestamp;
    std::filesystem::create_directories(output_dir_);

    // Create/update "latest" symlink pointing to this run's output directory
    {
        auto latest_link = std::filesystem::path(config_.output_dir) / "latest";
        std::error_code ec;
        std::filesystem::remove(latest_link, ec);
        std::filesystem::create_directory_symlink(output_dir_.filename(), latest_link, ec);
    }

    const std::string timeline_file =
        config_.timeline_file.empty() ? std::string("timeline.pftrace") : config_.timeline_file;
    if (!config_.trace_file.empty()) {
        // Two independent writers opening the same file would silently
        // overwrite each other's output. Check before opening either sink.
        const auto path = (output_dir_ / config_.trace_file).lexically_normal();
        // The run's "latest" symlink can also name a sink which has not
        // been created yet. Resolve its parent before comparing filenames.
        const auto resolved = std::filesystem::weakly_canonical(path);
        auto conflicts = [&](const std::string& name) {
            if (name.empty()) return false;
            const auto other = output_dir_ / name;
            std::error_code ec;
            return resolved == std::filesystem::weakly_canonical(other) ||
                   std::filesystem::equivalent(path, other, ec);
        };
        if (conflicts("events.log") || conflicts(config_.debug_file) ||
            conflicts(config_.info_file) || conflicts(config_.warn_file) ||
            conflicts(config_.error_file) ||
            (config_.enable_counter_csv && conflicts("counters.csv")) ||
            (config_.timeline_enabled && conflicts(timeline_file))) {
            throw std::invalid_argument("Text trace conflicts with another output: " +
                                        path.string());
        }
        text_trace_ = std::make_unique<TextTraceSink>();
        text_trace_->path = path;
        text_trace_->file.open(path);
        text_trace_->check();
        text_trace_->buffer.reserve(TEXT_BUFFER_FLUSH_SIZE * 2);
    }

    if (config_.enable_counter_csv && config_.counter_csv_format == CounterCsvFormat::Long) {
        counter_file_.open(output_dir_ / "counters.csv");
        counter_file_ << (clockMode() ? "time_num,time_den,sample,unit,counter_name,value\n"
                                      : "cycle,unit,counter_name,value\n");
    }

    if (config_.timeline_enabled) {
        perfetto_writer_ = std::make_unique<PerfettoTraceWriter>();
        // Track caches index into the writer's per-file UUID space; reset them
        // so a restarted backend re-declares its tracks in the new file.
        source_track_uuids_.clear();
        timeline_path_uuids_.clear();
        counter_group_uuids_.clear();
        counter_track_uuids_.clear();
        timeline_track_uuids_.clear();
        open_spans_.clear();
        timeline_max_cycle_ = 0;
        sim_process_uuid_ = 0;
        PerfettoTraceWriter::Options writer_options;
        writer_options.compress = config_.timeline_compress;
        if (perfetto_writer_->open(output_dir_ / timeline_file, writer_options)) {
            std::string process_name = config_.simulation_name.empty() ? std::string("Simulation")
                                                                       : config_.simulation_name;
            sim_process_uuid_ = perfetto_writer_->addProcessTrack(process_name, /*pid=*/1);
            predeclareTimelineSourceTracks_();
            timeline_sink_open_.store(true, std::memory_order_release);
        } else {
            std::cerr << "[observe] failed to open timeline file " << timeline_file
                      << " (timeline output disabled)\n";
            perfetto_writer_.reset();
        }
    }

    {
        default_sink_ = std::make_unique<LogFileSink>();
        default_sink_->file.open(output_dir_ / "events.log");
        default_sink_->buffer.reserve(TEXT_BUFFER_FLUSH_SIZE * 2);

        for (auto& sink : channel_sink_) {
            sink = default_sink_.get();
        }

        auto getOrCreateSink = [&](const std::string& filename) -> LogFileSink* {
            auto it = custom_sinks_.find(filename);
            if (it != custom_sinks_.end()) {
                return it->second.get();
            }
            auto sink = std::make_unique<LogFileSink>();
            sink->file.open(output_dir_ / filename);
            sink->buffer.reserve(TEXT_BUFFER_FLUSH_SIZE * 2);
            auto* ptr = sink.get();
            custom_sinks_.emplace(filename, std::move(sink));
            return ptr;
        };

        struct ChannelFileEntry {
            Channel channel;
            const std::string& file;
        };
        const ChannelFileEntry channel_files[] = {
            {Channel::Debug, config_.debug_file},
            {Channel::Info, config_.info_file},
            {Channel::Warn, config_.warn_file},
            {Channel::Error, config_.error_file},
        };
        for (const auto& entry : channel_files) {
            if (!entry.file.empty()) {
                channel_sink_[static_cast<size_t>(entry.channel)] = getOrCreateSink(entry.file);
            }
        }
    }
}

}  // namespace chronon::observe
