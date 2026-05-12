#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace cycle_framework
{
using WorkerIndex = std::size_t;
using Clock       = std::chrono::steady_clock;

enum class RunMode
{
    Timelimit,
    Replay
};

std::string to_string(RunMode mode);
RunMode run_mode_from_string(const std::string& value);

std::uint64_t hash_combine(std::uint64_t seed, std::uint64_t value);
std::uint64_t stable_hash_string(const std::string& value);

struct WorkChunk
{
    std::size_t chunk_id = 0;
    std::size_t begin    = 0;
    std::size_t end      = 0;
};

std::size_t chunk_count_for(std::size_t item_count, std::size_t chunk_size);
WorkChunk chunk_for(std::size_t chunk_id, std::size_t item_count, std::size_t chunk_size);

struct InputSnapshot
{
    std::uint64_t id              = 0;
    std::uint64_t seed            = 0;
    std::uint32_t work_multiplier = 1;
    std::vector<std::uint64_t> values;

    std::uint64_t hash() const;
};

using InputSnapshotPtr = std::shared_ptr<const InputSnapshot>;

struct WorkerContext
{
    WorkerIndex index             = 0;
    std::uint64_t deterministic_seed = 0;
    std::vector<std::uint64_t> scratch;
};

struct PerWorkerResult
{
    std::uint64_t hash        = 1469598103934665603ull;
    std::uint64_t sum         = 0;
    std::uint64_t item_count  = 0;
    std::uint64_t chunk_count = 0;
    std::vector<std::size_t> chunk_ids;

    void record_chunk(const WorkChunk& chunk, std::uint64_t contribution);
};

using WorkFunction = std::function<void(
    const InputSnapshot&,
    const WorkChunk&,
    WorkerContext&,
    PerWorkerResult&)>;

class WorkFunctionRegistry
{
public:
    void add(std::string id, WorkFunction function);
    bool contains(const std::string& id) const;
    const WorkFunction& get(const std::string& id) const;

private:
    std::unordered_map<std::string, WorkFunction> functions_;
};

struct ComputeSection
{
    int section_id = 0;
    std::string name;
    std::string work_function_id;
    InputSnapshotPtr input;
    std::size_t item_count = 0;
    std::size_t chunk_size = 1;
};

struct PartDefinition
{
    int part_index = 0;
    std::chrono::milliseconds budget{100};
    std::vector<ComputeSection> sections;
};

struct SectionResult
{
    int section_id = 0;
    std::string name;
    std::string work_function_id;
    std::uint64_t input_hash       = 0;
    std::uint64_t hash             = 0;
    std::uint64_t completed_items  = 0;
    std::uint64_t completed_chunks = 0;
    std::vector<WorkerIndex> merge_order;
    std::vector<PerWorkerResult> per_worker;
};

struct PartMetrics
{
    std::chrono::nanoseconds duration{0};
    std::chrono::nanoseconds merge_duration{0};
    std::uint64_t completed_chunks = 0;
    bool overrun = false;
};

struct PartResult
{
    int part_index = 0;
    std::uint64_t hash = 0;
    std::vector<SectionResult> section_results;
    PartMetrics metrics;
};

struct CycleMetrics
{
    std::chrono::nanoseconds duration{0};
    std::uint64_t completed_chunks = 0;
    bool overrun = false;
};

struct CycleResult
{
    std::size_t cycle_index = 0;
    std::uint64_t hash      = 0;
    std::vector<PartResult> part_results;
    CycleMetrics metrics;
};

struct TraceHeader
{
    int schema = 1;
    RunMode mode = RunMode::Timelimit;
    std::size_t worker_count = 0;
    std::size_t cycle_count  = 0;
    std::uint64_t seed       = 0;
    std::uint64_t part_budget_ms = 100;
};

struct WorkUnitTrace
{
    std::size_t cycle_index = 0;
    int part_index          = 0;
    int section_id          = 0;
    std::string section_name;
    std::string work_function_id;
    std::uint64_t input_hash = 0;
    WorkerIndex worker       = 0;
    std::size_t worker_sequence = 0;
    std::size_t chunk_id = 0;
    std::size_t begin    = 0;
    std::size_t end      = 0;
};

struct WorkerSummaryTrace
{
    std::size_t cycle_index = 0;
    int part_index          = 0;
    int section_id          = 0;
    WorkerIndex worker      = 0;
    std::uint64_t local_hash = 0;
    std::uint64_t local_sum  = 0;
    std::uint64_t completed_chunks = 0;
    std::uint64_t completed_items  = 0;
};

struct SectionSummaryTrace
{
    std::size_t cycle_index = 0;
    int part_index          = 0;
    int section_id          = 0;
    std::string section_name;
    std::string work_function_id;
    std::uint64_t input_hash = 0;
    std::uint64_t final_hash = 0;
    std::uint64_t completed_chunks = 0;
    std::uint64_t completed_items  = 0;
    std::vector<WorkerIndex> merge_order;
};

struct PartSummaryTrace
{
    std::size_t cycle_index = 0;
    int part_index          = 0;
    std::uint64_t final_hash = 0;
    std::uint64_t completed_chunks = 0;
    std::uint64_t duration_ns = 0;
    std::uint64_t merge_ns    = 0;
    bool overrun = false;
};

struct CycleSummaryTrace
{
    std::size_t cycle_index = 0;
    std::uint64_t final_hash = 0;
    std::uint64_t completed_chunks = 0;
    std::uint64_t duration_ns = 0;
    bool overrun = false;
};

struct ExecutionTrace
{
    TraceHeader header;
    std::vector<WorkUnitTrace> work_units;
    std::vector<WorkerSummaryTrace> worker_summaries;
    std::vector<SectionSummaryTrace> section_summaries;
    std::vector<PartSummaryTrace> part_summaries;
    std::vector<CycleSummaryTrace> cycle_summaries;

    std::vector<WorkUnitTrace> work_units_for(
        std::size_t cycle_index,
        int part_index,
        int section_id,
        WorkerIndex worker) const;

    std::optional<SectionSummaryTrace> section_summary_for(
        std::size_t cycle_index,
        int part_index,
        int section_id) const;

    std::optional<PartSummaryTrace> part_summary_for(
        std::size_t cycle_index,
        int part_index) const;

    std::optional<CycleSummaryTrace> cycle_summary_for(std::size_t cycle_index) const;
};

class TraceRecorder
{
public:
    static void write_jsonl(const ExecutionTrace& trace, const std::filesystem::path& path);
};

class TraceReader
{
public:
    static ExecutionTrace read_jsonl(const std::filesystem::path& path);
};

struct DeterministicReducer
{
    static SectionResult reduce_section(
        const ComputeSection& section,
        const std::vector<PerWorkerResult>& per_worker,
        std::size_t merge_worker_count);
};

struct RunOptions
{
    RunMode mode = RunMode::Timelimit;
    std::size_t cycle_count = 1;
    std::chrono::milliseconds part_budget{100};
    std::uint64_t seed = 0xC0FFEE42ull;
    std::uint32_t replay_jitter_us = 0;
};

struct CycleRunResult
{
    RunMode mode = RunMode::Timelimit;
    std::uint64_t final_hash = 0;
    bool replay_verified = true;
    std::vector<std::string> errors;
    std::vector<CycleResult> cycles;
    ExecutionTrace trace;
    std::chrono::nanoseconds run_duration{0};
};

using PartFactory = std::function<std::vector<PartDefinition>(
    std::size_t cycle_index,
    std::chrono::milliseconds part_budget)>;

class WorkerTeam;

class AppCycleCoordinator
{
public:
    AppCycleCoordinator(std::size_t worker_count, WorkFunctionRegistry registry);
    ~AppCycleCoordinator();

    AppCycleCoordinator(const AppCycleCoordinator&) = delete;
    AppCycleCoordinator& operator=(const AppCycleCoordinator&) = delete;

    std::size_t worker_count() const;

    CycleRunResult run(
        const RunOptions& options,
        const PartFactory& part_factory,
        const ExecutionTrace* replay_trace = nullptr);

private:
    WorkFunctionRegistry registry_;
    std::unique_ptr<WorkerTeam> team_;
};

WorkFunctionRegistry make_default_work_registry();

InputSnapshotPtr make_input_snapshot(
    std::uint64_t id,
    std::uint64_t seed,
    std::uint32_t work_multiplier,
    std::size_t value_count);

std::vector<PartDefinition> make_example_parts(
    std::size_t cycle_index,
    std::chrono::milliseconds part_budget,
    std::uint64_t seed,
    std::size_t sections_per_part = 0,
    std::uint32_t work_multiplier = 6,
    std::size_t item_count = 4096);

std::size_t effective_worker_count(std::size_t requested);

} // namespace cycle_framework
