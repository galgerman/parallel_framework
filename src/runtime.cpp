#include "cycle_framework/runtime.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <condition_variable>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

namespace cycle_framework
{
namespace
{
constexpr std::uint64_t kFnvOffset = 1469598103934665603ull;
constexpr std::uint64_t kFnvPrime  = 1099511628211ull;

std::uint64_t mix64(std::uint64_t value)
{
    value += 0x9e3779b97f4a7c15ull;
    value  = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ull;
    value  = (value ^ (value >> 27)) * 0x94d049bb133111ebull;
    return value ^ (value >> 31);
}

std::string json_escape(const std::string& value)
{
    std::ostringstream out;
    for (char ch : value)
    {
        switch (ch)
        {
        case '\\': out << "\\\\"; break;
        case '"': out << "\\\""; break;
        case '\n': out << "\\n"; break;
        case '\r': out << "\\r"; break;
        case '\t': out << "\\t"; break;
        default: out << ch; break;
        }
    }
    return out.str();
}

std::optional<std::string> json_raw_value(const std::string& line, const std::string& key)
{
    const std::string marker = "\"" + key + "\":";
    std::size_t pos = line.find(marker);
    if (pos == std::string::npos) return std::nullopt;

    pos += marker.size();
    while (pos < line.size() && line[pos] == ' ') ++pos;
    if (pos >= line.size()) return std::nullopt;

    if (line[pos] == '"')
    {
        std::ostringstream value;
        ++pos;
        bool escaped = false;
        for (; pos < line.size(); ++pos)
        {
            const char ch = line[pos];
            if (escaped)
            {
                switch (ch)
                {
                case 'n': value << '\n'; break;
                case 'r': value << '\r'; break;
                case 't': value << '\t'; break;
                default: value << ch; break;
                }
                escaped = false;
                continue;
            }
            if (ch == '\\')
            {
                escaped = true;
                continue;
            }
            if (ch == '"') return value.str();
            value << ch;
        }
        return std::nullopt;
    }

    if (line[pos] == '[')
    {
        const std::size_t end = line.find(']', pos);
        if (end == std::string::npos) return std::nullopt;
        return line.substr(pos, end - pos + 1);
    }

    const std::size_t end = line.find_first_of(",}", pos);
    if (end == std::string::npos) return std::nullopt;
    return line.substr(pos, end - pos);
}

std::string required_string(const std::string& line, const std::string& key)
{
    auto value = json_raw_value(line, key);
    if (!value) throw std::runtime_error("missing JSON string key: " + key);
    return *value;
}

std::uint64_t required_u64(const std::string& line, const std::string& key)
{
    auto value = json_raw_value(line, key);
    if (!value) throw std::runtime_error("missing JSON integer key: " + key);
    return static_cast<std::uint64_t>(std::stoull(*value));
}

bool required_bool(const std::string& line, const std::string& key)
{
    auto value = json_raw_value(line, key);
    if (!value) throw std::runtime_error("missing JSON bool key: " + key);
    if (*value == "true") return true;
    if (*value == "false") return false;
    throw std::runtime_error("invalid JSON bool for key: " + key);
}

std::vector<WorkerIndex> required_worker_array(const std::string& line, const std::string& key)
{
    auto raw = json_raw_value(line, key);
    if (!raw) throw std::runtime_error("missing JSON array key: " + key);
    if (raw->size() < 2 || raw->front() != '[' || raw->back() != ']')
    {
        throw std::runtime_error("invalid JSON array for key: " + key);
    }

    std::vector<WorkerIndex> values;
    std::string inner = raw->substr(1, raw->size() - 2);
    std::stringstream stream(inner);
    std::string token;
    while (std::getline(stream, token, ','))
    {
        if (token.empty()) continue;
        values.push_back(static_cast<WorkerIndex>(std::stoull(token)));
    }
    return values;
}

std::string merge_order_json(const std::vector<WorkerIndex>& order)
{
    std::ostringstream out;
    out << "[";
    for (std::size_t i = 0; i < order.size(); ++i)
    {
        if (i != 0) out << ",";
        out << order[i];
    }
    out << "]";
    return out.str();
}

std::uint64_t to_u64(std::chrono::nanoseconds value)
{
    return static_cast<std::uint64_t>(std::max<std::int64_t>(0, value.count()));
}

std::size_t clamp_worker_count(std::size_t value)
{
    return std::max<std::size_t>(1, value);
}

void append_error(std::vector<std::string>& errors, std::string error)
{
    errors.push_back(std::move(error));
}

struct SectionExecutionState
{
    SectionExecutionState(
        ComputeSection section,
        std::size_t worker_count,
        std::size_t merge_worker_count)
        : definition(std::move(section)),
          chunk_count(chunk_count_for(definition.item_count, definition.chunk_size)),
          per_worker(worker_count),
          traces_by_worker(worker_count),
          replay_by_worker(worker_count),
          merge_worker_count(merge_worker_count)
    {
    }

    ComputeSection definition;
    std::size_t chunk_count = 0;
    std::atomic<std::size_t> next_chunk{0};
    std::vector<PerWorkerResult> per_worker;
    std::vector<std::vector<WorkUnitTrace>> traces_by_worker;
    std::vector<std::vector<WorkUnitTrace>> replay_by_worker;
    std::size_t merge_worker_count = 0;
};

struct PartExecutionState
{
    RunMode mode = RunMode::Timelimit;
    const WorkFunctionRegistry* registry = nullptr;
    std::size_t cycle_index = 0;
    PartDefinition definition;
    std::size_t worker_count = 0;
    std::size_t merge_worker_count = 0;
    std::uint64_t seed = 0;
    std::uint32_t replay_jitter_us = 0;
    Clock::time_point deadline;
    std::vector<std::unique_ptr<SectionExecutionState>> sections;
    std::mutex error_mutex;
    std::vector<std::string> errors;

    void record_error(std::string error)
    {
        std::lock_guard<std::mutex> lock(error_mutex);
        errors.push_back(std::move(error));
    }

    void execute_worker(WorkerContext& context)
    {
        context.deterministic_seed = hash_combine(seed, context.index);
        context.scratch.assign(16, 0);

        if (sections.empty()) return;
        if (mode == RunMode::Replay)
        {
            execute_replay_worker(context);
            return;
        }
        execute_timelimit_worker(context);
    }

    void execute_timelimit_worker(WorkerContext& context)
    {
        while (Clock::now() < deadline)
        {
            bool did_work = false;
            const std::size_t section_count = sections.size();

            for (std::size_t offset = 0; offset < section_count; ++offset)
            {
                if (Clock::now() >= deadline) break;

                const std::size_t section_index = (context.index + offset) % section_count;
                SectionExecutionState& section = *sections[section_index];
                const std::size_t chunk_id = section.next_chunk.fetch_add(1, std::memory_order_relaxed);
                if (chunk_id >= section.chunk_count) continue;

                const WorkChunk chunk = chunk_for(
                    chunk_id,
                    section.definition.item_count,
                    section.definition.chunk_size);

                run_one_chunk(context, section, chunk);
                did_work = true;
            }

            if (!did_work) break;
        }
    }

    void execute_replay_worker(WorkerContext& context)
    {
        for (auto& section_ptr : sections)
        {
            SectionExecutionState& section = *section_ptr;
            if (context.index >= section.replay_by_worker.size()) continue;

            const auto& replay_units = section.replay_by_worker[context.index];
            for (const WorkUnitTrace& unit : replay_units)
            {
                if (replay_jitter_us != 0 &&
                    ((context.index + unit.chunk_id) % replay_jitter_us) == 0)
                {
                    std::this_thread::yield();
                }

                const WorkChunk chunk{unit.chunk_id, unit.begin, unit.end};
                run_one_chunk(context, section, chunk);
            }
        }
    }

    void run_one_chunk(
        WorkerContext& context,
        SectionExecutionState& section,
        const WorkChunk& chunk)
    {
        try
        {
            const WorkFunction& function = registry->get(section.definition.work_function_id);
            function(
                *section.definition.input,
                chunk,
                context,
                section.per_worker[context.index]);

            WorkUnitTrace trace;
            trace.cycle_index       = cycle_index;
            trace.part_index        = definition.part_index;
            trace.section_id        = section.definition.section_id;
            trace.section_name      = section.definition.name;
            trace.work_function_id  = section.definition.work_function_id;
            trace.input_hash        = section.definition.input ? section.definition.input->hash() : 0;
            trace.worker            = context.index;
            trace.worker_sequence   = section.traces_by_worker[context.index].size();
            trace.chunk_id          = chunk.chunk_id;
            trace.begin             = chunk.begin;
            trace.end               = chunk.end;

            section.traces_by_worker[context.index].push_back(std::move(trace));
        }
        catch (const std::exception& ex)
        {
            record_error(ex.what());
        }
    }
};

std::uint64_t reduce_part_hash(int part_index, const std::vector<SectionResult>& sections)
{
    std::uint64_t hash = hash_combine(kFnvOffset, static_cast<std::uint64_t>(part_index));
    for (const SectionResult& section : sections)
    {
        hash = hash_combine(hash, static_cast<std::uint64_t>(section.section_id));
        hash = hash_combine(hash, section.hash);
    }
    return hash;
}

std::uint64_t reduce_cycle_hash(std::size_t cycle_index, const std::vector<PartResult>& parts)
{
    std::uint64_t hash = hash_combine(kFnvOffset, static_cast<std::uint64_t>(cycle_index));
    for (const PartResult& part : parts)
    {
        hash = hash_combine(hash, static_cast<std::uint64_t>(part.part_index));
        hash = hash_combine(hash, part.hash);
    }
    return hash;
}

void record_timelimit_section_trace(
    ExecutionTrace& trace,
    const SectionExecutionState& state,
    const SectionResult& result,
    std::size_t cycle_index,
    int part_index)
{
    for (WorkerIndex worker = 0; worker < result.merge_order.size(); ++worker)
    {
        for (const WorkUnitTrace& unit : state.traces_by_worker[worker])
        {
            trace.work_units.push_back(unit);
        }
    }

    for (WorkerIndex worker = 0; worker < result.merge_order.size(); ++worker)
    {
        const PerWorkerResult& local = result.per_worker[worker];

        WorkerSummaryTrace summary;
        summary.cycle_index      = cycle_index;
        summary.part_index       = part_index;
        summary.section_id       = result.section_id;
        summary.worker           = worker;
        summary.local_hash       = local.hash;
        summary.local_sum        = local.sum;
        summary.completed_chunks = local.chunk_count;
        summary.completed_items  = local.item_count;

        trace.worker_summaries.push_back(summary);
    }

    SectionSummaryTrace summary;
    summary.cycle_index      = cycle_index;
    summary.part_index       = part_index;
    summary.section_id       = result.section_id;
    summary.section_name     = result.name;
    summary.work_function_id = result.work_function_id;
    summary.input_hash       = result.input_hash;
    summary.final_hash       = result.hash;
    summary.completed_chunks = result.completed_chunks;
    summary.completed_items  = result.completed_items;
    summary.merge_order      = result.merge_order;

    trace.section_summaries.push_back(std::move(summary));
}

void compare_section_summary(
    const ExecutionTrace& replay_trace,
    const SectionResult& result,
    std::size_t cycle_index,
    int part_index,
    std::vector<std::string>& errors)
{
    const auto expected = replay_trace.section_summary_for(cycle_index, part_index, result.section_id);
    if (!expected)
    {
        append_error(errors, "missing section summary in replay trace");
        return;
    }

    if (expected->section_name != result.name)
    {
        append_error(errors, "section name mismatch for section " + std::to_string(result.section_id));
    }
    if (expected->work_function_id != result.work_function_id)
    {
        append_error(errors, "work function mismatch for section " + std::to_string(result.section_id));
    }
    if (expected->input_hash != result.input_hash)
    {
        append_error(errors, "input hash mismatch for section " + std::to_string(result.section_id));
    }
    if (expected->merge_order != result.merge_order)
    {
        append_error(errors, "merge order mismatch for section " + std::to_string(result.section_id));
    }
    if (expected->completed_chunks != result.completed_chunks)
    {
        append_error(errors, "completed chunk count mismatch for section " + std::to_string(result.section_id));
    }
    if (expected->completed_items != result.completed_items)
    {
        append_error(errors, "completed item count mismatch for section " + std::to_string(result.section_id));
    }
    if (expected->final_hash != result.hash)
    {
        append_error(errors, "section hash mismatch for section " + std::to_string(result.section_id));
    }
}

void compare_part_summary(
    const ExecutionTrace& replay_trace,
    const PartResult& result,
    std::size_t cycle_index,
    std::vector<std::string>& errors)
{
    const auto expected = replay_trace.part_summary_for(cycle_index, result.part_index);
    if (!expected)
    {
        append_error(errors, "missing part summary in replay trace");
        return;
    }
    if (expected->final_hash != result.hash)
    {
        append_error(errors, "part hash mismatch for part " + std::to_string(result.part_index));
    }
    if (expected->completed_chunks != result.metrics.completed_chunks)
    {
        append_error(errors, "part completed chunk mismatch for part " + std::to_string(result.part_index));
    }
}

void compare_cycle_summary(
    const ExecutionTrace& replay_trace,
    const CycleResult& result,
    std::vector<std::string>& errors)
{
    const auto expected = replay_trace.cycle_summary_for(result.cycle_index);
    if (!expected)
    {
        append_error(errors, "missing cycle summary in replay trace");
        return;
    }
    if (expected->final_hash != result.hash)
    {
        append_error(errors, "cycle hash mismatch for cycle " + std::to_string(result.cycle_index));
    }
    if (expected->completed_chunks != result.metrics.completed_chunks)
    {
        append_error(errors, "cycle completed chunk mismatch for cycle " + std::to_string(result.cycle_index));
    }
}

std::size_t parse_cpuset_count(const std::string& text)
{
    std::size_t count = 0;
    std::stringstream stream(text);
    std::string token;
    while (std::getline(stream, token, ','))
    {
        if (token.empty()) continue;
        const std::size_t dash = token.find('-');
        if (dash == std::string::npos)
        {
            ++count;
            continue;
        }

        const auto begin = static_cast<std::size_t>(std::stoull(token.substr(0, dash)));
        const auto end   = static_cast<std::size_t>(std::stoull(token.substr(dash + 1)));
        if (end >= begin) count += end - begin + 1;
    }
    return count;
}

std::optional<std::size_t> read_linux_cpu_quota()
{
    std::ifstream cpu_max("/sys/fs/cgroup/cpu.max");
    if (cpu_max)
    {
        std::string quota_text;
        std::string period_text;
        cpu_max >> quota_text >> period_text;
        if (quota_text != "max" && !quota_text.empty() && !period_text.empty())
        {
            const double quota  = std::stod(quota_text);
            const double period = std::stod(period_text);
            if (quota > 0.0 && period > 0.0)
            {
                return std::max<std::size_t>(1, static_cast<std::size_t>((quota + period - 1.0) / period));
            }
        }
    }

    std::ifstream cfs_quota("/sys/fs/cgroup/cpu/cpu.cfs_quota_us");
    std::ifstream cfs_period("/sys/fs/cgroup/cpu/cpu.cfs_period_us");
    if (cfs_quota && cfs_period)
    {
        long long quota  = -1;
        long long period = -1;
        cfs_quota >> quota;
        cfs_period >> period;
        if (quota > 0 && period > 0)
        {
            return std::max<std::size_t>(1, static_cast<std::size_t>((quota + period - 1) / period));
        }
    }

    return std::nullopt;
}

std::optional<std::size_t> read_linux_cpuset()
{
    const char* paths[] = {
        "/sys/fs/cgroup/cpuset.cpus.effective",
        "/sys/fs/cgroup/cpuset/cpuset.cpus"
    };

    for (const char* path : paths)
    {
        std::ifstream input(path);
        if (!input) continue;

        std::string text;
        input >> text;
        if (text.empty()) continue;

        const std::size_t count = parse_cpuset_count(text);
        if (count != 0) return count;
    }

    return std::nullopt;
}

} // namespace

class WorkerTeam
{
public:
    explicit WorkerTeam(std::size_t worker_count)
        : worker_count_(clamp_worker_count(worker_count))
    {
        workers_.reserve(worker_count_);
        for (WorkerIndex index = 0; index < worker_count_; ++index)
        {
            workers_.emplace_back([this, index] { worker_loop(index); });
        }
    }

    ~WorkerTeam()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
            ++epoch_;
        }
        cv_.notify_all();

        for (std::thread& worker : workers_)
        {
            if (worker.joinable()) worker.join();
        }
    }

    std::size_t worker_count() const
    {
        return worker_count_;
    }

    void run_part(const std::shared_ptr<PartExecutionState>& state)
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            active_state_ = state;
            remaining_    = worker_count_;
            ++epoch_;
        }

        cv_.notify_all();

        std::unique_lock<std::mutex> lock(mutex_);
        done_cv_.wait(lock, [this] { return remaining_ == 0; });
        active_state_.reset();
    }

private:
    void worker_loop(WorkerIndex index)
    {
        WorkerContext context;
        context.index = index;

        std::uint64_t seen_epoch = 0;
        while (true)
        {
            std::shared_ptr<PartExecutionState> state;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait(lock, [this, seen_epoch] {
                    return stopping_ || epoch_ != seen_epoch;
                });

                if (stopping_) break;
                seen_epoch = epoch_;
                state      = active_state_;
            }

            if (state)
            {
                try
                {
                    state->execute_worker(context);
                }
                catch (const std::exception& ex)
                {
                    state->record_error(ex.what());
                }
            }

            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (remaining_ > 0) --remaining_;
                if (remaining_ == 0) done_cv_.notify_one();
            }
        }
    }

    std::size_t worker_count_ = 0;
    std::vector<std::thread> workers_;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::condition_variable done_cv_;
    bool stopping_ = false;
    std::uint64_t epoch_ = 0;
    std::size_t remaining_ = 0;
    std::shared_ptr<PartExecutionState> active_state_;
};

std::string to_string(RunMode mode)
{
    switch (mode)
    {
    case RunMode::Timelimit: return "timelimit";
    case RunMode::Replay: return "replay";
    }
    return "unknown";
}

RunMode run_mode_from_string(const std::string& value)
{
    if (value == "timelimit") return RunMode::Timelimit;
    if (value == "replay") return RunMode::Replay;
    throw std::invalid_argument("unknown run mode: " + value);
}

std::uint64_t hash_combine(std::uint64_t seed, std::uint64_t value)
{
    return mix64(seed ^ (value + 0x9e3779b97f4a7c15ull + (seed << 6) + (seed >> 2)));
}

std::uint64_t stable_hash_string(const std::string& value)
{
    std::uint64_t hash = kFnvOffset;
    for (unsigned char ch : value)
    {
        hash ^= ch;
        hash *= kFnvPrime;
    }
    return hash;
}

std::size_t chunk_count_for(std::size_t item_count, std::size_t chunk_size)
{
    if (item_count == 0) return 0;
    if (chunk_size == 0) throw std::invalid_argument("chunk_size must be non-zero");
    return (item_count + chunk_size - 1) / chunk_size;
}

WorkChunk chunk_for(std::size_t chunk_id, std::size_t item_count, std::size_t chunk_size)
{
    if (chunk_size == 0) throw std::invalid_argument("chunk_size must be non-zero");
    const std::size_t begin = std::min(item_count, chunk_id * chunk_size);
    const std::size_t end   = std::min(item_count, begin + chunk_size);
    return WorkChunk{chunk_id, begin, end};
}

std::uint64_t InputSnapshot::hash() const
{
    std::uint64_t hash = hash_combine(kFnvOffset, id);
    hash = hash_combine(hash, seed);
    hash = hash_combine(hash, work_multiplier);
    hash = hash_combine(hash, values.size());
    for (std::uint64_t value : values)
    {
        hash = hash_combine(hash, value);
    }
    return hash;
}

void PerWorkerResult::record_chunk(const WorkChunk& chunk, std::uint64_t contribution)
{
    sum += contribution;
    item_count += chunk.end - chunk.begin;
    ++chunk_count;
    chunk_ids.push_back(chunk.chunk_id);

    hash = hash_combine(hash, chunk.chunk_id);
    hash = hash_combine(hash, chunk.begin);
    hash = hash_combine(hash, chunk.end);
    hash = hash_combine(hash, contribution);
}

void WorkFunctionRegistry::add(std::string id, WorkFunction function)
{
    functions_[std::move(id)] = std::move(function);
}

bool WorkFunctionRegistry::contains(const std::string& id) const
{
    return functions_.find(id) != functions_.end();
}

const WorkFunction& WorkFunctionRegistry::get(const std::string& id) const
{
    const auto it = functions_.find(id);
    if (it == functions_.end()) throw std::runtime_error("unknown work function: " + id);
    return it->second;
}

std::vector<WorkUnitTrace> ExecutionTrace::work_units_for(
    std::size_t cycle_index,
    int part_index,
    int section_id,
    WorkerIndex worker) const
{
    std::vector<WorkUnitTrace> found;
    for (const WorkUnitTrace& unit : work_units)
    {
        if (unit.cycle_index == cycle_index &&
            unit.part_index == part_index &&
            unit.section_id == section_id &&
            unit.worker == worker)
        {
            found.push_back(unit);
        }
    }

    std::sort(found.begin(), found.end(), [](const WorkUnitTrace& left, const WorkUnitTrace& right) {
        return left.worker_sequence < right.worker_sequence;
    });
    return found;
}

std::optional<SectionSummaryTrace> ExecutionTrace::section_summary_for(
    std::size_t cycle_index,
    int part_index,
    int section_id) const
{
    for (const SectionSummaryTrace& summary : section_summaries)
    {
        if (summary.cycle_index == cycle_index &&
            summary.part_index == part_index &&
            summary.section_id == section_id)
        {
            return summary;
        }
    }
    return std::nullopt;
}

std::optional<PartSummaryTrace> ExecutionTrace::part_summary_for(
    std::size_t cycle_index,
    int part_index) const
{
    for (const PartSummaryTrace& summary : part_summaries)
    {
        if (summary.cycle_index == cycle_index && summary.part_index == part_index)
        {
            return summary;
        }
    }
    return std::nullopt;
}

std::optional<CycleSummaryTrace> ExecutionTrace::cycle_summary_for(std::size_t cycle_index) const
{
    for (const CycleSummaryTrace& summary : cycle_summaries)
    {
        if (summary.cycle_index == cycle_index) return summary;
    }
    return std::nullopt;
}

void TraceRecorder::write_jsonl(const ExecutionTrace& trace, const std::filesystem::path& path)
{
    if (path.has_parent_path())
    {
        std::filesystem::create_directories(path.parent_path());
    }

    std::ofstream out(path);
    if (!out) throw std::runtime_error("failed to open trace for write: " + path.string());

    out << "{\"event\":\"header\",\"schema\":" << trace.header.schema
        << ",\"mode\":\"" << to_string(trace.header.mode)
        << "\",\"workers\":" << trace.header.worker_count
        << ",\"cycles\":" << trace.header.cycle_count
        << ",\"seed\":" << trace.header.seed
        << ",\"part_budget_ms\":" << trace.header.part_budget_ms
        << "}\n";

    for (const WorkUnitTrace& unit : trace.work_units)
    {
        out << "{\"event\":\"work_unit\",\"cycle\":" << unit.cycle_index
            << ",\"part\":" << unit.part_index
            << ",\"section_id\":" << unit.section_id
            << ",\"section_name\":\"" << json_escape(unit.section_name)
            << "\",\"work_function\":\"" << json_escape(unit.work_function_id)
            << "\",\"input_hash\":" << unit.input_hash
            << ",\"worker\":" << unit.worker
            << ",\"worker_sequence\":" << unit.worker_sequence
            << ",\"chunk_id\":" << unit.chunk_id
            << ",\"begin\":" << unit.begin
            << ",\"end\":" << unit.end
            << "}\n";
    }

    for (const WorkerSummaryTrace& summary : trace.worker_summaries)
    {
        out << "{\"event\":\"worker_summary\",\"cycle\":" << summary.cycle_index
            << ",\"part\":" << summary.part_index
            << ",\"section_id\":" << summary.section_id
            << ",\"worker\":" << summary.worker
            << ",\"local_hash\":" << summary.local_hash
            << ",\"local_sum\":" << summary.local_sum
            << ",\"completed_chunks\":" << summary.completed_chunks
            << ",\"completed_items\":" << summary.completed_items
            << "}\n";
    }

    for (const SectionSummaryTrace& summary : trace.section_summaries)
    {
        out << "{\"event\":\"section_summary\",\"cycle\":" << summary.cycle_index
            << ",\"part\":" << summary.part_index
            << ",\"section_id\":" << summary.section_id
            << ",\"section_name\":\"" << json_escape(summary.section_name)
            << "\",\"work_function\":\"" << json_escape(summary.work_function_id)
            << "\",\"input_hash\":" << summary.input_hash
            << ",\"final_hash\":" << summary.final_hash
            << ",\"completed_chunks\":" << summary.completed_chunks
            << ",\"completed_items\":" << summary.completed_items
            << ",\"merge_order\":" << merge_order_json(summary.merge_order)
            << "}\n";
    }

    for (const PartSummaryTrace& summary : trace.part_summaries)
    {
        out << "{\"event\":\"part_summary\",\"cycle\":" << summary.cycle_index
            << ",\"part\":" << summary.part_index
            << ",\"final_hash\":" << summary.final_hash
            << ",\"completed_chunks\":" << summary.completed_chunks
            << ",\"duration_ns\":" << summary.duration_ns
            << ",\"merge_ns\":" << summary.merge_ns
            << ",\"overrun\":" << (summary.overrun ? "true" : "false")
            << "}\n";
    }

    for (const CycleSummaryTrace& summary : trace.cycle_summaries)
    {
        out << "{\"event\":\"cycle_summary\",\"cycle\":" << summary.cycle_index
            << ",\"final_hash\":" << summary.final_hash
            << ",\"completed_chunks\":" << summary.completed_chunks
            << ",\"duration_ns\":" << summary.duration_ns
            << ",\"overrun\":" << (summary.overrun ? "true" : "false")
            << "}\n";
    }
}

ExecutionTrace TraceReader::read_jsonl(const std::filesystem::path& path)
{
    std::ifstream input(path);
    if (!input) throw std::runtime_error("failed to open trace for read: " + path.string());

    ExecutionTrace trace;
    std::string line;
    std::size_t line_number = 0;

    while (std::getline(input, line))
    {
        ++line_number;
        if (line.empty()) continue;

        try
        {
            const std::string event = required_string(line, "event");
            if (event == "header")
            {
                trace.header.schema         = static_cast<int>(required_u64(line, "schema"));
                trace.header.mode           = run_mode_from_string(required_string(line, "mode"));
                trace.header.worker_count   = static_cast<std::size_t>(required_u64(line, "workers"));
                trace.header.cycle_count    = static_cast<std::size_t>(required_u64(line, "cycles"));
                trace.header.seed           = required_u64(line, "seed");
                trace.header.part_budget_ms = required_u64(line, "part_budget_ms");
            }
            else if (event == "work_unit")
            {
                WorkUnitTrace unit;
                unit.cycle_index      = static_cast<std::size_t>(required_u64(line, "cycle"));
                unit.part_index       = static_cast<int>(required_u64(line, "part"));
                unit.section_id       = static_cast<int>(required_u64(line, "section_id"));
                unit.section_name     = required_string(line, "section_name");
                unit.work_function_id = required_string(line, "work_function");
                unit.input_hash       = required_u64(line, "input_hash");
                unit.worker           = static_cast<WorkerIndex>(required_u64(line, "worker"));
                unit.worker_sequence  = static_cast<std::size_t>(required_u64(line, "worker_sequence"));
                unit.chunk_id         = static_cast<std::size_t>(required_u64(line, "chunk_id"));
                unit.begin            = static_cast<std::size_t>(required_u64(line, "begin"));
                unit.end              = static_cast<std::size_t>(required_u64(line, "end"));
                trace.work_units.push_back(std::move(unit));
            }
            else if (event == "worker_summary")
            {
                WorkerSummaryTrace summary;
                summary.cycle_index      = static_cast<std::size_t>(required_u64(line, "cycle"));
                summary.part_index       = static_cast<int>(required_u64(line, "part"));
                summary.section_id       = static_cast<int>(required_u64(line, "section_id"));
                summary.worker           = static_cast<WorkerIndex>(required_u64(line, "worker"));
                summary.local_hash       = required_u64(line, "local_hash");
                summary.local_sum        = required_u64(line, "local_sum");
                summary.completed_chunks = required_u64(line, "completed_chunks");
                summary.completed_items  = required_u64(line, "completed_items");
                trace.worker_summaries.push_back(summary);
            }
            else if (event == "section_summary")
            {
                SectionSummaryTrace summary;
                summary.cycle_index      = static_cast<std::size_t>(required_u64(line, "cycle"));
                summary.part_index       = static_cast<int>(required_u64(line, "part"));
                summary.section_id       = static_cast<int>(required_u64(line, "section_id"));
                summary.section_name     = required_string(line, "section_name");
                summary.work_function_id = required_string(line, "work_function");
                summary.input_hash       = required_u64(line, "input_hash");
                summary.final_hash       = required_u64(line, "final_hash");
                summary.completed_chunks = required_u64(line, "completed_chunks");
                summary.completed_items  = required_u64(line, "completed_items");
                summary.merge_order      = required_worker_array(line, "merge_order");
                trace.section_summaries.push_back(std::move(summary));
            }
            else if (event == "part_summary")
            {
                PartSummaryTrace summary;
                summary.cycle_index      = static_cast<std::size_t>(required_u64(line, "cycle"));
                summary.part_index       = static_cast<int>(required_u64(line, "part"));
                summary.final_hash       = required_u64(line, "final_hash");
                summary.completed_chunks = required_u64(line, "completed_chunks");
                summary.duration_ns      = required_u64(line, "duration_ns");
                summary.merge_ns         = required_u64(line, "merge_ns");
                summary.overrun          = required_bool(line, "overrun");
                trace.part_summaries.push_back(summary);
            }
            else if (event == "cycle_summary")
            {
                CycleSummaryTrace summary;
                summary.cycle_index      = static_cast<std::size_t>(required_u64(line, "cycle"));
                summary.final_hash       = required_u64(line, "final_hash");
                summary.completed_chunks = required_u64(line, "completed_chunks");
                summary.duration_ns      = required_u64(line, "duration_ns");
                summary.overrun          = required_bool(line, "overrun");
                trace.cycle_summaries.push_back(summary);
            }
            else
            {
                throw std::runtime_error("unknown trace event: " + event);
            }
        }
        catch (const std::exception& ex)
        {
            throw std::runtime_error(
                "failed to parse " + path.string() + ":" + std::to_string(line_number) + ": " + ex.what());
        }
    }

    return trace;
}

SectionResult DeterministicReducer::reduce_section(
    const ComputeSection& section,
    const std::vector<PerWorkerResult>& per_worker,
    std::size_t merge_worker_count)
{
    merge_worker_count = std::min(merge_worker_count, per_worker.size());

    SectionResult result;
    result.section_id       = section.section_id;
    result.name             = section.name;
    result.work_function_id = section.work_function_id;
    result.input_hash       = section.input ? section.input->hash() : 0;
    result.per_worker       = per_worker;
    result.hash             = hash_combine(kFnvOffset, static_cast<std::uint64_t>(section.section_id));
    result.hash             = hash_combine(result.hash, stable_hash_string(section.work_function_id));
    result.hash             = hash_combine(result.hash, result.input_hash);

    for (WorkerIndex worker = 0; worker < merge_worker_count; ++worker)
    {
        const PerWorkerResult& local = per_worker[worker];
        result.merge_order.push_back(worker);
        result.completed_items += local.item_count;
        result.completed_chunks += local.chunk_count;

        result.hash = hash_combine(result.hash, worker);
        result.hash = hash_combine(result.hash, local.hash);
        result.hash = hash_combine(result.hash, local.sum);
        result.hash = hash_combine(result.hash, local.item_count);
        result.hash = hash_combine(result.hash, local.chunk_count);
    }

    return result;
}

AppCycleCoordinator::AppCycleCoordinator(std::size_t worker_count, WorkFunctionRegistry registry)
    : registry_(std::move(registry)),
      team_(std::make_unique<WorkerTeam>(worker_count))
{
}

AppCycleCoordinator::~AppCycleCoordinator() = default;

std::size_t AppCycleCoordinator::worker_count() const
{
    return team_->worker_count();
}

CycleRunResult AppCycleCoordinator::run(
    const RunOptions& options,
    const PartFactory& part_factory,
    const ExecutionTrace* replay_trace)
{
    if (options.mode == RunMode::Replay && replay_trace == nullptr)
    {
        throw std::invalid_argument("REPLAY mode requires an ExecutionTrace");
    }

    const auto run_start = Clock::now();
    CycleRunResult run_result;
    run_result.mode = options.mode;

    std::size_t cycle_count = options.cycle_count;
    std::size_t merge_worker_count = team_->worker_count();

    if (options.mode == RunMode::Replay && replay_trace != nullptr)
    {
        cycle_count = options.cycle_count == 0 ? replay_trace->header.cycle_count : options.cycle_count;
        merge_worker_count = replay_trace->header.worker_count;
        if (merge_worker_count > team_->worker_count())
        {
            append_error(
                run_result.errors,
                "replay trace needs " + std::to_string(merge_worker_count) +
                    " workers, but runtime has " + std::to_string(team_->worker_count()));
        }
    }

    if (options.mode == RunMode::Timelimit)
    {
        run_result.trace.header.schema         = 1;
        run_result.trace.header.mode           = RunMode::Timelimit;
        run_result.trace.header.worker_count   = team_->worker_count();
        run_result.trace.header.cycle_count    = cycle_count;
        run_result.trace.header.seed           = options.seed;
        run_result.trace.header.part_budget_ms = static_cast<std::uint64_t>(options.part_budget.count());
    }

    for (std::size_t cycle_index = 0; cycle_index < cycle_count; ++cycle_index)
    {
        const auto cycle_start = Clock::now();
        CycleResult cycle_result;
        cycle_result.cycle_index = cycle_index;

        std::vector<PartDefinition> parts = part_factory(cycle_index, options.part_budget);

        for (PartDefinition& part : parts)
        {
            const auto part_start = Clock::now();
            auto state = std::make_shared<PartExecutionState>();
            state->mode               = options.mode;
            state->registry           = &registry_;
            state->cycle_index        = cycle_index;
            state->definition         = part;
            state->worker_count       = team_->worker_count();
            state->merge_worker_count = merge_worker_count;
            state->seed               = hash_combine(options.seed, cycle_index);
            state->replay_jitter_us   = options.replay_jitter_us;
            state->deadline           = part_start + part.budget;

            for (const ComputeSection& section : part.sections)
            {
                if (!section.input)
                {
                    append_error(run_result.errors, "section has null input: " + section.name);
                }
                if (!registry_.contains(section.work_function_id))
                {
                    append_error(run_result.errors, "unknown work function in section: " + section.work_function_id);
                }

                auto section_state = std::make_unique<SectionExecutionState>(
                    section,
                    team_->worker_count(),
                    merge_worker_count);

                if (options.mode == RunMode::Replay && replay_trace != nullptr)
                {
                    const auto summary = replay_trace->section_summary_for(
                        cycle_index,
                        part.part_index,
                        section.section_id);
                    if (!summary)
                    {
                        append_error(
                            run_result.errors,
                            "missing replay section summary for section " + std::to_string(section.section_id));
                    }
                    else
                    {
                        if (summary->section_name != section.name)
                        {
                            append_error(run_result.errors, "replay section name mismatch: " + section.name);
                        }
                        if (summary->work_function_id != section.work_function_id)
                        {
                            append_error(run_result.errors, "replay work function mismatch: " + section.name);
                        }
                        if (summary->input_hash != section.input->hash())
                        {
                            append_error(run_result.errors, "replay input hash mismatch: " + section.name);
                        }
                    }

                    for (WorkerIndex worker = 0; worker < merge_worker_count; ++worker)
                    {
                        if (worker >= team_->worker_count()) continue;

                        auto units = replay_trace->work_units_for(
                            cycle_index,
                            part.part_index,
                            section.section_id,
                            worker);

                        for (const WorkUnitTrace& unit : units)
                        {
                            const WorkChunk expected = chunk_for(
                                unit.chunk_id,
                                section.item_count,
                                section.chunk_size);
                            if (unit.begin != expected.begin || unit.end != expected.end)
                            {
                                append_error(
                                    run_result.errors,
                                    "replay chunk range mismatch for section " + section.name);
                            }
                            if (unit.work_function_id != section.work_function_id ||
                                unit.section_name != section.name ||
                                unit.input_hash != section.input->hash())
                            {
                                append_error(
                                    run_result.errors,
                                    "replay work unit metadata mismatch for section " + section.name);
                            }
                        }

                        section_state->replay_by_worker[worker] = std::move(units);
                    }
                }

                state->sections.push_back(std::move(section_state));
            }

            team_->run_part(state);

            for (const std::string& error : state->errors)
            {
                append_error(run_result.errors, error);
            }

            const auto merge_start = Clock::now();
            PartResult part_result;
            part_result.part_index = part.part_index;

            for (const auto& section_state : state->sections)
            {
                SectionResult section_result = DeterministicReducer::reduce_section(
                    section_state->definition,
                    section_state->per_worker,
                    merge_worker_count);

                if (options.mode == RunMode::Timelimit)
                {
                    record_timelimit_section_trace(
                        run_result.trace,
                        *section_state,
                        section_result,
                        cycle_index,
                        part.part_index);
                }
                else if (replay_trace != nullptr)
                {
                    compare_section_summary(
                        *replay_trace,
                        section_result,
                        cycle_index,
                        part.part_index,
                        run_result.errors);
                }

                part_result.metrics.completed_chunks += section_result.completed_chunks;
                part_result.section_results.push_back(std::move(section_result));
            }

            part_result.metrics.merge_duration = Clock::now() - merge_start;
            part_result.hash = reduce_part_hash(part.part_index, part_result.section_results);
            part_result.metrics.duration = Clock::now() - part_start;
            part_result.metrics.overrun  = part_result.metrics.duration > part.budget;

            if (options.mode == RunMode::Timelimit)
            {
                PartSummaryTrace summary;
                summary.cycle_index      = cycle_index;
                summary.part_index       = part_result.part_index;
                summary.final_hash       = part_result.hash;
                summary.completed_chunks = part_result.metrics.completed_chunks;
                summary.duration_ns      = to_u64(part_result.metrics.duration);
                summary.merge_ns         = to_u64(part_result.metrics.merge_duration);
                summary.overrun          = part_result.metrics.overrun;
                run_result.trace.part_summaries.push_back(summary);
            }
            else if (replay_trace != nullptr)
            {
                compare_part_summary(*replay_trace, part_result, cycle_index, run_result.errors);
            }

            cycle_result.metrics.completed_chunks += part_result.metrics.completed_chunks;
            cycle_result.part_results.push_back(std::move(part_result));
        }

        cycle_result.hash = reduce_cycle_hash(cycle_index, cycle_result.part_results);
        cycle_result.metrics.duration = Clock::now() - cycle_start;
        cycle_result.metrics.overrun  = cycle_result.metrics.duration > options.part_budget * 3;

        if (options.mode == RunMode::Timelimit)
        {
            CycleSummaryTrace summary;
            summary.cycle_index      = cycle_index;
            summary.final_hash       = cycle_result.hash;
            summary.completed_chunks = cycle_result.metrics.completed_chunks;
            summary.duration_ns      = to_u64(cycle_result.metrics.duration);
            summary.overrun          = cycle_result.metrics.overrun;
            run_result.trace.cycle_summaries.push_back(summary);
        }
        else if (replay_trace != nullptr)
        {
            compare_cycle_summary(*replay_trace, cycle_result, run_result.errors);
        }

        run_result.final_hash = hash_combine(run_result.final_hash, cycle_result.hash);
        run_result.cycles.push_back(std::move(cycle_result));
    }

    run_result.replay_verified = run_result.errors.empty();
    run_result.run_duration    = Clock::now() - run_start;
    return run_result;
}

WorkFunctionRegistry make_default_work_registry()
{
    WorkFunctionRegistry registry;

    registry.add("histogram_mix", [](const InputSnapshot& input, const WorkChunk& chunk, WorkerContext& context, PerWorkerResult& result) {
        std::uint64_t contribution = 0;
        for (std::size_t item = chunk.begin; item < chunk.end; ++item)
        {
            std::uint64_t value = input.values[item % input.values.size()] ^ input.seed ^ item;
            for (std::uint32_t round = 0; round < input.work_multiplier; ++round)
            {
                value = mix64(value + round + context.deterministic_seed);
            }
            context.scratch[(item + context.index) % context.scratch.size()] ^= value;
            contribution += value & 0xffffu;
        }
        result.record_chunk(chunk, contribution);
    });

    registry.add("transform_score", [](const InputSnapshot& input, const WorkChunk& chunk, WorkerContext& context, PerWorkerResult& result) {
        std::uint64_t contribution = 0;
        for (std::size_t item = chunk.begin; item < chunk.end; ++item)
        {
            std::uint64_t value = input.values[(item * 3 + 1) % input.values.size()] + input.seed + item;
            for (std::uint32_t round = 0; round < input.work_multiplier + 1; ++round)
            {
                value = std::rotl(mix64(value ^ (round + 0x51ed2705u)), static_cast<int>((round + item) % 31));
            }
            context.scratch[(item + 3) % context.scratch.size()] += value;
            contribution ^= value + (item * 1315423911ull);
        }
        result.record_chunk(chunk, contribution);
    });

    registry.add("weighted_checksum", [](const InputSnapshot& input, const WorkChunk& chunk, WorkerContext& context, PerWorkerResult& result) {
        std::uint64_t contribution = 0;
        for (std::size_t item = chunk.begin; item < chunk.end; ++item)
        {
            std::uint64_t value = input.values[(item * 7 + context.index) % input.values.size()];
            for (std::uint32_t round = 0; round < input.work_multiplier + 2; ++round)
            {
                value = mix64(value + input.seed + item + round);
            }
            contribution += value * (item + 1);
            context.scratch[item % context.scratch.size()] = hash_combine(context.scratch[item % context.scratch.size()], value);
        }
        result.record_chunk(chunk, contribution);
    });

    return registry;
}

InputSnapshotPtr make_input_snapshot(
    std::uint64_t id,
    std::uint64_t seed,
    std::uint32_t work_multiplier,
    std::size_t value_count)
{
    auto snapshot = std::make_shared<InputSnapshot>();
    snapshot->id              = id;
    snapshot->seed            = seed;
    snapshot->work_multiplier = std::max<std::uint32_t>(1, work_multiplier);
    snapshot->values.resize(std::max<std::size_t>(1, value_count));

    std::uint64_t value = hash_combine(seed, id);
    for (std::size_t index = 0; index < snapshot->values.size(); ++index)
    {
        value = mix64(value + index);
        snapshot->values[index] = value;
    }

    return snapshot;
}

std::vector<PartDefinition> make_example_parts(
    std::size_t cycle_index,
    std::chrono::milliseconds part_budget,
    std::uint64_t seed,
    std::size_t sections_per_part,
    std::uint32_t work_multiplier,
    std::size_t item_count)
{
    const std::size_t default_counts[] = {2, 3, 2};
    const char* function_ids[] = {"histogram_mix", "transform_score", "weighted_checksum"};
    const char* names[] = {"part1.histogram", "part2.transform", "part3.checksum"};

    std::vector<PartDefinition> parts;
    for (int part_index = 0; part_index < 3; ++part_index)
    {
        PartDefinition part;
        part.part_index = part_index;
        part.budget     = part_budget;

        const std::size_t section_count = sections_per_part == 0
            ? default_counts[part_index]
            : sections_per_part;

        for (std::size_t section_index = 0; section_index < section_count; ++section_index)
        {
            const std::uint64_t snapshot_id =
                100000ull * cycle_index + 1000ull * static_cast<std::uint64_t>(part_index) + section_index;
            const std::uint32_t multiplier =
                static_cast<std::uint32_t>(work_multiplier + part_index + (section_index % 3));

            ComputeSection section;
            section.section_id       = part_index * 100 + static_cast<int>(section_index);
            section.name             = std::string(names[part_index]) + "." + std::to_string(section_index);
            section.work_function_id = function_ids[part_index];
            section.input            = make_input_snapshot(
                snapshot_id,
                hash_combine(seed, snapshot_id),
                multiplier,
                256 + section_index * 17);
            section.item_count = item_count + part_index * 512 + section_index * 257;
            section.chunk_size = 64 + (section_index % 3) * 32;

            part.sections.push_back(std::move(section));
        }

        parts.push_back(std::move(part));
    }

    return parts;
}

std::size_t effective_worker_count(std::size_t requested)
{
    if (requested != 0) return requested;

    std::size_t detected = std::thread::hardware_concurrency();
    if (detected == 0) detected = 1;

    if (auto quota = read_linux_cpu_quota())
    {
        detected = std::min(detected, *quota);
    }
    if (auto cpuset = read_linux_cpuset())
    {
        detected = std::min(detected, *cpuset);
    }

    return clamp_worker_count(detected);
}

} // namespace cycle_framework
