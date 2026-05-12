#include "cycle_framework/runtime.hpp"

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>

using namespace cycle_framework;

namespace
{
struct Args
{
    std::size_t cycles = 20;
    std::size_t workers = 0;
    std::filesystem::path trace_dir = "trace";
    std::size_t sections_min = 2;
    std::size_t sections_max = 5;
    std::uint32_t imbalance = 3;
    bool replay = true;
    std::uint64_t part_budget_ms = 50;
};

std::uint64_t parse_u64(const std::string& value)
{
    return static_cast<std::uint64_t>(std::stoull(value));
}

Args parse_args(int argc, char** argv)
{
    Args args;
    for (int index = 1; index < argc; ++index)
    {
        const std::string key = argv[index];
        auto need_value = [&](const char* option) -> std::string {
            if (index + 1 >= argc) throw std::runtime_error(std::string("missing value for ") + option);
            return argv[++index];
        };

        if (key == "--cycles")
        {
            args.cycles = static_cast<std::size_t>(parse_u64(need_value("--cycles")));
        }
        else if (key == "--workers")
        {
            args.workers = static_cast<std::size_t>(parse_u64(need_value("--workers")));
        }
        else if (key == "--trace-dir")
        {
            args.trace_dir = need_value("--trace-dir");
        }
        else if (key == "--sections-min")
        {
            args.sections_min = static_cast<std::size_t>(parse_u64(need_value("--sections-min")));
        }
        else if (key == "--sections-max")
        {
            args.sections_max = static_cast<std::size_t>(parse_u64(need_value("--sections-max")));
        }
        else if (key == "--imbalance")
        {
            args.imbalance = static_cast<std::uint32_t>(parse_u64(need_value("--imbalance")));
        }
        else if (key == "--part-budget-ms")
        {
            args.part_budget_ms = parse_u64(need_value("--part-budget-ms"));
        }
        else if (key == "--no-replay")
        {
            args.replay = false;
        }
        else if (key == "--replay")
        {
            args.replay = true;
        }
        else if (key == "--help")
        {
            std::cout
                << "cycle_stress_tests [--cycles N] [--workers N] [--trace-dir PATH]\n"
                << "                   [--sections-min N] [--sections-max N]\n"
                << "                   [--imbalance N] [--part-budget-ms N] [--replay|--no-replay]\n";
            std::exit(0);
        }
        else
        {
            throw std::runtime_error("unknown argument: " + key);
        }
    }

    if (args.sections_max < args.sections_min) args.sections_max = args.sections_min;
    if (args.imbalance == 0) args.imbalance = 1;
    return args;
}

double ms(std::chrono::nanoseconds value)
{
    return static_cast<double>(value.count()) / 1'000'000.0;
}

struct Stats
{
    double total_part_ms = 0.0;
    double max_part_ms = 0.0;
    double total_cycle_ms = 0.0;
    double max_cycle_ms = 0.0;
    double total_merge_ms = 0.0;
    std::uint64_t part_count = 0;
    std::uint64_t cycle_count = 0;
    std::uint64_t overruns = 0;
    std::uint64_t useful_chunks = 0;
};

Stats collect_stats(const CycleRunResult& result)
{
    Stats stats;
    for (const CycleResult& cycle : result.cycles)
    {
        const double cycle_ms = ms(cycle.metrics.duration);
        stats.total_cycle_ms += cycle_ms;
        stats.max_cycle_ms = std::max(stats.max_cycle_ms, cycle_ms);
        ++stats.cycle_count;
        if (cycle.metrics.overrun) ++stats.overruns;
        stats.useful_chunks += cycle.metrics.completed_chunks;

        for (const PartResult& part : cycle.part_results)
        {
            const double part_ms = ms(part.metrics.duration);
            stats.total_part_ms += part_ms;
            stats.max_part_ms = std::max(stats.max_part_ms, part_ms);
            stats.total_merge_ms += ms(part.metrics.merge_duration);
            ++stats.part_count;
            if (part.metrics.overrun) ++stats.overruns;
        }
    }
    return stats;
}

void print_stats(const std::string& label, const CycleRunResult& result)
{
    const Stats stats = collect_stats(result);
    const double avg_part = stats.part_count == 0 ? 0.0 : stats.total_part_ms / stats.part_count;
    const double avg_cycle = stats.cycle_count == 0 ? 0.0 : stats.total_cycle_ms / stats.cycle_count;
    const double avg_merge = stats.part_count == 0 ? 0.0 : stats.total_merge_ms / stats.part_count;

    std::cout << "\n" << label << "\n";
    std::cout << "  final_hash=0x" << std::hex << result.final_hash << std::dec << "\n";
    std::cout << "  avg_part_ms=" << std::fixed << std::setprecision(3) << avg_part
              << " max_part_ms=" << stats.max_part_ms << "\n";
    std::cout << "  avg_cycle_ms=" << avg_cycle
              << " max_cycle_ms=" << stats.max_cycle_ms << "\n";
    std::cout << "  avg_merge_ms=" << avg_merge
              << " useful_chunks=" << stats.useful_chunks
              << " overruns=" << stats.overruns << "\n";
    std::cout << "  run_ms=" << ms(result.run_duration)
              << " replay_verified=" << (result.replay_verified ? "true" : "false") << "\n";
}

} // namespace

int main(int argc, char** argv)
{
    try
    {
        const Args args = parse_args(argc, argv);
        const std::size_t workers = effective_worker_count(args.workers);
        const std::uint64_t seed = 0xA11CE5EEDull;

        RunOptions options;
        options.mode        = RunMode::Timelimit;
        options.cycle_count = args.cycles;
        options.part_budget = std::chrono::milliseconds(args.part_budget_ms);
        options.seed        = seed;

        AppCycleCoordinator coordinator(workers, make_default_work_registry());
        PartFactory factory = [&](std::size_t cycle, std::chrono::milliseconds budget) {
            const std::size_t span = args.sections_max - args.sections_min + 1;
            const std::size_t sections = args.sections_min + (cycle % span);
            const std::uint32_t multiplier = static_cast<std::uint32_t>(1 + (cycle % args.imbalance));
            const std::size_t item_count = 512 + (cycle % 5) * 256;
            return make_example_parts(cycle, budget, seed, sections, multiplier, item_count);
        };

        CycleRunResult timelimit = coordinator.run(options, factory);
        print_stats("TIMELIMIT stress", timelimit);

        std::filesystem::create_directories(args.trace_dir);
        const std::filesystem::path trace_path = args.trace_dir / "cycle_stress_trace.jsonl";
        const auto trace_write_start = Clock::now();
        TraceRecorder::write_jsonl(timelimit.trace, trace_path);
        const auto trace_write_duration = Clock::now() - trace_write_start;
        const auto trace_size = std::filesystem::file_size(trace_path);

        std::cout << "  trace_file=" << trace_path.string()
                  << " trace_size_bytes=" << trace_size
                  << " trace_write_ms=" << ms(trace_write_duration)
                  << " workers=" << workers << "\n";

        if (!timelimit.errors.empty())
        {
            std::cout << "TIMELIMIT errors:\n";
            for (const std::string& error : timelimit.errors) std::cout << "  - " << error << "\n";
        }

        if (args.replay)
        {
            ExecutionTrace trace = TraceReader::read_jsonl(trace_path);

            RunOptions replay_options;
            replay_options.mode        = RunMode::Replay;
            replay_options.cycle_count = trace.header.cycle_count;
            replay_options.part_budget = std::chrono::milliseconds(trace.header.part_budget_ms);
            replay_options.seed        = trace.header.seed;
            replay_options.replay_jitter_us = 11;

            AppCycleCoordinator replay_coordinator(workers, make_default_work_registry());
            CycleRunResult replay = replay_coordinator.run(replay_options, factory, &trace);
            print_stats("REPLAY stress", replay);

            if (!replay.errors.empty())
            {
                std::cout << "REPLAY errors:\n";
                for (const std::string& error : replay.errors) std::cout << "  - " << error << "\n";
            }

            if (!replay.replay_verified || replay.final_hash != timelimit.final_hash)
            {
                std::cerr << "stress replay verification failed\n";
                return 2;
            }
        }

        if (!timelimit.errors.empty()) return 3;
        std::cout << "\ncycle_stress_tests: completed\n";
        return 0;
    }
    catch (const std::exception& ex)
    {
        std::cerr << "cycle_stress_tests error: " << ex.what() << "\n";
        return 1;
    }
}
