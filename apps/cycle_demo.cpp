#include "cycle_framework/runtime.hpp"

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
    std::string mode = "demo";
    std::size_t cycles = 3;
    bool cycles_set = false;
    std::size_t workers = 0;
    bool workers_set = false;
    std::filesystem::path trace_path = "trace/cycle_demo.jsonl";
    std::uint64_t seed = 0xC0FFEE42ull;
    std::uint64_t part_budget_ms = 100;
    std::uint32_t replay_jitter_us = 0;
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

        if (key == "--mode")
        {
            args.mode = need_value("--mode");
        }
        else if (key == "--cycles")
        {
            args.cycles = static_cast<std::size_t>(parse_u64(need_value("--cycles")));
            args.cycles_set = true;
        }
        else if (key == "--workers")
        {
            args.workers = static_cast<std::size_t>(parse_u64(need_value("--workers")));
            args.workers_set = true;
        }
        else if (key == "--trace")
        {
            args.trace_path = need_value("--trace");
        }
        else if (key == "--seed")
        {
            args.seed = parse_u64(need_value("--seed"));
        }
        else if (key == "--part-budget-ms")
        {
            args.part_budget_ms = parse_u64(need_value("--part-budget-ms"));
        }
        else if (key == "--replay-jitter-us")
        {
            args.replay_jitter_us = static_cast<std::uint32_t>(parse_u64(need_value("--replay-jitter-us")));
        }
        else if (key == "--help")
        {
            std::cout
                << "cycle_demo [--mode demo|timelimit|replay] [--cycles N] [--workers N]\n"
                << "           [--trace PATH] [--seed N] [--part-budget-ms N]\n"
                << "           [--replay-jitter-us N]\n";
            std::exit(0);
        }
        else
        {
            throw std::runtime_error("unknown argument: " + key);
        }
    }
    return args;
}

double ms(std::chrono::nanoseconds value)
{
    return static_cast<double>(value.count()) / 1'000'000.0;
}

void print_result(const CycleRunResult& result, const std::string& label)
{
    std::cout << "\n=== " << label << " (" << to_string(result.mode) << ") ===\n";
    std::cout << "final_hash=0x" << std::hex << result.final_hash << std::dec
              << " run_ms=" << std::fixed << std::setprecision(3) << ms(result.run_duration)
              << " replay_verified=" << (result.replay_verified ? "true" : "false") << "\n";

    for (const CycleResult& cycle : result.cycles)
    {
        std::cout << "cycle " << cycle.cycle_index
                  << " hash=0x" << std::hex << cycle.hash << std::dec
                  << " chunks=" << cycle.metrics.completed_chunks
                  << " duration_ms=" << ms(cycle.metrics.duration)
                  << " overrun=" << (cycle.metrics.overrun ? "true" : "false")
                  << "\n";

        for (const PartResult& part : cycle.part_results)
        {
            std::cout << "  part " << part.part_index
                      << " hash=0x" << std::hex << part.hash << std::dec
                      << " chunks=" << part.metrics.completed_chunks
                      << " duration_ms=" << ms(part.metrics.duration)
                      << " merge_ms=" << ms(part.metrics.merge_duration)
                      << " overrun=" << (part.metrics.overrun ? "true" : "false")
                      << "\n";

            for (const SectionResult& section : part.section_results)
            {
                std::cout << "    section " << section.section_id
                          << " " << section.name
                          << " fn=" << section.work_function_id
                          << " workers=" << section.merge_order.size()
                          << " chunks=" << section.completed_chunks
                          << " items=" << section.completed_items
                          << " hash=0x" << std::hex << section.hash << std::dec
                          << "\n";
            }
        }
    }

    if (!result.errors.empty())
    {
        std::cout << "errors:\n";
        for (const std::string& error : result.errors)
        {
            std::cout << "  - " << error << "\n";
        }
    }
}

CycleRunResult run_timelimit(const Args& args, std::size_t workers)
{
    RunOptions options;
    options.mode           = RunMode::Timelimit;
    options.cycle_count    = args.cycles;
    options.part_budget    = std::chrono::milliseconds(args.part_budget_ms);
    options.seed           = args.seed;
    options.replay_jitter_us = args.replay_jitter_us;

    AppCycleCoordinator coordinator(workers, make_default_work_registry());
    PartFactory factory = [seed = args.seed](std::size_t cycle, std::chrono::milliseconds budget) {
        return make_example_parts(cycle, budget, seed);
    };

    return coordinator.run(options, factory);
}

CycleRunResult run_replay(const ExecutionTrace& trace, const Args& args, std::size_t workers)
{
    RunOptions options;
    options.mode        = RunMode::Replay;
    options.cycle_count = args.cycles_set ? args.cycles : trace.header.cycle_count;
    options.part_budget = std::chrono::milliseconds(trace.header.part_budget_ms);
    options.seed        = trace.header.seed;
    options.replay_jitter_us = args.replay_jitter_us;

    AppCycleCoordinator coordinator(workers, make_default_work_registry());
    PartFactory factory = [seed = trace.header.seed](std::size_t cycle, std::chrono::milliseconds budget) {
        return make_example_parts(cycle, budget, seed);
    };

    return coordinator.run(options, factory, &trace);
}

} // namespace

int main(int argc, char** argv)
{
    try
    {
        const Args args = parse_args(argc, argv);
        std::size_t workers = effective_worker_count(args.workers);

        if (args.mode == "timelimit")
        {
            CycleRunResult result = run_timelimit(args, workers);
            TraceRecorder::write_jsonl(result.trace, args.trace_path);
            print_result(result, "TIMELIMIT");
            std::cout << "trace_file=" << args.trace_path.string()
                      << " workers=" << workers << "\n";
            return result.errors.empty() ? 0 : 2;
        }

        if (args.mode == "replay")
        {
            ExecutionTrace trace = TraceReader::read_jsonl(args.trace_path);
            if (!args.workers_set) workers = trace.header.worker_count;
            CycleRunResult result = run_replay(trace, args, workers);
            print_result(result, "REPLAY");
            std::cout << "trace_file=" << args.trace_path.string()
                      << " workers=" << workers << "\n";
            return result.replay_verified ? 0 : 3;
        }

        if (args.mode == "demo")
        {
            CycleRunResult timelimit = run_timelimit(args, workers);
            TraceRecorder::write_jsonl(timelimit.trace, args.trace_path);
            print_result(timelimit, "TIMELIMIT");

            ExecutionTrace trace = TraceReader::read_jsonl(args.trace_path);
            CycleRunResult replay = run_replay(trace, args, workers);
            print_result(replay, "REPLAY");

            std::cout << "\ntrace_file=" << args.trace_path.string()
                      << " workers=" << workers
                      << " replay_verification=" << (replay.replay_verified ? "PASS" : "FAIL")
                      << "\n";
            return timelimit.errors.empty() && replay.replay_verified ? 0 : 4;
        }

        throw std::runtime_error("unknown --mode: " + args.mode);
    }
    catch (const std::exception& ex)
    {
        std::cerr << "cycle_demo error: " << ex.what() << "\n";
        return 1;
    }
}
