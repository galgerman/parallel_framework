#include "cycle_framework/runtime.hpp"

#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

using namespace cycle_framework;

namespace
{
struct TestRunner
{
    int failures = 0;

    void check(bool condition, const std::string& message)
    {
        if (condition) return;
        ++failures;
        std::cerr << "FAIL: " << message << "\n";
    }
};

#define CHECK(runner, condition) (runner).check((condition), #condition)

std::vector<PartDefinition> tiny_parts(
    std::size_t cycle,
    std::chrono::milliseconds budget,
    std::uint64_t seed,
    std::size_t sections_per_part = 0)
{
    return make_example_parts(cycle, budget, seed, sections_per_part, 1, 512);
}

CycleRunResult run_small_timelimit(std::uint64_t seed, std::size_t cycles, std::size_t workers)
{
    RunOptions options;
    options.mode        = RunMode::Timelimit;
    options.cycle_count = cycles;
    options.part_budget = std::chrono::milliseconds(20);
    options.seed        = seed;

    AppCycleCoordinator coordinator(workers, make_default_work_registry());
    PartFactory factory = [seed](std::size_t cycle, std::chrono::milliseconds budget) {
        return tiny_parts(cycle, budget, seed);
    };

    return coordinator.run(options, factory);
}

CycleRunResult run_small_replay(
    const ExecutionTrace& trace,
    std::uint64_t seed,
    std::size_t workers,
    std::uint32_t jitter_us = 0)
{
    RunOptions options;
    options.mode        = RunMode::Replay;
    options.cycle_count = trace.header.cycle_count;
    options.part_budget = std::chrono::milliseconds(trace.header.part_budget_ms);
    options.seed        = seed;
    options.replay_jitter_us = jitter_us;

    AppCycleCoordinator coordinator(workers, make_default_work_registry());
    PartFactory factory = [seed](std::size_t cycle, std::chrono::milliseconds budget) {
        return tiny_parts(cycle, budget, seed);
    };

    return coordinator.run(options, factory, &trace);
}

void test_reducer_order(TestRunner& runner)
{
    ComputeSection section;
    section.section_id       = 7;
    section.name             = "reduce.test";
    section.work_function_id = "histogram_mix";
    section.input            = make_input_snapshot(1, 2, 1, 8);
    section.item_count       = 12;
    section.chunk_size       = 4;

    std::vector<PerWorkerResult> locals(3);
    locals[2].record_chunk(WorkChunk{2, 8, 12}, 200);
    locals[0].record_chunk(WorkChunk{0, 0, 4}, 100);
    locals[1].record_chunk(WorkChunk{1, 4, 8}, 300);

    SectionResult result = DeterministicReducer::reduce_section(section, locals, 3);

    CHECK(runner, result.merge_order.size() == 3);
    CHECK(runner, result.merge_order[0] == 0);
    CHECK(runner, result.merge_order[1] == 1);
    CHECK(runner, result.merge_order[2] == 2);
    CHECK(runner, result.completed_chunks == 3);
    CHECK(runner, result.completed_items == 12);
}

void test_partitioning(TestRunner& runner)
{
    CHECK(runner, chunk_count_for(10, 3) == 4);
    CHECK(runner, chunk_for(0, 10, 3).begin == 0);
    CHECK(runner, chunk_for(0, 10, 3).end == 3);
    CHECK(runner, chunk_for(3, 10, 3).begin == 9);
    CHECK(runner, chunk_for(3, 10, 3).end == 10);
}

void test_cycle_structure_and_functions(TestRunner& runner)
{
    CycleRunResult result = run_small_timelimit(123, 1, 2);
    CHECK(runner, result.errors.empty());
    CHECK(runner, result.cycles.size() == 1);
    CHECK(runner, result.cycles[0].part_results.size() == 3);
    CHECK(runner, result.cycles[0].part_results[0].part_index == 0);
    CHECK(runner, result.cycles[0].part_results[1].part_index == 1);
    CHECK(runner, result.cycles[0].part_results[2].part_index == 2);
    CHECK(runner, result.cycles[0].part_results[0].section_results[0].work_function_id == "histogram_mix");
    CHECK(runner, result.cycles[0].part_results[1].section_results[0].work_function_id == "transform_score");
    CHECK(runner, result.cycles[0].part_results[2].section_results[0].work_function_id == "weighted_checksum");
}

void test_snapshot_immutable_and_worker_results(TestRunner& runner)
{
    const auto parts = tiny_parts(0, std::chrono::milliseconds(20), 99);
    const std::uint64_t before = parts[0].sections[0].input->hash();

    RunOptions options;
    options.mode        = RunMode::Timelimit;
    options.cycle_count = 1;
    options.part_budget = std::chrono::milliseconds(20);
    options.seed        = 99;

    AppCycleCoordinator coordinator(2, make_default_work_registry());
    PartFactory factory = [parts](std::size_t, std::chrono::milliseconds) {
        return parts;
    };

    CycleRunResult result = coordinator.run(options, factory);
    const std::uint64_t after = parts[0].sections[0].input->hash();

    CHECK(runner, result.errors.empty());
    CHECK(runner, before == after);
    CHECK(runner, result.cycles[0].metrics.completed_chunks > 0);

    const SectionResult& section = result.cycles[0].part_results[0].section_results[0];
    std::uint64_t local_chunks = 0;
    for (const PerWorkerResult& local : section.per_worker)
    {
        local_chunks += local.chunk_count;
    }
    CHECK(runner, local_chunks >= section.completed_chunks);
}

void test_startup_shutdown_variable_sections_and_repeated_cycles(TestRunner& runner)
{
    RunOptions options;
    options.mode        = RunMode::Timelimit;
    options.cycle_count = 3;
    options.part_budget = std::chrono::milliseconds(20);
    options.seed        = 77;

    AppCycleCoordinator coordinator(3, make_default_work_registry());
    PartFactory factory = [](std::size_t cycle, std::chrono::milliseconds budget) {
        return tiny_parts(cycle, budget, 77, 4);
    };

    CycleRunResult result = coordinator.run(options, factory);
    CHECK(runner, result.errors.empty());
    CHECK(runner, result.cycles.size() == 3);
    CHECK(runner, result.cycles[0].part_results[0].section_results.size() == 4);
    CHECK(runner, result.final_hash != 0);
}

void test_deadline_zero(TestRunner& runner)
{
    RunOptions options;
    options.mode        = RunMode::Timelimit;
    options.cycle_count = 1;
    options.part_budget = std::chrono::milliseconds(0);
    options.seed        = 1234;

    AppCycleCoordinator coordinator(2, make_default_work_registry());
    PartFactory factory = [](std::size_t cycle, std::chrono::milliseconds budget) {
        return tiny_parts(cycle, budget, 1234);
    };

    CycleRunResult result = coordinator.run(options, factory);
    CHECK(runner, result.errors.empty());
    CHECK(runner, result.cycles[0].metrics.completed_chunks == 0);
}

void test_trace_and_replay(TestRunner& runner)
{
    CycleRunResult timelimit = run_small_timelimit(555, 2, 3);
    CHECK(runner, timelimit.errors.empty());
    CHECK(runner, !timelimit.trace.work_units.empty());
    CHECK(runner, !timelimit.trace.section_summaries.empty());

    const std::filesystem::path trace_path =
        std::filesystem::temp_directory_path() / "cycle_framework_unit_trace.jsonl";
    TraceRecorder::write_jsonl(timelimit.trace, trace_path);
    ExecutionTrace trace = TraceReader::read_jsonl(trace_path);

    CycleRunResult replay = run_small_replay(trace, trace.header.seed, trace.header.worker_count, 17);
    CHECK(runner, replay.replay_verified);
    CHECK(runner, replay.errors.empty());
    CHECK(runner, replay.final_hash == timelimit.final_hash);
    CHECK(runner, replay.cycles.size() == timelimit.cycles.size());

    for (std::size_t cycle = 0; cycle < replay.cycles.size(); ++cycle)
    {
        CHECK(runner, replay.cycles[cycle].hash == timelimit.cycles[cycle].hash);
        for (std::size_t part = 0; part < replay.cycles[cycle].part_results.size(); ++part)
        {
            CHECK(runner,
                replay.cycles[cycle].part_results[part].hash ==
                timelimit.cycles[cycle].part_results[part].hash);
        }
    }
}

void test_invalid_trace_detected(TestRunner& runner)
{
    CycleRunResult timelimit = run_small_timelimit(42, 1, 2);
    ExecutionTrace trace = timelimit.trace;
    CHECK(runner, !trace.section_summaries.empty());
    trace.section_summaries[0].final_hash ^= 0x1234u;

    CycleRunResult replay = run_small_replay(trace, trace.header.seed, trace.header.worker_count);
    CHECK(runner, !replay.replay_verified);
    CHECK(runner, !replay.errors.empty());
}

} // namespace

int main()
{
    TestRunner runner;

    test_reducer_order(runner);
    test_partitioning(runner);
    test_cycle_structure_and_functions(runner);
    test_snapshot_immutable_and_worker_results(runner);
    test_startup_shutdown_variable_sections_and_repeated_cycles(runner);
    test_deadline_zero(runner);
    test_trace_and_replay(runner);
    test_invalid_trace_detected(runner);

    if (runner.failures != 0)
    {
        std::cerr << runner.failures << " unit test checks failed\n";
        return 1;
    }

    std::cout << "cycle_unit_tests: all checks passed\n";
    return 0;
}
