# C++20 Repeated Cycle Parallel Runtime Prototype

This repository is a runnable prototype for a Docker-oriented C++20 calculation loop:

- one application cycle is 300 ms
- each cycle has three sequential 100 ms parts
- each part owns multiple independent compute sections
- sections inside the same part execute concurrently
- each section processes deterministic work chunks from an immutable input snapshot
- worker-local results are reduced in a fixed order
- TIMELIMIT runs record what actually completed
- REPLAY runs reproduce the same logical work from the trace, without using wall-clock deadlines

The prototype is intentionally small and dependency-free. It uses standard C++20 threads, condition variables, atomics, chrono, filesystem, and a purpose-built JSONL trace format.

## Chosen Concurrency Model

The selected model is a persistent global worker team with section-striped dynamic chunk scheduling.

At startup, `WorkerTeam` creates a fixed number of threads with stable worker slots `0..N-1`. For each 100 ms part, `PartCoordinator` publishes one lightweight part epoch containing all section states. Workers wake together, scan sections in a worker-offset round-robin order, claim deterministic chunk IDs from each section, and write only to their own per-section/per-worker result slot. At the part barrier, `DeterministicReducer` merges worker slot 0, then slot 1, then slot 2, and so on.

This fits the workload because it avoids thread creation in the hot path, lets multiple sections progress inside a part, preserves stable worker identity for tracing, and keeps replay understandable.

| Model | Strength | Weakness |
|---|---|---|
| Create threads per part/section | Simple ownership | Too much repeated startup overhead for 100 ms epochs |
| Sequential section-level parallel-for | Easy deterministic merge | Sections inside a part do not naturally run concurrently |
| Dedicated worker team per section | Strong isolation | Oversubscribes easily and wastes workers when sections vary |
| General task graph/work stealing | Great load balancing | Harder stable worker identity, harder replay, more complex |
| Persistent striped team | Low overhead, deterministic replay, practical fairness | Chunk size and section fairness policy need tuning |

## Architecture

Important components:

- `AppCycleCoordinator`: runs repeated 300 ms cycles.
- `PartCoordinator` behavior lives in the runtime loop for each `PartDefinition`.
- `PartDefinition`: part index, budget, and variable list of `ComputeSection` objects.
- `ComputeSection`: section id/name, work function id, immutable input snapshot, item count, and chunk size.
- `WorkerTeam`: persistent threads and stable worker slots.
- `WorkerContext`: per-worker slot, deterministic seed, and reusable scratch.
- `InputSnapshot`: immutable data shared by workers through `std::shared_ptr<const InputSnapshot>`.
- `PerWorkerResult`: worker-local accumulation, touched only by its owning worker.
- `DeterministicReducer`: merges worker-local results in ascending worker-slot order.
- `TraceRecorder` / `TraceReader`: JSONL trace output and input.
- `ExecutionTrace`: header plus work-unit, worker, section, part, and cycle summaries.

Ownership:

- Created once at startup: worker threads, work function registry, worker scratch.
- Per cycle: generated immutable input snapshots and cycle metrics.
- Per part: deadline, section execution state, chunk cursors, per-worker result slots.
- Per section: algorithm id, immutable input, chunk map, deterministic result.
- Per worker: stable worker slot, scratch, local section results.

Part boundaries are synchronization points. All workers finish or stop claiming work for the part, then the coordinator reduces results and moves to the next part. Cycle boundaries happen after Part 3 reduction.

## TIMELIMIT Mode

TIMELIMIT mode behaves like production. For every part:

1. Compute `deadline = part_start + budget`.
2. Wake persistent workers.
3. Workers claim chunk IDs from section cursors while the deadline has not passed.
4. A chunk that starts before the deadline is allowed to finish.
5. The runtime records every completed work unit by cycle, part, section, worker slot, worker-local sequence, chunk id, and item range.
6. Results are reduced deterministically after the part barrier.

The exact completed work set can vary between TIMELIMIT runs because Docker CPU quotas, cpusets, throttling, and OS scheduling affect available CPU time.

## REPLAY Mode

REPLAY mode reads a previous TIMELIMIT trace. It does not decide work from deadlines.

For each traced cycle/part/section/worker slot, REPLAY executes exactly the recorded chunk IDs and ranges. It then reduces in the recorded worker-slot merge order and verifies section, part, and cycle hashes against the trace. Optional replay jitter yields worker threads at deterministic chunk intervals to disturb scheduling; results must still match because replay is driven by logical work-unit records, not timing.

Replay requires the same logical section definitions and input hashes. Mismatched section names, work function IDs, input hashes, chunk ranges, merge order, or final hashes are reported as replay verification errors.

## Trace Format

The trace is JSONL: one JSON object per line.

Events:

- `header`: schema, mode, worker count, cycle count, seed, part budget.
- `work_unit`: cycle, part, section id/name, work function id, input hash, worker slot, worker sequence, chunk id, begin, end.
- `worker_summary`: local hash, local sum, completed chunks/items.
- `section_summary`: merge order, completed chunks/items, input hash, work function id, final section hash.
- `part_summary`: final part hash, completed chunks, duration, merge time, overrun flag.
- `cycle_summary`: final cycle hash, completed chunks, duration, overrun flag.

The replay-critical fields are the work-unit records, input hashes, work function IDs, merge order, and final hashes. Durations and overruns are diagnostic only.

## Build

```sh
cmake -S . -B build
cmake --build build --config Release
ctest --test-dir build --output-on-failure
```

On Windows multi-config generators, executables may be under `build/Release/`. On single-config generators, they are usually directly under `build/`.

This environment had CMake available, but no visible C++ compiler in `PATH` during initial inspection. If configure fails locally, install or expose MSVC, Clang, or GCC.

## Run

Demo, with TIMELIMIT followed by REPLAY:

```sh
build/cycle_demo --mode demo --cycles 3 --workers 4 --trace trace/cycle_demo.jsonl
```

Run only TIMELIMIT and write a trace:

```sh
build/cycle_demo --mode timelimit --cycles 3 --workers 4 --trace trace/run.jsonl
```

Replay from an existing trace:

```sh
build/cycle_demo --mode replay --trace trace/run.jsonl --replay-jitter-us 17
```

Run unit tests:

```sh
build/cycle_unit_tests
```

Run stress/performance tests:

```sh
build/cycle_stress_tests --cycles 50 --workers 4 --sections-min 2 --sections-max 6 --replay
```

Stress output reports average/max part duration, average/max cycle duration, overrun counts, useful work, merge time, trace size, trace write time, replay execution time, and verification status. These are sanity and observability metrics, not brittle microbenchmark thresholds.

## Docker Considerations

For this 300 ms / 3-part workload, worker count should match the container's effective CPU allocation, not blindly use host CPU count. The helper `effective_worker_count(0)` checks common Linux cgroup CPU quota and cpuset files, then falls back to `std::thread::hardware_concurrency()`.

Guidance:

- Use explicit `--workers` in production when CPU allocation is known.
- Avoid oversubscription unless stress testing.
- Test with realistic `docker run --cpus`, CPU quota, and `--cpuset-cpus` settings.
- Docker throttling can change which chunks finish before a 100 ms TIMELIMIT deadline.
- REPLAY is intentionally independent of wall-clock timing, so it can reproduce logical work even when scheduling differs.
- Watch per-worker completed chunks. If one worker or section dominates, tune chunk size or scheduling policy.

## Production Evolution

Keep this model while:

- part budgets are usually met
- workers have reasonably balanced useful work
- merge and trace overhead are small
- traces are inspectable and not too large
- sections are independent and do not need strict resource reservations

Consider evolving the model if:

- workers are often idle while others are overloaded
- sections frequently miss the 100 ms budget
- one section regularly interferes with another
- merge overhead becomes significant
- trace recording overhead or trace size grows too large
- Docker CPU throttling causes unstable TIMELIMIT behavior
- deterministic replay becomes hard to preserve with finer-grained algorithms

Recommended production metrics:

- per-cycle, per-part, and per-section duration
- part and cycle overrun counts
- per-worker useful chunk/item counts
- per-worker idle or wait time
- worker imbalance ratio
- merge duration
- trace recording duration and trace size
- replay verification result
- queueing/wait time if a queue is added later
- cgroup CPU throttling indicators from container telemetry

## Known Limitations

- The JSONL parser is purpose-built for traces emitted by this prototype, not a general JSON parser.
- Trace compression is not implemented.
- A chunk cannot be interrupted once started; deadlines stop future chunk claims.
- Section fairness is simple striped scanning, not weighted scheduling.
- Replay assumes the same logical input generation and section definitions.
- The prototype demonstrates architecture and reproducibility, but production code should add stronger operational telemetry and structured logging.

## Recommended Next Steps

- Add trace compression or binary trace output if traces become large.
- Add per-section quotas or lane reservations if sections interfere.
- Add idle-time measurement inside workers.
- Add affinity controls only after measuring behavior under real Docker CPU settings.
- Integrate this runtime behind the real application's part/section definitions.
