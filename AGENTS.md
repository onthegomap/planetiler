# Planetiler agent guidelines

Guidelines for AI agents (and people) changing planetiler. Read [CONTRIBUTING.md](CONTRIBUTING.md) for setup and the
rules on AI-assisted contributions, and [ARCHITECTURE.md](ARCHITECTURE.md) for how the pipeline works.

## Goals

Planetiler is a fast, flexible, memory-efficient way to generate vector tiles from open data (OpenStreetMap, Overture,
Natural Earth, ...) with nothing required but Java. It scales down (the planet on a 2 CPU / 4 GB laptop) and up
(saturating a 256 CPU / 1 TB machine). Priorities, highest first:

1. **Robustness and correctness.** Planet runs hit every geometric corner case and the output is used in production.
   Never emit invalid polygons.
2. **Determinism.** The same inputs and arguments give byte-identical output on every run. If two identical runs
   differ, find and fix the cause. A new version may produce different output than an old one if it is correct.
3. **Platforms.** Works on Linux, macOS and Windows, arm64 and x86_64. Platform-specific optimizations are used when
   available and skipped otherwise.
4. **Clean code.** Simple enough to review and maintain.
5. **Performance.** Fast and memory-efficient, from small extracts on a laptop to the planet on a large server. Memory
   use should scale with the size of the input, not with fixed costs.
6. **Small tiles and archives.** pmtiles archives must be clustered.

## Modules

- `planetiler-core`: the pipeline, readers, geometry, archives and the API that profiles use.
- `planetiler-openmaptiles`, `planetiler-shortbread`: profiles, as git submodules. Changes there need a pull request in
  their own repositories.
- `planetiler-custommap`: profiles configured in YAML.
- `planetiler-examples`: small example profiles.
- `planetiler-benchmarks`, `planetiler-fuzz`: standalone tools, not part of the test suite.
- `planetiler-dist`: packages everything into one jar and defines the command line entry points.
- `launcher/`: Go launcher that runs planetiler without a separate Java install.

## Commands

- Format: `./mvnw spotless:apply`
- One test class: `./mvnw -pl planetiler-core -Dtest=GeoUtilsTest test`
- All tests, run concurrently: `scripts/fasttests.sh`. A test that only fails this way has a real thread-safety bug.
- Everything, including packaging and javadoc: `./mvnw clean verify`
- Build, generate a real map of Monaco (downloads data) and check it:
  `./quickstart.sh monaco --output=data/output.mbtiles && ./scripts/check-monaco.sh data/output.mbtiles`

Run the affected test classes while iterating, then format and run the full suite before finishing.

## Design

- **Write the simplest code that does the job.** Add complexity for performance only when it has a measurable impact,
  and encapsulate it behind a clean abstraction.
- **Avoid the work instead of optimizing it.** Prefer changes that help planet-scale runs over micro-optimizations.
  Remove single-threaded bottlenecks first, since they get worse as core counts grow.
- **Prefer planetiler-core** over individual profiles, so that every project benefits. Profiles should call simple
  high-level APIs.
- **Reuse what exists.** Before writing a helper, look near the code and in `util/`, `geo/`, `collection/`, `stats/` and
  the test `TestUtils`. Put new general-purpose helpers in a shared utility class with unit tests, not in a private
  method of the first class that needs one.
- **Replace instead of patching** when a simpler implementation would meet the same requirements.
- **Keep public APIs and CLI options compatible.** When a new API is much better, keep the old one as a `@Deprecated`
  shim that delegates to it.
- **Avoid new tuning options.** Choose the right behavior automatically where possible. New behavior is always on if it
  is always better, and off by default if it only helps in some situations.
- **Keep resource checks accurate.** When resource needs change, update the matching startup check in `ResourceUsage`.
- **Don't rely on JVM flags** for speed.

## Code style

Follow *Effective Java* pragmatically. Java 25 features are welcome, but not preview features.

### Comments and javadoc

- Comments explain why, not what. Keep them to one short line where possible, written as plain sentences, and only where
  the reason isn't obvious.
- Describe the code as it is now. Earlier versions, past bugs, the change being made, benchmark numbers and rejected
  alternatives go in the PR description or github comments on the PR.
- Describe a non-obvious data structure layout in a short `//` comment at the top of the class body, not in the javadoc.
- Public classes and methods in main source need javadoc that describes the contract. Put implementation notes in inline
  comments.
- Skip javadoc on private and package-private methods, test code, and overrides that keep the parent's contract.
- Use `{@snippet : ... }` for Java examples in javadoc and a plain `<pre>` for anything else.

### Naming

- Name things after what the caller sees, not implementation mechanics (`Batch`, `Sink`, `Helper`).
- Say what positions, offsets and sizes are relative to (`positionInFile`, `bufferOffset`, `targetBatchBytes`) unless
  it is obvious from the method.
- Don't name a variable `record`.
- Pull non-trivial arithmetic out of method arguments into a named local.

### Style preferences

- One argument per line when a call doesn't fit on one line.
- `List.of` over `Arrays.asList`, and `Math.clamp` over nested `Math.min` / `Math.max`.
- JDK collections by default, HPPC for growable primitive lists (`ByteArrayList` over `ByteArrayOutputStream`).
- `java.lang.foreign` for new native calls, and `MemorySegment` over `MappedByteBuffer`.
- Static factories on the interface they create, not in a separate `Foos` class.
- A static `builder()` that returns `DEFAULT.with()` on `@RecordBuilder` records that have a `DEFAULT` instance.
- `equals`, `hashCode` and `toString` over array contents in records with array components, unless they are private and
  never compared. `Objects.equals` for reference fields.
- `_` in argument names in code (`download_fail_if_changed`), but `-` in anything users see
  (`--download-fail-if-changed`).
- Short scripts, with no indirection or options that aren't needed.

### Logging

- `INFO` is for stage-level events and warnings that users must see. Per-file and per-batch details go to `DEBUG`.
- Don't call methods to compute log arguments unless the level is enabled.

## Threading

- **CPU-heavy work** runs in `WorkerPipeline` / `Worker` stages, with thread counts from `PlanetilerConfig` or
  `Arguments.threads()`, not `availableProcessors()`. Reader threads should hand off raw bytes for workers to decode.
- **Network access** goes through `Downloader`, which uses virtual threads and limits concurrent requests.
- **Disk writes that block** go in an explicit writer stage.
- **No other threads**, including pools, background tasks and virtual threads inside workers. If there is no
  alternative, stop and ask first.
- **No `ThreadLocal`.** Create per-worker state in the worker body and pass it down.
- **Shared counters:** call `counterForThread()` on a `Counter.newMultiThreadCounter()` once per worker, or use a
  `LongAdder` where passing one down isn't practical.

## Geometry and output

- **Valid polygons:** every polygon must be valid, including each one inside a multipolygon. Polygons within a
  multipolygon may touch or overlap, because merging features with the same attributes makes tiles smaller.
- **Replacing JTS:** custom code in place of a JTS operation needs an analysis of why it is safe, fuzzing, a planet run
  with no invalid polygons (ask a maintainer if you can't do one), and a fallback to JTS on any uncertainty.
- **Output changes:** call out every intentional one in the PR description.

## Performance

- **Profile before optimizing.** Start with the log, which shows time and CPU per stage and how busy each step was. Then
  use async-profiler, with `event=ctimer` on Linux because `itimer` skews samples when many threads are busy.
- **Pick a realistic input.** Tiny extracts mostly measure JVM warm-up, and the planet can have different bottlenecks.
- **Benchmark the changed code on its own** when it is a small share of a full run (see `planetiler-benchmarks`).
- **Include before / after numbers** in the PR for every performance change. Alternate several runs of the old and new
  version, and compare CPU time as well as wall time.
- **Check the output** with `CompareArchives`, since build info in the metadata makes archives from different builds
  differ.

## Tests

- **Failing test first:** for a bug fix, write a test that fails without the fix.
- **Deterministic:** no randomness in the default suite. Fuzzers are `main` classes in `planetiler-fuzz` that run from
  an IDE with no JVM arguments or downloads, and what they find becomes an explicit unit test.
- **Through the interface:** when replacing an implementation, keep its existing tests. When several implementations
  stay, share a base test class (see `AppendStoreTest`).
- **End to end:** cover new user-facing features in `PlanetilerTests`.
- **Placement:** add new tests next to related ones or at the bottom of the class.
- **Exceptions:** `assertThrows` wraps only the call under test, with setup done before it. Don't declare `throws` for
  exceptions that a method can't throw.
- **Logging:** don't test log output. If a message is complex enough to test, build it in a method that returns a string
  and test that method.
- **Profiles:** write them as lambdas: `.setProfile((SourceFeature source, FeatureCollector features) -> { ... })`.
- **Imports:** no wildcard class imports, and wildcard static imports only for 5 or more names from one class.

## Dependencies and licensing

- **New dependencies:** stop and ask before adding one, and show its measured benefit. Prefer pure Java, and never
  require users to install a native library. List it in `NOTICE.md` and in the `README.md` acknowledgements.
- **Adapted code:** only from permissive licenses (MIT, Apache 2.0, BSD). Credit it in a file-level comment that says
  what changed, and in `NOTICE.md`.
- **Never copy, translate or closely follow GPL, LGPL or AGPL code.** Check a project's license before reading its
  source for something to port.

## Pull requests

- **One concern per PR.** Leave out unrelated refactoring, renames and formatting.
- **Short description:** the problem, then how the PR solves it. Don't list files or walk through the diff.
- **Proof of performance gains:** include before / after numbers, the input and the machine. Say what got slower or uses
  more memory, if anything.
- **Human review:** the person submitting the PR must have reviewed and understood all of it. Name the AI tools used, as
  [CONTRIBUTING.md](CONTRIBUTING.md#ai-assisted-contributions) asks.

