# jane

Lock-free, high-throughput, low-latency inter-thread messaging for Java.

`jane` provides exactly one core type, `jane.Conveyor`: a bounded,
single-producer / single-consumer message channel. Applications compose
modules (each running on its own thread) by connecting conveyors between
them, forming a pipeline for modular data processing.

- **No locks.** The producer and consumer each own a padded, monotonically
  increasing cursor; publishing a message is one volatile write. Blocked
  threads spin briefly, then park (`LockSupport`), so idle pipelines burn no
  CPU while hot pipelines stay in cache.
- **Bounded with back-pressure.** A fast producer cannot overrun a slow
  consumer; `put` blocks while the channel is full.
- **Ordering.** Messages are delivered strictly in production order.
- **Zero dependencies.** Pure `java.base`.

## Usage

```java
Conveyor<Object> conveyor = new Conveyor<>();          // or new Conveyor<>(capacity)

// producer thread                      // consumer thread (a "module")
conveyor.put(payload);                   Object message = conveyor.take();
```

The payload type is unconstrained (`Conveyor<Object>` when payloads vary).
`null` is rejected; use an application-level sentinel (a "poison pill") to
signal end-of-stream.

### Pipeline pattern

Each module is a thread that consumes from its input conveyor as quickly as
messages become available, performs some processing, and produces to an output
conveyor:

```
module A ── Conveyor ──▶ module B ── Conveyor ──▶ module C
```

See `src/test/java/jane/pipeline/Pipeline.java` for a small test helper that
wires stages together, and `src/test/java/jane/examples/PipelineDemo.java`
for a runnable end-to-end example.

## API

| Method | Behaviour |
|---|---|
| `put(T)` | Publish; blocks (spin-then-park) while full. |
| `tryPut(T)` | Publish without blocking; `false` if full. |
| `take()` | Consume; blocks until a message is available. |
| `tryTake()` | Consume without blocking; `null` if empty. |
| `size()` / `isEmpty()` | Buffered message count / emptiness. |
| `close()` | Unblock producers (`IllegalStateException`) and let consumers drain, after which `take()` throws `NoSuchElementException`. |

## Concurrency contract

Exactly **one producer thread** and **one consumer thread** per conveyor
(this is what allows the lock-free design). The non-blocking `tryPut` /
`tryTake` may be used from any thread, but concurrent use with the blocking
API voids the guarantees.

## Measuring throughput

`jane.bench.ThroughputBenchmark` measures the throughput of the conveyor on
the current hardware. It runs as part of the build:

```
gradle bench                              # 5,000,000 messages per round, 3 rounds
gradle bench -PbenchCount=20000000        # messages per round
gradle bench -PbenchRounds=5               # timed rounds per scenario
```

Scenarios:

| Scenario | What it measures |
|---|---|
| `point-to-point` | Producer→consumer throughput across a sweep of ring-buffer capacities (16 … 256Ki slots), with boxed `Long` payloads. |
| `reused-payload hand-off` | The same pre-allocated payload shuttled back and forth, isolating pure hand-off cost from payload allocation / GC pressure. |
| `ping-pong latency` | Round-trip time between threads parked against each other (one-way hand-off latency is half of it). |
| `pipeline` | End-to-end throughput of a chain of 1, 2, 4 and 8 identity module stages joined by conveyors, showing how throughput scales with hops. |

Each scenario is integrity-checked (the consumer must observe exactly the
number of messages produced) and the best of the timed rounds is reported.
A conservative subset also runs inside `gradle test`
(`jane.bench.ThroughputBenchSanityTest`) so gross throughput regressions
fail the build.

Sample output on a 16-core Windows 11 machine (Java 25):

```
scenario               parameters                messages  best time        throughput      per msg
point-to-point        capacity=16                 5,000,000    1.088 s       4,597,689 msg/s     217.5 ns
point-to-point        capacity=1Ki                5,000,000    1.039 s       4,812,657 msg/s     207.8 ns
point-to-point        capacity=16Ki               5,000,000    1.040 s       4,805,965 msg/s     208.1 ns
point-to-point        capacity=256Ki              5,000,000    1.039 s       4,812,400 msg/s     207.8 ns
reused-payload hand-off capacity=1Ki              5,000,000    1.032 s       4,846,510 msg/s     206.3 ns
ping-pong latency     capacity=1Ki                5,000,000    3.036 s       1,647,062 msg/s     607.1 ns
pipeline               stages=1, capacity=1Ki      5,000,000    1.037 s       4,822,408 msg/s     207.4 ns
pipeline               stages=2, capacity=1Ki      5,000,000    2.491 s       2,007,171 msg/s     498.2 ns
pipeline               stages=4, capacity=1Ki      5,000,000    2.263 s       2,209,133 msg/s     452.7 ns
pipeline               stages=8, capacity=1Ki      5,000,000    2.399 s       2,084,589 msg/s     479.7 ns
```

## Building

Requires a JDK 25 toolchain (Gradle toolchain support will locate or download
it):

```
gradle build      # compile + test
gradle test       # run the JUnit 5 tests
```
