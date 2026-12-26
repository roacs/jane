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

## Building

Requires a JDK 25 toolchain (Gradle toolchain support will locate or download
it):

```
gradle build      # compile + test
gradle test       # run the JUnit 5 tests
```
