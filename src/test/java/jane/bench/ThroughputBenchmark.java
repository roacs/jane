package jane.bench;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicLong;

import jane.Conveyor;
import jane.WaitStrategy;

/**
 * Measures the throughput of {@link Conveyor} on the current hardware, under
 * each {@link WaitStrategy}.
 *
 * <p>
 * The application runs four scenario families, each over several rounds
 * (best-of wins, since a benchmark should report what the hardware can
 * achieve, not what it occasionally fails to). Every scenario is run once per
 * strategy, and the results are listed together so they can be compared:
 *
 * <ul>
 * <li><b>point-to-point</b>: one producer thread {@code put}s {@code count}
 * boxed {@code Long}s, one consumer thread {@code take}s them. Run across a
 * sweep of ring-buffer capacities to show how back-pressure and cache
 * behaviour scale with the buffer.</li>
 * <li><b>reused payload</b>: the same pre-allocated payload object is handed
 * producer&rarr;consumer forever, so no payload allocation happens at all
 * and the numbers reflect pure hand-off cost through the lock-free cursors.</li>
 * <li><b>ping-pong</b>: hand-off latency, measured as the round-trip time of
 * one message bounced between two threads. The number of round trips is
 * capped at {@link #MAX_ROUND_TRIPS}, because each one may involve parking
 * and waking a thread.</li>
 * <li><b>pipeline</b>: a chain of {@code stages} module threads joined by
 * conveyors, each forwarding every message unchanged, measured end-to-end
 * to show how throughput degrades (or does not) as hops are added.</li>
 * </ul>
 *
 * <p>
 * Run with:
 *
 * <pre>
 * gradle bench                            # defaults
 * gradle bench -PbenchCount=10000000       # messages per scenario
 * gradle bench -PbenchRounds=5              # rounds per scenario
 * </pre>
 *
 * <p>
 * The program arguments are {@code [count [rounds [strategies]]]}, where
 * {@code strategies} is a comma-separated list such as {@code
 * balanced,low_cpu}. All strategies are run if it is omitted. CPU use is not
 * measured.
 *
 * <p>
 * Every round is integrity-checked: the consumer must observe exactly the
 * number of messages that were produced, so a throughput figure can never be
 * reported for a run that silently lost messages.
 */
public final class ThroughputBenchmark
{
    /** Default number of messages per scenario round. */
    public static final long DEFAULT_COUNT = 5_000_000L;

    /** Default number of timed rounds per scenario; the best round wins. */
    public static final int DEFAULT_ROUNDS = 3;

    /** Upper limit on round trips per ping-pong round. */
    public static final long MAX_ROUND_TRIPS = 200_000L;

    /** Messages per strategy in the untimed warm-up. */
    private static final long WARMUP_COUNT = 1_000_000L;

    /** Ring-buffer capacities swept by the point-to-point scenario. */
    private static final int[] CAPACITIES =
    {
            16, 1024, 16_384, 262_144
    };

    /** Pipeline depths swept by the pipeline scenario. */
    private static final int[] PIPELINE_DEPTHS =
    {
            1, 2, 4, 8
    };

    private ThroughputBenchmark()
    {
    }

    public static void main(String[] args) throws InterruptedException
    {
        long count = args.length > 0 ? Long.parseLong(args[0]) : DEFAULT_COUNT;
        int rounds = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_ROUNDS;
        List<WaitStrategy> strategies = args.length > 2 ? parseStrategies(args[2]) : List.of(WaitStrategy.values());

        printEnvironment();
        System.out.printf("count=%,d messages per round, rounds=%d (best round wins), strategies=%s%n", count, rounds, strategies);

        // Exercise every strategy before timing any of them, so that the one
        // listed first is not measured on colder code than the rest.
        for (WaitStrategy strategy : strategies)
        {
            runPointToPointRound(Math.min(count, WARMUP_COUNT), Conveyor.DEFAULT_CAPACITY, strategy);
            runPingPongRound(Math.min(count, WARMUP_COUNT / 20), strategy);
        }

        System.out.printf("%n%-24s %-22s %-16s %10s %10s %16s %11s%n", "scenario", "parameters", "strategy", "messages", "best time", "msg/s", "per msg");

        for (int capacity : CAPACITIES)
        {
            for (WaitStrategy strategy : strategies)
            {
                System.out.println(pointToPoint(count, capacity, rounds, strategy));
            }
        }
        for (WaitStrategy strategy : strategies)
        {
            System.out.println(reusedPayloadHandOff(count, Conveyor.DEFAULT_CAPACITY, rounds, strategy));
        }
        for (WaitStrategy strategy : strategies)
        {
            System.out.println(pingPong(count, rounds, strategy));
        }
        for (int depth : PIPELINE_DEPTHS)
        {
            for (WaitStrategy strategy : strategies)
            {
                System.out.println(pipeline(count, depth, Conveyor.DEFAULT_CAPACITY, rounds, strategy));
            }
        }

        System.out.println();
        System.out.println("\"per msg\" = nanoseconds of wall time per message (for ping-pong, per round trip).");
    }

    /**
     * One producer thread sends {@code count} boxed {@code Long}s to one
     * consumer thread through a conveyor of the given requested capacity.
     *
     * @param count
     *            messages per round
     * @param capacity
     *            requested ring-buffer capacity (rounded up to a power of two
     *            by the conveyor)
     * @param rounds
     *            number of timed rounds; the fastest wins
     * @param strategy
     *            wait strategy of the conveyor
     * @return the measurement summary
     * @throws InterruptedException
     *             if the measuring thread is interrupted
     */
    public static Row pointToPoint(long count, int capacity, int rounds, WaitStrategy strategy) throws InterruptedException
    {
        return measure("point-to-point", "capacity=" + formatCapacity(capacity), strategy, count, rounds, () -> runPointToPointRound(count, capacity, strategy));
    }

    /**
     * Same hand-off as {@link #pointToPoint} but the payload is one
     * pre-allocated object that is never reallocated, isolating the cost of
     * the lock-free hand-off itself from any payload allocation or GC
     * pressure.
     *
     * @param count
     *            messages per round
     * @param capacity
     *            requested ring-buffer capacity
     * @param rounds
     *            number of timed rounds; the fastest wins
     * @param strategy
     *            wait strategy of the conveyor
     * @return the measurement summary
     * @throws InterruptedException
     *             if the measuring thread is interrupted
     */
    public static Row reusedPayloadHandOff(long count, int capacity, int rounds, WaitStrategy strategy) throws InterruptedException
    {
        return measure("reused-payload hand-off", "capacity=" + formatCapacity(capacity), strategy, count, rounds, () -> runReusedPayloadRound(count, capacity, strategy));
    }

    /**
     * Measures hand-off latency as an average round-trip time: a producer puts
     * a message and a consumer echoes it straight back.
     *
     * @param count
     *            round trips per round, capped at {@link #MAX_ROUND_TRIPS}
     * @param rounds
     *            number of timed rounds; the fastest wins
     * @param strategy
     *            wait strategy of both conveyors
     * @return the measurement summary; {@code messages} is the number of
     *         round trips
     * @throws InterruptedException
     *             if the measuring thread is interrupted
     */
    public static Row pingPong(long count, int rounds, WaitStrategy strategy) throws InterruptedException
    {
        long trips = Math.min(count, MAX_ROUND_TRIPS);
        return measure("ping-pong round trip", "capacity=" + formatCapacity(Conveyor.DEFAULT_CAPACITY), strategy, trips, rounds, () -> runPingPongRound(trips, strategy));
    }

    /**
     * Measures end-to-end throughput of a pipeline of {@code stages} module
     * threads joined by conveyors, each forwarding every message unchanged.
     *
     * @param count
     *            messages per round
     * @param stages
     *            number of pipeline stages (conveyor hops)
     * @param capacity
     *            requested capacity of every conveyor in the chain
     * @param rounds
     *            number of timed rounds; the fastest wins
     * @param strategy
     *            wait strategy of every conveyor in the chain
     * @return the measurement summary
     * @throws InterruptedException
     *             if the measuring thread is interrupted
     */
    public static Row pipeline(long count, int stages, int capacity, int rounds, WaitStrategy strategy) throws InterruptedException
    {
        return measure("pipeline", "stages=" + stages + ", cap=" + formatCapacity(capacity), strategy, count, rounds, () -> runPipelineRound(count, stages, capacity, strategy));
    }

    // ------------------------------------------------------------------
    // Round implementations. Each returns the elapsed nanoseconds of one
    // verified round.
    // ------------------------------------------------------------------

    private static long runPointToPointRound(long count, int capacity, WaitStrategy strategy) throws InterruptedException
    {
        Conveyor<Long> conveyor = new Conveyor<>(capacity, strategy);
        AtomicLong received = new AtomicLong();

        Thread producer = new Thread(() ->
        {
            for (long i = 0; i < count; i++)
            {
                conveyor.put(i);
            }
        }, "bench-producer");

        Thread consumer = new Thread(() ->
        {
            long n = 0;
            while (n < count)
            {
                conveyor.take();
                n++;
            }
            received.set(n);
        }, "bench-consumer");

        long elapsedNanos = runTimed(producer, consumer);
        assertEquals(count, received.get(), "point-to-point round");
        return elapsedNanos;
    }

    private static long runReusedPayloadRound(long count, int capacity, WaitStrategy strategy) throws InterruptedException
    {
        Conveyor<Object> conveyor = new Conveyor<>(capacity, strategy);
        final Object[] payload = new Object[1];
        payload[0] = new byte[64]; // ownership is handed off, so one shared object is safe
        AtomicLong received = new AtomicLong();

        Thread producer = new Thread(() ->
        {
            for (long i = 0; i < count; i++)
            {
                conveyor.put(payload[0]);
            }
        }, "bench-producer");

        Thread consumer = new Thread(() ->
        {
            long n = 0;
            while (n < count)
            {
                conveyor.take();
                n++;
            }
            received.set(n);
        }, "bench-consumer");

        long elapsedNanos = runTimed(producer, consumer);
        assertEquals(count, received.get(), "reused-payload round");
        return elapsedNanos;
    }

    private static long runPingPongRound(long count, WaitStrategy strategy) throws InterruptedException
    {
        Conveyor<Long> up = new Conveyor<>(strategy);
        Conveyor<Long> down = new Conveyor<>(strategy);
        AtomicLong roundTrips = new AtomicLong();

        Thread pinger = new Thread(() ->
        {
            long n = 0;
            while (n < count)
            {
                up.put(n);
                down.take();
                n++;
            }
            roundTrips.set(n);
        }, "bench-pinger");

        Thread ponger = new Thread(() ->
        {
            long n = 0;
            while (n < count)
            {
                down.put(up.take());
                n++;
            }
        }, "bench-ponger");

        long elapsedNanos = runTimed(pinger, ponger);
        assertEquals(count, roundTrips.get(), "ping-pong round");
        return elapsedNanos;
    }

    private static long runPipelineRound(long count, int stages, int capacity, WaitStrategy strategy) throws InterruptedException
    {
        // stages stage-threads joined by stages conveyors; every stage is an
        // identity module that simply forwards what it receives.
        List<Conveyor<Object>> chain = new ArrayList<>();
        for (int i = 0; i < stages; i++)
        {
            chain.add(new Conveyor<>(capacity, strategy));
        }

        List<Thread> modules = new ArrayList<>();
        List<AtomicLong> counters = new ArrayList<>();
        for (int i = 0; i < stages; i++)
        {
            Conveyor<Object> input = chain.get(i);
            Conveyor<Object> output = (i + 1 < stages) ? chain.get(i + 1) : null;
            AtomicLong counter = new AtomicLong();
            counters.add(counter);
            modules.add(new Thread(() ->
            {
                long n = 0;
                while (n < count)
                {
                    Object message = input.take();
                    if (output != null)
                    {
                        output.put(message);
                    }
                    n++;
                }
                counter.set(n);
            }, "bench-stage-" + i));
        }

        Thread producer = new Thread(() ->
        {
            for (long i = 0; i < count; i++)
            {
                chain.get(0).put("msg");
            }
        }, "bench-producer");

        long start = System.nanoTime();
        producer.start();
        for (Thread module : modules)
        {
            module.start();
        }
        producer.join();
        for (Thread module : modules)
        {
            module.join();
        }
        long elapsedNanos = System.nanoTime() - start;

        for (AtomicLong counter : counters)
        {
            assertEquals(count, counter.get(), "pipeline round");
        }
        return elapsedNanos;
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private static List<WaitStrategy> parseStrategies(String list)
    {
        List<WaitStrategy> strategies = new ArrayList<>();
        for (String name : list.split(","))
        {
            strategies.add(WaitStrategy.valueOf(name.trim().toUpperCase(Locale.ROOT)));
        }
        return strategies;
    }

    /**
     * Runs the two threads concurrently, timing from first start to last
     * join.
     */
    private static long runTimed(Thread first, Thread second) throws InterruptedException
    {
        long start = System.nanoTime();
        first.start();
        second.start();
        first.join();
        second.join();
        return System.nanoTime() - start;
    }

    private static Row measure(String scenario, String parameters, WaitStrategy strategy, long count, int rounds, Round body) throws InterruptedException
    {
        long bestNanos = Long.MAX_VALUE;
        for (int round = 0; round < rounds; round++)
        {
            bestNanos = Math.min(bestNanos, body.run());
        }
        return new Row(scenario, parameters, strategy, count, bestNanos);
    }

    private static void assertEquals(long expected, long actual, String what)
    {
        if (expected != actual)
        {
            throw new IllegalStateException(what + " lost messages: expected " + expected + ", got " + actual);
        }
    }

    private static void printEnvironment()
    {
        Runtime runtime = Runtime.getRuntime();
        System.out.println("== jane conveyor throughput benchmark ==");
        System.out.println("java:     " + System.getProperty("java.version") + " (" + System.getProperty("java.vendor") + ")");
        System.out.println("os:       " + System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        System.out.println("cpus:     " + runtime.availableProcessors());
        System.out.println("heap max: " + (runtime.maxMemory() / (1024 * 1024)) + " MiB");
    }

    private static String formatCapacity(int capacity)
    {
        if (capacity >= 1024 * 1024)
        {
            return (capacity / (1024 * 1024)) + "Mi";
        }
        if (capacity >= 1024)
        {
            return (capacity / 1024) + "Ki";
        }
        return String.valueOf(capacity);
    }

    /**
     * One benchmark result: the best round of a scenario.
     *
     * @param scenario
     *            scenario name
     * @param parameters
     *            scenario parameters
     * @param strategy
     *            wait strategy used
     * @param messages
     *            messages moved in the best round
     * @param elapsedNanos
     *            wall time of the best round
     */
    public record Row(String scenario, String parameters, WaitStrategy strategy, long messages, long elapsedNanos)
    {
        @Override
        public String toString()
        {
            double seconds = elapsedNanos / 1_000_000_000.0;
            double throughput = messages / seconds;
            double nanosPerMessage = (double) elapsedNanos / messages;
            return String.format("%-24s %-22s %-16s %10d %8.3f s %,16.0f %8.1f ns", scenario, parameters, strategy, messages, seconds, throughput, nanosPerMessage);
        }
    }

    /**
     * A single timed round of a benchmark scenario.
     */
    @FunctionalInterface
    private interface Round
    {
        /**
         * Runs one round.
         *
         * @return the wall time of the round, in nanoseconds
         * @throws InterruptedException
         *             if the measuring thread is interrupted
         */
        long run() throws InterruptedException;
    }
}
