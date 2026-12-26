package jane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

/**
 * Concurrency stress tests: verify ordering, completeness and rough
 * throughput of the lock-free hand-off between a producer and a consumer
 * thread.
 */
class ConveyorStressTest
{
    @Test
    void transfersOneMillionMessagesInOrderWithNoLoss() throws Exception
    {
        final int count = 1_000_000;
        Conveyor<Long> conveyor = new Conveyor<>();

        AtomicLong received = new AtomicLong();
        AtomicLong outOfOrder = new AtomicLong();
        AtomicLong expected = new AtomicLong();

        Thread producer = new Thread(() ->
        {
            for (long i = 0; i < count; i++)
            {
                conveyor.put(i);
            }
        }, "stress-producer");

        Thread consumer = new Thread(() ->
        {
            Long previous = -1L;
            long n = 0;
            while (n < count)
            {
                long value = conveyor.take();
                if (value != expected.get())
                {
                    outOfOrder.incrementAndGet();
                }
                expected.incrementAndGet();
                previous = value;
                n++;
            }
            received.set(previous + 1);
        }, "stress-consumer");

        long start = System.nanoTime();
        producer.start();
        consumer.start();
        producer.join(60_000);
        consumer.join(60_000);
        long elapsedNanos = System.nanoTime() - start;

        assertEquals(0, outOfOrder.get(), "messages must arrive strictly in order");
        assertEquals(count, received.get(), "no message may be lost or duplicated");
        assertTrue(conveyor.isEmpty());

        double seconds = elapsedNanos / 1_000_000_000.0;
        double opsPerSecond = count / seconds;
        System.out.printf("jane stress: %,d round trips in %.3f s (%,.0f msg/s)%n", count, seconds, opsPerSecond);
    }

    @Test
    void backPressureKeepsTheBufferBoundedUnderFastProducerSlowConsumer() throws Exception
    {
        final int count = 200_000;
        Conveyor<Integer> conveyor = new Conveyor<>(16); // deliberately tiny
        AtomicLong seen = new AtomicLong();
        AtomicLong maxSeen = new AtomicLong();

        Thread producer = new Thread(() ->
        {
            for (int i = 0; i < count; i++)
            {
                conveyor.put(i);
                int current = conveyor.size();
                long observed;
                while (current > (observed = maxSeen.get()) && !maxSeen.compareAndSet(observed, current))
                {
                    current = conveyor.size();
                }
            }
        }, "backpressure-producer");

        Thread consumer = new Thread(() ->
        {
            long n = 0;
            while (n < count)
            {
                conveyor.take();
                n++;
            }
            seen.set(n);
        }, "backpressure-consumer");

        producer.start();
        consumer.start();
        producer.join(60_000);
        consumer.join(60_000);

        assertEquals(count, seen.get());
        assertTrue(maxSeen.get() <= 16, "buffered size must never exceed capacity, saw " + maxSeen.get());
    }

    @Test
    void pingPongLatencyIsReasonable() throws Exception
    {
        final int pingPongs = 100_000;
        Conveyor<Long> up = new Conveyor<>();
        Conveyor<Long> down = new Conveyor<>();

        AtomicLong latencyNanos = new AtomicLong();

        Thread pinger = new Thread(() ->
        {
            for (int i = 0; i < pingPongs; i++)
            {
                long sent = System.nanoTime();
                up.put(sent);
                long echoed = down.take();
                latencyNanos.addAndGet(System.nanoTime() - echoed);
            }
        }, "pinger");

        Thread ponger = new Thread(() ->
        {
            for (int i = 0; i < pingPongs; i++)
            {
                down.put(up.take());
            }
        }, "ponger");

        long start = System.nanoTime();
        pinger.start();
        ponger.start();
        pinger.join(60_000);
        ponger.join(60_000);
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        double averageMicros = latencyNanos.get() / (double) pingPongs / 1_000.0;
        System.out.printf("jane ping-pong: %,d round trips in %d ms (avg hand-off %.2f µs each way)%n", pingPongs,
                elapsedMillis, averageMicros);
        assertTrue(averageMicros < 1_000.0, "average hand-off latency should be well under a millisecond");
    }
}
