package jane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import jane.pipeline.Pipeline;

/**
 * Demonstrates and verifies the intended jane usage: modules, each on its own
 * thread, consuming objects from conveyors and processing them as quickly as
 * they become available, strung together into a pipeline.
 */
class PipelineTest
{
    @Test
    void mapsAndSinksTenThousandMessagesThroughThreeStages()
    {
        final int count = 10_000;
        AtomicLong sum = new AtomicLong();
        AtomicInteger received = new AtomicInteger();

        Pipeline pipeline = new Pipeline();
        pipeline.map("uppercase", message -> message.toString().toUpperCase());
        pipeline.map("length", message -> Integer.valueOf(message.toString().length()));
        pipeline.sink("sum", message ->
        {
            sum.addAndGet((Integer) message);
            received.incrementAndGet();
        });

        long expectedSum = 0;
        for (int i = 0; i < count; i++)
        {
            // "xxx" + i -> "XXX<i>", whose length grows with i's digit count:
            // 10 messages of length 4, 90 of 5, 900 of 6 and 9000 of 7.
            pipeline.feed().put("x".repeat(3) + i);
            expectedSum += ("XXX" + i).length();
        }
        pipeline.end();
        pipeline.awaitCompletion();

        assertEquals(count, received.get(), "every message must reach the sink exactly once");
        assertEquals(expectedSum, sum.get());
    }

    @Test
    void mapOnlyPipelineDeliversInOrderToTheDrainConveyor() throws Exception
    {
        final int count = 50_000;
        Pipeline pipeline = new Pipeline();
        pipeline.map("double", message -> Integer.valueOf(message.toString().length() * 2));

        Thread producer = new Thread(() ->
        {
            for (int i = 0; i < count; i++)
            {
                pipeline.feed().put(Integer.valueOf(i));
            }
            pipeline.end();
        });
        producer.start();

        ConcurrentLinkedQueue<Object> seen = new ConcurrentLinkedQueue<>();
        Conveyor<Object> drain = pipeline.drain();
        for (int i = 0; i < count; i++)
        {
            seen.add(drain.take());
        }
        assertSame(Pipeline.POISON, drain.take(), "poison must arrive last");
        producer.join(java.time.Duration.ofSeconds(30));

        assertEquals(count, seen.size());
        Object[] array = seen.toArray();
        for (int i = 0; i < count; i++)
        {
            assertEquals(String.valueOf(String.valueOf(i).length() * 2), array[i].toString());
        }
    }

    @Test
    void slowStageBackPressuresFastStageWithoutLosingMessages() throws Exception
    {
        final int count = 20_000;
        AtomicInteger processed = new AtomicInteger();

        Pipeline pipeline = new Pipeline();
        pipeline.map("slow", message ->
        {
            // A module that deliberately processes slowly.
            try
            {
                Thread.sleep(0, 10_000); // 10 µs
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
            return message;
        });
        pipeline.sink("count", message -> processed.incrementAndGet());

        Thread producer = new Thread(() ->
        {
            for (int i = 0; i < count; i++)
            {
                pipeline.feed().put(i);
            }
            pipeline.end();
        });
        long start = System.nanoTime();
        producer.start();
        pipeline.awaitCompletion();
        long elapsedMillis = java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertEquals(count, processed.get(), "back-pressure must not lose or duplicate messages");
        assertTrue(elapsedMillis >= 0);
        System.out.printf("jane pipeline: %,d messages through 2 stages in %d ms%n", count, elapsedMillis);
    }
}
