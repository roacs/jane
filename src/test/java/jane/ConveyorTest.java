package jane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

/**
 * Functional tests for {@link Conveyor}.
 */
class ConveyorTest
{
    @Test
    void deliversMessagesInFifoOrderSingleThreaded()
    {
        // put() blocks (and parks) when the channel is full, so a purely
        // single-threaded test must use a capacity that holds every message;
        // a capacity of 4 with 100 puts would deadlock the test thread.
        Conveyor<String> conveyor = new Conveyor<>(128);
        for (int i = 0; i < 100; i++)
        {
            conveyor.put("message-" + i);
        }
        assertEquals(100, conveyor.size());
        for (int i = 0; i < 100; i++)
        {
            assertEquals("message-" + i, conveyor.take());
        }
        assertTrue(conveyor.isEmpty());
    }

    @Test
    void wrapsAroundTheRingBufferManyTimes()
    {
        Conveyor<Integer> conveyor = new Conveyor<>(2);
        assertEquals(2, conveyor.capacity(), "capacity must be a power of two");
        for (int round = 0; round < 1000; round++)
        {
            for (int i = 0; i < 10; i++)
            {
                conveyor.put(round * 10 + i);
                assertEquals(round * 10 + i, conveyor.take());
            }
        }
    }

    @Test
    void tryPutRejectsWhenFullAndTryTakeReturnsNullWhenEmpty()
    {
        Conveyor<Integer> conveyor = new Conveyor<>(4);
        assertNull(conveyor.tryTake(), "empty conveyor must yield null from tryTake");
        assertTrue(conveyor.isEmpty());

        assertTrue(conveyor.tryPut(1));
        assertTrue(conveyor.tryPut(2));
        assertTrue(conveyor.tryPut(3));
        assertTrue(conveyor.tryPut(4));
        assertFalse(conveyor.tryPut(5), "full conveyor must reject tryPut");

        assertEquals(1, conveyor.tryTake());
        assertEquals(3, conveyor.size(), "one message was removed, so three remain");
        assertTrue(conveyor.tryPut(5), "one slot freed by tryTake must accept a new message");
        assertEquals(2, conveyor.tryTake());
        assertEquals(3, conveyor.tryTake());
        assertEquals(4, conveyor.tryTake());
        assertEquals(5, conveyor.tryTake());
        assertTrue(conveyor.isEmpty());
        assertNull(conveyor.tryTake());
    }

    @Test
    void rejectsNullMessages()
    {
        Conveyor<Object> conveyor = new Conveyor<>();
        assertThrows(NullPointerException.class, () -> conveyor.put(null));
        assertThrows(NullPointerException.class, () -> conveyor.tryPut(null));
    }

    @Test
    void rejectsInvalidCapacity()
    {
        assertThrows(IllegalArgumentException.class, () -> new Conveyor<Object>(0));
        assertThrows(IllegalArgumentException.class, () -> new Conveyor<Integer>(-5));
    }

    @Test
    void roundsCapacityUpToAPowerOfTwo()
    {
        assertEquals(2, new Conveyor<Integer>(1).capacity());
        assertEquals(2, new Conveyor<Integer>(2).capacity());
        assertEquals(8, new Conveyor<Integer>(5).capacity());
        assertEquals(1024, new Conveyor<Integer>(1000).capacity());
    }

    @Test
    void takeBlocksUntilAProducerSuppliesAMessage() throws Exception
    {
        Conveyor<String> conveyor = new Conveyor<>();
        AtomicReference<String> received = new AtomicReference<>();
        CountDownLatch consumerStarted = new CountDownLatch(1);
        Thread consumer = new Thread(() ->
        {
            consumerStarted.countDown();
            received.set(conveyor.take());
        });
        consumer.start();
        assertTrue(consumerStarted.await(5, TimeUnit.SECONDS));

        Thread.sleep(50); // make sure the consumer is genuinely waiting
        conveyor.put("late");
        consumer.join(5_000);
        assertEquals("late", received.get());
    }

    @Test
    void putBlocksWhileFullAndResumesAfterTheConsumerDrains() throws Exception
    {
        Conveyor<Integer> conveyor = new Conveyor<>(2);
        conveyor.put(1);
        conveyor.put(2);

        AtomicBoolean producerBlocked = new AtomicBoolean(false);
        AtomicBoolean done = new AtomicBoolean(false);
        CountDownLatch producerStarted = new CountDownLatch(1);
        Thread producer = new Thread(() ->
        {
            producerStarted.countDown();
            producerBlocked.set(true);
            conveyor.put(3); // must block: channel is full
            done.set(true);
        });
        producer.start();
        assertTrue(producerStarted.await(5, TimeUnit.SECONDS));

        Thread.sleep(50);
        assertFalse(done.get(), "put must block while the conveyor is full");

        assertEquals(1, conveyor.take());
        producer.join(5_000);
        assertTrue(done.get(), "put must unblock once the consumer drains");
        assertEquals(2, conveyor.take());
        assertEquals(3, conveyor.take());
    }

    @Test
    void closedConveyorDrainsThenThrowsNoSuchElement()
    {
        Conveyor<String> conveyor = new Conveyor<>();
        conveyor.put("a");
        conveyor.put("b");
        conveyor.close();
        assertTrue(conveyor.isClosed());

        assertEquals("a", conveyor.take());
        assertEquals("b", conveyor.take());
        assertThrows(NoSuchElementException.class, () -> conveyor.take());
        assertThrows(IllegalStateException.class, () -> conveyor.put("c"));
        assertThrows(IllegalStateException.class, () -> conveyor.tryPut("c"));
    }

    @Test
    void closeUnblocksAThreadBlockedInPut() throws Exception
    {
        Conveyor<Integer> conveyor = new Conveyor<>(2);
        conveyor.put(1);
        conveyor.put(2);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch producerFinished = new CountDownLatch(1);
        Thread producer = new Thread(() ->
        {
            try
            {
                conveyor.put(3);
                failure.set(new IllegalStateException("put should have thrown"));
            }
            catch (IllegalStateException expected)
            {
                // good
            }
            finally
            {
                producerFinished.countDown();
            }
        });
        producer.start();
        Thread.sleep(50);
        conveyor.close();
        producer.join(5_000);
        assertEquals(0, producerFinished.getCount());
        assertNull(failure.get());
    }

    @Test
    void supportsPlainObjectPayloads()
    {
        // The element type is unconstrained: mixed payloads via Conveyor<Object>.
        Conveyor<Object> conveyor = new Conveyor<>();
        String s = "text";
        Integer i = 42;
        int[] array = new int[3];
        Object identity = new Object();

        conveyor.put(s);
        conveyor.put(i);
        conveyor.put(array);
        conveyor.put(identity);

        assertSame(s, conveyor.take());
        assertSame(i, conveyor.take());
        assertSame(array, conveyor.take());
        assertSame(identity, conveyor.take());
    }

    @Test
    void mixedPayloadTypesSurviveCrossThreadTransfer() throws Exception
    {
        final int count = 10_000;
        Conveyor<Object> conveyor = new Conveyor<>();
        List<Object> received = new ArrayList<>();

        Thread producer = new Thread(() ->
        {
            for (int i = 0; i < count; i++)
            {
                if (i % 3 == 0)
                {
                    conveyor.put(Integer.valueOf(i));
                }
                else if (i % 3 == 1)
                {
                    conveyor.put("string-" + i);
                }
                else
                {
                    conveyor.put(new Object());
                }
            }
        });
        Thread consumer = new Thread(() ->
        {
            for (int i = 0; i < count; i++)
            {
                received.add(conveyor.take());
            }
        });
        producer.start();
        consumer.start();
        producer.join(30_000);
        consumer.join(30_000);

        assertEquals(count, received.size());
    }
}
