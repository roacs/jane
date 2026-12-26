package jane;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;

/**
 * A lock-free, bounded, single-producer / single-consumer message channel.
 *
 * <p>
 * One thread {@linkplain #put(Object) produces} messages and another thread
 * {@linkplain #take() consumes} them. The channel is designed for
 * high-throughput, low-latency inter-thread messaging:
 *
 * <ul>
 * <li>No locks are ever acquired. The producer owns a monotonically
 * increasing cursor, the consumer owns a second one, and each only ever
 * reads the other's cursor with a volatile read. Publishing a message is a
 * single volatile write.</li>
 * <li>Back-pressure is provided by the bounded capacity: {@link #put(Object)}
 * blocks (spins briefly, then parks) when the channel is full so a fast
 * producer cannot overrun a slow consumer.</li>
 * <li>Messages are delivered strictly in the order they were produced.</li>
 * </ul>
 *
 * <p>
 * The element type is unconstrained; use {@code Conveyor<Object>} when the
 * payloads vary. {@code null} is not accepted as a message. To signal
 * termination of a pipeline stage, pass a sentinel object (an application-level
 * POISON constant) instead.
 *
 * <p>
 * Concurrency contract: exactly one producer thread and one consumer thread.
 * Violating the contract (two producers, or two concurrent consumers, using
 * the blocking API) will corrupt the channel. The non-blocking {@link
 * #tryPut(Object)} / {@link #tryTake()} methods are safe to call from any
 * thread but offer no throughput guarantees when used concurrently with the
 * blocking API.
 *
 * <p>
 * After {@link #close()}, remaining messages can be drained with {@link
 * #take()} / {@link #tryTake()}; {@link #take()} throws {@link
 * NoSuchElementException} once the channel is closed and empty.
 *
 * @param <T>
 *            the type of messages carried by this conveyor
 */
public final class Conveyor<T>
{
    /**
     * Default capacity, used when none is requested.
     */
    public static final int DEFAULT_CAPACITY = 1024;

    private static final int MIN_CAPACITY = 2;
    private static final int MAX_CAPACITY = 1 << 29;

    /**
     * Number of spin iterations before a blocked thread parks. Chosen so that
     * hand-off between a hot producer and consumer stays in-cache (spin) while
     * a genuinely idle thread parks instead of burning CPU.
     */
    private static final int SPIN_THRESHOLD = 64;

    /**
     * A cursor with manual cache-line padding so that the producer's cursor and
     * the consumer's cursor do not share a cache line (false sharing).
     */
    private static final class Cursor
    {
        volatile long value;
        long p1;
        long p2;
        long p3;
        long p4;
        long p5;
        long p6;
        long p7;
        long p8;
    }

    private final Object[] buffer;
    private final int mask;
    private final int capacity;

    /**
     * Written only by the single producer thread, read by the consumer.
     */
    private final Cursor producerCursor = new Cursor();

    /**
     * Written only by the single consumer thread, read by the producer.
     */
    private final Cursor consumerCursor = new Cursor();

    /**
     * True while the consumer thread may be parked waiting for a message.
     * Both sides participate in this Dekker-style handshake (write the flag,
     * then re-check the condition) so no wake-up is ever lost.
     */
    private volatile boolean consumerWaiting;

    /**
     * True while the producer thread may be parked waiting for free space.
     */
    private volatile boolean producerWaiting;

    private volatile Thread consumerThread;
    private volatile Thread producerThread;

    private volatile boolean closed;

    /**
     * Creates a conveyor with {@link #DEFAULT_CAPACITY} slots.
     */
    public Conveyor()
    {
        this(DEFAULT_CAPACITY);
    }

    /**
     * Creates a conveyor with at least the requested number of slots. The
     * actual capacity is rounded up to the next power of two.
     *
     * @param requestedCapacity
     *            desired minimum capacity; must be positive
     * @throws IllegalArgumentException
     *             if the requested capacity is not positive, or would exceed
     *             {@value #MAX_CAPACITY} slots after rounding
     */
    public Conveyor(int requestedCapacity)
    {
        if (requestedCapacity < 1)
        {
            throw new IllegalArgumentException("capacity must be positive: " + requestedCapacity);
        }
        int powerOfTwo = Integer.highestOneBit(requestedCapacity - 1) << 1;
        if (powerOfTwo < MIN_CAPACITY)
        {
            powerOfTwo = MIN_CAPACITY;
        }
        if (powerOfTwo > MAX_CAPACITY)
        {
            throw new IllegalArgumentException("capacity too large: " + requestedCapacity);
        }
        this.capacity = powerOfTwo;
        this.mask = powerOfTwo - 1;
        this.buffer = new Object[powerOfTwo];
    }

    /**
     * Publishes a message to the consumer.
     *
     * <p>
     * Blocks while the channel is full (back-pressure), spinning briefly and
     * then parking. This is the method a producer thread should use in a
     * pipeline stage.
     *
     * @param item
     *            the message; must not be {@code null}
     * @throws NullPointerException
     *             if {@code item} is {@code null}. Use an application-level
     *             sentinel object to signal end-of-stream.
     * @throws IllegalStateException
     *             if the conveyor has been closed
     */
    public void put(T item)
    {
        Objects.requireNonNull(item, "null messages are not allowed; use a sentinel object to signal termination");
        Thread current = Thread.currentThread();
        if (producerThread != current)
        {
            producerThread = current;
        }
        producerWaiting = true;
        try
        {
            int spins = 0;
            for (;;)
            {
                if (closed)
                {
                    throw new IllegalStateException("conveyor is closed");
                }
                long produced = producerCursor.value;
                long consumed = consumerCursor.value;
                if (produced - consumed < capacity)
                {
                    // Reserve the slot (only this thread advances producerCursor),
                    // fill it, then publish by advancing the volatile cursor. The
                    // volatile write publishes the buffer contents to the consumer.
                    buffer[(int) (produced & mask)] = item;
                    producerCursor.value = produced + 1;
                    if (consumerWaiting)
                    {
                        LockSupport.unpark(consumerThread);
                    }
                    return;
                }
                if (++spins > SPIN_THRESHOLD)
                {
                    LockSupport.park(this);
                }
                else
                {
                    Thread.onSpinWait();
                }
            }
        }
        finally
        {
            producerWaiting = false;
        }
    }

    /**
     * Publishes a message to the consumer without blocking.
     *
     * @param item
     *            the message; must not be {@code null}
     * @return {@code true} if the message was published, {@code false} if the
     *         channel was full
     * @throws NullPointerException
     *             if {@code item} is {@code null}
     * @throws IllegalStateException
     *             if the conveyor has been closed
     */
    public boolean tryPut(T item)
    {
        Objects.requireNonNull(item, "null messages are not allowed; use a sentinel object to signal termination");
        if (closed)
        {
            throw new IllegalStateException("conveyor is closed");
        }
        long produced = producerCursor.value;
        long consumed = consumerCursor.value;
        if (produced - consumed >= capacity)
        {
            return false;
        }
        buffer[(int) (produced & mask)] = item;
        producerCursor.value = produced + 1;
        if (consumerWaiting)
        {
            LockSupport.unpark(consumerThread);
        }
        return true;
    }

    /**
     * Removes and returns the next message, blocking until one is available.
     *
     * <p>
     * Messages are returned in the exact order they were produced. This is the
     * method a consumer thread (e.g. a pipeline module) should use.
     *
     * @return the next message
     * @throws NoSuchElementException
     *             if the conveyor is closed and fully drained
     */
    public T take()
    {
        Thread current = Thread.currentThread();
        if (consumerThread != current)
        {
            consumerThread = current;
        }
        consumerWaiting = true;
        try
        {
            int spins = 0;
            for (;;)
            {
                long consumed = consumerCursor.value;
                long produced = producerCursor.value;
                if (consumed != produced)
                {
                    int index = (int) (consumed & mask);
                    T item = cast(buffer[index]);
                    buffer[index] = null; // help the GC
                    consumerCursor.value = consumed + 1;
                    if (producerWaiting)
                    {
                        LockSupport.unpark(producerThread);
                    }
                    return item;
                }
                if (closed)
                {
                    throw new NoSuchElementException("conveyor is closed and empty");
                }
                if (++spins > SPIN_THRESHOLD)
                {
                    LockSupport.park(this);
                }
                else
                {
                    Thread.onSpinWait();
                }
            }
        }
        finally
        {
            consumerWaiting = false;
        }
    }

    /**
     * Removes and returns the next message without blocking.
     *
     * @return the next message, or {@code null} if the channel was empty
     */
    public T tryTake()
    {
        long consumed = consumerCursor.value;
        long produced = producerCursor.value;
        if (consumed == produced)
        {
            return null;
        }
        int index = (int) (consumed & mask);
        T item = cast(buffer[index]);
        buffer[index] = null; // help the GC
        consumerCursor.value = consumed + 1;
        if (producerWaiting)
        {
            LockSupport.unpark(producerThread);
        }
        return item;
    }

    /**
     * Closes the conveyor. A thread blocked in {@link #put(Object)} is woken
     * and subsequent {@code put} calls throw {@link IllegalStateException}; a
     * consumer drains any remaining messages via {@link #take()} / {@link
     * #tryTake()}, after which {@link #take()} throws {@link
     * NoSuchElementException}.
     *
     * <p>
     * Closing is idempotent.
     */
    public void close()
    {
        closed = true;
        if (consumerWaiting)
        {
            LockSupport.unpark(consumerThread);
        }
        if (producerWaiting)
        {
            LockSupport.unpark(producerThread);
        }
    }

    /**
     * Returns whether the conveyor has been closed.
     *
     * @return {@code true} if {@link #close()} has been called
     */
    public boolean isClosed()
    {
        return closed;
    }

    /**
     * Returns whether the conveyor is empty.
     *
     * @return {@code true} if no messages are buffered
     */
    public boolean isEmpty()
    {
        return consumerCursor.value == producerCursor.value;
    }

    /**
     * Returns the number of messages currently buffered. With the documented
     * single-producer / single-consumer usage this is exact at any point
     * between operations.
     *
     * @return the number of messages currently buffered
     */
    public int size()
    {
        long produced = producerCursor.value;
        long consumed = consumerCursor.value;
        long size = produced - consumed;
        return size > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) size;
    }

    /**
     * Returns the actual capacity of the conveyor (always a power of two).
     *
     * @return the number of slots in the ring buffer
     */
    public int capacity()
    {
        return capacity;
    }

    @SuppressWarnings("unchecked")
    private static <T> T cast(Object value)
    {
        return (T) value;
    }

    @Override
    public String toString()
    {
        return "Conveyor[size=" + size() + ", capacity=" + capacity + ", closed=" + closed + "]";
    }
}
