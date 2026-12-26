package jane;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/**
 * A bounded, single-producer / single-consumer message channel.
 *
 * <p>
 * One thread {@linkplain #put(Object) produces} messages and another thread
 * {@linkplain #take() consumes} them, strictly in order. No locks are used.
 *
 * <p>
 * How it stays fast:
 * <ul>
 * <li>Producer state, consumer state and shared read-mostly state live on
 * separate cache lines.</li>
 * <li>Each side keeps a private copy of the other side's cursor and re-reads
 * the real one only when the copy says the ring is full (or empty).</li>
 * <li>The "I am about to park" flags are written only on the slow path, so a
 * busy channel never calls {@code unpark}.</li>
 * <li>How a blocked thread waits is chosen with a {@link WaitStrategy}.</li>
 * <li>{@link #drain(Consumer, int)} consumes a batch with one cursor
 * update.</li>
 * </ul>
 *
 * <p>
 * Concurrency contract: at most one thread at a time on the producing side
 * ({@code put}, {@code tryPut}) and one on the consuming side ({@code take},
 * {@code tryTake}, {@code drain}). This applies to the non-blocking methods
 * too. Breaking it loses or duplicates messages.
 *
 * <p>
 * {@code null} is not a valid message. {@link #put(Object)} and {@link
 * #take()} do not respond to interruption; the interrupt status is preserved
 * and is set again when they return.
 *
 * <p>
 * Closing: call {@link #close()} from the producer thread after its last
 * {@code put} to guarantee that every message is delivered. A {@code put}
 * that races with a {@code close} from another thread may succeed after the
 * consumer has already seen the channel as closed and empty.
 *
 * @param <T>
 *            the type of messages carried by this conveyor
 */
public final class Conveyor<T> extends ConveyorConsumerPad
{
    /** Default capacity, used when none is requested. */
    public static final int DEFAULT_CAPACITY = 1024;

    private static final int MIN_CAPACITY = 2;
    private static final int MAX_CAPACITY = 1 << 29;

    /**
     * First and longest timed park. The first bounds the delay if a wake-up is
     * missed; the timeout then doubles so that an idle thread costs little.
     */
    private static final long MIN_PARK_NANOS = 50_000L;
    private static final long MAX_PARK_NANOS = 10_000_000L;

    private static final VarHandle PRODUCED;
    private static final VarHandle CONSUMED;

    static
    {
        try
        {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            PRODUCED = lookup.findVarHandle(ConveyorProducerFields.class, "produced", long.class);
            CONSUMED = lookup.findVarHandle(ConveyorConsumerFields.class, "consumed", long.class);
        }
        catch (ReflectiveOperationException e)
        {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final Object[] buffer;
    private final int mask;
    private final WaitStrategy strategy;

    private volatile boolean consumerWaiting;
    private volatile boolean producerWaiting;
    private volatile boolean closed;

    /**
     * Creates a conveyor with {@link #DEFAULT_CAPACITY} slots and the {@link
     * WaitStrategy#BALANCED} strategy.
     */
    public Conveyor()
    {
        this(DEFAULT_CAPACITY, WaitStrategy.BALANCED);
    }

    /**
     * Creates a conveyor with the {@link WaitStrategy#BALANCED} strategy.
     *
     * @param requestedCapacity
     *            see {@link #Conveyor(int, WaitStrategy)}
     */
    public Conveyor(int requestedCapacity)
    {
        this(requestedCapacity, WaitStrategy.BALANCED);
    }

    /**
     * Creates a conveyor with {@link #DEFAULT_CAPACITY} slots.
     *
     * @param strategy
     *            how blocked threads wait
     */
    public Conveyor(WaitStrategy strategy)
    {
        this(DEFAULT_CAPACITY, strategy);
    }

    /**
     * Creates a conveyor with at least the requested number of slots, rounded
     * up to a power of two.
     *
     * @param requestedCapacity
     *            desired minimum capacity; must be positive
     * @param strategy
     *            how blocked threads wait
     * @throws IllegalArgumentException
     *             if the capacity is not positive or is above 2^29
     * @throws NullPointerException
     *             if {@code strategy} is {@code null}
     */
    public Conveyor(int requestedCapacity, WaitStrategy strategy)
    {
        if (requestedCapacity < 1 || requestedCapacity > MAX_CAPACITY)
        {
            throw new IllegalArgumentException("capacity out of range: " + requestedCapacity);
        }
        int size = Math.max(MIN_CAPACITY, Integer.highestOneBit(requestedCapacity - 1) << 1);
        this.buffer = new Object[size];
        this.mask = size - 1;
        this.strategy = Objects.requireNonNull(strategy, "strategy");
    }

    /** @return the wait strategy of this conveyor */
    public WaitStrategy waitStrategy()
    {
        return strategy;
    }

    /**
     * Publishes a message, blocking while the channel is full.
     *
     * @param item
     *            the message; must not be {@code null}
     * @throws NullPointerException
     *             if {@code item} is {@code null}
     * @throws IllegalStateException
     *             if the conveyor is closed
     */
    public void put(T item)
    {
        Objects.requireNonNull(item, "null messages are not allowed");
        ensureOpen();
        long p = (long) PRODUCED.get(this);
        if (p - cachedConsumed > mask)
        {
            cachedConsumed = consumed;
            if (p - cachedConsumed > mask)
            {
                awaitSpace(p);
            }
        }
        publish(p, item);
    }

    /**
     * Publishes a message without blocking.
     *
     * @param item
     *            the message; must not be {@code null}
     * @return {@code false} if the channel was full
     * @throws NullPointerException
     *             if {@code item} is {@code null}
     * @throws IllegalStateException
     *             if the conveyor is closed
     */
    public boolean tryPut(T item)
    {
        Objects.requireNonNull(item, "null messages are not allowed");
        ensureOpen();
        long p = (long) PRODUCED.get(this);
        if (p - cachedConsumed > mask)
        {
            cachedConsumed = consumed;
            if (p - cachedConsumed > mask)
            {
                return false;
            }
        }
        publish(p, item);
        return true;
    }

    /**
     * Removes and returns the next message, blocking until one is available.
     *
     * @return the next message
     * @throws NoSuchElementException
     *             if the conveyor is closed and fully drained
     */
    public T take()
    {
        long c = (long) CONSUMED.get(this);
        if (c >= cachedProduced)
        {
            cachedProduced = produced;
            if (c >= cachedProduced)
            {
                awaitMessage(c);
            }
        }
        return remove(c);
    }

    /**
     * Removes and returns the next message without blocking.
     *
     * @return the next message, or {@code null} if the channel was empty
     */
    public T tryTake()
    {
        long c = (long) CONSUMED.get(this);
        if (c >= cachedProduced)
        {
            cachedProduced = produced;
            if (c >= cachedProduced)
            {
                return null;
            }
        }
        return remove(c);
    }

    /**
     * Passes up to {@code limit} already-available messages (possibly not all
     * of them) to {@code action},
     * then frees their slots with a single cursor update. Does not block.
     *
     * <p>
     * If {@code action} throws, the message it was given counts as consumed.
     * {@code action} must not call consuming methods on this conveyor.
     *
     * @param action
     *            receives each message in order
     * @param limit
     *            maximum number of messages to process
     * @return the number of messages processed; 0 if none were available
     */
    @SuppressWarnings("unchecked")
    public int drain(Consumer<? super T> action, int limit)
    {
        Objects.requireNonNull(action);
        long start = (long) CONSUMED.get(this);
        if (start >= cachedProduced)
        {
            cachedProduced = produced;
        }
        long end = start + Math.max(0, Math.min(limit, cachedProduced - start));
        long c = start;
        try
        {
            while (c < end)
            {
                int index = (int) c & mask;
                T item = (T) buffer[index];
                buffer[index] = null;
                c++;
                action.accept(item);
            }
        }
        finally
        {
            if (c != start)
            {
                release(c);
            }
        }
        return (int) (c - start);
    }

    /** Closes the conveyor and wakes any blocked thread. Idempotent. */
    public void close()
    {
        closed = true;
        LockSupport.unpark(consumerThread);
        LockSupport.unpark(producerThread);
    }

    /** @return {@code true} if {@link #close()} has been called */
    public boolean isClosed()
    {
        return closed;
    }

    /** @return {@code true} if no messages are buffered */
    public boolean isEmpty()
    {
        return size() == 0;
    }

    /**
     * @return the number of buffered messages; a snapshot, which may be stale
     *         by the time the caller uses it
     */
    public int size()
    {
        // Read consumed first so that the difference can never be negative.
        long c = consumed;
        long p = produced;
        return (int) Math.min(p - c, buffer.length);
    }

    /** @return the number of slots (always a power of two) */
    public int capacity()
    {
        return buffer.length;
    }

    @Override
    public String toString()
    {
        return "Conveyor[size=" + size() + ", capacity=" + capacity() + ", strategy=" + strategy + ", closed=" + closed + "]";
    }

    private void ensureOpen()
    {
        if (closed)
        {
            throw new IllegalStateException("conveyor is closed");
        }
    }

    private void publish(long p, T item)
    {
        buffer[(int) p & mask] = item;
        if (strategy.reliableSignal)
        {
            // Must not be reordered with the read of consumerWaiting below.
            PRODUCED.setVolatile(this, p + 1);
        }
        else
        {
            // Cheaper, but a consumer that is just going to sleep may be
            // missed. A timed park, or not parking at all, covers that.
            PRODUCED.setRelease(this, p + 1);
        }
        if (consumerWaiting)
        {
            LockSupport.unpark(consumerThread);
        }
    }

    @SuppressWarnings("unchecked")
    private T remove(long c)
    {
        int index = (int) c & mask;
        T item = (T) buffer[index];
        buffer[index] = null;
        release(c + 1);
        return item;
    }

    private void release(long newConsumed)
    {
        if (strategy.reliableSignal)
        {
            CONSUMED.setVolatile(this, newConsumed);
        }
        else
        {
            CONSUMED.setRelease(this, newConsumed);
        }
        if (producerWaiting)
        {
            LockSupport.unpark(producerThread);
        }
    }

    /** Parks once and returns the timeout to use next time. */
    private long park(long nanos)
    {
        if (strategy.reliableSignal)
        {
            LockSupport.park(this);
            return nanos;
        }
        LockSupport.parkNanos(this, nanos);
        return Math.min(nanos * 2, MAX_PARK_NANOS);
    }

    private void awaitSpace(long p)
    {
        producerThread = Thread.currentThread();
        boolean interrupted = false;
        int attempts = 0;
        long parkNanos = MIN_PARK_NANOS;
        try
        {
            while (true)
            {
                ensureOpen();
                cachedConsumed = consumed;
                if (p - cachedConsumed <= mask)
                {
                    return;
                }
                if (attempts < strategy.spins)
                {
                    attempts++;
                    Thread.onSpinWait();
                }
                else if (attempts < strategy.spins + strategy.yields)
                {
                    attempts++;
                    Thread.yield();
                }
                else if (!producerWaiting)
                {
                    // Announce, then go round once more to re-check.
                    producerWaiting = true;
                }
                else
                {
                    parkNanos = park(parkNanos);
                    // Parking returns at once while interrupted, so clear the
                    // status here and restore it on the way out.
                    interrupted |= Thread.interrupted();
                }
            }
        }
        finally
        {
            producerWaiting = false;
            if (interrupted)
            {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void awaitMessage(long c)
    {
        consumerThread = Thread.currentThread();
        boolean interrupted = false;
        int attempts = 0;
        long parkNanos = MIN_PARK_NANOS;
        try
        {
            while (true)
            {
                // Read closed BEFORE the cursor. The other order can miss a
                // message published just before close().
                boolean wasClosed = closed;
                cachedProduced = produced;
                if (c < cachedProduced)
                {
                    return;
                }
                if (wasClosed)
                {
                    throw new NoSuchElementException("conveyor is closed and empty");
                }
                if (attempts < strategy.spins)
                {
                    attempts++;
                    Thread.onSpinWait();
                }
                else if (attempts < strategy.spins + strategy.yields)
                {
                    attempts++;
                    Thread.yield();
                }
                else if (!consumerWaiting)
                {
                    // Announce, then go round once more to re-check.
                    consumerWaiting = true;
                }
                else
                {
                    parkNanos = park(parkNanos);
                    // Parking returns at once while interrupted, so clear the
                    // status here and restore it on the way out.
                    interrupted |= Thread.interrupted();
                }
            }
        }
        finally
        {
            consumerWaiting = false;
            if (interrupted)
            {
                Thread.currentThread().interrupt();
            }
        }
    }
}

// Padding is done through a class hierarchy because the JVM may reorder fields
// within one class, but keeps superclass fields ahead of subclass fields.
// 128 bytes per gap also covers adjacent-line prefetching.

abstract class ConveyorPad
{
    long p00, p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15;
}

abstract class ConveyorProducerFields extends ConveyorPad
{
    volatile long produced;
    long cachedConsumed;
    volatile Thread producerThread;
}

abstract class ConveyorProducerPad extends ConveyorProducerFields
{
    long q00, q01, q02, q03, q04, q05, q06, q07, q08, q09, q10, q11, q12, q13, q14, q15;
}

abstract class ConveyorConsumerFields extends ConveyorProducerPad
{
    volatile long consumed;
    long cachedProduced;
    volatile Thread consumerThread;
}

abstract class ConveyorConsumerPad extends ConveyorConsumerFields
{
    long r00, r01, r02, r03, r04, r05, r06, r07, r08, r09, r10, r11, r12, r13, r14, r15;
}
