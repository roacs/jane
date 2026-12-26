package jane;

/**
 * How a {@link Conveyor} thread waits when the channel is full or empty. The
 * choice applies to both the producer and the consumer.
 */
public enum WaitStrategy
{
    /**
     * The default. Spins briefly, yields, then parks. A missed wake-up is
     * possible but rare, and costs about 50 &micro;s. An idle thread still
     * wakes about 100 times a second.
     */
    BALANCED(256, 64, false),

    /**
     * Spins and yields like {@link #BALANCED}, then parks and sleeps until
     * signalled like {@link #LOW_CPU}. A reply that arrives while still
     * spinning is picked up quickly, and an idle thread uses practically no
     * CPU. Publishing costs the same as for {@code LOW_CPU}, so throughput on
     * a busy channel is usually well below {@code BALANCED}. Suits light or bursty
     * traffic where latency matters.
     */
    RESPONSIVE(256, 64, true),

    /**
     * Parks at once and sleeps until signalled, so an idle thread uses
     * practically no CPU. Publishing costs more, and every hand-off to a
     * sleeping thread pays the operating system's wake-up time.
     */
    LOW_CPU(0, 0, true);

    /** Busy-spin iterations before yielding. */
    final int spins;

    /** Yields after spinning, before parking. */
    final int yields;

    /**
     * Whether cursors are published with volatile writes, so that no wake-up
     * can be missed and a thread may park without a timeout.
     */
    final boolean reliableSignal;

    WaitStrategy(int spins, int yields, boolean reliableSignal)
    {
        this.spins = spins;
        this.yields = yields;
        this.reliableSignal = reliableSignal;
    }
}
