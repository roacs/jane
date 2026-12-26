package jane.bench;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import jane.Conveyor;

/**
 * Sanity checks on the throughput of {@link Conveyor}, run as part of the
 * normal {@code gradle test} build. The floors are deliberately very
 * conservative (any hardware that passes the {@link ConveyorStressTest}s
 * clears them by orders of magnitude) so the test catches gross
 * regressions - for example a change that accidentally reintroduces a lock
 * or a mis-sized buffer - without being flaky on slow or loaded machines.
 *
 * <p>
 * For real numbers on this hardware, run the full benchmark instead:
 * {@code gradle bench}.
 */
class ThroughputBenchSanityTest
{
    /** Very conservative floor: even an old, slow machine should manage this. */
    private static final double POINT_TO_POINT_FLOOR = 100_000.0;

    @Test
    void pointToPointThroughputClearsSanityFloor() throws InterruptedException
    {
        ThroughputBenchmark.Row row = ThroughputBenchmark.pointToPoint(1_000_000, Conveyor.DEFAULT_CAPACITY, 1);
        System.out.println("sanity: " + row);
        assertTrue(throughputOf(row) > POINT_TO_POINT_FLOOR, "point-to-point throughput collapsed: " + row);
    }

    @Test
    void reusedPayloadHandOffClearsSanityFloor() throws InterruptedException
    {
        ThroughputBenchmark.Row row = ThroughputBenchmark.reusedPayloadHandOff(1_000_000, Conveyor.DEFAULT_CAPACITY, 1);
        System.out.println("sanity: " + row);
        assertTrue(throughputOf(row) > POINT_TO_POINT_FLOOR, "reused-payload hand-off throughput collapsed: " + row);
    }

    @Test
    void fourStagePipelineThroughputClearsSanityFloor() throws InterruptedException
    {
        ThroughputBenchmark.Row row = ThroughputBenchmark.pipeline(500_000, 4, Conveyor.DEFAULT_CAPACITY, 1);
        System.out.println("sanity: " + row);
        assertTrue(throughputOf(row) > POINT_TO_POINT_FLOOR, "pipeline throughput collapsed: " + row);
    }

    private static double throughputOf(ThroughputBenchmark.Row row)
    {
        return row.messages() / (row.elapsedNanos() / 1_000_000_000.0);
    }
}