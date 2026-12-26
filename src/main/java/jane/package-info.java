/**
 * jane &mdash; lock-free, high-throughput, low-latency inter-thread messaging.
 *
 * <p>
 * The core type is {@link jane.Conveyor}: a bounded single-producer /
 * single-consumer channel. Applications typically create one conveyor between
 * each pair of processing modules, where each module runs on its own thread,
 * consuming from its input conveyor and producing to its output conveyor.
 * Stringing conveyors between modules forms a pipeline:
 *
 * <pre>{@code
 * Conveyor<String> source = new Conveyor<>();
 * Conveyor<Integer> counts = new Conveyor<>();
 *
 * // module 1: its own thread, consumes source, produces counts
 * new Thread(() -> {
 *     while (true) {
 *         Object message = source.take();
 *         if (message == POISON) break;
 *         counts.put(transform(message));
 *     }
 * }).start();
 * }</pre>
 */
package jane;
