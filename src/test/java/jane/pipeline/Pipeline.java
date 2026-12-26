package jane.pipeline;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;

import jane.Conveyor;

/**
 * Test/demo helper (deliberately NOT part of the jane library) showing the
 * intended usage pattern: modules, each running on its own thread, consume
 * objects from a {@link Conveyor} as quickly as they become available and
 * perform some processing. Stages are strung together with conveyors to form
 * a pipeline:
 *
 * <pre>{@code
 * Pipeline pipeline = new Pipeline();
 * pipeline.map("uppercase", msg -> msg.toString().toUpperCase());
 * pipeline.map("length", msg -> msg.toString().length());
 * pipeline.sink("sum", msg -> sum.addAndGet((Integer) msg));
 *
 * for (int i = 0; i < 10_000; i++)
 * {
 *     pipeline.feed().put("message-" + i);
 * }
 * pipeline.end();               // poison pill terminates every stage
 * pipeline.awaitCompletion();   // blocks until the sink has finished
 * }</pre>
 *
 * <p>
 * A {@link #POISON} sentinel terminates the pipeline: each stage that receives
 * poison forwards it downstream and stops.
 */
public final class Pipeline
{
    /**
     * End-of-stream sentinel object.
     */
    public static final Object POISON = new Object()
    {
        @Override
        public String toString()
        {
            return "POISON";
        }
    };

    private final List<Thread> threads = new ArrayList<>();

    /**
     * The conveyor that feeds the first stage.
     */
    private final Conveyor<Object> head = new Conveyor<>();

    /**
     * The conveyor the last stage reads from.
     */
    private Conveyor<Object> tail = head;

    /**
     * The conveyor that feeds the first stage. Producers put messages here.
     */
    public Conveyor<Object> feed()
    {
        return head;
    }

    /**
     * Appends a processing stage: a thread that consumes from the pipeline so
     * far and publishes {@code function.apply(message)} to a new downstream
     * conveyor.
     *
     * @param name
     *            thread name, useful in diagnostics
     * @param function
     *            the module's processing function
     */
    public Pipeline map(String name, Function<Object, Object> function)
    {
        Conveyor<Object> input = tail;
        Conveyor<Object> output = new Conveyor<>();
        start(name, () ->
        {
            for (;;)
            {
                Object message = input.take();
                if (message == POISON)
                {
                    output.put(POISON);
                    return;
                }
                output.put(function.apply(message));
            }
        });
        tail = output;
        return this;
    }

    /**
     * Appends a terminal stage: a thread that consumes messages and applies an
     * action but produces no data. The poison sentinel it receives is
     * forwarded to its (empty) output conveyor so completion is observable
     * via {@link #awaitCompletion()}.
     */
    public Pipeline sink(String name, Consumer<Object> action)
    {
        Conveyor<Object> input = tail;
        Conveyor<Object> signal = new Conveyor<>();
        start(name, () ->
        {
            for (;;)
            {
                Object message = input.take();
                if (message == POISON)
                {
                    signal.put(POISON);
                    return;
                }
                action.accept(message);
            }
        });
        tail = signal;
        return this;
    }

    /**
     * The conveyor the last stage reads from. For a pipeline ending in a
     * {@code map} stage this is the module output to drain; for a pipeline
     * ending in a {@code sink} it carries only the completion signal.
     */
    public Conveyor<Object> drain()
    {
        return tail;
    }

    /**
     * Sends the poison sentinel so every stage terminates in order.
     */
    public void end()
    {
        head.put(POISON);
    }

    /**
     * Blocks until poison reaches the pipeline tail, i.e. every stage has
     * finished processing the messages put before {@link #end()}.
     */
    public void awaitCompletion()
    {
        Object message = tail.take();
        if (message != POISON)
        {
            throw new IllegalStateException("expected poison, got: " + message);
        }
    }

    /**
     * Starts a daemon worker thread.
     */
    private void start(String name, Runnable body)
    {
        Thread thread = new Thread(body, "pipeline-" + name);
        thread.setDaemon(true);
        threads.add(thread);
        thread.start();
    }
}
