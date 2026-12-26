package jane.examples;

import java.util.concurrent.atomic.AtomicLong;

import jane.Conveyor;
import jane.pipeline.Pipeline;

/**
 * Runnable demonstration of the intended jane usage. Run with:
 *
 * <pre>
 * gradle test --tests jane.examples.PipelineDemo
 * </pre>
 *
 * or as a plain Java application once the test classes are on the classpath.
 *
 * <p>
 * Builds a small word-measurement pipeline where each module runs on its own
 * thread and modules are connected by {@link Conveyor}s:
 *
 * <pre>
 * generator --(Conveyor)--> tokenizer --(Conveyor)--> measurer --(Conveyor)--> accumulator
 * </pre>
 */
public final class PipelineDemo
{
    public static void main(String[] args) throws Exception
    {
        final int wordCount = 200_000;
        AtomicLong totalCharacters = new AtomicLong();

        Pipeline pipeline = new Pipeline();
        pipeline.map("tokenize", message -> message.toString().split(" ")[0]);
        pipeline.map("measure", message -> Long.valueOf(message.toString().length()));
        pipeline.sink("accumulate", length -> totalCharacters.addAndGet((Long) length));

        Thread generator = new Thread(() ->
        {
            for (int i = 0; i < wordCount; i++)
            {
                pipeline.feed().put("hello world");
            }
            pipeline.end();
        }, "generator");

        long start = System.nanoTime();
        generator.start();
        pipeline.awaitCompletion();
        long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

        System.out.printf("processed %,d messages in %d ms%n", wordCount, elapsedMillis);
        System.out.println("total characters counted: " + totalCharacters.get());
    }
}
