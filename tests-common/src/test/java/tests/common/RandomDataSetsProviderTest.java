package tests.common;

import org.junit.Test;

import java.lang.reflect.Field;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ScheduledExecutorService;

import static org.junit.Assert.assertTrue;

public class RandomDataSetsProviderTest {

    @Test
    public void stopShutsDownGeneratorAndReleasesQueuedDatasets() throws Exception {
        final RandomDataSetsProvider provider = RandomDataSetsProvider.create();
        try {
            provider.next(); // blocks until the first dataset is generated
        } finally {
            provider.stop();
        }

        final ScheduledExecutorService executor = (ScheduledExecutorService) readField(provider, "executor");
        assertTrue("generator executor is not shut down after stop()", executor.isShutdown());

        final long deadline = System.currentTimeMillis() + 10_000;
        while (!executor.isTerminated() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertTrue("generator executor did not terminate within 10 seconds of stop()", executor.isTerminated());

        final BlockingQueue<?> queue = (BlockingQueue<?>) readField(provider, "queue");
        assertTrue("queue still holds generated datasets after stop()", queue.isEmpty());
    }

    private static Object readField(final Object target, final String name) throws Exception {
        final Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }
}
