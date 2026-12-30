package exchange.core2.collections.queue;

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Random;

import static org.junit.Assert.*;

public class LongIndexedEventQueueTest {

    @Test
    public void sequenceExhaustionIsAtomicAndRecoversOnDrainOrClear() throws ReflectiveOperationException, IOException {
        final var q = new LongIndexedEventQueue(8);
        q.schedule(11, 30, 2);
        // Reach the boundary without a test hook in production or 2^63 insertions.
        final var counter = LongIndexedEventQueue.class.getDeclaredField("sequence");
        counter.setAccessible(true);
        counter.setLong(q, Long.MAX_VALUE - 1);
        assertTrue(q.schedule(22, 30, 2)); // the last sequence is usable
        assertThrows(IllegalStateException.class, () -> q.schedule(33, 1, 0));
        assertThrows(IllegalStateException.class, () -> q.reschedule(11, 90, 3));
        assertFalse(q.schedule(22, 0, 0)); // duplicate / absent still follow their ordinary contracts
        assertFalse(q.reschedule(33, 0, 0));
        assertFalse(q.containsId(33));
        assertEquals(2, q.size());
        assertEquals(30, q.firstTime());
        assertEquals(2, q.firstPriority());
        assertEquals(11, q.removeFirst()); // the refused reschedule did not change tie order
        assertEquals(22, q.removeFirst());
        assertTrue(q.schedule(33, 0, 0)); // draining reset the counter

        counter.setLong(q, Long.MAX_VALUE - 1);
        assertTrue(q.reschedule(33, 1, 1));
        assertThrows(IllegalStateException.class, () -> q.schedule(44, 0, 0));
        q.clear();
        assertTrue(q.schedule(44, 0, 0));
        counter.setLong(q, Long.MAX_VALUE - 1);
        assertTrue(q.schedule(55, 0, 0));
        assertTrue(q.cancel(55)); // the highest sequence need not be among the saved events
        final var restored = LongIndexedEventQueue.readSnapshot(input(snapshot(q)), 8);
        assertThrows(IllegalStateException.class, () -> restored.schedule(66, 0, 0));
        assertThrows(IllegalStateException.class, () -> restored.reschedule(44, 0, 0));
        assertEquals(44, restored.removeFirst());
        assertTrue(restored.schedule(66, 0, 0));
    }

    @Test
    public void toStringShowsTheNextEvent() {
        final var q = new LongIndexedEventQueue(4);
        assertEquals("LongIndexedEventQueue{size=0}", q.toString());
        q.schedule(7, 30, 2);
        q.schedule(8, -5, 1);
        assertEquals("LongIndexedEventQueue{size=2, firstId=8, firstTime=-5, firstPriority=1}", q.toString());
        q.clear();
        assertEquals("LongIndexedEventQueue{size=0}", q.toString());
    }

    @Test
    public void signedTimeThenSignedPriorityThenArrival() {
        final var q = new LongIndexedEventQueue(0);
        q.schedule(0, Long.MAX_VALUE, Integer.MIN_VALUE);
        q.schedule(Long.MAX_VALUE, Long.MIN_VALUE, Integer.MAX_VALUE);
        q.schedule(41, Long.MIN_VALUE, Integer.MIN_VALUE);
        q.schedule(Long.MIN_VALUE, Long.MIN_VALUE, Integer.MIN_VALUE);
        assertFalse(q.schedule(Long.MIN_VALUE, 100, 1));
        assertEquals(41, q.firstId());
        assertEquals(Long.MIN_VALUE, q.firstTime());
        assertEquals(Integer.MIN_VALUE, q.firstPriority());
        assertTrue(q.reschedule(41, Long.MIN_VALUE, Integer.MIN_VALUE));
        assertEquals(Long.MIN_VALUE, q.removeFirst());
        assertEquals(41, q.removeFirst());
        assertEquals(Long.MAX_VALUE, q.removeFirst());
        assertEquals(0, q.removeFirst());
        assertTrue(q.isEmpty());
        assertThrows(NoSuchElementException.class, q::firstId);
        assertThrows(NoSuchElementException.class, q::firstTime);
        assertThrows(NoSuchElementException.class, q::firstPriority);
        assertThrows(NoSuchElementException.class, q::removeFirst);
    }

    @Test
    public void exactCapacityDuplicatesAndReuse() {
        final var q = LongIndexedEventQueue.fixedCapacity(2);
        q.schedule(17, 1, 0);
        q.schedule(53, 1, 0);
        assertFalse(q.schedule(53, 0, 1));
        assertThrows(IllegalStateException.class, () -> q.schedule(25, 1, 0));
        assertFalse(q.containsId(25));
        assertEquals(17, q.firstId());
        assertTrue(q.reschedule(53, -2, 1));
        assertEquals(53, q.firstId());
        assertTrue(q.cancel(53));
        assertFalse(q.cancel(53));
        assertFalse(q.reschedule(53, 9, 0));
        assertTrue(q.schedule(53, 1, 0));
        assertEquals(17, q.removeFirst());
        q.clear();
        assertEquals(0, q.size());
        assertFalse(q.containsId(53));
        assertTrue(q.schedule(53, 2, 0));
        assertEquals(53, q.removeFirst());
        assertThrows(IllegalStateException.class, () -> LongIndexedEventQueue.fixedCapacity(0).schedule(0, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new LongIndexedEventQueue(-1));
    }

    @Test
    public void burstSurvivesGrowthCancellationAndReties() {
        final var q = new LongIndexedEventQueue(1);
        // More than one record page; all events share a time and priority. Retie in reverse ID order.
        for (int i = 0; i < 4096; i++) q.schedule(i, 50, 2);
        for (int i = 0; i < 4096; i += 2) assertTrue(q.cancel(i));
        for (int i = 4093; i >= 1; i -= 4) assertTrue(q.reschedule(i, 50, 2));
        for (int i = 3; i < 4096; i += 4) assertEquals(i, q.removeFirst());
        for (int i = 4093; i >= 1; i -= 4) assertEquals(i, q.removeFirst());
        assertTrue(q.isEmpty());
    }

    @Test
    public void restoredQueueKeepsTiesAndFixedCapacityAcrossSubsequentUpdates() throws IOException {
        final var live = new LongIndexedEventQueue(1);
        live.schedule(Long.MIN_VALUE, Long.MAX_VALUE, Integer.MAX_VALUE);
        live.schedule(5, Long.MIN_VALUE, Integer.MIN_VALUE);
        live.schedule(0, Long.MIN_VALUE, Integer.MIN_VALUE);
        live.reschedule(5, Long.MIN_VALUE, Integer.MIN_VALUE);
        final byte[] saved = snapshot(live);
        live.clear();

        final var restored = LongIndexedEventQueue.readFixedSnapshot(input(saved), 4);
        assertArrayEquals(saved, snapshot(restored));
        final Map<Long, Deadline> observed = new HashMap<>();
        restored.forEach((id, time, priority) -> assertNull(observed.put(id, new Deadline(time, priority))));
        assertEquals(Map.of(Long.MIN_VALUE, new Deadline(Long.MAX_VALUE, Integer.MAX_VALUE),
                5L, new Deadline(Long.MIN_VALUE, Integer.MIN_VALUE),
                0L, new Deadline(Long.MIN_VALUE, Integer.MIN_VALUE)), observed);
        assertTrue(restored.readEvent(Long.MIN_VALUE, (id, time, priority) -> {
            assertEquals(Long.MIN_VALUE, id);
            assertEquals(Long.MAX_VALUE, time);
            assertEquals(Integer.MAX_VALUE, priority);
        }));
        assertFalse(restored.readEvent(7, (id, time, priority) -> fail("absent ID")));
        restored.schedule(Long.MAX_VALUE, Long.MIN_VALUE, Integer.MIN_VALUE);
        assertThrows(IllegalStateException.class, () -> restored.schedule(7, 0, 0));
        assertEquals(0, restored.removeFirst());
        assertEquals(5, restored.removeFirst());
        assertEquals(Long.MAX_VALUE, restored.removeFirst());
        assertTrue(restored.cancel(Long.MIN_VALUE));
        assertTrue(restored.isEmpty());

        final byte[] empty = snapshot(restored);
        assertTrue(LongIndexedEventQueue.readFixedSnapshot(input(empty), 0).isEmpty());
        assertTrue(LongIndexedEventQueue.readSnapshot(input(empty), 0).schedule(1, 0, 0));
    }

    @Test
    public void rejectsMalformedOrTruncatedSnapshots() throws IOException {
        final var q = new LongIndexedEventQueue(2);
        q.schedule(0, 10, 0);
        q.schedule(7, 20, 0);
        final byte[] saved = snapshot(q);
        assertThrows(IOException.class, () -> LongIndexedEventQueue.readSnapshot(input(saved), 1));
        assertThrows(EOFException.class,
                () -> LongIndexedEventQueue.readSnapshot(input(Arrays.copyOf(saved, saved.length - 1)), 2));

        final ByteBuffer malformed = ByteBuffer.wrap(saved.clone());
        final int secondEvent = 16 + 28;
        malformed.putInt(0, 0);
        assertThrows(IOException.class, () -> LongIndexedEventQueue.readSnapshot(input(malformed.array()), 2));
        malformed.putInt(0, 0x4c455131);
        malformed.putLong(secondEvent, 0); // duplicate ID
        assertThrows(IOException.class, () -> LongIndexedEventQueue.readSnapshot(input(malformed.array()), 2));
        malformed.putLong(secondEvent, 7);
        malformed.putLong(secondEvent + 20, 1); // duplicate insertion sequence
        assertThrows(IOException.class, () -> LongIndexedEventQueue.readSnapshot(input(malformed.array()), 2));
        malformed.putLong(secondEvent + 20, 2);
        malformed.putLong(secondEvent + 8, 9); // child sorts before parent
        assertThrows(IOException.class, () -> LongIndexedEventQueue.readSnapshot(input(malformed.array()), 2));
    }

    private static byte[] snapshot(LongIndexedEventQueue queue) throws IOException {
        final var bytes = new ByteArrayOutputStream();
        queue.writeSnapshot(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    private static DataInputStream input(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }

    private record Deadline(long time, int priority) {}

    // Iterate in arrival order and keep the first minimum. No heap, backpointers or sequence counters.
    private static long first(LinkedHashMap<Long, Deadline> model) {
        Map.Entry<Long, Deadline> best = null;
        for (var next : model.entrySet()) {
            final Deadline key = next.getValue();
            if (best == null || key.time < best.getValue().time ||
                    (key.time == best.getValue().time && key.priority < best.getValue().priority)) {
                best = next;
            }
        }
        return best.getKey();
    }

    @Test
    public void mixedOperationsMatchIndependentModelAcrossRestores() throws IOException {
        var q = new LongIndexedEventQueue(3);
        final var model = new LinkedHashMap<Long, Deadline>();
        final var random = new Random(9127723);
        for (int i = 0; i < 60_000; i++) {
            if (i % 997 == 0) {
                q = LongIndexedEventQueue.readSnapshot(input(snapshot(q)), 256);
            }
            final long id = random.nextInt(256) - 128;
            final long time = random.nextBoolean() ? random.nextInt(8) : random.nextLong();
            final int priority = random.nextInt(5) - 2;
            final Deadline deadline = new Deadline(time, priority);
            switch (random.nextInt(10)) {
                case 0, 1, 2, 3 -> assertEquals(model.putIfAbsent(id, deadline) == null, q.schedule(id, time, priority));
                case 4, 5, 6 -> {
                    final boolean found = model.remove(id) != null;
                    if (found) model.put(id, deadline);
                    assertEquals(found, q.reschedule(id, time, priority));
                }
                case 7, 8 -> assertEquals(model.remove(id) != null, q.cancel(id));
                default -> {
                    if (!model.isEmpty()) {
                        final long head = first(model);
                        assertEquals(head, q.removeFirst());
                        model.remove(head);
                    }
                }
            }
            assertEquals(model.size(), q.size());
            assertEquals(model.containsKey(id), q.containsId(id));
            if (!model.isEmpty()) {
                final long head = first(model);
                assertEquals(head, q.firstId());
                assertEquals(model.get(head).time, q.firstTime());
                assertEquals(model.get(head).priority, q.firstPriority());
            }
        }
        while (!model.isEmpty()) {
            final long head = first(model);
            assertEquals(head, q.removeFirst());
            model.remove(head);
        }
        assertTrue(q.isEmpty());
    }
}
