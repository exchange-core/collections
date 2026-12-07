package exchange.core2.collections.hashtable;

import org.junit.Test;

import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class LongLongSnapshotHashtableTest extends LongLongHashtableAbstractTest {

    @Override
    protected ILongLongHashtable create(int expectedSize) {
        return new LongLongSnapshotHashtable(expectedSize);
    }

    @Override
    protected ILongLongHashtable create(int expectedSize, long missingValue) {
        return LongLongSnapshotHashtable.builder().expectedSize(expectedSize).missingValue(missingValue).build();
    }

    @Override
    protected ILongLongHashtable createLimited(int expectedSize, int maxCapacity) {
        return LongLongSnapshotHashtable.builder().expectedSize(expectedSize).maxCapacity(maxCapacity).build();
    }

    @Override
    protected ILongLongHashtable createFixed(int expectedSize) {
        return LongLongSnapshotHashtable.builder().expectedSize(expectedSize).fixedCapacity().build();
    }

    @Test
    public void builder_should_validate_the_max_capacity_and_max_load() {
        for (int invalid : new int[]{0, 1, 3, 100, -64, HashingUtils.MAX_CAPACITY * 2}) {
            assertThrows(String.valueOf(invalid), IllegalArgumentException.class,
                    () -> LongLongSnapshotHashtable.builder().maxCapacity(invalid));
        }
        for (double invalid : new double[]{0.5, 0.64, 1.0, 1.5, Double.NaN}) {
            assertThrows(String.valueOf(invalid), IllegalArgumentException.class,
                    () -> LongLongSnapshotHashtable.builder().maxLoad(invalid));
        }
        assertThrows(IllegalArgumentException.class,
                () -> LongLongSnapshotHashtable.builder().expectedSize(122).maxCapacity(128).build());
        assertThrows(IllegalArgumentException.class,
                () -> LongLongSnapshotHashtable.builder().expectedDeltaSize(-1).build());
        assertThat(LongLongSnapshotHashtable.builder().expectedSize(121).maxCapacity(128).build().capacity(), is(128));
        LongLongHashtableTest.checkMaxLoad(
                LongLongSnapshotHashtable.builder().expectedSize(9).fixedCapacity().maxLoad(0.75).build(), 12);
        LongLongHashtableTest.checkMaxLoad(
                LongLongSnapshotHashtable.builder().expectedSize(0).fixedCapacity().build(), 0, 2);
    }

    @Test
    public void snapshot_lifecycle_and_closed_snapshot_contract() {
        final var table = LongLongSnapshotHashtable.builder().expectedSize(16).missingValue(-1L).build();
        table.put(1L, 10L);
        table.put(HashingUtils.SEED, 99L);

        assertFalse(table.isSnapshotActive());
        assertFalse(table.isSnapshotReleased());
        assertFalse(table.mergeIfReleased());
        assertEquals(0L, table.deltaSize());

        final var snap = table.snapshot(42L);
        assertTrue(table.isSnapshotActive());
        assertFalse(table.isSnapshotReleased());
        assertFalse(snap.isClosed());
        assertEquals(42L, snap.sequence());
        assertEquals(2L, snap.size());
        assertEquals(-1L, snap.missingValue());
        assertEquals(10L, snap.get(1L));
        assertEquals(99L, snap.get(HashingUtils.SEED));
        assertEquals(-1L, snap.get(999L));
        assertEquals(777L, snap.getOrDefault(999L, 777L));
        assertEquals(10L, snap.getOrDefault(1L, 777L));
        assertTrue(snap.containsKey(1L));
        assertTrue(snap.containsKey(HashingUtils.SEED));
        assertFalse(snap.containsKey(999L));

        assertFalse(table.mergeIfReleased()); // still open
        assertEquals(16, table.deltaCapacity()); // the smallest one, allocated with the table
        assertEquals(0L, table.deltaSize());

        assertThrows(NullPointerException.class, () -> snap.forEach(null));

        // Closing is idempotent and blocks further reads
        snap.close();
        snap.close();
        assertTrue(snap.isClosed());
        assertTrue(table.isSnapshotReleased());
        assertEquals(2L, snap.size());
        assertEquals(42L, snap.sequence());
        assertEquals(-1L, snap.missingValue());
        assertThrows(IllegalStateException.class, () -> snap.get(1L));
        assertThrows(IllegalStateException.class, () -> snap.getOrDefault(1L, 0L));
        assertThrows(IllegalStateException.class, () -> snap.containsKey(1L));
        assertThrows(IllegalStateException.class, () -> snap.forEach((k, v) -> { }));

        assertTrue(table.mergeIfReleased());
        assertFalse(table.isSnapshotActive());
        assertFalse(table.isSnapshotReleased());
        assertFalse(table.mergeIfReleased());
        table.integrityCheck();
    }

    @Test
    public void snapshot_after_closed_previous_snapshot_merges_automatically() {
        final var table = new LongLongSnapshotHashtable(16);
        table.put(1L, 100L);
        table.put(2L, 200L);

        final var first = table.snapshot(1L);
        table.put(1L, 101L);
        table.remove(2L);
        table.put(3L, 300L);
        first.close();

        // Take a second snapshot without calling mergeIfReleased() explicitly
        final var second = table.snapshot(2L);
        assertEquals(2L, second.sequence());
        assertEquals(2L, second.size());
        assertEquals(101L, second.get(1L));
        assertFalse(second.containsKey(2L));
        assertEquals(300L, second.get(3L));
        assertEquals(0L, table.deltaSize());

        second.close();
        assertTrue(table.mergeIfReleased());
        assertEquals(2L, table.size());
        assertEquals(101L, table.get(1L));
        assertEquals(300L, table.get(3L));
        table.integrityCheck();
    }

    @Test
    public void rejected_execution_cleanup_restores_normal_mode() {
        final var table = new LongLongSnapshotHashtable(16);
        table.put(7L, 70L);
        final Executor rejecting = r -> {
            throw new RejectedExecutionException("queue full");
        };

        assertThrows(RejectedExecutionException.class, () -> {
            final var snapshot = table.snapshot(10L);
            try {
                rejecting.execute(() -> {
                    try (snapshot) {
                        snapshot.forEach((k, v) -> { });
                    }
                });
            } catch (RejectedExecutionException e) {
                snapshot.close();
                table.mergeIfReleased();
                throw e;
            }
        });

        assertFalse(table.isSnapshotActive());
        assertEquals(70L, table.get(7L));
        table.put(8L, 80L);
        assertEquals(2L, table.size());
        table.integrityCheck();
    }

    /**
     * Pauses background {@code snapshot.forEach} midway, performs updates, deletes, re-inserts, transient puts,
     * SEED key changes, and {@code clear()} + fresh inserts on the owner thread, then resumes iteration.
     * The serializer must visit every original pair exactly once, and the post-merge table must match the current map.
     */
    @Test
    public void mid_iteration_mutations_and_clear_do_not_affect_background_snapshot() throws Exception {
        final long missing = -1L;
        final var table = LongLongSnapshotHashtable.builder().expectedSize(2000).missingValue(missing).build();
        final Map<Long, Long> expectedSnapshot = new HashMap<>();

        table.put(HashingUtils.SEED, missing); // stored missingValue under SEED key
        expectedSnapshot.put(HashingUtils.SEED, missing);
        for (long k = 1; k <= 2000; k++) {
            final long v = (k % 17 == 0) ? missing : k * 100L;
            table.put(k, v);
            expectedSnapshot.put(k, v);
        }

        final var snapshot = table.snapshot(777L);
        final var pausedMidway = new CountDownLatch(1);
        final var ownerDone = new CountDownLatch(1);
        final var executor = Executors.newSingleThreadExecutor();
        try {
            final Future<Map<Long, Long>> future = executor.submit(() -> {
                final Map<Long, Long> seen = new HashMap<>();
                try (snapshot) {
                    snapshot.forEach((k, v) -> {
                        assertNull("duplicate key in snapshot: " + k, seen.put(k, v));
                        if (seen.size() == 500) {
                            pausedMidway.countDown();
                            try {
                                assertTrue("timed out waiting for owner", ownerDone.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        }
                    });
                    // Point reads after owner cleared and mutated the table
                    assertEquals(expectedSnapshot.size(), snapshot.size());
                    assertTrue(snapshot.containsKey(HashingUtils.SEED));
                    assertEquals(missing, snapshot.get(HashingUtils.SEED));
                    assertEquals(missing, snapshot.getOrDefault(HashingUtils.SEED, 123L));
                    assertEquals(100L, snapshot.get(1L));
                }
                return seen;
            });

            assertTrue("timed out waiting for reader pause", pausedMidway.await(10, TimeUnit.SECONDS));

            // Phase 1: heavy mutations before clear
            for (long k = 1; k <= 500; k++) {
                table.put(k, -k);
            }
            for (long k = 501; k <= 1000; k++) {
                table.remove(k);
            }
            // Re-insert deleted keys, then delete half of them again
            for (long k = 501; k <= 750; k++) {
                table.put(k, k * 3L);
            }
            for (long k = 501; k <= 625; k++) {
                table.remove(k);
            }
            // Transient new keys inserted and removed
            for (long k = 10_000; k < 10_500; k++) {
                table.put(k, k);
                table.remove(k);
            }
            table.put(HashingUtils.SEED, 42L);
            table.remove(HashingUtils.SEED);
            table.integrityCheck();

            // Phase 2: clear() hides entire base for owner, then populate completely new state
            table.clear();
            assertEquals(0L, table.size());
            assertFalse(table.containsKey(1L));
            assertFalse(table.containsKey(HashingUtils.SEED));
            table.integrityCheck();

            final Map<Long, Long> expectedCurrent = new HashMap<>();
            table.put(HashingUtils.SEED, 555L);
            expectedCurrent.put(HashingUtils.SEED, 555L);
            for (long k = 50_000; k < 53_000; k++) {
                final long v = (k % 11 == 0) ? missing : ~k;
                table.put(k, v);
                expectedCurrent.put(k, v);
            }
            table.remove(50_005L);
            expectedCurrent.remove(50_005L);
            table.integrityCheck();

            ownerDone.countDown();

            final Map<Long, Long> serialized = future.get(10, TimeUnit.SECONDS);
            assertEquals(expectedSnapshot, serialized);
            assertTrue(snapshot.isClosed());

            assertTrue(table.mergeIfReleased());
            assertFalse(table.isSnapshotActive());
            assertEquals(expectedCurrent.size(), table.size());
            assertEquals(expectedCurrent, collectEntries(table));
            table.integrityCheck();
        } finally {
            ownerDone.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void multi_cycle_concurrent_serialization_matches_exact_point_in_time_copies() throws Exception {
        final var table = new LongLongSnapshotHashtable(64);
        final Map<Long, Long> model = new HashMap<>();
        final var rand = new SplittableRandom(918273L);
        final var executor = Executors.newSingleThreadExecutor();
        try {
            for (int cycle = 0; cycle < 40; cycle++) {
                for (int i = 0; i < 400; i++) {
                    final long key = (i % 97 == 0) ? HashingUtils.SEED : rand.nextInt(1500);
                    final int op = rand.nextInt(5);
                    if (op <= 2) {
                        final long value = rand.nextLong();
                        table.put(key, value);
                        model.put(key, value);
                    } else if (op == 3) {
                        table.remove(key);
                        model.remove(key);
                    } else if (cycle % 10 == 9 && i == 200) {
                        table.clear();
                        model.clear();
                    }
                }

                final Map<Long, Long> expectedSnap = Map.copyOf(model);
                final var snapshot = table.snapshot(cycle);
                final Future<Map<Long, Long>> serializedFuture = executor.submit(() -> {
                    final Map<Long, Long> copy = new HashMap<>((int) snapshot.size() * 2 + 1);
                    try (snapshot) {
                        snapshot.forEach((k, v) -> assertNull(copy.put(k, v)));
                    }
                    return copy;
                });

                // Mutate concurrently while background thread serializes
                for (int i = 0; i < 600; i++) {
                    final long key = (i % 101 == 0) ? HashingUtils.SEED : rand.nextInt(2500);
                    if (rand.nextInt(3) != 0) {
                        final long value = rand.nextLong();
                        table.put(key, value);
                        model.put(key, value);
                    } else {
                        table.remove(key);
                        model.remove(key);
                    }
                }

                final Map<Long, Long> actualSnap = serializedFuture.get(10, TimeUnit.SECONDS);
                assertEquals("cycle " + cycle, expectedSnap, actualSnap);
                assertTrue(table.mergeIfReleased());
                assertEquals("post-merge cycle " + cycle, model, collectEntries(table));
                table.integrityCheck();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void randomized_all_operations_during_active_snapshots_default_missing_value() {
        matchTwoReferenceMaps(0L);
    }

    @Test
    public void randomized_all_operations_during_active_snapshots_custom_missing_value() {
        matchTwoReferenceMaps(Long.MIN_VALUE);
    }

    private void matchTwoReferenceMaps(long missing) {
        final var table = LongLongSnapshotHashtable.builder().expectedSize(16).missingValue(missing).build();
        final Map<Long, Long> currentRef = new HashMap<>();
        Map<Long, Long> snapRef = null;
        LongLongSnapshotHashtable.Snapshot snap = null;

        final Random rand = new Random(1337L ^ missing);
        final long[] keys = new long[3000];
        keys[0] = 0L;
        keys[1] = HashingUtils.SEED;
        for (int i = 2; i < keys.length; i++) {
            keys[i] = rand.nextLong();
        }

        for (int op = 0; op < 120_000; op++) {
            if (op % 1500 == 0) {
                if (snap != null) {
                    assertEquals(snapRef, collectEntries(snap));
                    snap.close();
                    assertTrue(table.mergeIfReleased());
                    assertEquals(currentRef, collectEntries(table));
                    table.integrityCheck();
                }
                snapRef = Map.copyOf(currentRef);
                snap = table.snapshot(op);
            }

            final long key = keys[rand.nextInt(Math.min(keys.length, 64 + op / 20))];
            final int vPick = rand.nextInt(5);
            final long value = (vPick == 0) ? 0L : (vPick == 1 ? missing : rand.nextLong());
            final int kind = rand.nextInt(11);
            switch (kind) {
                case 0 -> assertEquals(orElse(currentRef.put(key, value), missing), table.put(key, value));
                case 1 -> assertEquals(orElse(currentRef.putIfAbsent(key, value), missing), table.putIfAbsent(key, value));
                case 2 -> assertEquals((long) currentRef.merge(key, value, Long::sum), table.addAndGet(key, value));
                case 3 -> assertEquals((long) currentRef.computeIfAbsent(key, k -> k ^ value),
                        table.computeIfAbsent(key, k -> k ^ value));
                case 4 -> assertEquals(orElse(currentRef.remove(key), missing), table.remove(key));
                case 5 -> {
                    final long expected = rand.nextBoolean() ? orElse(currentRef.get(key), missing) : value;
                    assertEquals(currentRef.remove(key, expected), table.remove(key, expected));
                }
                case 6 -> assertEquals(currentRef.containsKey(key), table.containsKey(key));
                case 7 -> assertEquals(orElse(currentRef.get(key), missing), table.get(key));
                case 8 -> {
                    final long def = rand.nextLong();
                    assertEquals((long) currentRef.getOrDefault(key, def), table.getOrDefault(key, def));
                }
                case 9 -> {
                    if (rand.nextInt(400) == 0) {
                        table.clear();
                        currentRef.clear();
                    }
                }
                default -> {
                    // Periodic snapshot point-read check
                    if (snap != null) {
                        assertEquals(snapRef.containsKey(key), snap.containsKey(key));
                        assertEquals(orElse(snapRef.get(key), missing), snap.get(key));
                        assertEquals((long) snapRef.getOrDefault(key, 42L), snap.getOrDefault(key, 42L));
                    }
                }
            }
            assertEquals(currentRef.size(), table.size());

            if (op % 5000 == 2500) {
                assertEquals(currentRef, collectEntries(table));
                assertStreamsMatch(table, currentRef);
                table.integrityCheck();
            }
        }

        if (snap != null) {
            assertEquals(snapRef, collectEntries(snap));
            snap.close();
            assertTrue(table.mergeIfReleased());
        }
        assertEquals(currentRef, collectEntries(table));
        assertStreamsMatch(table, currentRef);
        table.integrityCheck();
    }

    @Test
    public void transient_put_and_remove_does_not_leak_delta_entries() {
        final var table = new LongLongSnapshotHashtable(16);
        table.put(1L, 10L);

        try (var snap = table.snapshot()) {
            for (long k = 100; k < 2000; k++) {
                assertEquals(0L, table.put(k, k * 2));
                assertEquals(k * 2, table.remove(k));
            }
            // Same for SEED key when absent from base
            if (HashingUtils.SEED != 1L) {
                assertEquals(0L, table.put(HashingUtils.SEED, 77L));
                assertEquals(77L, table.remove(HashingUtils.SEED));
            }
            assertEquals(0L, table.deltaSize());
            assertEquals(1L, table.size());
            assertEquals(10L, snap.get(1L));
            table.integrityCheck();
        }
        assertTrue(table.mergeIfReleased());
        assertEquals(1L, table.size());
        assertEquals(10L, table.get(1L));
        table.integrityCheck();
    }

    @Test
    public void fixed_capacity_during_snapshot_enforces_limit_and_merges_deletes_before_puts() {
        final int capacity = 16;
        final int limit = (int) HashingUtils.maxEntries(capacity, HashingUtils.DEFAULT_MAX_LOAD); // 14
        final long seed = HashingUtils.SEED;
        final var table = LongLongSnapshotHashtable.builder().expectedSize(9).fixedCapacity().build();
        assertEquals(capacity, table.capacity());

        table.put(seed, 999L);
        for (long k = 1; k <= limit; k++) {
            table.put(k, k * 10L);
        }
        assertEquals(limit + 1L, table.size());

        final var snap = table.snapshot(1L);
        // Full: every inserting operation on a new array key must fail without mutating anything
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> table.put(1000L, 1L));
        assertTrue(e.getMessage(), e.getMessage().contains("table is full"));
        assertThrows(IllegalStateException.class, () -> table.putIfAbsent(1000L, 1L));
        assertThrows(IllegalStateException.class, () -> table.addAndGet(1000L, 1L));
        assertThrows(IllegalStateException.class, () -> table.computeIfAbsent(1000L, k -> 1L));
        assertFalse(table.containsKey(1000L));
        assertEquals(0L, table.deltaSize());

        // Updating existing keys and removing/re-inserting SEED still work when full
        assertEquals(10L, table.put(1L, 11L));
        assertEquals(999L, table.remove(seed));
        assertEquals(limit, table.size());
        assertThrows(IllegalStateException.class, () -> table.put(1000L, 1L));
        assertEquals(0L, table.put(seed, 888L));
        assertEquals(limit + 1L, table.size());

        // Replace ALL limit array keys with completely disjoint new keys (delta holds 2*limit entries > base capacity!)
        for (long k = 1; k <= limit; k++) {
            table.remove(k);
        }
        assertEquals(1L, table.size()); // only SEED left
        for (long k = 101; k <= 100 + limit; k++) {
            table.put(k, k * 2L);
        }
        assertEquals(limit + 1L, table.size());
        assertThrows(IllegalStateException.class, () -> table.put(9999L, 1L));
        table.integrityCheck();

        // Snapshot still sees all original keys
        assertEquals(limit + 1L, snap.size());
        assertEquals(999L, snap.get(seed));
        for (long k = 1; k <= limit; k++) {
            assertEquals(k * 10L, snap.get(k));
        }

        // Merge must apply deletes first so base never overflows and never resizes
        snap.close();
        assertTrue(table.mergeIfReleased());
        assertEquals(capacity, table.capacity());
        assertEquals(limit + 1L, table.size());
        assertEquals(888L, table.get(seed));
        for (long k = 1; k <= limit; k++) {
            assertFalse(table.containsKey(k));
        }
        for (long k = 101; k <= 100 + limit; k++) {
            assertEquals(k * 2L, table.get(k));
        }
        table.integrityCheck();
    }

    @Test
    public void max_capacity_and_ensure_capacity_during_snapshot() {
        final int maxCap = 64;
        final int limit = (int) HashingUtils.maxEntries(maxCap, HashingUtils.DEFAULT_MAX_LOAD); // 60
        final var table = LongLongSnapshotHashtable.builder().expectedSize(9).maxCapacity(maxCap).build();
        assertEquals(16, table.capacity());

        for (long k = 1; k <= 5; k++) {
            table.put(k, k);
        }

        final var snap = table.snapshot();
        // Validation happens immediately during snapshot
        assertThrows(IllegalArgumentException.class, () -> table.ensureCapacity(-1));
        assertThrows(IllegalArgumentException.class, () -> table.ensureCapacity(limit + 1));
        table.ensureCapacity(30); // requires 64 slots, deferred until merge
        assertEquals(16, table.capacity()); // base frozen during snapshot

        for (long k = 6; k <= limit; k++) {
            table.put(k, k);
        }
        assertEquals(limit, table.size());
        assertThrows(IllegalStateException.class, () -> table.put(limit + 1L, 1L));

        assertEquals(5L, snap.size());
        snap.close();
        assertTrue(table.mergeIfReleased());
        assertEquals(maxCap, table.capacity());
        assertEquals(limit, table.size());
        for (long k = 1; k <= limit; k++) {
            assertEquals(k, table.get(k));
        }
        table.integrityCheck();
    }

    @Test
    public void ensure_capacity_deferred_until_merge_even_with_no_writes() {
        final var table = new LongLongSnapshotHashtable(9);
        table.put(1L, 10L);
        assertEquals(16, table.capacity());

        final var snap = table.snapshot();
        table.ensureCapacity(10_000);
        assertEquals(16, table.capacity());
        assertEquals(10L, snap.get(1L));
        snap.close();

        assertTrue(table.mergeIfReleased());
        assertEquals(16384, table.capacity());
        assertEquals(10L, table.get(1L));
        table.integrityCheck();
    }

    @Test
    public void seed_key_and_missing_value_all_transitions_during_snapshot() {
        final long seed = HashingUtils.SEED;
        final long missing = -999L;
        final var table = LongLongSnapshotHashtable.builder().expectedSize(16).missingValue(missing).build();

        // Case 1: SEED absent in base -> PUT_NEW(missing) -> update -> remove -> re-put -> merge
        final var snap1 = table.snapshot();
        assertFalse(snap1.containsKey(seed));
        assertEquals(missing, snap1.get(seed));
        assertEquals(missing, table.put(seed, missing));
        assertTrue(table.containsKey(seed));
        assertEquals(missing, table.get(seed));
        assertEquals(missing, table.getOrDefault(seed, 5L));
        assertEquals(missing, table.putIfAbsent(seed, 123L));
        assertEquals(missing, table.get(seed));
        assertTrue(table.remove(seed, missing));
        assertFalse(table.containsKey(seed));
        assertEquals(7L, table.addAndGet(seed, 7L));
        assertEquals(7L, table.computeIfAbsent(seed, k -> 999L));
        assertFalse(snap1.containsKey(seed));
        snap1.close();
        assertTrue(table.mergeIfReleased());
        assertTrue(table.containsKey(seed));
        assertEquals(7L, table.get(seed));
        table.integrityCheck();

        // Case 2: SEED present in base -> PUT_OVERWRITE -> DELETE -> PUT_OVERWRITE -> DELETE -> merge
        final var snap2 = table.snapshot();
        assertEquals(7L, table.put(seed, 14L));
        assertEquals(14L, table.addAndGet(seed, 0L));
        assertEquals(14L, table.remove(seed));
        assertFalse(table.containsKey(seed));
        assertEquals(missing, table.get(seed));
        assertEquals(missing, table.remove(seed));
        assertEquals(missing, table.putIfAbsent(seed, missing));
        assertTrue(table.containsKey(seed));
        assertEquals(missing, table.getOrDefault(seed, 1L));
        assertTrue(table.remove(seed, missing));
        assertFalse(table.containsKey(seed));
        assertTrue(snap2.containsKey(seed));
        assertEquals(7L, snap2.get(seed));
        snap2.close();
        assertTrue(table.mergeIfReleased());
        assertFalse(table.containsKey(seed));
        assertEquals(missing, table.get(seed));
        table.integrityCheck();
    }

    @Test
    public void combined_iteration_streams_and_toString_during_snapshot() {
        final long seed = HashingUtils.SEED;
        final var table = new LongLongSnapshotHashtable(16);
        table.put(seed, 100L);
        table.put(1L, 10L);
        table.put(2L, 20L);
        table.put(3L, 30L);

        try (var snap = table.snapshot()) {
            table.put(2L, 200L);   // PUT_OVERWRITE
            table.remove(3L);      // DELETE
            table.put(4L, 40L);    // PUT_NEW
            table.put(seed, 101L); // SEED PUT_OVERWRITE

            final Map<Long, Long> expected = Map.of(seed, 101L, 1L, 10L, 2L, 200L, 4L, 40L);
            assertEquals(expected, collectEntries(table));
            assertStreamsMatch(table, expected);
            assertEquals(seed, table.keysStream().findFirst().orElseThrow());
            assertTrue(table.toString(), table.toString().startsWith("{" + seed + "=101, "));
            table.integrityCheck();

            // After clear() + re-insert during same snapshot
            table.clear();
            assertEquals("{}", table.toString());
            assertEquals(0L, table.keysStream().count());
            assertEquals(0L, table.valuesStream().count());

            table.put(seed, 5L);
            table.put(9L, 90L);
            final Map<Long, Long> expectedAfterClear = Map.of(seed, 5L, 9L, 90L);
            assertEquals(expectedAfterClear, collectEntries(table));
            assertStreamsMatch(table, expectedAfterClear);
            assertEquals(seed, table.keysStream().findFirst().orElseThrow());
            assertTrue(table.toString(), table.toString().startsWith("{" + seed + "=5, "));

            // Snapshot remained intact
            assertEquals(Map.of(seed, 100L, 1L, 10L, 2L, 20L, 3L, 30L), collectEntries(snap));
        }
        assertTrue(table.mergeIfReleased());
        assertEquals(Map.of(seed, 5L, 9L, 90L), collectEntries(table));
        table.integrityCheck();
    }

    @Test
    public void computeIfAbsent_mapping_function_may_mutate_table_or_merge_snapshot() {
        final var table = new LongLongSnapshotHashtable(16);
        table.put(1L, 10L);

        final var snap = table.snapshot();
        // Mapping function mutates table heavily during active snapshot
        assertEquals(77L, table.computeIfAbsent(500L, k -> {
            for (long i = 2; i <= 50; i++) {
                table.put(i, i * 2);
            }
            return 77L;
        }));
        assertEquals(77L, table.get(500L));
        assertEquals(51L, table.size());

        // Mapping function closes and merges snapshot mid-call
        snap.close();
        assertEquals(88L, table.computeIfAbsent(600L, k -> {
            assertTrue(table.mergeIfReleased());
            return 88L;
        }));
        assertFalse(table.isSnapshotActive());
        assertEquals(88L, table.get(600L));
        assertEquals(52L, table.size());
        table.integrityCheck();
    }

    /** The new key is a change made after the snapshot, also where the table was in single-table mode before. */
    @Test
    public void computeIfAbsent_mapping_function_may_take_a_snapshot() {
        for (long key : new long[]{4200L, HashingUtils.SEED}) {
            for (int size = 0; size <= 50; size++) { // any load of the table, the next put of a new key resizes it or not
                for (boolean closedBefore : new boolean[]{false, true}) {
                    final var table = new LongLongSnapshotHashtable(16);
                    final Map<Long, Long> expected = new HashMap<>();
                    for (long k = 1; k <= size; k++) {
                        table.put(k, k * 10);
                        expected.put(k, k * 10);
                    }
                    if (closedBefore) {
                        table.snapshot().close();
                    }
                    final var taken = new LongLongSnapshotHashtable.Snapshot[1];
                    assertEquals(7L, table.computeIfAbsent(key, k -> {
                        taken[0] = table.snapshot(5L);
                        return 7L;
                    }));
                    assertFalse(taken[0].containsKey(key));
                    assertEquals(0L, taken[0].get(key));
                    assertEquals(expected, collectEntries(taken[0]));

                    expected.put(key, 7L);
                    assertEquals(1L, table.deltaSize());
                    assertEquals(size + 1L, table.size());
                    assertEquals(expected, collectEntries(table));
                    table.integrityCheck();

                    assertEquals(7L, table.computeIfAbsent(key, k -> 8L));
                    taken[0].close();
                    assertTrue(table.mergeIfReleased());
                    assertEquals(7L, table.computeIfAbsent(key, k -> 8L));
                    assertEquals(expected, collectEntries(table));
                    table.integrityCheck();
                }
            }
        }
    }

    @Test(timeout = 60_000)
    public void snapshot_waits_for_the_open_one_and_has_every_change_made_before_it() throws Exception {
        final var table = new LongLongSnapshotHashtable(64);
        final Map<Long, Long> model = new HashMap<>();
        for (long k = 1; k <= 1000; k++) {
            table.put(k, k);
            model.put(k, k);
        }
        final Map<Long, Long> expectedFirst = Map.copyOf(model);
        final var first = table.snapshot(1L);
        for (long k = 500; k <= 1500; k++) {
            table.put(k, -k);
            model.put(k, -k);
        }
        for (long k = 100; k <= 600; k++) {
            table.remove(k);
            model.remove(k);
        }
        table.put(HashingUtils.SEED, 99L);
        model.put(HashingUtils.SEED, 99L);

        final Thread owner = Thread.currentThread();
        final var closing = new AtomicBoolean();
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            final Future<Map<Long, Long>> readFirst = executor.submit(() -> {
                try (first) {
                    awaitParked(owner);
                    final Map<Long, Long> entries = collectEntries(first);
                    closing.set(true);
                    return entries;
                }
            });
            owner.interrupt();
            final var second = table.snapshot(2L);
            assertTrue(closing.get());
            assertTrue("the interrupt status is kept", Thread.interrupted());
            assertEquals(2L, second.sequence());
            assertTrue(table.isSnapshotActive());
            assertFalse(table.isSnapshotReleased());
            assertEquals(0L, table.deltaSize());

            final Map<Long, Long> expectedSecond = Map.copyOf(model);
            table.clear();
            table.put(1L, 1L);
            assertEquals(expectedFirst, readFirst.get());
            assertEquals(expectedSecond, collectEntries(second));
            second.close();
            assertTrue(table.mergeIfReleased());
            assertEquals(Map.of(1L, 1L), collectEntries(table));
            table.integrityCheck();
        } finally {
            executor.shutdownNow();
        }
    }

    /** The way out for an owner waiting for a lost reader; a reader that turns up later does not pass for a good one. */
    @Test(timeout = 60_000)
    public void snapshot_of_a_stuck_reader_can_be_closed_by_another_thread() throws Exception {
        final var table = new LongLongSnapshotHashtable(64);
        for (long k = 1; k <= 1000; k++) {
            table.put(k, k);
        }
        final var first = table.snapshot(1L);
        for (long k = 1; k <= 1000; k++) {
            table.put(k, -k);
        }
        final Thread owner = Thread.currentThread();
        final var goOn = new CountDownLatch(1);
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            final Future<?> stuck = executor.submit(() -> {
                first.forEach((k, v) -> awaitLatch(goOn));
                return null;
            });
            final Future<?> supervisor = executor.submit(() -> {
                awaitParked(owner);
                first.close();
                return null;
            });
            final var second = table.snapshot(2L);
            supervisor.get();
            goOn.countDown();
            final ExecutionException e = assertThrows(ExecutionException.class, stuck::get);
            assertEquals(IllegalStateException.class, e.getCause().getClass());

            final Map<Long, Long> entries = collectEntries(second);
            assertEquals(1000, entries.size());
            entries.forEach((k, v) -> assertEquals(-k, (long) v));
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Shards on threads of their own, each applies its part of one sequence of commands, and snapshots ordered faster
     * than the one reader writes them: every shard takes every snapshot, and together they are the state at its command.
     */
    @Test(timeout = 120_000)
    public void shards_take_every_snapshot_at_the_same_command_however_slow_the_reader() throws Exception {
        final int shards = 4;
        final int snapshots = 30;
        final int commandsPerSnapshot = 1000;
        final long[] keys = new long[snapshots * commandsPerSnapshot];
        final long[] values = new long[keys.length]; // 0 removes
        final List<Map<Long, Long>> expected = new ArrayList<>();
        final List<Map<Long, Long>> actual = new ArrayList<>();
        final var rand = new SplittableRandom(5);
        final Map<Long, Long> model = new HashMap<>();
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i % 97 == 0 ? HashingUtils.SEED : rand.nextInt(3000);
            values[i] = rand.nextInt(4) == 0 ? 0L : i + 1;
            if (values[i] == 0L) {
                model.remove(keys[i]);
            } else {
                model.put(keys[i], values[i]);
            }
            if ((i + 1) % commandsPerSnapshot == 0) {
                expected.add(Map.copyOf(model));
                actual.add(new ConcurrentHashMap<>());
            }
        }

        final var waits = new AtomicInteger();
        final ExecutorService reader = Executors.newSingleThreadExecutor();
        final ExecutorService owners = Executors.newFixedThreadPool(shards);
        try {
            final List<Future<?>> done = new ArrayList<>();
            for (int n = 0; n < shards; n++) {
                final int shard = n;
                done.add(owners.submit(() -> {
                    final var table = new LongLongSnapshotHashtable(16);
                    final List<Future<?>> reads = new ArrayList<>();
                    for (int i = 0; i < keys.length; i++) {
                        if (Math.floorMod(keys[i], shards) == shard) {
                            if (values[i] == 0L) {
                                table.remove(keys[i]);
                            } else {
                                table.put(keys[i], values[i]);
                            }
                        }
                        if ((i + 1) % commandsPerSnapshot == 0) {
                            if (table.isSnapshotActive() && !table.isSnapshotReleased()) {
                                waits.incrementAndGet();
                            }
                            final var snapshot = table.snapshot(i / commandsPerSnapshot);
                            reads.add(reader.submit(() -> {
                                try (snapshot) {
                                    Thread.sleep(1);
                                    actual.get((int) snapshot.sequence()).putAll(collectEntries(snapshot));
                                }
                                return null;
                            }));
                        }
                    }
                    for (Future<?> read : reads) {
                        read.get();
                    }
                    assertTrue(table.mergeIfReleased());
                    table.integrityCheck();
                    return null;
                }));
            }
            for (Future<?> owner : done) {
                owner.get();
            }
        } finally {
            owners.shutdownNow();
            reader.shutdownNow();
        }
        assertTrue("no snapshot had to wait, nothing tested", waits.get() > 0);
        for (int i = 0; i < snapshots; i++) {
            assertEquals("snapshot " + i, expected.get(i), actual.get(i));
        }
    }

    /** Until the thread waits for a snapshot to be closed: there is nothing else it parks on in these tests. */
    private static void awaitParked(Thread thread) {
        while (thread.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    public void steady_state_snapshot_cycles_reuse_delta_without_allocating_per_write() {
        final int size = 50_000;
        final var table = new LongLongSnapshotHashtable(size);
        final var rand = new SplittableRandom(7);
        final long[] keys = new long[size];
        for (int i = 0; i < size; i++) {
            keys[i] = rand.nextLong();
            table.put(keys[i], i);
        }

        final var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        final long threadId = Thread.currentThread().threadId();

        long before = 0;
        final int writes = 200_000;
        for (int round = 0; round < 2; round++) { // first round warms up delta capacity
            before = threads.getThreadAllocatedBytes(threadId);
            var snap = table.snapshot(0);
            for (int i = 1; i <= writes; i++) {
                table.put(keys[i % 1000], i);
                if (i % 1000 == 0) {
                    snap.close();
                    table.mergeIfReleased();
                    snap = table.snapshot(i);
                }
            }
            snap.close();
            table.mergeIfReleased();
        }
        final double bytesPerWrite = (double) (threads.getThreadAllocatedBytes(threadId) - before) / writes;
        assertTrue("bytes per write " + bytesPerWrite, bytesPerWrite < 2.0);
    }

    /** One quiet snapshot between busy ones must not cost the next busy one a delta grown from the start. */
    @Test
    public void alternating_busy_and_quiet_snapshots_keep_the_delta() {
        final var table = new LongLongSnapshotHashtable(16_384);
        putAndMerge(table, 10_000);
        final int capacity = table.deltaCapacity();
        assertTrue(capacity > 4096);
        for (int cycle = 0; cycle < 50; cycle++) {
            putAndMerge(table, cycle % 8 == 0 ? 10_000 : 1);
            assertEquals("cycle " + cycle, capacity, table.deltaCapacity());
            table.integrityCheck();
        }
    }

    @Test
    public void oversized_delta_is_replaced_after_quiet_snapshots_in_a_row() {
        final var table = new LongLongSnapshotHashtable(16_384);
        putAndMerge(table, 10_000);
        final int capacity = table.deltaCapacity();
        for (int quiet = 1; quiet < 8; quiet++) {
            putAndMerge(table, quiet == 3 ? 200 : 1);
            assertEquals(capacity, table.deltaCapacity());
        }
        putAndMerge(table, 1);
        assertEquals(512, table.deltaCapacity()); // takes the 200 keys of the largest of the quiet ones
        putAndMerge(table, 200);
        assertEquals(512, table.deltaCapacity());
        assertEquals(10_000L, table.size());
        table.integrityCheck();
    }

    @Test
    public void expected_delta_size_is_allocated_once_and_kept() {
        final var table = LongLongSnapshotHashtable.builder().expectedSize(20_000).expectedDeltaSize(10_000).build();
        assertEquals(16_384, table.deltaCapacity());
        for (int cycle = 0; cycle < 20; cycle++) {
            final var snapshot = table.snapshot(cycle);
            for (long k = 1; k <= (cycle == 0 ? 10_000 : 1); k++) {
                table.put(k, k + cycle);
                assertEquals(16_384, table.deltaCapacity());
            }
            snapshot.close();
            assertTrue(table.mergeIfReleased());
            assertEquals(16_384, table.deltaCapacity());
        }
        table.integrityCheck();
    }

    private static void putAndMerge(LongLongSnapshotHashtable table, int keys) {
        final var snapshot = table.snapshot();
        for (long k = 1; k <= keys; k++) {
            table.put(k, k);
        }
        snapshot.close();
        assertTrue(table.mergeIfReleased());
    }

    /**
     * close() before the last read is a bug of the caller; the reader must learn about it rather than return entries
     * of a later state as those of the snapshot.
     */
    @Test
    public void iteration_overtaken_by_close_fails() {
        final var table = new LongLongSnapshotHashtable(1000);
        for (long k = 1; k <= 1000; k++) {
            table.put(k, k);
        }
        final var snapshot = table.snapshot(5L);
        final int[] visited = {0};
        final long[] ofLaterState = {0};
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> snapshot.forEach((k, v) -> {
            if (++visited[0] == 10) {
                for (long key = 1; key <= 1000; key++) {
                    table.put(key, -key);
                }
                snapshot.close();
                assertTrue(table.mergeIfReleased());
            }
            if (v < 0) {
                ofLaterState[0]++;
            }
        }));
        assertTrue(e.getMessage(), e.getMessage().contains("closed while it was being read"));
        assertEquals(1000, visited[0]);
        assertTrue(ofLaterState[0] > 0); // what the exception is about
        table.integrityCheck();
    }

    /**
     * The order of the entries and the capacity follow from the operations and the points of the merges. The same
     * operations with other merge points give the same entries, but not the same order: merge points must not be left
     * to the timing of the reader where the order matters.
     */
    @Test
    public void iteration_order_follows_from_the_operations_and_the_merge_points() {
        final var merged5001 = runWithMergeAt(5001);
        final var merged9000 = runWithMergeAt(9000);
        assertEquals(collectEntries(merged5001), collectEntries(merged9000));

        final long[] order = merged9000.keysStream().toArray();
        assertArrayEquals(order, runWithMergeAt(9000).keysStream().toArray());
        assertEquals(merged9000.capacity(), runWithMergeAt(9000).capacity());
        assertFalse(Arrays.equals(order, merged5001.keysStream().toArray()));
    }

    /** The merge points are those of snapshot() then, and these are operations: no matter when the readers close. */
    @Test
    public void iteration_order_does_not_depend_on_the_readers_if_only_snapshot_merges() {
        final var closedAtOnce = runWithMergesInSnapshot(1);
        final var closedLate = runWithMergesInSnapshot(2999);
        assertArrayEquals(closedAtOnce.keysStream().toArray(), closedLate.keysStream().toArray());
        assertArrayEquals(closedAtOnce.valuesStream().toArray(), closedLate.valuesStream().toArray());
        assertEquals(closedAtOnce.capacity(), closedLate.capacity());
    }

    private static LongLongSnapshotHashtable runWithMergesInSnapshot(int closeAfter) {
        final var table = new LongLongSnapshotHashtable(16);
        final var rand = new SplittableRandom(2);
        LongLongSnapshotHashtable.Snapshot snapshot = null;
        for (int i = 0; i < 30_000; i++) {
            if (i % 3000 == 0) {
                snapshot = table.snapshot(i);
            } else if (i % 3000 == closeAfter) {
                snapshot.close();
            }
            final long key = rand.nextInt(6000);
            if (rand.nextInt(3) == 0) {
                table.remove(key);
            } else {
                table.put(key, i);
            }
        }
        table.integrityCheck();
        return table;
    }

    private static LongLongSnapshotHashtable runWithMergeAt(int mergeAt) {
        final var table = new LongLongSnapshotHashtable(16);
        final var rand = new SplittableRandom(1);
        LongLongSnapshotHashtable.Snapshot snapshot = null;
        for (int i = 0; i < 20_000; i++) {
            if (i == 5000) {
                snapshot = table.snapshot(i);
            }
            if (i == mergeAt) {
                snapshot.close();
                assertTrue(table.mergeIfReleased());
            }
            final long key = rand.nextInt(6000);
            if (rand.nextInt(3) == 0) {
                table.remove(key);
            } else {
                table.put(key, i);
            }
        }
        table.integrityCheck();
        return table;
    }

    /** {@link SmallHeap} in a JVM of its own. */
    @Test
    public void failed_allocation_leaves_the_table_consistent() throws Exception {
        final Process process = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx64m",
                "-Dexchange.hashtable.seed=" + HashingUtils.SEED,
                "-cp", System.getProperty("java.class.path"), SmallHeap.class.getName())
                .redirectErrorStream(true)
                .start();
        try {
            final String output = new String(process.getInputStream().readAllBytes());
            assertTrue(process.waitFor(60, TimeUnit.SECONDS));
            assertEquals(output, 0, process.exitValue());
        } finally {
            process.destroyForcibly();
        }
    }

    public static final class SmallHeap {

        public static void main(String[] args) {
            mergeThatCanNotGrowTheBase(false);
            mergeThatCanNotGrowTheBase(true);
            deltaThatCanNotGrow();
        }

        private static void mergeThatCanNotGrowTheBase(boolean cleared) {
            final long seed = HashingUtils.SEED;
            final var table = new LongLongSnapshotHashtable(16);
            for (long k = 1; k <= 10; k++) {
                table.put(k, k);
            }
            final var snapshot = table.snapshot();
            if (cleared) {
                table.clear();
            }
            table.put(seed, 5L);
            table.remove(1L);
            table.put(2L, 20L);
            table.put(100L, 100L);
            final Map<Long, Long> expected = collectEntries(table);
            table.ensureCapacity(100_000_000); // long[2^29], at the merge
            snapshot.close();
            assertThrows(OutOfMemoryError.class, table::mergeIfReleased);

            assertTrue(table.isSnapshotReleased());
            table.integrityCheck();
            assertEquals(expected, collectEntries(table));
            assertEquals(5L, table.remove(seed));
            assertFalse(table.containsKey(seed));
            assertEquals(0L, table.get(seed));
            expected.remove(seed);

            assertTrue(table.mergeIfReleased()); // not the same allocation again
            table.integrityCheck();
            assertEquals(expected, collectEntries(table));
        }

        private static void deltaThatCanNotGrow() {
            final var table = new LongLongSnapshotHashtable(16);
            final var snapshot = table.snapshot();
            long key = 1;
            try {
                for (; ; key++) {
                    table.put(key, key);
                }
            } catch (OutOfMemoryError expected) {
                // the heap has no room for the next delta
            }
            final long refused = key;
            assertFalse(table.containsKey(refused));
            assertEquals(refused - 1, table.size());
            assertEquals(refused - 1, table.deltaSize());
            assertEquals(refused - 1, table.get(refused - 1));
            assertEquals(refused - 1, table.remove(refused - 1));
            assertEquals(refused - 2, table.size());
            assertEquals(0L, table.put(refused, 1L)); // the removal made room for one
            table.integrityCheck();
            assertEquals(0L, snapshot.size());
        }
    }

    private static Map<Long, Long> collectEntries(ILongLongHashtable table) {
        final Map<Long, Long> out = new HashMap<>();
        table.forEach((k, v) -> assertNull("duplicate key " + k, out.put(k, v)));
        return out;
    }

    private static Map<Long, Long> collectEntries(LongLongSnapshotHashtable.Snapshot snapshot) {
        final Map<Long, Long> out = new HashMap<>();
        snapshot.forEach((k, v) -> assertNull("duplicate key " + k, out.put(k, v)));
        assertEquals(snapshot.size(), out.size());
        return out;
    }

    private static void assertStreamsMatch(ILongLongHashtable table, Map<Long, Long> expected) {
        final long[] keys = table.keysStream().toArray();
        final long[] values = table.valuesStream().toArray();
        assertEquals(expected.size(), keys.length);
        assertEquals(expected.size(), values.length);
        final List<Long> keyList = new ArrayList<>(keys.length);
        for (int i = 0; i < keys.length; i++) {
            assertEquals("mismatch at index " + i + " for key " + keys[i],
                    expected.get(keys[i]), Long.valueOf(values[i]));
            keyList.add(keys[i]);
        }
        assertEquals(expected.keySet(), keyList.stream().collect(Collectors.toSet()));
    }

    private static long orElse(Long value, long missing) {
        return value == null ? missing : value;
    }
}
