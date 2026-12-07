package exchange.core2.collections.hashtable;

import org.junit.Test;

import java.lang.ref.WeakReference;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class UuidObjectSnapshotHashtableTest {

    private static final UUID NIL = new UUID(0L, 0L);

    /** Mutable value with a nested array that grows, to prove readers never see torn nested structures. */
    static final class MutableRecord {
        long scalar;
        int len;
        long[] items;
        boolean poisoned;

        MutableRecord(long scalar) {
            this.scalar = scalar;
            this.len = 1;
            this.items = new long[]{scalar};
        }

        void append(long v) {
            if (poisoned) {
                throw new AssertionError("mutating a poisoned/released instance");
            }
            scalar ^= v;
            if (len == items.length) {
                items = Arrays.copyOf(items, items.length << 1);
            }
            items[len++] = v;
        }

        void copyFrom(MutableRecord other) {
            if (other.poisoned) {
                throw new AssertionError("copying from a poisoned/released instance");
            }
            this.poisoned = false;
            this.scalar = other.scalar;
            this.len = other.len;
            this.items = Arrays.copyOf(other.items, Math.max(1, other.len));
        }

        MutableRecord deepCopy() {
            final MutableRecord c = new MutableRecord(0L);
            c.copyFrom(this);
            return c;
        }

        long stateHash() {
            if (poisoned) {
                throw new AssertionError("reading a poisoned/released instance");
            }
            long h = HashingUtils.mix64(scalar ^ (len * 0x9e3779b97f4a7c15L));
            for (int i = 0; i < len; i++) {
                h = HashingUtils.mix64(h ^ items[i]);
            }
            return h;
        }

        void poison() {
            poisoned = true;
            scalar = Long.MIN_VALUE;
            len = -1;
            items = null;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof MutableRecord that)) {
                return false;
            }
            if (this.poisoned || that.poisoned) {
                throw new AssertionError("comparing a poisoned instance");
            }
            if (this.scalar != that.scalar || this.len != that.len) {
                return false;
            }
            for (int i = 0; i < len; i++) {
                if (this.items[i] != that.items[i]) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(stateHash());
        }
    }

    /** Pool with strict tracking: detects double release, use-after-release, and leaked instances. */
    static final class TrackingPool implements SnapshotValues<MutableRecord> {
        final Set<MutableRecord> allCreated = Collections.newSetFromMap(new IdentityHashMap<>());
        final Set<MutableRecord> inPool = Collections.newSetFromMap(new IdentityHashMap<>());
        final ArrayDeque<MutableRecord> free = new ArrayDeque<>();
        int copies;
        int releases;

        MutableRecord allocate(long initial) {
            final MutableRecord r = free.pollFirst();
            if (r != null) {
                assertTrue(inPool.remove(r));
                r.poisoned = false;
                r.scalar = initial;
                r.len = 1;
                r.items = new long[]{initial};
                return r;
            }
            final MutableRecord created = new MutableRecord(initial);
            allCreated.add(created);
            return created;
        }

        @Override
        public MutableRecord copy(MutableRecord value) {
            copies++;
            final MutableRecord r = free.pollFirst();
            if (r != null) {
                assertTrue(inPool.remove(r));
                r.copyFrom(value);
                return r;
            }
            final MutableRecord created = value.deepCopy();
            allCreated.add(created);
            return created;
        }

        @Override
        public void release(MutableRecord value) {
            releases++;
            assertNotNull("releasing null", value);
            assertTrue("releasing untracked object", allCreated.contains(value));
            assertFalse("double release detected", value.poisoned);
            assertTrue("double release in pool", inPool.add(value));
            value.poison();
            free.addLast(value);
        }
    }

    private static UuidObjectSnapshotHashtable.Builder<MutableRecord> at065(
            int expectedSize, UnaryOperator<MutableRecord> copier) {
        return UuidObjectSnapshotHashtable.builder(copier)
                .expectedSize(expectedSize)
                .loadFactor(0.65)
                .smallTableLoadFactor(0.65);
    }

    private static UuidObjectSnapshotHashtable.Builder<MutableRecord> at065(
            int expectedSize, SnapshotValues<MutableRecord> values) {
        return UuidObjectSnapshotHashtable.builder(values)
                .expectedSize(expectedSize)
                .loadFactor(0.65)
                .smallTableLoadFactor(0.65);
    }

    @Test
    public void basic_operations_both_key_forms_and_builder_validation() {
        assertThrows(NullPointerException.class,
                () -> UuidObjectSnapshotHashtable.builder((UnaryOperator<MutableRecord>) null));
        assertThrows(NullPointerException.class,
                () -> UuidObjectSnapshotHashtable.builder((SnapshotValues<MutableRecord>) null));
        assertThrows(NullPointerException.class,
                () -> UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy).releaser(null));
        assertThrows(IllegalArgumentException.class,
                () -> UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy).pageSize(8));
        assertThrows(IllegalArgumentException.class,
                () -> UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy).pageSize(24));
        assertThrows(IllegalArgumentException.class,
                () -> UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy).pageSize(128));
        assertThrows(IllegalArgumentException.class,
                () -> UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy).expectedSize(-1).build());
        assertThrows(IllegalArgumentException.class,
                () -> UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy).maxCapacity(3));

        final var table = new UuidObjectSnapshotHashtable<>(MutableRecord::deepCopy);
        assertEquals(UuidObjectSnapshotHashtable.DEFAULT_PAGE_SIZE, table.pageSize());
        assertEquals(0, table.retiredCount());
        assertEquals(0, table.reclaim());
        assertThrows(IllegalArgumentException.class, () -> table.reclaim(-1));

        final UUID a = UUID.randomUUID();
        final long hi = a.getMostSignificantBits();
        final long lo = a.getLeastSignificantBits();
        final var recA = new MutableRecord(10L);

        assertNull(table.get(a));
        assertNull(table.edit(a));
        assertFalse(table.containsKey(a));
        assertFalse(table.delete(a));
        assertNull(table.remove(a));

        table.set(a, recA);
        assertSame(recA, table.get(hi, lo));
        assertSame(recA, table.get(new UUID(hi, lo)));
        assertSame(recA, table.getOrDefault(a, new MutableRecord(99L)));
        assertTrue(table.containsKey(hi, lo));
        assertTrue(table.containsKey(a));
        assertEquals(1L, table.size());

        // No snapshot open -> edit returns same instance
        assertSame(recA, table.edit(hi, lo));
        assertSame(recA, table.edit(a));
        recA.append(20L);

        // editOrCreate
        final var created = table.editOrCreate(1L, 2L, (h, l) -> new MutableRecord(h + l));
        assertEquals(3L, created.scalar);
        assertSame(created, table.editOrCreate(new UUID(1L, 2L), k -> new MutableRecord(999L)));
        assertNull(table.editOrCreate(5L, 6L, (h, l) -> null));
        assertFalse(table.containsKey(5L, 6L));

        // Null checks
        assertThrows(NullPointerException.class, () -> table.set(1L, 2L, null));
        assertThrows(NullPointerException.class, () -> table.set(NIL, null));
        assertThrows(NullPointerException.class, () -> table.putIfAbsent(1L, 2L, null));
        assertThrows(NullPointerException.class, () -> table.putIfAbsent(NIL, null));
        assertThrows(NullPointerException.class, () -> table.get(null));

        // delete and remove
        assertTrue(table.delete(hi, lo));
        assertFalse(table.delete(hi, lo));
        assertSame(created, table.remove(1L, 2L));
        assertNull(table.remove(1L, 2L));
        assertEquals(0L, table.size());
        table.integrityCheck();
    }

    @Test
    public void putIfAbsent_both_key_forms_ownership_and_fixed_capacity() {
        final var pool = new TrackingPool();
        final var table = at065(9, pool).fixedCapacity().maxLoad(0.75).build();

        final var vNil = pool.allocate(0L);
        assertNull(table.putIfAbsent(NIL, vNil));
        final var unusedNil = pool.allocate(999L);
        assertSame(vNil, table.putIfAbsent(0L, 0L, unusedNil));
        pool.release(unusedNil);

        for (long k = 1; k <= 12; k++) {
            final var v = pool.allocate(k);
            assertNull(table.putIfAbsent(k, k, v));
            final var dup = pool.allocate(k + 100);
            assertSame(v, table.putIfAbsent(new UUID(k, k), dup));
            pool.release(dup);
        }
        assertEquals(13L, table.size());

        // At full load: existing key returns existing without throwing, new key throws without mutating
        final var dup1 = pool.allocate(999L);
        assertEquals(1L, table.putIfAbsent(1L, 1L, dup1).scalar);
        pool.release(dup1);
        final var overflow = pool.allocate(1000L);
        assertThrows(IllegalStateException.class, () -> table.putIfAbsent(100L, 1L, overflow));
        pool.release(overflow);

        // During open snapshot: putIfAbsent on absent key installs owned entry (0 copies on edit)
        try (var snap = table.snapshot(1L)) {
            assertTrue(table.delete(2L, 2L));
            final var fresh = pool.allocate(222L);
            assertNull(table.putIfAbsent(200L, 2L, fresh));
            final int copiesBefore = pool.copies;
            assertSame(fresh, table.edit(200L, 2L));
            assertEquals(copiesBefore, pool.copies);

            // Existing entry returned by putIfAbsent is read-only; editing it copies once
            final var existing3 = table.putIfAbsent(3L, 3L, pool.allocate(333L));
            assertEquals(3L, existing3.scalar);
            assertNotSame(existing3, table.edit(3L, 3L));
            assertEquals(copiesBefore + 1, pool.copies);
            assertEquals(2L, snap.get(2L, 2L).scalar);
            assertNull(snap.get(200L, 2L));
        }
        table.clear();
        table.reclaim();
        table.integrityCheck();
    }

    @Test
    public void nil_and_half_zero_keys_with_snapshots() {
        final var table = new UuidObjectSnapshotHashtable<>(MutableRecord::deepCopy);
        final long[][] keys = {{0, 0}, {0, 1}, {1, 0}, {0, -1}, {-1, 0}, {Long.MIN_VALUE, 0}, {-1, -1}};
        for (int i = 0; i < keys.length; i++) {
            table.set(keys[i][0], keys[i][1], new MutableRecord(i + 1L));
        }

        try (var snap = table.snapshot(10L)) {
            assertEquals(keys.length, snap.size());
            assertEquals(10L, snap.sequence());
            final MutableRecord origNil = snap.get(NIL);
            final MutableRecord editedNil = table.edit(NIL);
            assertNotSame(origNil, editedNil);
            editedNil.append(100L);
            assertSame(editedNil, table.edit(0L, 0L));

            final MutableRecord editedHalf = table.edit(0L, 1L);
            editedHalf.append(200L);

            final List<UUID> visited = new ArrayList<>();
            snap.forEach((h, l, v) -> {
                visited.add(new UUID(h, l));
                assertEquals(1, v.len);
            });
            assertEquals(NIL, visited.get(0));
            assertEquals(keys.length, visited.size());
            assertEquals(1L, origNil.scalar);
            assertEquals(2L, snap.get(0L, 1L).scalar);
            assertTrue(snap.containsKey(NIL));
            assertTrue(snap.containsKey(0L, 1L));
            assertFalse(snap.containsKey(99L, 99L));

            final MutableRecord removedNil = table.remove(NIL);
            assertSame(editedNil, removedNil);
            assertFalse(table.containsKey(NIL));
            assertEquals(1L, snap.get(NIL).scalar);
            table.integrityCheck();
        }
        table.integrityCheck();
    }

    @Test
    public void copier_invocation_counts_and_ownership_rules() {
        final AtomicInteger copyCount = new AtomicInteger();
        final var pool = new TrackingPool();
        final SnapshotValues<MutableRecord> instrumented = new SnapshotValues<>() {
            @Override
            public MutableRecord copy(MutableRecord value) {
                copyCount.incrementAndGet();
                return pool.copy(value);
            }

            @Override
            public void release(MutableRecord value) {
                pool.release(value);
            }
        };

        final var table = UuidObjectSnapshotHashtable.builder(instrumented).expectedSize(64).build();
        final UUID k1 = new UUID(1L, 1L);
        final UUID k2 = new UUID(2L, 2L);
        final UUID k3 = new UUID(3L, 3L);
        final UUID k4 = new UUID(4L, 4L);
        final UUID kNew = new UUID(5L, 5L);

        final var v1 = pool.allocate(10L);
        final var v2 = pool.allocate(20L);
        final var v3 = pool.allocate(30L);
        final var v4 = pool.allocate(40L);
        table.set(k1, v1);
        table.set(k2, v2);
        table.set(k3, v3);
        table.set(k4, v4);

        final var snap = table.snapshot(1L);
        assertEquals(0, copyCount.get());

        // set(k, sameInstance) is a no-op
        table.set(k1, v1);
        assertEquals(0, copyCount.get());
        assertEquals(0, pool.releases);
        assertEquals(0, table.retiredCount());

        // 1,000 edits of the same frozen key invoke copy once
        final var edited1 = table.edit(k1);
        assertNotSame(v1, edited1);
        assertEquals(1, copyCount.get());
        for (int i = 0; i < 1000; i++) {
            assertSame(edited1, table.edit(k1));
            edited1.append(i);
        }
        assertEquals(1, copyCount.get());
        assertEquals(10L, snap.get(k1).scalar);

        // delete() invokes copy 0 times
        assertTrue(table.delete(k2));
        assertEquals(1, copyCount.get());
        assertEquals(20L, snap.get(k2).scalar);

        // remove() on a snapshot-visible key invokes copy once
        final var taken3 = table.remove(k3);
        assertNotSame(v3, taken3);
        assertEquals(2, copyCount.get());
        taken3.append(999L);
        assertEquals(30L, snap.get(k3).scalar);

        // remove() on an owned key invokes copy 0 times
        final var taken1 = table.remove(k1);
        assertSame(edited1, taken1);
        assertEquals(2, copyCount.get());

        // set() on a snapshot-visible key invokes copy 0 times
        final var replacement4 = pool.allocate(44L);
        table.set(k4, replacement4);
        assertEquals(2, copyCount.get());
        assertEquals(40L, snap.get(k4).scalar);

        // New entry inserted after snapshot: 0 copies on edit and remove
        final var vNew = pool.allocate(50L);
        table.set(kNew, vNew);
        assertSame(vNew, table.edit(kNew));
        assertSame(vNew, table.remove(kNew));
        assertEquals(2, copyCount.get());

        assertEquals(4, table.retiredCount());
        assertEquals(0, table.reclaim());

        snap.close();
        assertEquals(2, table.reclaim(2));
        assertEquals(2, table.retiredCount());
        assertEquals(2, table.reclaim(10));
        assertEquals(0, table.retiredCount());
        assertTrue(v1.poisoned && v2.poisoned && v3.poisoned && v4.poisoned);
        assertFalse(taken1.poisoned || taken3.poisoned || vNew.poisoned || replacement4.poisoned);

        pool.release(taken1);
        pool.release(taken3);
        pool.release(vNew);
        table.clear();
        assertEquals(pool.allCreated.size(), pool.inPool.size());
        table.integrityCheck();
    }

    /** If a newer snapshot closes while an older one stays open, values unseen by any open snapshot are not copied. */
    @Test
    public void newer_closed_snapshot_does_not_cause_unnecessary_copies() {
        final var pool = new TrackingPool();
        final var table = UuidObjectSnapshotHashtable.builder(pool).expectedSize(64).pageSize(16).build();

        final UUID oldKey = new UUID(1L, 1L);
        final UUID newKey = new UUID(2L, 2L);
        table.set(oldKey, pool.allocate(10L));

        final var s0 = table.snapshot(0L);
        // Inserted AFTER s0 -> s0 cannot see newKey or NIL
        final var vNew = pool.allocate(20L);
        final var vNil = pool.allocate(30L);
        table.set(newKey, vNew);
        table.set(NIL, vNil);

        final var s1 = table.snapshot(1L);
        s1.close(); // s1 is gone; only s0 remains open!

        final int copiesBefore = pool.copies;
        assertSame(vNew, table.edit(newKey));
        vNew.append(1L);
        assertSame(vNil, table.edit(NIL));
        vNil.append(1L);
        assertSame(vNew, table.remove(newKey));
        pool.release(vNew);
        assertEquals("values unseen by any open snapshot must not be copied", copiesBefore, pool.copies);

        // oldKey IS still visible to s0 -> MUST still copy!
        final var editedOld = table.edit(oldKey);
        assertEquals(copiesBefore + 1, pool.copies);
        editedOld.append(99L);
        assertEquals(10L, s0.get(oldKey).scalar);
        assertNull(s0.get(newKey));
        assertNull(s0.get(NIL));

        s0.close();
        table.clear();
        table.reclaim();
        assertEquals(pool.allCreated.size(), pool.inPool.size());
        table.integrityCheck();
    }

    /** Explicit GC mode works even for wrapped UnaryOperator classes — never retains retired objects. */
    @Test
    public void gc_mode_wrapped_unary_operator_never_retains_retired_objects() {
        final UnaryOperator<MutableRecord> wrappedCopier = new UnaryOperator<>() {
            @Override
            public MutableRecord apply(MutableRecord value) {
                return value.deepCopy();
            }
        };
        final var table = UuidObjectSnapshotHashtable.builder(wrappedCopier).expectedSize(1024).build();
        for (long k = 1; k <= 1000; k++) {
            table.set(k, k, new MutableRecord(k));
        }
        try (var snap = table.snapshot(1L)) {
            for (int round = 0; round < 20; round++) {
                for (long k = 1; k <= 1000; k++) {
                    table.set(k, k, new MutableRecord(k + round));
                }
            }
            assertEquals(0, table.retiredCount());
            assertEquals(0, table.reclaim());
        }
        table.integrityCheck();

        // Explicit .releaser(...) enables pool mode cleanly
        final AtomicInteger released = new AtomicInteger();
        final var pooledViaBuilder = UuidObjectSnapshotHashtable.builder(wrappedCopier)
                .releaser(v -> released.incrementAndGet())
                .build();
        pooledViaBuilder.set(1L, 1L, new MutableRecord(1L));
        final var s = pooledViaBuilder.snapshot();
        pooledViaBuilder.delete(1L, 1L);
        assertEquals(1, pooledViaBuilder.retiredCount());
        assertEquals(0, released.get());
        s.close();
        assertEquals(1, pooledViaBuilder.reclaim());
        assertEquals(1, released.get());
    }

    /** clear() must finish clearing the table BEFORE calling release(), even when release() throws. */
    @Test
    public void clear_throwing_releaser_leaves_table_empty_and_consistent() {
        for (int scenario = 0; scenario < 3; scenario++) {
            final AtomicInteger releaseCalls = new AtomicInteger();
            final var table = UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy)
                    .expectedSize(64)
                    .releaser(v -> {
                        if (releaseCalls.incrementAndGet() == 5) {
                            throw new IllegalStateException("pool failure");
                        }
                    })
                    .build();

            table.set(NIL, new MutableRecord(0L));
            for (long k = 1; k <= 40; k++) {
                table.set(k, k, new MutableRecord(k));
            }

            UuidObjectSnapshotHashtable.Snapshot<MutableRecord> snap = null;
            if (scenario == 1) {
                // Open snapshot on current arrays, plus owned post-snapshot entries that release immediately on clear
                snap = table.snapshot(1L);
                for (long k = 1; k <= 15; k++) {
                    table.edit(k, k).append(100L);
                }
            } else if (scenario == 2) {
                // Open snapshot on older generation (after rehash, newestNode == null)
                snap = table.snapshot(1L);
                table.ensureCapacity(500);
                for (long k = 1; k <= 15; k++) {
                    table.edit(k, k).append(100L);
                }
            }

            assertThrows("scenario " + scenario, IllegalStateException.class, table::clear);
            assertEquals("scenario " + scenario, 0L, table.size());
            assertNull("scenario " + scenario, table.get(NIL));
            for (long k = 1; k <= 40; k++) {
                assertNull("scenario " + scenario + " key " + k, table.get(k, k));
                assertFalse("scenario " + scenario + " key " + k, table.containsKey(k, k));
            }
            table.integrityCheck();

            if (snap != null) {
                assertEquals(41L, snap.size());
                assertEquals(0L, snap.get(NIL).scalar);
                for (long k = 1; k <= 40; k++) {
                    assertEquals(k, snap.get(k, k).scalar);
                }
                snap.close();
            }
        }
    }

    /** Retaining closed Snapshot handles must not pin table arrays, saved pages, or later snapshots' PageNodes. */
    @Test
    public void closed_snapshots_do_not_pin_memory_across_many_snapshots() {
        final var table = UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy)
                .expectedSize(256)
                .pageSize(16)
                .build();
        for (long k = 1; k <= 200; k++) {
            table.set(k, k, new MutableRecord(k));
        }

        final List<UuidObjectSnapshotHashtable.Snapshot<MutableRecord>> retainedClosed = new ArrayList<>();
        final List<WeakReference<MutableRecord>> replacedValues = new ArrayList<>();

        UuidObjectSnapshotHashtable.Snapshot<MutableRecord> prev = table.snapshot(0L);
        for (int round = 1; round <= 60; round++) {
            final MutableRecord before = table.get(1L, 1L);
            replacedValues.add(new WeakReference<>(before));
            table.edit(1L, 1L).append(round);
            for (long k = 2; k <= 40; k++) {
                table.edit(k, k).append(round);
            }
            // Overlap prev and next so PageNodes link together, then close prev and keep a strong ref to it
            final var next = table.snapshot(round);
            prev.close();
            assertFalse(prev.holdsInternalReferences());
            retainedClosed.add(prev);
            prev = next;
        }
        prev.close();
        assertFalse(prev.holdsInternalReferences());
        retainedClosed.add(prev);
        // Trigger forgetEnded()
        assertEquals(0, table.openSnapshots());

        // Old replaced values must be collectable even while all 61 closed Snapshot objects remain strongly referenced
        int collected = 0;
        for (int attempt = 0; attempt < 50; attempt++) {
            System.gc();
            collected = 0;
            for (var ref : replacedValues) {
                if (ref.refersTo(null)) {
                    collected++;
                }
            }
            if (collected > 0) {
                break;
            }
        }
        assertTrue("expected replaced values to be GC'd despite retained closed snapshots, kept=" + retainedClosed.size(),
                collected > 0);
        assertEquals(61, retainedClosed.size()); // keep list alive past GC check
        table.integrityCheck();
    }

    @Test
    public void copy_failure_or_invalid_copy_leaves_table_untouched() {
        final AtomicInteger mode = new AtomicInteger(0);
        final UnaryOperator<MutableRecord> flaky = v -> switch (mode.get()) {
            case 1 -> throw new IllegalArgumentException("copy boom");
            case 2 -> null;
            case 3 -> v;
            default -> v.deepCopy();
        };

        final var table = new UuidObjectSnapshotHashtable<>(flaky);
        final UUID k = new UUID(7L, 8L);
        final var orig = new MutableRecord(77L);
        table.set(k, orig);

        try (var snap = table.snapshot(1L)) {
            mode.set(1);
            assertThrows(IllegalArgumentException.class, () -> table.edit(k));
            assertSame(orig, table.get(k));
            assertThrows(IllegalArgumentException.class, () -> table.remove(k));
            assertSame(orig, table.get(k));
            assertEquals(1L, table.size());

            mode.set(2);
            assertThrows(NullPointerException.class, () -> table.edit(k));
            assertThrows(NullPointerException.class, () -> table.remove(k));
            assertSame(orig, table.get(k));

            mode.set(3);
            assertThrows(IllegalStateException.class, () -> table.edit(k));
            assertThrows(IllegalStateException.class, () -> table.remove(k));
            assertSame(orig, table.get(k));
            assertSame(orig, snap.get(k));

            mode.set(0);
            final var copy = table.edit(k);
            assertNotSame(orig, copy);
            copy.append(1L);
            assertEquals(77L, snap.get(k).scalar);
            table.integrityCheck();
        }
    }

    @Test
    public void verification_mode_detects_forgotten_edit_with_key() {
        final var table = UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();
        final UUID k1 = new UUID(11L, 22L);
        final UUID k2 = new UUID(33L, 44L);
        table.set(k1, new MutableRecord(100L));
        table.set(k2, new MutableRecord(200L));
        table.set(NIL, new MutableRecord(300L));

        try (var snap = table.snapshot(99L)) {
            table.edit(k1).append(1L);
            snap.forEach((h, l, v) -> { });

            table.get(k2).append(999L);
            final IllegalStateException eForEach = assertThrows(IllegalStateException.class,
                    () -> snap.forEach((h, l, v) -> { }));
            assertTrue(eForEach.getMessage(), eForEach.getMessage().contains(k2.toString()));
            assertTrue(eForEach.getMessage(), eForEach.getMessage().contains("forgotten edit"));

            final IllegalStateException eGet = assertThrows(IllegalStateException.class, () -> snap.get(k2));
            assertTrue(eGet.getMessage(), eGet.getMessage().contains(k2.toString()));
        }

        try (var snap2 = table.snapshot(100L)) {
            table.get(NIL).append(555L);
            final IllegalStateException eNil = assertThrows(IllegalStateException.class,
                    () -> snap2.forEach((h, l, v) -> { }));
            assertTrue(eNil.getMessage(), eNil.getMessage().contains(NIL.toString()));
        }
    }

    @Test
    public void wrapping_cluster_delete_moves_own_bits_across_page_boundaries() {
        final Random random = new Random(19);
        final int capacity = 32;
        final List<UUID> keys = new ArrayList<>();
        keys.addAll(keysHomedAt(15, capacity, 4, random));
        keys.addAll(keysHomedAt(31, capacity, 4, random));

        for (int pageSize : new int[]{16, 32}) {
            final var pool = new TrackingPool();
            final var table = at065(18, pool).pageSize(pageSize).build();
            assertEquals(capacity, table.capacity());
            for (int i = 0; i < keys.size(); i++) {
                table.set(keys.get(i), pool.allocate(i + 1L));
            }
            final var snap1 = table.snapshot(1L);
            for (int i = 0; i < keys.size(); i += 2) {
                table.edit(keys.get(i)).append(100L);
            }
            assertTrue(table.delete(keys.get(0)));
            assertTrue(table.delete(keys.get(4)));
            table.integrityCheck();

            final int copiesBefore = pool.copies;
            for (int i = 1; i < keys.size(); i++) {
                if (i == 4) {
                    continue;
                }
                table.edit(keys.get(i)).append(200L);
            }
            assertEquals(copiesBefore + 4, pool.copies);

            assertEquals(keys.size(), snap1.size());
            for (int i = 0; i < keys.size(); i++) {
                final var sv = snap1.get(keys.get(i));
                assertNotNull(sv);
                assertEquals(i + 1L, sv.scalar);
                assertEquals(1, sv.len);
            }
            snap1.close();
            table.clear();
            table.reclaim();
            assertEquals(pool.allCreated.size(), pool.inPool.size());
            table.integrityCheck();
        }
    }

    @Test
    public void growth_and_clear_with_open_snapshots_preserve_ownership_and_reclaim() {
        final var pool = new TrackingPool();
        final var table = at065(9, pool).pageSize(16).build();
        assertEquals(16, table.capacity());

        for (long i = 1; i <= 8; i++) {
            table.set(i, i, pool.allocate(i));
        }
        final var snap1 = table.snapshot(1L);
        table.edit(1L, 1L).append(10L);
        for (long i = 9; i <= 60; i++) {
            table.set(i, i, pool.allocate(i));
        }
        assertTrue(table.capacity() >= 64);
        table.integrityCheck();

        final int copiesBefore = pool.copies;
        table.edit(1L, 1L).append(11L);
        table.edit(50L, 50L).append(51L);
        assertEquals(copiesBefore, pool.copies);

        table.edit(2L, 2L).append(22L);
        assertEquals(copiesBefore + 1, pool.copies);

        table.clear();
        assertEquals(0L, table.size());
        table.integrityCheck();

        for (long i = 100; i < 120; i++) {
            table.set(i, i, pool.allocate(i));
        }
        table.set(NIL, pool.allocate(999L));
        final var snap2 = table.snapshot(2L);
        table.set(200L, 200L, pool.allocate(200L));
        table.clear();
        assertEquals(0L, table.size());

        assertEquals(8L, snap1.size());
        for (long i = 1; i <= 8; i++) {
            assertEquals(i, snap1.get(i, i).scalar);
            assertEquals(1, snap1.get(i, i).len);
        }
        assertEquals(21L, snap2.size());
        assertEquals(999L, snap2.get(NIL).scalar);
        for (long i = 100; i < 120; i++) {
            assertEquals(i, snap2.get(i, i).scalar);
        }

        snap2.close();
        assertEquals(0, table.reclaim());

        snap1.close();
        table.reclaim();
        assertEquals(0, table.retiredCount());
        assertEquals(pool.allCreated.size(), pool.inPool.size());
        table.integrityCheck();
    }

    @Test
    public void fixed_capacity_max_load_and_ensure_capacity_with_open_snapshot() {
        final var table = at065(9, MutableRecord::deepCopy).fixedCapacity().maxLoad(0.75).build();
        assertEquals(16, table.capacity());

        table.set(NIL, new MutableRecord(-1L));
        for (long k = 1; k <= 12; k++) {
            table.set(k, k, new MutableRecord(k));
        }
        assertEquals(13L, table.size());

        try (var snap = table.snapshot(1L)) {
            assertThrows(IllegalStateException.class, () -> table.set(100L, 1L, new MutableRecord(1L)));
            assertThrows(IllegalStateException.class,
                    () -> table.editOrCreate(100L, 1L, (h, l) -> new MutableRecord(1L)));
            assertEquals(13L, table.size());
            table.ensureCapacity(13);
            assertThrows(IllegalArgumentException.class, () -> table.ensureCapacity(14));

            table.edit(1L, 1L).append(100L);
            assertTrue(table.delete(2L, 2L));
            table.set(100L, 1L, new MutableRecord(100L));
            assertEquals(13L, table.size());
            assertThrows(IllegalStateException.class, () -> table.set(101L, 1L, new MutableRecord(1L)));

            assertTrue(table.delete(NIL));
            table.set(NIL, new MutableRecord(-2L));
            assertEquals(13L, table.size());
            assertEquals(16, table.capacity());

            assertEquals(-1L, snap.get(NIL).scalar);
            assertEquals(2L, snap.get(2L, 2L).scalar);
            assertNull(snap.get(100L, 1L));
            table.integrityCheck();
        }
    }

    @Test
    public void closed_snapshot_rejects_reads_and_overtaken_forEach_throws() {
        final var table = new UuidObjectSnapshotHashtable<>(MutableRecord::deepCopy);
        for (long k = 1; k <= 200; k++) {
            table.set(k, k, new MutableRecord(k));
        }

        final var snap = table.snapshot(7L);
        assertFalse(snap.isClosed());
        assertEquals(1, table.openSnapshots());
        snap.close();
        snap.close();
        assertTrue(snap.isClosed());
        assertFalse(snap.holdsInternalReferences());
        assertEquals(0, table.openSnapshots());
        assertEquals(200L, snap.size());
        assertEquals(7L, snap.sequence());
        assertThrows(IllegalStateException.class, () -> snap.get(1L, 1L));
        assertThrows(IllegalStateException.class, () -> snap.containsKey(1L, 1L));
        assertThrows(IllegalStateException.class, () -> snap.forEach((h, l, v) -> { }));

        final var snap2 = table.snapshot(8L);
        final int[] visited = {0};
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> snap2.forEach((h, l, v) -> {
            if (++visited[0] == 5) {
                snap2.close();
                for (long k = 1; k <= 200; k++) {
                    table.edit(k, k).append(1L);
                }
            }
        }));
        assertTrue(e.getMessage(), e.getMessage().contains("closed while it was being read"));
        table.integrityCheck();
    }

    @Test
    public void dropped_snapshots_count_as_ended_once_garbage_collected() {
        final var pool = new TrackingPool();
        final var table = UuidObjectSnapshotHashtable.builder(pool).expectedSize(64).build();
        for (long k = 1; k <= 50; k++) {
            table.set(k, k, pool.allocate(k));
        }
        for (int round = 0; round < 5; round++) {
            table.snapshot(round);
            for (long k = 1; k <= 10; k++) {
                table.edit(k, k).append(round);
            }
        }
        assertTrue(table.retiredCount() > 0);
        for (int attempt = 0; attempt < 60 && table.openSnapshots() > 0; attempt++) {
            System.gc();
            try {
                Thread.sleep(10);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        assertEquals(0, table.openSnapshots());
        assertTrue(table.reclaim() > 0);
        assertEquals(0, table.retiredCount());
        table.clear();
        assertEquals(pool.allCreated.size(), pool.inPool.size());
        table.integrityCheck();
    }

    @Test
    public void iteration_order_is_independent_of_reader_timing() {
        final List<UUID> orderNoClose = runDeterministicWorkload(false);
        final List<UUID> orderImmediateClose = runDeterministicWorkload(true);
        assertEquals(orderNoClose, orderImmediateClose);
    }

    private static List<UUID> runDeterministicWorkload(boolean closeImmediately) {
        final var table = new UuidObjectSnapshotHashtable<>(16, MutableRecord::deepCopy);
        final var rand = new SplittableRandom(42L);
        final UUID[] keyPool = buildKeyPool(256, rand);
        final List<UuidObjectSnapshotHashtable.Snapshot<MutableRecord>> held = new ArrayList<>();
        for (int i = 0; i < 5_000; i++) {
            final UUID key = keyPool[rand.nextInt(keyPool.length)];
            final int op = rand.nextInt(6);
            switch (op) {
                case 0 -> table.set(key, new MutableRecord(i));
                case 1 -> {
                    final var r = table.edit(key);
                    if (r != null) {
                        r.append(i);
                    }
                }
                case 2 -> table.editOrCreate(key, k -> new MutableRecord(k.getMostSignificantBits())).append(i);
                case 3 -> table.putIfAbsent(key, new MutableRecord(i));
                case 4 -> table.delete(key);
                default -> table.remove(key);
            }
            if (i % 400 == 0) {
                final var s = table.snapshot(i);
                if (closeImmediately) {
                    s.close();
                } else {
                    held.add(s);
                }
            }
        }
        final List<UUID> order = new ArrayList<>();
        table.forEach((h, l, v) -> order.add(new UUID(h, l)));
        held.forEach(UuidObjectSnapshotHashtable.Snapshot::close);
        table.integrityCheck();
        return order;
    }

    /**
     * Dense-key concurrent stress test across page sizes 16, 32, 64, both GC and Pool modes (with poisoning),
     * up to 3 concurrent reader threads and up to 8 open snapshots. Verifies high edit hit rate and actual copies.
     */
    @Test
    public void concurrent_multi_reader_multi_snapshot_model_test() throws Exception {
        for (int pageSize : new int[]{16, 32, 64}) {
            runConcurrentModel(pageSize, false, 1000L + pageSize);
            runConcurrentModel(pageSize, true, 2000L + pageSize);
        }
    }

    private static void runConcurrentModel(int pageSize, boolean usePool, long seed) throws Exception {
        final TrackingPool pool = usePool ? new TrackingPool() : null;
        final AtomicInteger copyCount = new AtomicInteger();
        final UuidObjectSnapshotHashtable.Builder<MutableRecord> builder = usePool
                ? UuidObjectSnapshotHashtable.builder(new SnapshotValues<MutableRecord>() {
                    @Override
                    public MutableRecord copy(MutableRecord value) {
                        copyCount.incrementAndGet();
                        return pool.copy(value);
                    }

                    @Override
                    public void release(MutableRecord value) {
                        pool.release(value);
                    }
                })
                : UuidObjectSnapshotHashtable.builder(v -> {
                    copyCount.incrementAndGet();
                    return v.deepCopy();
                });

        final var table = builder
                .expectedSize(32)
                .pageSize(pageSize)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final Map<UUID, MutableRecord> model = new HashMap<>();
        final SplittableRandom rand = new SplittableRandom(seed);
        // Dense key pool of 256 keys (including NIL and half-zero keys) so edits/replacements hit existing keys often!
        final UUID[] keyPool = buildKeyPool(256, rand);
        final ExecutorService readers = Executors.newFixedThreadPool(3);
        final ArrayDeque<Future<Void>> inFlight = new ArrayDeque<>();
        final List<Object[]> toCloseLater = new ArrayList<>();

        int editHits = 0;
        int arrayEditHits = 0;

        try {
            for (int op = 0; op < 50_000; op++) {
                final UUID key = keyPool[rand.nextInt(keyPool.length)];
                final long hi = key.getMostSignificantBits();
                final long lo = key.getLeastSignificantBits();
                final int kind = rand.nextInt(11);

                switch (kind) {
                    case 0, 1 -> { // set new or replace
                        final var rec = usePool ? pool.allocate(op) : new MutableRecord(op);
                        table.set(hi, lo, rec);
                        model.put(key, rec.deepCopy());
                    }
                    case 2, 3, 4 -> { // edit existing
                        final var edited = table.edit(hi, lo);
                        final var m = model.get(key);
                        if (m == null) {
                            assertNull(edited);
                        } else {
                            assertNotNull(edited);
                            editHits++;
                            if (!key.equals(NIL)) {
                                arrayEditHits++;
                            }
                            edited.append(op);
                            m.append(op);
                        }
                    }
                    case 5 -> { // editOrCreate
                        final int step = op;
                        final var rec = table.editOrCreate(hi, lo,
                                (h, l) -> usePool ? pool.allocate(step) : new MutableRecord(step));
                        rec.append(step ^ 7L);
                        final var m = model.computeIfAbsent(key, k -> new MutableRecord(step));
                        m.append(step ^ 7L);
                    }
                    case 6 -> { // putIfAbsent
                        final var candidate = usePool ? pool.allocate(op) : new MutableRecord(op);
                        final var existing = table.putIfAbsent(hi, lo, candidate);
                        final var mExisting = model.get(key);
                        if (mExisting == null) {
                            assertNull(existing);
                            model.put(key, candidate.deepCopy());
                        } else {
                            assertEquals(mExisting, existing);
                            if (usePool) {
                                pool.release(candidate);
                            }
                        }
                    }
                    case 7 -> { // delete (fast)
                        final boolean existed = table.delete(hi, lo);
                        assertEquals(model.remove(key) != null, existed);
                    }
                    case 8 -> { // remove (slow, detached copy)
                        final var removed = table.remove(hi, lo);
                        final var m = model.remove(key);
                        if (m == null) {
                            assertNull(removed);
                        } else {
                            assertEquals(m, removed);
                            removed.append(0xDEAD_BEEFL);
                            if (usePool) {
                                pool.release(removed);
                            }
                        }
                    }
                    case 9 -> { // get read-only check
                        final var got = table.get(hi, lo);
                        assertEquals(model.get(key), got);
                        assertEquals(model.containsKey(key), table.containsKey(hi, lo));
                    }
                    default -> {
                        if (rand.nextInt(250) == 0) {
                            table.clear();
                            model.clear();
                        } else if (usePool) {
                            table.reclaim(64);
                        }
                    }
                }
                assertEquals(model.size(), table.size());

                if (op % 600 == 0) {
                    while (inFlight.size() >= 6) {
                        inFlight.pollFirst().get(30, TimeUnit.SECONDS);
                    }
                    final var snap = table.snapshot(op);
                    final Map<UUID, MutableRecord> expected = new HashMap<>(model.size() * 2 + 1);
                    model.forEach((k, v) -> expected.put(k, v.deepCopy()));

                    final boolean keepOpenExtra = toCloseLater.size() < 2 && rand.nextInt(4) == 0;
                    final Future<Void> readerFuture = readers.submit(() -> {
                        try {
                            // Verify point lookups FIRST while pages are hot/unsaved
                            for (UUID k : keyPool) {
                                final var exp = expected.get(k);
                                assertEquals(exp, snap.get(k));
                                assertEquals(exp != null, snap.containsKey(k));
                            }
                            final Map<UUID, MutableRecord> actual = new HashMap<>(expected.size() * 2 + 1);
                            snap.forEach((h, l, v) -> {
                                final UUID k = new UUID(h, l);
                                assertNull("duplicate key in snapshot: " + k, actual.put(k, v.deepCopy()));
                            });
                            assertEquals(expected.size(), snap.size());
                            assertEquals(expected, actual);
                        } finally {
                            if (!keepOpenExtra) {
                                snap.close();
                            }
                        }
                        return null;
                    });
                    if (keepOpenExtra) {
                        toCloseLater.add(new Object[]{snap, readerFuture, expected});
                    } else {
                        inFlight.addLast(readerFuture);
                    }
                }
                if (op % 2400 == 1200 && !toCloseLater.isEmpty()) {
                    final Object[] held = toCloseLater.remove(0);
                    @SuppressWarnings("unchecked")
                    final var heldSnap = (UuidObjectSnapshotHashtable.Snapshot<MutableRecord>) held[0];
                    @SuppressWarnings("unchecked")
                    final var heldFuture = (Future<Void>) held[1];
                    @SuppressWarnings("unchecked")
                    final var heldExpected = (Map<UUID, MutableRecord>) held[2];
                    heldFuture.get(30, TimeUnit.SECONDS);
                    final Map<UUID, MutableRecord> recheck = new HashMap<>(heldExpected.size() * 2 + 1);
                    heldSnap.forEach((h, l, v) -> assertNull(recheck.put(new UUID(h, l), v.deepCopy())));
                    assertEquals(heldExpected, recheck);
                    heldSnap.close();
                }
            }

            while (!inFlight.isEmpty()) {
                inFlight.pollFirst().get(30, TimeUnit.SECONDS);
            }
            for (Object[] held : toCloseLater) {
                @SuppressWarnings("unchecked")
                final var heldSnap = (UuidObjectSnapshotHashtable.Snapshot<MutableRecord>) held[0];
                @SuppressWarnings("unchecked")
                final var heldFuture = (Future<Void>) held[1];
                heldFuture.get(30, TimeUnit.SECONDS);
                heldSnap.close();
            }
            toCloseLater.clear();

            assertTrue("expected high edit hit rate, got editHits=" + editHits, editHits > 5_000);
            assertTrue("expected high array edit hit rate, got arrayEditHits=" + arrayEditHits, arrayEditHits > 5_000);
            assertTrue("expected heavy copy-on-write activity, got copies=" + copyCount.get(), copyCount.get() > 1_000);

            final Map<UUID, MutableRecord> live = new HashMap<>();
            table.forEach((h, l, v) -> assertNull(live.put(new UUID(h, l), v)));
            assertEquals(model, live);
            final List<UUID> streamKeys = table.keysStream().collect(Collectors.toList());
            final List<MutableRecord> streamValues = table.valuesStream().collect(Collectors.toList());
            assertEquals(model.size(), streamKeys.size());
            for (int i = 0; i < streamKeys.size(); i++) {
                assertEquals(model.get(streamKeys.get(i)), streamValues.get(i));
            }
            table.integrityCheck();

            if (usePool) {
                table.clear();
                table.reclaim();
                assertEquals(0, table.retiredCount());
                assertEquals("every created object returned to pool", pool.allCreated.size(), pool.inPool.size());
            }
        } finally {
            readers.shutdownNow();
        }
    }

    /**
     * High-contention concurrent test specifically targeting Snapshot.get / containsKey racing directly against
     * owner mutations (deletes, backward shifts, edits, inserts) on unsaved live pages.
     */
    @Test
    public void concurrent_snapshot_get_race_test() throws Exception {
        final int keyCount = 512;
        final var rand = new SplittableRandom(999L);
        final UUID[] keys = buildKeyPool(keyCount, rand);
        final ExecutorService readers = Executors.newFixedThreadPool(2);
        try {
            for (int pageSize : new int[]{16, 32}) {
                final var table = UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy)
                        .expectedSize(keyCount)
                        .pageSize(pageSize)
                        .build();
                for (int i = 0; i < keyCount; i++) {
                    if (i % 2 == 0) {
                        table.set(keys[i], new MutableRecord(i));
                    }
                }

                for (int round = 1; round <= 120; round++) {
                    final long baseVal = round * 1000L;
                    final boolean[] presentAtSnap = new boolean[keyCount];
                    final long[] expectedScalar = new long[keyCount];
                    for (int i = 0; i < keyCount; i++) {
                        final var v = table.get(keys[i]);
                        presentAtSnap[i] = v != null;
                        if (v != null) {
                            expectedScalar[i] = v.scalar;
                        }
                    }

                    final var snap = table.snapshot(round);
                    final CyclicBarrier start = new CyclicBarrier(3);
                    final Future<Void> r1 = readers.submit(() -> {
                        start.await(10, TimeUnit.SECONDS);
                        for (int pass = 0; pass < 3; pass++) {
                            for (int i = 0; i < keyCount; i++) {
                                final var got = snap.get(keys[i]);
                                if (presentAtSnap[i]) {
                                    assertNotNull("missing key " + i, got);
                                    assertEquals(expectedScalar[i], got.scalar);
                                } else {
                                    assertNull("unexpected key " + i, got);
                                }
                            }
                        }
                        return null;
                    });
                    final Future<Void> r2 = readers.submit(() -> {
                        start.await(10, TimeUnit.SECONDS);
                        for (int pass = 0; pass < 3; pass++) {
                            for (int i = keyCount - 1; i >= 0; i--) {
                                assertEquals(presentAtSnap[i], snap.containsKey(keys[i]));
                            }
                        }
                        return null;
                    });

                    // Owner starts mutating every single page at the exact moment readers start probing!
                    start.await(10, TimeUnit.SECONDS);
                    for (int i = 0; i < keyCount; i++) {
                        if (presentAtSnap[i]) {
                            if ((i + round) % 2 == 0) {
                                table.delete(keys[i]);
                            } else {
                                table.edit(keys[i]).append(baseVal + i);
                            }
                        } else {
                            table.set(keys[i], new MutableRecord(baseVal + i));
                        }
                    }

                    r1.get(15, TimeUnit.SECONDS);
                    r2.get(15, TimeUnit.SECONDS);
                    snap.close();
                }
                table.integrityCheck();
            }
        } finally {
            readers.shutdownNow();
        }
    }

    static final class LinkedOrder {
        final long hi;
        final long lo;
        long price;
        long filled;
        LinkedOrder prev;
        LinkedOrder next;

        LinkedOrder(long hi, long lo, long price, long filled) {
            this.hi = hi;
            this.lo = lo;
            this.price = price;
            this.filled = filled;
        }
    }

    @Test
    public void linked_orders_copy_repointing_keeps_chain_and_snapshots_consistent() throws Exception {
        final LinkedOrder[] head = {null};
        final LinkedOrder[] tail = {null};

        final UnaryOperator<LinkedOrder> orderCopier = orig -> {
            final LinkedOrder copy = new LinkedOrder(orig.hi, orig.lo, orig.price, orig.filled);
            copy.prev = orig.prev;
            copy.next = orig.next;
            if (copy.prev != null) {
                copy.prev.next = copy;
            } else if (head[0] == orig) {
                head[0] = copy;
            }
            if (copy.next != null) {
                copy.next.prev = copy;
            } else if (tail[0] == orig) {
                tail[0] = copy;
            }
            return copy;
        };

        final var table = UuidObjectSnapshotHashtable.builder(orderCopier)
                .expectedSize(64)
                .verifyWith(o -> HashingUtils.mix64(o.price ^ HashingUtils.mix64(o.filled)))
                .build();

        final Map<UUID, Long> modelFilled = new HashMap<>();
        final SplittableRandom rand = new SplittableRandom(77L);
        final ExecutorService reader = Executors.newSingleThreadExecutor();
        final List<Future<Void>> futures = new ArrayList<>();

        try {
            for (int op = 0; op < 20_000; op++) {
                final long hi = rand.nextInt(100) + 1L;
                final long lo = rand.nextInt(3) + 1L;
                final UUID key = new UUID(hi, lo);
                final int kind = rand.nextInt(4);

                if (kind == 0 && !table.containsKey(hi, lo)) {
                    final LinkedOrder o = new LinkedOrder(hi, lo, hi * 10L, 0L);
                    o.prev = tail[0];
                    if (tail[0] != null) {
                        tail[0].next = o;
                    } else {
                        head[0] = o;
                    }
                    tail[0] = o;
                    assertNull(table.putIfAbsent(hi, lo, o));
                    modelFilled.put(key, 0L);
                } else if (kind <= 2 && table.containsKey(hi, lo)) {
                    final LinkedOrder edited = table.edit(hi, lo);
                    edited.filled += 5L;
                    modelFilled.merge(key, 5L, Long::sum);
                } else if (table.containsKey(hi, lo)) {
                    final LinkedOrder existing = table.get(hi, lo);
                    if (existing.prev != null) {
                        existing.prev.next = existing.next;
                    } else {
                        head[0] = existing.next;
                    }
                    if (existing.next != null) {
                        existing.next.prev = existing.prev;
                    } else {
                        tail[0] = existing.prev;
                    }
                    assertTrue(table.delete(hi, lo));
                    modelFilled.remove(key);
                }

                if (op % 500 == 0) {
                    int chainCount = 0;
                    LinkedOrder prev = null;
                    for (LinkedOrder cur = head[0]; cur != null; cur = cur.next) {
                        assertSame(prev, cur.prev);
                        assertSame(cur, table.get(cur.hi, cur.lo));
                        assertEquals(modelFilled.get(new UUID(cur.hi, cur.lo)), Long.valueOf(cur.filled));
                        prev = cur;
                        chainCount++;
                    }
                    assertSame(tail[0], prev);
                    assertEquals(table.size(), chainCount);

                    final var snap = table.snapshot(op);
                    final Map<UUID, Long> expectedSnap = Map.copyOf(modelFilled);
                    futures.add(reader.submit(() -> {
                        try (snap) {
                            final Map<UUID, Long> seen = new HashMap<>();
                            snap.forEach((h, l, o) -> assertNull(seen.put(new UUID(h, l), o.filled)));
                            assertEquals(expectedSnap, seen);
                        }
                        return null;
                    }));
                }
            }
            for (var f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
            table.integrityCheck();
        } finally {
            reader.shutdownNow();
        }
    }

    @Test
    public void mid_iteration_mutations_rehash_and_clear_do_not_affect_snapshot() throws Exception {
        final var table = UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy)
                .expectedSize(64)
                .pageSize(16)
                .verifyWith(MutableRecord::stateHash)
                .build();
        final Map<UUID, MutableRecord> expectedSnap = new HashMap<>();
        table.set(NIL, new MutableRecord(0L));
        expectedSnap.put(NIL, new MutableRecord(0L));
        for (long i = 1; i <= 500; i++) {
            table.set(i, i * 3L, new MutableRecord(i));
            expectedSnap.put(new UUID(i, i * 3L), new MutableRecord(i));
        }

        final var snap = table.snapshot(123L);
        final var paused = new CountDownLatch(1);
        final var ownerDone = new CountDownLatch(1);
        final var executor = Executors.newSingleThreadExecutor();
        try {
            final Future<Map<UUID, MutableRecord>> future = executor.submit(() -> {
                final Map<UUID, MutableRecord> seen = new HashMap<>();
                try (snap) {
                    snap.forEach((h, l, v) -> {
                        assertNull(seen.put(new UUID(h, l), v.deepCopy()));
                        if (seen.size() == 100) {
                            paused.countDown();
                            try {
                                assertTrue(ownerDone.await(10, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        }
                    });
                }
                return seen;
            });

            assertTrue(paused.await(10, TimeUnit.SECONDS));
            for (long i = 1; i <= 250; i++) {
                table.edit(i, i * 3L).append(999L);
            }
            for (long i = 251; i <= 400; i++) {
                assertTrue(table.delete(i, i * 3L));
            }
            for (long i = 1000; i < 4000; i++) {
                table.set(i, i, new MutableRecord(i));
            }
            table.clear();
            table.set(NIL, new MutableRecord(777L));
            table.integrityCheck();

            ownerDone.countDown();
            assertEquals(expectedSnap, future.get(10, TimeUnit.SECONDS));
            assertEquals(1L, table.size());
            assertEquals(777L, table.get(NIL).scalar);
        } finally {
            ownerDone.countDown();
            executor.shutdownNow();
        }
    }

    /** Subprocess OOM safety test: ensureCapacity, growth, AND page copy under heap exhaustion. */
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
            ensureCapacityOom();
            pageCopyOom();
            growthOom();
        }

        private static void ensureCapacityOom() {
            final var table = new UuidObjectSnapshotHashtable<>(16, MutableRecord::deepCopy);
            for (long k = 1; k <= 20; k++) {
                table.set(k, k, new MutableRecord(k));
            }
            final var snap = table.snapshot(1L);
            assertThrows(OutOfMemoryError.class, () -> table.ensureCapacity(100_000_000));
            table.integrityCheck();
            assertEquals(20L, table.size());
            for (long k = 1; k <= 20; k++) {
                assertEquals(k, table.get(k, k).scalar);
                assertEquals(k, snap.get(k, k).scalar);
            }
            snap.close();
        }

        /** Triggers OOM specifically inside copyPage() during delete() while snapshots are open. */
        private static void pageCopyOom() {
            final int keys = 40_000; // 65,536 slots -> 1,024 pages of 64 slots (~1.4 MB of PageImages per snapshot)
            final var table = UuidObjectSnapshotHashtable.builder(MutableRecord::deepCopy)
                    .expectedSize(keys)
                    .pageSize(64)
                    .build();
            final var shared = new MutableRecord(1L);
            for (long k = 1; k <= keys; k++) {
                table.set(k, k, shared);
            }
            // Pin open snapshot, fill heap with small ballast chunks, leave tight headroom so copyPage() hits OOM
            final var snap = table.snapshot(1L);
            final List<byte[]> ballast = new ArrayList<>();
            try {
                while (true) {
                    ballast.add(new byte[64 * 1024]);
                }
            } catch (OutOfMemoryError ignored) {
                for (int i = 0; i < 4 && !ballast.isEmpty(); i++) {
                    ballast.remove(ballast.size() - 1);
                }
            }

            long failedAt = -1L;
            try {
                // delete() allocates NOTHING except PageImage inside copyPage()
                for (long k = 1; k <= keys; k++) {
                    assertTrue(table.delete(k, k));
                }
            } catch (OutOfMemoryError expected) {
                // Capture failed key index via table.size() (can't allocate here, read later after freeing ballast)
                failedAt = keys - table.size() + 1L;
            }
            ballast.clear();
            assertTrue("expected OOM during copyPage() in delete()", failedAt >= 1L && failedAt <= keys);
            table.integrityCheck();
            // Keys before failedAt were deleted; failedAt and everything after must remain intact!
            assertEquals(keys - (failedAt - 1L), table.size());
            assertTrue("failed delete must leave entry intact", table.containsKey(failedAt, failedAt));
            for (long k = 1; k < failedAt; k++) {
                assertFalse(table.containsKey(k, k));
            }
            for (long k = failedAt; k <= keys; k++) {
                assertSame(shared, table.get(k, k));
            }
            // Snapshot must still contain all original keys intact
            final long[] snapCount = {0};
            snap.forEach((h, l, v) -> {
                assertSame(shared, v);
                snapCount[0]++;
            });
            assertEquals(keys, snapCount[0]);
            snap.close();
            table.integrityCheck();
        }

        private static void growthOom() {
            final var growing = new UuidObjectSnapshotHashtable<>(16, MutableRecord::deepCopy);
            final var s2 = growing.snapshot(2L);
            long k = 1;
            try {
                for (; ; k++) {
                    growing.set(k, k, new MutableRecord(k));
                }
            } catch (OutOfMemoryError expected) {
                // heap exhausted during rehash or value allocation
            }
            s2.close();
            growing.integrityCheck();
            assertTrue(growing.size() >= k - 1);
        }
    }

    private static UUID[] buildKeyPool(int count, SplittableRandom rand) {
        final UUID[] keys = new UUID[count];
        keys[0] = NIL;
        keys[1] = new UUID(0L, 1L);
        keys[2] = new UUID(1L, 0L);
        for (int i = 3; i < count; i++) {
            keys[i] = new UUID(rand.nextLong(), rand.nextLong());
        }
        return keys;
    }

    private static List<UUID> keysHomedAt(int slot, int capacity, int count, Random random) {
        final List<UUID> result = new ArrayList<>(count);
        while (result.size() < count) {
            final long hi = random.nextLong();
            final long lo = random.nextLong();
            if ((hi | lo) != 0L && (HashingUtils.hash(hi, lo) & (capacity - 1)) == slot) {
                result.add(new UUID(hi, lo));
            }
        }
        return result;
    }
}
