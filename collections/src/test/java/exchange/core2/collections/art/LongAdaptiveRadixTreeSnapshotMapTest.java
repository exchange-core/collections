package exchange.core2.collections.art;

import exchange.core2.collections.hashtable.SnapshotValues;
import exchange.core2.collections.objpool.ObjectsPool;
import org.junit.Test;

import java.lang.ref.WeakReference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class LongAdaptiveRadixTreeSnapshotMapTest {

    /** Mutable value with a growing nested array to catch any shallow-copy or concurrent-mutation defect. */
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
            long h = mix64(scalar ^ (len * 0x9e3779b97f4a7c15L));
            for (int i = 0; i < len; i++) {
                h = mix64(h ^ items[i]);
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

        @Override
        public String toString() {
            return poisoned ? "POISONED" : "Rec(" + scalar + ", len=" + len + ")";
        }

        private static long mix64(long z) {
            z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
            z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
            return z ^ (z >>> 31);
        }
    }

    /** Tracks copies, exact once-only release, and poisons every released object immediately. */
    static final class TrackingPool implements SnapshotValues<MutableRecord> {
        final Set<MutableRecord> released = Collections.newSetFromMap(new IdentityHashMap<>());
        final Set<MutableRecord> liveOwnedByMap = Collections.newSetFromMap(new IdentityHashMap<>());
        final ArrayDeque<MutableRecord> free = new ArrayDeque<>();
        int copyCount;
        int releaseCount;

        MutableRecord allocate(long scalar) {
            final MutableRecord r = free.pollFirst();
            final MutableRecord fresh;
            if (r != null) {
                r.poisoned = false;
                r.scalar = scalar;
                r.len = 1;
                r.items = new long[]{scalar};
                released.remove(r);
                fresh = r;
            } else {
                fresh = new MutableRecord(scalar);
            }
            return fresh;
        }

        @Override
        public MutableRecord copy(MutableRecord value) {
            copyCount++;
            final MutableRecord c = value.deepCopy();
            liveOwnedByMap.add(c);
            return c;
        }

        @Override
        public void release(MutableRecord value) {
            if (!released.add(value)) {
                throw new AssertionError("double release of " + value);
            }
            if (!liveOwnedByMap.remove(value)) {
                throw new AssertionError("releasing an object not owned by map: " + value);
            }
            value.poison();
            releaseCount++;
        }

        void trackInserted(MutableRecord value) {
            if (!liveOwnedByMap.add(value)) {
                throw new AssertionError("same instance inserted twice");
            }
        }

        void trackTaken(MutableRecord value) {
            // If taken via copy, copy() added it; if taken directly, insert/copy added it
            if (!liveOwnedByMap.remove(value)) {
                throw new AssertionError("removed object was not tracked as map-owned");
            }
        }
    }

    /* ------------------------- 1. Basic ownership & copy counts ------------------------- */

    @Test
    public void basicContractAndCopyCounts() {
        final AtomicInteger copies = new AtomicInteger();
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(v -> {
            copies.incrementAndGet();
            return v.deepCopy();
        }).verifyWith(MutableRecord::stateHash).build();

        assertTrue(map.isEmpty());
        assertEquals(0, map.size());
        assertNull(map.get(10L));
        assertNull(map.edit(10L));
        assertFalse(map.delete(10L));
        assertNull(map.remove(10L));
        assertThrows(NoSuchElementException.class, map::firstKey);
        assertThrows(NoSuchElementException.class, map::lastKey);

        // No snapshot open: edits make 0 copies
        final var a = new MutableRecord(100L);
        map.set(10L, a);
        assertSame(a, map.get(10L));
        assertSame(a, map.edit(10L));
        a.append(1L);
        assertEquals(0, copies.get());

        // Setting same instance is a no-op
        map.set(10L, a);
        assertEquals(0, copies.get());
        assertEquals(1, map.size());

        // putIfAbsent when present returns existing, leaves caller's object untouched
        final var unused = new MutableRecord(999L);
        assertSame(a, map.putIfAbsent(10L, unused));
        assertEquals(1, map.size());

        // putIfAbsent when absent inserts and marks owned
        final var b = new MutableRecord(200L);
        assertNull(map.putIfAbsent(20L, b));
        assertEquals(2, map.size());

        // Snapshot 1
        final var snap1 = map.snapshot(1L);
        assertEquals(1L, snap1.sequence());
        assertEquals(2, snap1.size());
        assertEquals(0, copies.get());

        // First edit of key 10 copies once; 1000 further edits copy 0 times
        final var aEdit1 = map.edit(10L);
        assertNotSame(a, aEdit1);
        assertEquals(1, copies.get());
        aEdit1.append(2L);
        for (int i = 0; i < 1000; i++) {
            final var again = map.edit(10L);
            assertSame(aEdit1, again);
            again.append(i);
        }
        assertEquals(1, copies.get());

        // Snapshot 1 still sees untouched original a
        assertSame(a, snap1.get(10L));
        assertEquals(new MutableRecord(100L).scalar ^ 1L, snap1.get(10L).scalar);

        // Snapshot 2 ends write permission on aEdit1
        final var snap2 = map.snapshot(2L);
        final var aEdit2 = map.edit(10L);
        assertNotSame(aEdit1, aEdit2);
        assertEquals(2, copies.get());
        aEdit2.append(777L);

        // remove(20) immediately while snap1 & snap2 see b -> 1 copy, detached from snapshots
        final var bTaken = map.remove(20L);
        assertNotSame(b, bTaken);
        assertEquals(3, copies.get());
        bTaken.append(888L);
        assertSame(b, snap1.get(20L));
        assertSame(b, snap2.get(20L));
        assertEquals(1, snap1.get(20L).len);

        // remove(10) after edit(10) -> 0 additional copies (aEdit2 is already owned!)
        final var aTaken = map.remove(10L);
        assertSame(aEdit2, aTaken);
        assertEquals(3, copies.get());
        assertTrue(map.isEmpty());

        // delete on frozen key -> 0 copies
        final var c = new MutableRecord(300L);
        map.set(30L, c);
        final var snap3 = map.snapshot(3L);
        assertTrue(map.delete(30L));
        assertEquals(3, copies.get());
        assertSame(c, snap3.get(30L));

        snap1.close();
        snap2.close();
        snap3.close();
        map.validateInternalState();
    }

    /* ------------------------- 2. Signed extrema, neighbours, fused ops ------------------------- */

    @Test
    public void signedExtremaAndOrderedQueries() {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final long[] keys = {
                Long.MIN_VALUE, Long.MIN_VALUE + 1, -1000L, -256L, -255L, -1L,
                0L, 1L, 255L, 256L, 1000L, Long.MAX_VALUE - 1, Long.MAX_VALUE
        };
        for (int i = 0; i < keys.length; i++) {
            final var rec = new MutableRecord(keys[i]);
            final var lower = map.setAndGetLowerValue(keys[i], rec);
            if (i == 0) {
                assertNull(lower);
            } else {
                assertEquals(keys[i - 1], lower.scalar);
            }
        }

        final var snap = map.snapshot(42L);
        // Mutate live map heavily while snap stays open
        assertTrue(map.deleteFirst());
        assertTrue(map.deleteLast());
        final var polledFirst = map.pollFirstValue();
        assertEquals(Long.MIN_VALUE + 1, polledFirst.scalar);
        polledFirst.append(99L);
        final var polledLast = map.pollLastValue();
        assertEquals(Long.MAX_VALUE - 1, polledLast.scalar);
        polledLast.append(99L);

        // Test setAndGetHigherValue across frozen nodes
        final var hi = map.setAndGetHigherValue(-500L, new MutableRecord(-500L));
        assertEquals(-256L, hi.scalar);

        // Test deleteRange
        assertEquals(3, map.deleteRange(-256L, 0L)); // -256, -255, -1
        assertNull(map.get(-256L));
        assertNull(map.get(-1L));
        assertNotNull(map.get(0L));

        // Verify snapshot still has exact original extrema and order
        assertEquals(keys.length, snap.size());
        assertEquals(Long.MIN_VALUE, snap.firstKey());
        assertEquals(Long.MAX_VALUE, snap.lastKey());
        assertEquals(Long.MIN_VALUE, snap.firstValue().scalar);
        assertEquals(Long.MAX_VALUE, snap.lastValue().scalar);
        assertNull(snap.lowerValue(Long.MIN_VALUE));
        assertNull(snap.higherValue(Long.MAX_VALUE));
        assertEquals(Long.MIN_VALUE + 1, snap.higherValue(Long.MIN_VALUE).scalar);
        assertEquals(Long.MAX_VALUE - 1, snap.lowerValue(Long.MAX_VALUE).scalar);
        assertEquals(0L, snap.ceilingValue(0L).scalar);
        assertEquals(0L, snap.floorValue(0L).scalar);
        assertEquals(1L, snap.higherValue(0L).scalar);
        assertEquals(-1L, snap.lowerValue(0L).scalar);

        final List<Long> asc = new ArrayList<>();
        assertEquals(keys.length, snap.forEach((k, v) -> {
            assertEquals(k, v.scalar);
            asc.add(k);
        }, Integer.MAX_VALUE));
        for (int i = 0; i < keys.length; i++) {
            assertEquals(keys[i], (long) asc.get(i));
        }

        final List<Long> desc = new ArrayList<>();
        assertEquals(keys.length, snap.forEachDesc((k, v) -> desc.add(k), Integer.MAX_VALUE));
        for (int i = 0; i < keys.length; i++) {
            assertEquals(keys[keys.length - 1 - i], (long) desc.get(i));
        }

        final List<Long> fromZero = new ArrayList<>();
        assertEquals(4, snap.forEach(0L, (k, v) -> fromZero.add(k), 4));
        assertEquals(List.of(0L, 1L, 255L, 256L), fromZero);

        final List<Long> descFromZero = new ArrayList<>();
        assertEquals(4, snap.forEachDesc(0L, (k, v) -> descFromZero.add(k), 4));
        assertEquals(List.of(0L, -1L, -255L, -256L), descFromZero);

        snap.close();
        map.validateInternalState();
    }

    /* ------------------------- 3. Sibling isolation & Node4->Leaf collapse ------------------------- */

    @Test
    public void siblingIsolationAcrossAllNodeTypes() {
        for (int count : new int[]{4, 10, 30, 100}) { // Node4, Node16, Node48, Node256 at level 0
            final AtomicInteger copies = new AtomicInteger();
            final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(v -> {
                copies.incrementAndGet();
                return v.deepCopy();
            }).verifyWith(MutableRecord::stateHash).build();

            final long base = 0x10_0000L;
            final MutableRecord[] originals = new MutableRecord[count];
            for (int i = 0; i < count; i++) {
                originals[i] = new MutableRecord(i + 1L);
                map.set(base + i, originals[i]);
            }

            final var snap = map.snapshot(count);

            // Edit slot 0 -> copies level-0 node AND value 0 (1 copy)
            final var e0 = map.edit(base);
            assertNotSame(originals[0], e0);
            e0.append(9001L);
            assertEquals(1, copies.get());

            // Sibling slot 1 in the SAME copied level-0 node MUST still copy on first edit!
            final var e1 = map.edit(base + 1);
            assertNotSame(originals[1], e1);
            e1.append(9002L);
            assertEquals(2, copies.get());

            // Repeat edits on 0 and 1 make 0 additional copies
            assertSame(e0, map.edit(base));
            assertSame(e1, map.edit(base + 1));
            assertEquals(2, copies.get());

            // Snapshot must still see untouched originals for every slot
            for (int i = 0; i < count; i++) {
                assertSame("count=" + count + " i=" + i, originals[i], snap.get(base + i));
                assertEquals(1, snap.get(base + i).len);
            }

            snap.close();
            map.validateInternalState();
        }
    }

    @Test
    public void level0Node4CollapseToLeafPreservesValueOwnership() {
        final AtomicInteger copies = new AtomicInteger();
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(v -> {
            copies.incrementAndGet();
            return v.deepCopy();
        }).verifyWith(MutableRecord::stateHash).build();

        // Case A: surviving value is unowned -> collapsed ArtLeaf MUST remain protected
        final var v1 = new MutableRecord(1L);
        final var v2 = new MutableRecord(2L);
        map.set(100L, v1);
        map.set(101L, v2);
        final var snap1 = map.snapshot(1L);

        assertTrue(map.delete(101L)); // collapses ArtNode4 -> ArtLeaf(100, v1) with epoch=0
        assertEquals(0, copies.get());
        final var v1Copy = map.edit(100L);
        assertNotSame(v1, v1Copy);
        assertEquals(1, copies.get());
        v1Copy.append(42L);
        assertSame(v1, snap1.get(100L));
        assertSame(v2, snap1.get(101L));
        assertEquals(1, snap1.get(100L).len);
        snap1.close();

        // Case B: surviving value was already edited (owned) before collapse -> no extra copy after collapse
        map.clear();
        copies.set(0);
        map.set(200L, new MutableRecord(10L));
        map.set(201L, new MutableRecord(20L));
        final var snap2 = map.snapshot(2L);

        final var edited200 = map.edit(200L);
        assertEquals(1, copies.get());
        assertTrue(map.delete(201L)); // collapses owned ArtNode4 -> owned ArtLeaf(200, edited200)
        assertSame(edited200, map.edit(200L)); // still 0 extra copies!
        assertEquals(1, copies.get());
        edited200.append(99L);
        assertEquals(1, snap2.get(200L).len);
        snap2.close();
        map.validateInternalState();
    }

    /* ------------------------- 4. All node conversions & prefix splits ------------------------- */

    @Test
    public void allNodeConversionsAndPrefixSplitsUnderSnapshots() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final List<LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord>> snaps = new ArrayList<>();
        final List<TreeMap<Long, MutableRecord>> oracles = new ArrayList<>();
        final TreeMap<Long, MutableRecord> live = new TreeMap<>();

        final long base = 0x5000_0000L;
        // Grow: 0 -> 1(Leaf) -> 2(N4) -> 5(N16) -> 17(N48) -> 49(N256) -> 60
        for (int i = 0; i < 60; i++) {
            if (i == 1 || i == 2 || i == 4 || i == 5 || i == 16 || i == 17 || i == 48 || i == 49) {
                snaps.add(map.snapshot(snaps.size()));
                oracles.add(deepCopyTree(live));
            }
            final long k = base + i;
            final var rec = pool.allocate(k);
            pool.trackInserted(rec);
            map.set(k, rec);
            live.put(k, rec.deepCopy());
        }

        // Prefix splits at higher bytes while snapshots are open
        for (long prefix : new long[]{0x5000_0100L, 0x5001_0000L, 0x5100_0000L, -0x5000_0000L, Long.MIN_VALUE, Long.MAX_VALUE}) {
            snaps.add(map.snapshot(snaps.size()));
            oracles.add(deepCopyTree(live));
            final var rec = pool.allocate(prefix);
            pool.trackInserted(rec);
            map.set(prefix, rec);
            live.put(prefix, rec.deepCopy());
        }

        // Edit a few keys at every size level
        for (int i : new int[]{0, 3, 15, 47, 55}) {
            final long k = base + i;
            map.edit(k).append(1234L + i);
            live.get(k).append(1234L + i);
        }

        // Shrink: 60 -> 37(N48) -> 12(N16) -> 3(N4) -> 1(Leaf) -> 0
        for (int i = 59; i >= 0; i--) {
            if (i == 49 || i == 38 || i == 37 || i == 13 || i == 12 || i == 4 || i == 3 || i == 2 || i == 1) {
                snaps.add(map.snapshot(snaps.size()));
                oracles.add(deepCopyTree(live));
            }
            final long k = base + i;
            assertTrue(map.delete(k));
            live.remove(k);
        }

        // Collapse frozen inner prefix nodes by deleting the high-prefix keys
        for (long prefix : new long[]{0x5000_0100L, 0x5001_0000L, 0x5100_0000L, -0x5000_0000L, Long.MIN_VALUE, Long.MAX_VALUE}) {
            snaps.add(map.snapshot(snaps.size()));
            oracles.add(deepCopyTree(live));
            assertTrue(map.delete(prefix));
            live.remove(prefix);
        }
        assertTrue(map.isEmpty());

        // Verify ALL snapshots and close in reverse order
        for (int i = snaps.size() - 1; i >= 0; i--) {
            assertSnapshotEqualsOracle(snaps.get(i), oracles.get(i));
            snaps.get(i).close();
        }

        map.reclaim();
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    @Test
    public void innerNodeConversionsAndChildReplacementsUnderSnapshots() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final List<LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord>> snaps = new ArrayList<>();
        final List<TreeMap<Long, MutableRecord>> oracles = new ArrayList<>();
        final TreeMap<Long, MutableRecord> live = new TreeMap<>();

        // 60 distinct 256-key blocks -> drives INNER level-8 node through Leaf -> N4 -> N16 -> N48 -> N256
        // Each block gets 2 keys so children are level-0 ArtNode4s (exercising child COW/collapse inside inner N4/16/48/256)
        for (int b = 0; b < 60; b++) {
            if (b == 1 || b == 2 || b == 4 || b == 5 || b == 16 || b == 17 || b == 48 || b == 49) {
                snaps.add(map.snapshot(snaps.size()));
                oracles.add(deepCopyTree(live));
            }
            for (int off = 0; off < 2; off++) {
                final long k = (b * 256L) + off;
                final var rec = pool.allocate(k);
                pool.trackInserted(rec);
                map.set(k, rec);
                live.put(k, rec.deepCopy());
            }
        }

        // Edit one key in a frozen child while root is a frozen inner ArtNode256
        snaps.add(map.snapshot(snaps.size()));
        oracles.add(deepCopyTree(live));
        map.edit(25 * 256L).append(111L);
        live.get(25 * 256L).append(111L);

        // Collapse one key per block (triggers resized != null on frozen inner N256/48/16/4), then empty blocks to shrink inner node
        for (int b = 59; b >= 0; b--) {
            if (b == 49 || b == 38 || b == 37 || b == 13 || b == 12 || b == 4 || b == 3 || b == 1) {
                snaps.add(map.snapshot(snaps.size()));
                oracles.add(deepCopyTree(live));
            }
            final long k1 = (b * 256L) + 1;
            assertTrue(map.delete(k1));
            live.remove(k1);
            if (b == 50 || b == 39 || b == 14 || b == 5) {
                snaps.add(map.snapshot(snaps.size()));
                oracles.add(deepCopyTree(live));
            }
            final long k0 = b * 256L;
            assertTrue(map.delete(k0));
            live.remove(k0);
        }
        assertTrue(map.isEmpty());

        for (int i = snaps.size() - 1; i >= 0; i--) {
            assertSnapshotEqualsOracle(snaps.get(i), oracles.get(i));
            snaps.get(i).close();
        }
        map.reclaim();
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    @Test
    public void closeDuringLastElementOfForEachThrows() {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy).build();
        for (long i = 0; i < 10; i++) {
            map.set(i, new MutableRecord(i));
        }

        final var s1 = map.snapshot(1L);
        assertThrows(IllegalStateException.class, () -> s1.forEach((k, v) -> {
            if (k == 9L) {
                s1.close();
            }
        }));

        final var s2 = map.snapshot(2L);
        assertThrows(IllegalStateException.class, () -> s2.forEachDesc((k, v) -> {
            if (k == 0L) {
                s2.close();
            }
        }, 10));
    }

    @Test
    public void pathCompressedPrefixBoundaryQueriesOnSnapshot() {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();
        // All keys share upper 40 bits (deep path compression above level 16)
        final long base = 0x1234_5600_0000L;
        final long[] keys = {base + 0x10_01L, base + 0x10_02L, base + 0x20_01L, base + 0x20_05L};
        for (long k : keys) {
            map.set(k, new MutableRecord(k));
        }
        final var snap = map.snapshot(1L);

        // Below entire compressed prefix
        assertEquals(keys[0], snap.ceilingValue(base - 1L).scalar);
        assertNull(snap.floorValue(base - 1L));
        final List<Long> all = new ArrayList<>();
        assertEquals(4, snap.forEach(base - 100L, (k, v) -> all.add(k), 10));
        assertEquals(List.of(keys[0], keys[1], keys[2], keys[3]), all);
        assertEquals(0, snap.forEachDesc(base - 100L, (k, v) -> {}, 10));

        // Above entire compressed prefix
        assertNull(snap.ceilingValue(base + 0xFF_FFFFL));
        assertEquals(keys[3], snap.floorValue(base + 0xFF_FFFFL).scalar);
        assertEquals(0, snap.forEach(base + 0xFF_FFFFL, (k, v) -> {}, 10));
        final List<Long> allDesc = new ArrayList<>();
        assertEquals(4, snap.forEachDesc(base + 0xFF_FFFFL, (k, v) -> allDesc.add(k), 10));
        assertEquals(List.of(keys[3], keys[2], keys[1], keys[0]), allDesc);

        // Cursor seeks below / between / above compressed prefix
        final var c = snap.cursor();
        assertTrue(c.seekCeiling(base - 100L));
        assertEquals(keys[0], c.key());
        assertFalse(c.seekFloor(base - 100L));
        assertFalse(c.seekCeiling(base + 0xFF_FFFFL));
        assertTrue(c.seekFloor(base + 0xFF_FFFFL));
        assertEquals(keys[3], c.key());
        assertTrue(c.seekCeiling(base + 0x15_00L));
        assertEquals(keys[2], c.key());
        assertTrue(c.seekFloor(base + 0x15_00L));
        assertEquals(keys[1], c.key());

        // limit <= 0
        assertEquals(0, snap.forEach((k, v) -> {}, 0));
        assertEquals(0, snap.forEachDesc((k, v) -> {}, -1));

        snap.close();
    }

    /* ------------------------- 5. No wasted copy after close / newer close ------------------------- */

    @Test
    public void noUnnecessaryCopyAfterSnapshotEnds() {
        final AtomicInteger copies = new AtomicInteger();
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(v -> {
            copies.incrementAndGet();
            return v.deepCopy();
        }).build();

        final var r1 = new MutableRecord(1L);
        final var r2 = new MutableRecord(2L);
        map.set(1L, r1);
        map.set(2L, r2);

        // Close snapshot before edit -> forgetEnded() runs BEFORE copier -> 0 copies!
        final var s0 = map.snapshot(0L);
        s0.close();
        assertSame(r1, map.edit(1L));
        assertEquals(0, copies.get());

        // Overlapping S1 & S2: edit key 1 between S1 and S2, close S2 while S1 remains open -> key 1 still owned!
        final var s1 = map.snapshot(1L);
        final var r1v2 = map.edit(1L);
        assertEquals(1, copies.get());
        final var s2 = map.snapshot(2L);
        s2.close(); // newestOpen drops back to s1 (id 1); r1v2's node has epoch 2 > 1 and own bit set!

        assertSame(r1v2, map.edit(1L));
        assertEquals(1, copies.get()); // 0 extra copy!

        // Key 2 was seen by s1 -> must still copy
        final var r2v2 = map.edit(2L);
        assertNotSame(r2, r2v2);
        assertEquals(2, copies.get());
        assertSame(r1, s1.get(1L));
        assertSame(r2, s1.get(2L));

        s1.close();
        map.validateInternalState();
    }

    /* ------------------------- 6. Exception safety ------------------------- */

    @Test
    public void exceptionSafetyForCopierReleaserAndCreator() {
        final AtomicBoolean failCopy = new AtomicBoolean();
        final AtomicBoolean returnNull = new AtomicBoolean();
        final AtomicBoolean returnSame = new AtomicBoolean();
        final AtomicBoolean failRelease = new AtomicBoolean();

        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(v -> {
            if (failCopy.get()) {
                throw new RuntimeException("boom copy");
            }
            if (returnNull.get()) {
                return null;
            }
            if (returnSame.get()) {
                return v;
            }
            return v.deepCopy();
        }).releaser(v -> {
            if (failRelease.get()) {
                throw new RuntimeException("boom release");
            }
        }).build();

        final var r1 = new MutableRecord(10L);
        final var r2 = new MutableRecord(20L);
        map.set(1L, r1);
        map.set(2L, r2);
        final var snap = map.snapshot(1L);

        // Failing copier on edit & remove leaves map completely untouched
        failCopy.set(true);
        assertThrows(RuntimeException.class, () -> map.edit(1L));
        assertThrows(RuntimeException.class, () -> map.remove(1L));
        assertSame(r1, map.get(1L));
        assertEquals(2, map.size());
        failCopy.set(false);

        returnNull.set(true);
        assertThrows(NullPointerException.class, () -> map.edit(1L));
        returnNull.set(false);

        returnSame.set(true);
        assertThrows(IllegalStateException.class, () -> map.edit(1L));
        returnSame.set(false);

        // Re-entrant editOrCreate modifying key set throws CME
        assertThrows(ConcurrentModificationException.class, () -> map.editOrCreate(99L, k -> {
            map.set(100L, new MutableRecord(100L));
            return new MutableRecord(99L);
        }));
        assertNull(map.get(99L));
        assertNotNull(map.get(100L));

        snap.close();
        map.reclaim();

        // Throwing releaser on set, delete, and clear still leaves map state finalized
        failRelease.set(true);
        final var r1New = new MutableRecord(11L);
        assertThrows(RuntimeException.class, () -> map.set(1L, r1New));
        assertSame(r1New, map.get(1L)); // tree updated before release threw

        assertThrows(RuntimeException.class, () -> map.delete(2L));
        assertNull(map.get(2L));
        map.validateInternalState();

        assertThrows(RuntimeException.class, map::clear);
        assertTrue(map.isEmpty());
        assertEquals(0, map.size());
        assertNull(map.get(1L));
        assertNull(map.get(100L));
        map.validateInternalState();
    }

    /* ------------------------- 7. GC mode auto-reclaims retired nodes ------------------------- */

    @Test
    public void gcModeAutoReclaimsRetiredNodesWithoutCallingReclaim() {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .poolCapacity(256)
                .build();

        for (int i = 0; i < 200; i++) {
            map.set(i, new MutableRecord(i));
        }

        // Open and close many snapshots with writes, NEVER calling reclaim()
        for (int round = 0; round < 50; round++) {
            final var snap = map.snapshot(round);
            for (int i = 0; i < 50; i++) {
                map.edit((round * 7 + i) % 200).append(round);
            }
            snap.close();
        }
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.reclaim(10)); // returns 0 in GC mode

        // Do a handful of writes without calling reclaim(); retired nodes must auto-drain
        for (int i = 0; i < 200; i++) {
            map.set(1000 + i, new MutableRecord(i));
        }
        assertEquals("retired nodes should auto-drain in GC mode", 0, map.retiredNodesCount());
        map.validateInternalState();
    }

    @Test
    public void liveForEachEditWithConcurrentSnapshotCloseDoesNotRecycleInUseNode() {
        for (int count : new int[]{4, 10, 48, 100}) { // Node4, Node16, Node48, Node256
            final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                    .poolCapacity(256)
                    .build();
            for (int i = 0; i < count; i++) {
                map.set(i, new MutableRecord(i));
            }

            // Ascending forEach: edit current key and close snapshot right after first element (exact P1 repro)
            final var snapAsc = map.snapshot(1L);
            final List<Long> visitedAsc = new ArrayList<>(count);
            final int nAsc = map.forEach((k, v) -> {
                assertNotNull("null value during forEach for count=" + count + " key=" + k, v);
                assertEquals(k, v.scalar);
                visitedAsc.add(k);
                map.edit(k).append(1000L + k);
                if (k == 0L) {
                    snapAsc.close();
                } else {
                    map.reclaim(); // even explicit reclaim() inside forEach must not recycle in-use nodes
                }
            }, Integer.MAX_VALUE);
            assertEquals("count=" + count + " visited", count, nAsc);
            assertEquals(count, visitedAsc.size());
            for (int i = 0; i < count; i++) {
                assertEquals(i, visitedAsc.get(i).longValue());
                assertEquals(2, map.get(i).len);
            }

            // Descending forEachDesc: same scenario
            final var snapDesc = map.snapshot(2L);
            final List<Long> visitedDesc = new ArrayList<>(count);
            final int nDesc = map.forEachDesc((k, v) -> {
                assertNotNull("null value during forEachDesc for count=" + count + " key=" + k, v);
                visitedDesc.add(k);
                map.edit(k).append(2000L + k);
                if (k == count - 1) {
                    snapDesc.close();
                }
            }, Integer.MAX_VALUE);
            assertEquals(count, nDesc);
            assertEquals(count, visitedDesc.size());

            // Bounded forEach(from, ..., limit) and nested walk
            final var snapFrom = map.snapshot(3L);
            final List<Long> visitedFrom = new ArrayList<>();
            map.forEach(1L, (k, v) -> {
                assertNotNull(v);
                visitedFrom.add(k);
                map.edit(k).append(3000L + k);
                if (k == 1L) {
                    snapFrom.close();
                    // Nested walk must not clear activeWalks prematurely when it exits
                    map.forEachDesc(count - 1L, (nk, nv) -> assertNotNull(nv), 2);
                }
            }, count);
            assertEquals(count - 1, visitedFrom.size());

            // After all walks finish, retired nodes drain cleanly
            map.reclaim();
            assertEquals(0, map.retiredNodesCount());
            map.validateInternalState();
        }
    }

    @Test
    public void liveForEachNeverDeliversReleasedOrPoisonedValueWhenFutureKeyUpdated() {
        // Exact P1 reproduction: 2 keys, pool mode with poisoning releaser, BOTH with and without explicit reclaim()
        for (boolean explicitReclaim : new boolean[]{false, true}) {
            for (boolean ascending : new boolean[]{true, false}) {
                final var pool = new TrackingPool();
                final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool).build();

                final var r1 = pool.allocate(1L);
                final var r2 = pool.allocate(2L);
                pool.trackInserted(r1);
                pool.trackInserted(r2);
                map.set(1L, r1);
                map.set(2L, r2);

                final var snap = map.snapshot(1L);
                final List<Long> seenKeys = new ArrayList<>();
                final List<Long> seenScalars = new ArrayList<>();

                final LongObjConsumer<MutableRecord> consumer = (k, v) -> {
                    assertFalse("callback received poisoned value for key=" + k, v.poisoned);
                    seenKeys.add(k);
                    seenScalars.add(v.scalar);
                    if (seenKeys.size() == 1) {
                        final long otherKey = ascending ? 2L : 1L;
                        if (explicitReclaim) {
                            // Edit otherKey under snapshot (retires old value), close snapshot, reclaim (poisons old!)
                            final var edited = map.edit(otherKey);
                            edited.scalar = 22L;
                            snap.close();
                            assertEquals(1, map.reclaim());
                        } else {
                            // Without explicit reclaim(): edit otherKey under snapshot, close snapshot, then set()
                            // disposes the replaced value immediately via disposeValue() -> poisons old value!
                            final var edited = map.edit(otherKey);
                            edited.scalar = 11L;
                            snap.close();
                            final var replacement = pool.allocate(22L);
                            pool.trackInserted(replacement);
                            map.set(otherKey, replacement);
                        }
                    }
                };

                final int visited = ascending
                        ? map.forEach(consumer, Integer.MAX_VALUE)
                        : map.forEachDesc(consumer, Integer.MAX_VALUE);

                assertEquals(2, visited);
                assertEquals(ascending ? List.of(1L, 2L) : List.of(2L, 1L), seenKeys);
                assertEquals(ascending ? List.of(1L, 22L) : List.of(2L, 22L), seenScalars);
                assertEquals(22L, map.get(ascending ? 2L : 1L).scalar);

                map.clear();
                map.reclaim();
                assertEquals(0, map.retiredCount());
                assertEquals(0, map.retiredNodesCount());
                assertEquals(0, pool.liveOwnedByMap.size());
                map.validateInternalState();
            }
        }
    }

    @Test
    public void repeatedSnapshotForEachMassEditDoesNotGrowRetiredNodesUnboundedly() {
        // Exact P2 reproduction: 4096 sparse keys, 10 rounds of snapshot -> forEach(edit every key) -> close
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .poolCapacity(256)
                .build();

        final int sparseCount = 4096;
        for (int i = 0; i < sparseCount; i++) {
            map.set(i * 256L, new MutableRecord(i));
        }

        int afterFirstRound = -1;
        for (int round = 0; round < 10; round++) {
            final int r = round;
            final var snap = map.snapshot(r);
            final int visited = map.forEach((k, v) -> map.edit(k).append(r), Integer.MAX_VALUE);
            assertEquals(sparseCount, visited);
            snap.close();
            if (round == 0) {
                afterFirstRound = map.retiredNodesCount();
            }
        }
        final int afterTenRounds = map.retiredNodesCount();
        // Must stay bounded near a single round (~4105), NOT grow linearly to 10x (~41050)!
        assertTrue("retiredNodes grew unboundedly: round1=" + afterFirstRound + ", round10=" + afterTenRounds,
                afterTenRounds <= afterFirstRound + 256);

        map.reclaim();
        assertEquals(0, map.retiredNodesCount());
        map.validateInternalState();
    }

    @Test
    public void updateOnlyEditWorkloadDrainsRetiredNodesAutomaticallyInGcMode() {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .poolCapacity(256)
                .build();

        final int sparseCount = 4096;
        final long[] keys = new long[sparseCount];
        for (int i = 0; i < sparseCount; i++) {
            keys[i] = i * 256L; // every key alone in its 256-key block (ArtLeaf + inner nodes)
            map.set(keys[i], new MutableRecord(i));
        }

        final var snap = map.snapshot(1L);
        for (int i = 0; i < sparseCount; i++) {
            map.edit(keys[i]).append(1L);
        }
        assertTrue("expected >4000 retired nodes, got " + map.retiredNodesCount(), map.retiredNodesCount() > 4000);

        snap.close();

        // Update-only workload on the exact same already-owned keys — NO reclaim(), NO inserts, NO new snapshots!
        for (int i = 0; i < 10_000; i++) {
            map.edit(keys[i % sparseCount]).append(i);
        }
        assertEquals("all retired nodes must drain under update-only edits", 0, map.retiredNodesCount());
        map.validateInternalState();
    }

    @Test
    public void setAndGetNeighbourClearsLastPutNodeAfterReleaserException() {
        final AtomicBoolean failRelease = new AtomicBoolean();
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .releaser(v -> {
                    if (failRelease.get()) {
                        throw new RuntimeException("boom release");
                    }
                })
                .build();

        map.set(10L, new MutableRecord(10L));
        map.set(20L, new MutableRecord(20L));

        // Replacing key 20 updates lastPutNode to the level-0 node containing [10, 20], then releaser throws
        failRelease.set(true);
        assertThrows(RuntimeException.class, () -> map.setAndGetLowerValue(20L, new MutableRecord(20L)));
        failRelease.set(false);

        // Key 271 (0x010F) lands in a new ArtLeaf (does not call rememberPut); must NOT reuse stale lastPutNode!
        final var lower = map.setAndGetLowerValue(271L, new MutableRecord(271L));
        assertNotNull(lower);
        assertEquals(20L, lower.scalar);
        assertEquals(20L, map.lowerValue(271L).scalar);

        // Same check for setAndGetHigherValue
        failRelease.set(true);
        assertThrows(RuntimeException.class, () -> map.setAndGetHigherValue(10L, new MutableRecord(10L)));
        failRelease.set(false);

        final var higher = map.setAndGetHigherValue(-1000L, new MutableRecord(-1000L));
        assertNotNull(higher);
        assertEquals(10L, higher.scalar);
        assertEquals(10L, map.higherValue(-1000L).scalar);

        map.validateInternalState();
    }

    @Test
    public void opportunisticEpochRebaseAtThresholdWhenIdle() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .verifyWith(MutableRecord::stateHash)
                .build();

        for (long i = 0; i < 32; i++) {
            final var r = pool.allocate(i);
            pool.trackInserted(r);
            map.set(i, r);
        }

        // Cross EPOCH_REBASE_THRESHOLD while a snapshot IS open -> succeeds without throwing (rebased later when idle)
        map.forceEpochForTest(LongAdaptiveRadixTreeSnapshotMap.EPOCH_REBASE_THRESHOLD - 1);
        final var sOpen = map.snapshot(1L);
        final var sOverlap = map.snapshot(2L); // epoch was == EPOCH_REBASE_THRESHOLD, but sOpen is still open
        map.edit(5L).append(50L);
        assertEquals(1, map.retiredCount());

        sOpen.close();
        sOverlap.close();

        // Now idle and epoch >= EPOCH_REBASE_THRESHOLD -> next snapshot opportunistically rebases epoch back to 0!
        final var sRebased = map.snapshot(3L);
        assertEquals(1, map.epoch);
        assertEquals(2, sRebased.get(5L).len);

        // Pending retired value from before rebase is still immediately reclaimable
        assertEquals(1, map.reclaim());
        assertEquals(0, map.retiredCount());

        // Edits after rebase still isolate sRebased properly
        map.edit(5L).append(60L);
        assertEquals(2, sRebased.get(5L).len);
        assertEquals(3, map.get(5L).len);

        sRebased.close();
        map.clear();
        map.reclaim();
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    /* ------------------------- 8. putAllSorted & clear ------------------------- */

    @Test
    public void putAllSortedAndClear() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final int n = 300;
        final long[] keys = new long[n];
        final MutableRecord[] vals = new MutableRecord[n];
        for (int i = 0; i < n; i++) {
            keys[i] = (i - 150L) * 3L;
            vals[i] = pool.allocate(keys[i]);
            pool.trackInserted(vals[i]);
        }
        map.putAllSorted(keys, vals);
        assertEquals(n, map.size());
        map.validateInternalState();

        // All bulk-loaded values are owned before any snapshot
        final var s0 = map.snapshot(0L);
        assertEquals(0, pool.copyCount);

        // putAllSorted into non-empty map falls back to set() and preserves s0
        final long[] moreKeys = {-450L, 0L, 10_000L};
        final MutableRecord[] moreVals = new MutableRecord[3];
        for (int i = 0; i < 3; i++) {
            moreVals[i] = pool.allocate(moreKeys[i] + 1);
            pool.trackInserted(moreVals[i]);
        }
        map.putAllSorted(moreKeys, moreVals);
        assertEquals(n + 1, map.size());
        assertEquals(-450L, s0.get(-450L).scalar);
        assertEquals(0L, s0.get(0L).scalar);
        assertNull(s0.get(10_000L));

        // clear() while s0 is still open
        map.clear();
        assertTrue(map.isEmpty());
        assertEquals(n, s0.size());
        for (int i = 0; i < n; i++) {
            assertEquals(keys[i], s0.get(keys[i]).scalar);
        }
        s0.close();

        // Reclaim in small bounded batches
        int totalReleased = 0;
        while (map.retiredCount() > 0) {
            final int batch = map.reclaim(7);
            assertTrue(batch > 0 && batch <= 7);
            totalReleased += batch;
        }
        assertTrue(totalReleased >= n);
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    /* ------------------------- 9. Live Cursor & SnapshotCursor ------------------------- */

    @Test
    public void liveCursorReseeksAcrossCowAndSnapshotCursorTraverses() {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();

        for (long k = -20; k <= 20; k += 2) {
            map.set(k, new MutableRecord(k));
        }

        final var cursor = map.cursor();
        assertTrue(cursor.seekCeiling(-10L));
        assertEquals(-10L, cursor.key());

        final var snap = map.snapshot(1L);

        // Trigger COW on current key AND on a different key without changing the key set!
        cursor.edit().append(555L);
        map.edit(10L).append(777L);
        map.set(12L, new MutableRecord(1200L));

        // Live cursor must seamlessly re-seek without CME and see live values
        assertTrue(cursor.isValid());
        assertEquals(-10L, cursor.key());
        assertEquals(2, cursor.value().len);
        assertTrue(cursor.next());
        assertEquals(-8L, cursor.key());

        // Cursor delete & remove advance to next key
        cursor.delete(); // deletes -8
        assertEquals(-6L, cursor.key());
        final var taken = cursor.remove(); // removes -6 (copies since snap sees it!)
        assertEquals(-6L, taken.scalar);
        taken.append(999L);
        assertEquals(-4L, cursor.key());

        // External key-set change triggers CME on live cursor
        map.set(999L, new MutableRecord(999L));
        assertThrows(ConcurrentModificationException.class, cursor::next);
        assertThrows(ConcurrentModificationException.class, cursor::value);

        // SnapshotCursor walks untouched snapshot forward and backward
        final var sc = snap.cursor();
        final List<Long> fwd = new ArrayList<>();
        for (boolean on = sc.seekFirst(); on; on = sc.next()) {
            assertEquals(sc.key(), sc.value().scalar);
            assertEquals(1, sc.value().len);
            fwd.add(sc.key());
        }
        assertEquals(21, fwd.size());

        final List<Long> bwd = new ArrayList<>();
        for (boolean on = sc.seekLast(); on; on = sc.prev()) {
            bwd.add(sc.key());
        }
        Collections.reverse(bwd);
        assertEquals(fwd, bwd);

        assertTrue(sc.seekHigher(-7L));
        assertEquals(-6L, sc.key());
        assertTrue(sc.seekLower(-7L));
        assertEquals(-8L, sc.key());
        assertFalse(sc.seekHigher(Long.MAX_VALUE));
        assertFalse(sc.seekLower(Long.MIN_VALUE));

        snap.close();
        assertThrows(IllegalStateException.class, sc::seekFirst);
        assertThrows(IllegalStateException.class, sc::isValid);
    }

    /* ------------------------- 10. Verification mode ------------------------- */

    @Test
    public void verificationModeDetectsForgottenEditStaleRefAndRule7() {
        // Case 1: forgotten edit (mutating object from get())
        final var map1 = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();
        map1.set(42L, new MutableRecord(42L));
        final var snap1 = map1.snapshot(1L);
        map1.get(42L).append(1L); // BUG: mutated without edit!

        final var ex1 = assertThrows(IllegalStateException.class, () -> snap1.get(42L));
        assertTrue(ex1.getMessage().contains("42"));
        assertThrows(IllegalStateException.class, () -> snap1.forEach((k, v) -> {}));
        assertThrows(IllegalStateException.class, () -> snap1.ceilingValue(40L));
        assertThrows(IllegalStateException.class, () -> {
            final var c = snap1.cursor();
            c.seekFirst();
            c.value();
        });
        assertThrows(IllegalStateException.class, snap1::close);
        assertTrue(snap1.isClosed()); // close still completed despite verification failure

        // Case 2: stale edit reference mutated after a new snapshot
        final var map2 = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();
        map2.set(77L, new MutableRecord(77L));
        final var writable = map2.edit(77L);
        final var snap2 = map2.snapshot(2L);
        writable.append(5L); // BUG: mutated after snapshot()!
        assertThrows(IllegalStateException.class, () -> snap2.get(77L));
        assertThrows(IllegalStateException.class, snap2::close);

        // Case 3: Rule 7 (get -> mutate -> set same instance)
        final var map3 = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();
        map3.set(88L, new MutableRecord(88L));
        final var snap3 = map3.snapshot(3L);
        final var readOnly = map3.get(88L);
        readOnly.append(9L);
        map3.set(88L, readOnly); // no-op!
        assertThrows(IllegalStateException.class, () -> snap3.get(88L));
        assertThrows(IllegalStateException.class, snap3::close);

        // Case 4: verifyFrozenTree catches direct frozen-node tampering (e.g. a hypothetical missing COW check)
        final var map4 = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .verifyWith(MutableRecord::stateHash)
                .build();
        map4.set(10L, new MutableRecord(10L));
        map4.set(11L, new MutableRecord(11L));
        final var snap4 = map4.snapshot(4L);
        snap4.verifyFrozenTree(); // clean before tampering
        map4.get(11L).append(123L);
        assertThrows(IllegalStateException.class, snap4::verifyFrozenTree);
        assertThrows(IllegalStateException.class, snap4::close);
    }

    @Test
    public void builderValidationAndErrorContracts() {
        assertThrows(NullPointerException.class, () -> LongAdaptiveRadixTreeSnapshotMap.builder((java.util.function.UnaryOperator<MutableRecord>) null));
        assertThrows(NullPointerException.class, () -> LongAdaptiveRadixTreeSnapshotMap.builder((SnapshotValues<MutableRecord>) null));
        assertThrows(IllegalArgumentException.class, () -> LongAdaptiveRadixTreeSnapshotMap.builder(MutableRecord::deepCopy).poolCapacity(-1));
        assertThrows(IllegalStateException.class, () -> LongAdaptiveRadixTreeSnapshotMap.builder(MutableRecord::deepCopy)
                .poolCapacity(64)
                .sharedPool(ObjectsPool.forArt(64))
                .build());

        final var shared = ObjectsPool.forArt(64);
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .sharedPool(shared)
                .build();
        assertThrows(NullPointerException.class, () -> map.set(1L, null));
        assertThrows(NullPointerException.class, () -> map.putIfAbsent(1L, null));
        assertThrows(IllegalArgumentException.class, () -> map.reclaim(-1));
        assertEquals(0, map.reclaim(0));
        assertThrows(IllegalArgumentException.class, () -> map.putAllSorted(new long[]{2L, 1L}, new MutableRecord[]{new MutableRecord(2), new MutableRecord(1)}));
        assertThrows(IllegalArgumentException.class, () -> map.putAllSorted(new long[]{1L, 1L}, new MutableRecord[]{new MutableRecord(1), new MutableRecord(1)}));
        assertThrows(IllegalArgumentException.class, () -> map.putAllSorted(new long[]{1L}, new MutableRecord[0]));
        assertThrows(NullPointerException.class, () -> map.putAllSorted(new long[]{1L}, new MutableRecord[]{null}));

        // Consumer modifying key set during live forEach throws CME
        map.set(1L, new MutableRecord(1L));
        map.set(2L, new MutableRecord(2L));
        assertThrows(ConcurrentModificationException.class, () -> map.forEach((k, v) -> {
            if (k == 1L) {
                map.set(3L, new MutableRecord(3L));
            }
        }));
    }

    /* ------------------------- 11. Closed & dropped snapshots ------------------------- */

    @Test
    public void closedSnapshotThrowsAndDropsMemoryAndDroppedSnapshotReclaimsOnGc() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool).build();
        final var rec = pool.allocate(1L);
        pool.trackInserted(rec);
        map.set(1L, rec);

        final var snap = map.snapshot(1L);
        snap.close();
        snap.close(); // idempotent
        assertTrue(snap.isClosed());
        assertThrows(IllegalStateException.class, () -> snap.get(1L));
        assertThrows(IllegalStateException.class, () -> snap.containsKey(1L));
        assertThrows(IllegalStateException.class, snap::firstKey);
        assertThrows(IllegalStateException.class, snap::lastKey);
        assertThrows(IllegalStateException.class, () -> snap.ceilingValue(0L));
        assertThrows(IllegalStateException.class, () -> snap.floorValue(0L));
        assertThrows(IllegalStateException.class, () -> snap.higherValue(0L));
        assertThrows(IllegalStateException.class, () -> snap.lowerValue(0L));
        assertThrows(IllegalStateException.class, () -> snap.forEach((k, v) -> {}));
        assertThrows(IllegalStateException.class, () -> snap.forEachDesc((k, v) -> {}, 10));
        assertThrows(IllegalStateException.class, snap::cursor);

        // Verify closed snapshot handle does NOT pin replaced old values in memory
        final var gcMap = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy).build();
        MutableRecord big = new MutableRecord(123L);
        big.items = new long[1024];
        gcMap.set(1L, big);
        final var heldClosedSnap = gcMap.snapshot(10L);
        final WeakReference<MutableRecord> bigRef = new WeakReference<>(big);
        big = null;
        gcMap.delete(1L);
        heldClosedSnap.close();
        gcMap.reclaim(); // drain retired leaf referencing big
        for (int i = 0; i < 10 && bigRef.get() != null; i++) {
            System.gc();
            try {
                Thread.sleep(10);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        assertNull("closed snapshot must not pin tree memory", bigRef.get());
        assertTrue(heldClosedSnap.isClosed()); // keep strong ref alive until here

        // Dropped unclosed snapshot ends once GC'd
        LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord> lost = map.snapshot(2L);
        final WeakReference<Object> lostRef = new WeakReference<>(lost);
        assertEquals(1, map.openSnapshots());
        assertTrue(map.delete(1L));
        assertEquals(1, map.retiredCount());
        lost = null;
        for (int i = 0; i < 20 && lostRef.get() != null; i++) {
            System.gc();
            try {
                Thread.sleep(10);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }
        if (lostRef.get() == null) {
            assertEquals(0, map.openSnapshots());
            assertEquals(1, map.reclaim());
            assertEquals(0, map.retiredCount());
            assertEquals(0, map.retiredNodesCount());
        }
    }

    /* ------------------------- 12. Epoch rebase on Integer.MAX_VALUE ------------------------- */

    @Test
    public void epochRebaseWhenIdleAndGuardWhenOpen() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .verifyWith(MutableRecord::stateHash)
                .build();

        for (long i = 0; i < 40; i++) {
            final var r = pool.allocate(i);
            pool.trackInserted(r);
            map.set(i, r);
        }

        // Open a snapshot FIRST so allOpen is non-empty, then force epoch to Integer.MAX_VALUE
        final var snapBeforeLimit = map.snapshot(100L);
        map.forceEpochForTest(Integer.MAX_VALUE);
        // Edit key 5 so there is a retired value pending
        map.edit(5L).append(55L);
        assertEquals(1, map.retiredCount());

        // While snapBeforeLimit is still open and epoch == Integer.MAX_VALUE -> throws ISE
        assertThrows(IllegalStateException.class, () -> map.snapshot(101L));

        // Close snapBeforeLimit (without calling reclaim yet!) -> next snapshot rebases cleanly!
        snapBeforeLimit.close();
        final var snapAfterRebase = map.snapshot(102L);
        assertEquals(40, snapAfterRebase.size());
        assertEquals(2, snapAfterRebase.get(5L).len);

        // Previously retired value is still immediately reclaimable after rebase!
        assertEquals(1, map.reclaim());
        assertEquals(0, map.retiredCount());

        // Edits after rebase still protect snapAfterRebase properly
        map.edit(5L).append(66L);
        assertEquals(2, snapAfterRebase.get(5L).len);
        assertEquals(3, map.get(5L).len);

        snapAfterRebase.close();
        map.clear();
        map.reclaim();
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    /* ------------------------- 13. Dense randomized oracle model test ------------------------- */

    @Test
    public void denseRandomOracleModelWithOutOfOrderCloses() {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .poolCapacity(128)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final TreeMap<Long, MutableRecord> oracle = new TreeMap<>();
        final SplittableRandom rnd = new SplittableRandom(0xC0FFEE_2026L);

        // Dense key universe: 4 clustered 256-key blocks + signed extrema + sparse high-prefix keys
        final long[] keyPool = new long[320];
        int p = 0;
        for (int i = 0; i < 80; i++) keyPool[p++] = i; // dense positive block
        for (int i = 0; i < 80; i++) keyPool[p++] = -1000L + i; // dense negative block
        for (int i = 0; i < 80; i++) keyPool[p++] = 0x1_0000_0000L + i; // high prefix block
        for (int i = 0; i < 70; i++) keyPool[p++] = (i - 35L) * 0x10_0000_0000L; // sparse
        keyPool[p++] = Long.MIN_VALUE;
        keyPool[p++] = Long.MIN_VALUE + 1;
        keyPool[p++] = -1L;
        keyPool[p++] = 0L;
        keyPool[p++] = 1L;
        keyPool[p++] = 255L;
        keyPool[p++] = 256L;
        keyPool[p++] = -256L;
        keyPool[p++] = Long.MAX_VALUE - 1;
        keyPool[p++] = Long.MAX_VALUE;

        record OpenSnap(LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord> snap,
                        TreeMap<Long, MutableRecord> expected) {}
        final List<OpenSnap> open = new ArrayList<>();

        // Pre-populate ~65% of the key universe so edits hit existing keys frequently from step 0
        for (int i = 0; i < keyPool.length; i++) {
            if (rnd.nextInt(100) < 65) {
                final var rec = pool.allocate(rnd.nextLong());
                pool.trackInserted(rec);
                map.set(keyPool[i], rec);
                oracle.put(keyPool[i], rec.deepCopy());
            }
        }

        int editAttempts = 0;
        int editHits = 0;
        int snapshotsTaken = 0;

        for (int step = 0; step < 20_000; step++) {
            if (step > 0 && step % 6000 == 0) {
                // Rare clear + refill to exercise full-tree clear under snapshots without keeping the map sparse
                map.clear();
                oracle.clear();
                for (int i = 0; i < keyPool.length; i++) {
                    if (rnd.nextInt(100) < 65) {
                        final var rec = pool.allocate(rnd.nextLong());
                        pool.trackInserted(rec);
                        map.set(keyPool[i], rec);
                        oracle.put(keyPool[i], rec.deepCopy());
                    }
                }
                continue;
            }
            final int op = rnd.nextInt(100);
            final long key = keyPool[rnd.nextInt(keyPool.length)];

            if (op < 30) { // edit
                editAttempts++;
                final var v = map.edit(key);
                final var ov = oracle.get(key);
                if (ov == null) {
                    assertNull(v);
                } else {
                    editHits++;
                    assertNotNull(v);
                    assertEquals(ov, v);
                    final long delta = rnd.nextLong();
                    v.append(delta);
                    ov.append(delta);
                }
            } else if (op < 52) { // set
                final var rec = pool.allocate(rnd.nextLong());
                pool.trackInserted(rec);
                map.set(key, rec);
                oracle.put(key, rec.deepCopy());
            } else if (op < 62) { // editOrCreate
                final long seed = rnd.nextLong();
                final var v = map.editOrCreate(key, k -> {
                    final var r = pool.allocate(seed);
                    pool.trackInserted(r);
                    return r;
                });
                final var ov = oracle.computeIfAbsent(key, k -> new MutableRecord(seed));
                assertEquals(ov, v);
                v.append(step);
                ov.append(step);
            } else if (op < 70) { // putIfAbsent
                final var rec = pool.allocate(rnd.nextLong());
                final var existing = map.putIfAbsent(key, rec);
                final var ov = oracle.get(key);
                if (ov == null) {
                    assertNull(existing);
                    pool.trackInserted(rec);
                    oracle.put(key, rec.deepCopy());
                } else {
                    assertEquals(ov, existing);
                }
            } else if (op < 78) { // delete
                assertEquals(oracle.remove(key) != null, map.delete(key));
            } else if (op < 84) { // remove
                final var taken = map.remove(key);
                final var ov = oracle.remove(key);
                if (ov == null) {
                    assertNull(taken);
                } else {
                    assertEquals(ov, taken);
                    pool.trackTaken(taken);
                    taken.append(0xDEAD_BEEFL); // mutate immediately to verify detachment from open snapshots!
                }
            } else if (op < 88) { // setAndGetLowerValue / setAndGetHigherValue
                final var rec = pool.allocate(rnd.nextLong());
                pool.trackInserted(rec);
                final boolean lower = rnd.nextBoolean();
                final var neighbour = lower
                        ? map.setAndGetLowerValue(key, rec)
                        : map.setAndGetHigherValue(key, rec);
                oracle.put(key, rec.deepCopy());
                final var expectedEntry = lower ? oracle.lowerEntry(key) : oracle.higherEntry(key);
                assertEquals(expectedEntry == null ? null : expectedEntry.getValue(), neighbour);
            } else if (op < 96) { // snapshot open / close (up to 8 overlapping, random close order!)
                if (open.size() < 8 && (open.isEmpty() || rnd.nextBoolean())) {
                    open.add(new OpenSnap(map.snapshot(step), deepCopyTree(oracle)));
                    snapshotsTaken++;
                } else {
                    final int idx = rnd.nextInt(open.size());
                    final var closing = open.remove(idx);
                    assertSnapshotEqualsOracle(closing.snap(), closing.expected());
                    closing.snap().close();
                }
            } else { // bounded reclaim
                map.reclaim(rnd.nextInt(16) + 1);
            }

            if ((step & 511) == 0) {
                map.validateInternalState();
                assertEquals(oracle.size(), map.size());
                for (final var os : open) {
                    os.snap().verifyFrozenTree();
                }
            }
        }

        // Verify and close remaining snapshots in reverse order
        for (int i = open.size() - 1; i >= 0; i--) {
            assertSnapshotEqualsOracle(open.get(i).snap(), open.get(i).expected());
            open.get(i).snap().close();
        }
        assertLiveEqualsOracle(map, oracle);

        // Verify stress metrics actually exercised the hard paths!
        assertTrue("expected >40% edit hit rate, got " + editHits + "/" + editAttempts,
                editHits * 10 > editAttempts * 4);
        assertTrue("expected many copies, got " + pool.copyCount, pool.copyCount > 1500);
        assertTrue("expected many snapshots, got " + snapshotsTaken, snapshotsTaken > 200);

        map.clear();
        map.reclaim();
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    /* ------------------------- 14. Multi-reader concurrency test ------------------------- */

    @Test
    public void concurrentMultiReaderStressTest() throws Exception {
        final var pool = new TrackingPool();
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(pool)
                .poolCapacity(256)
                .verifyWith(MutableRecord::stateHash)
                .build();

        final TreeMap<Long, MutableRecord> oracle = new TreeMap<>();
        final SplittableRandom rnd = new SplittableRandom(0xBEEF_1234L);

        final int readerCount = 3;
        final int keyCount = 400;
        final long[] keys = new long[keyCount];
        for (int i = 0; i < keyCount; i++) {
            keys[i] = (i - 200L) * (i % 5 == 0 ? 1024L : 1L);
        }
        // Pre-populate half
        for (int i = 0; i < keyCount; i += 2) {
            final var r = pool.allocate(keys[i]);
            pool.trackInserted(r);
            map.set(keys[i], r);
            oracle.put(keys[i], r.deepCopy());
        }

        record WorkItem(LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord> snap,
                        TreeMap<Long, MutableRecord> expected,
                        AtomicInteger remainingReaders) {}

        final List<ArrayBlockingQueue<WorkItem>> queues = new ArrayList<>();
        for (int r = 0; r < readerCount; r++) {
            queues.add(new ArrayBlockingQueue<>(8));
        }
        final AtomicBoolean writerDone = new AtomicBoolean();
        final AtomicReference<Throwable> readerError = new AtomicReference<>();
        final AtomicInteger verifiedReads = new AtomicInteger();

        final ExecutorService exec = Executors.newFixedThreadPool(readerCount);
        final List<Future<?>> futures = new ArrayList<>();
        for (int r = 0; r < readerCount; r++) {
            final int readerId = r;
            final var q = queues.get(r);
            futures.add(exec.submit(() -> {
                try {
                    while (!writerDone.get() || !q.isEmpty()) {
                        final WorkItem item = q.poll(5, TimeUnit.MILLISECONDS);
                        if (item == null) {
                            continue;
                        }
                        try {
                            if (readerId == 0) {
                                assertSnapshotEqualsOracle(item.snap(), item.expected());
                            } else if (readerId == 1) {
                                // Descending + point lookups
                                final List<Long> expectedKeys = new ArrayList<>(item.expected().keySet());
                                Collections.reverse(expectedKeys);
                                final List<Long> actualKeys = new ArrayList<>(expectedKeys.size());
                                item.snap().forEachDesc((k, v) -> {
                                    assertEquals(item.expected().get(k), v);
                                    actualKeys.add(k);
                                }, Integer.MAX_VALUE);
                                assertEquals(expectedKeys, actualKeys);
                            } else {
                                // SnapshotCursor forward & backward
                                final var c = item.snap().cursor();
                                int count = 0;
                                for (boolean on = c.seekFirst(); on; on = c.next()) {
                                    assertEquals(item.expected().get(c.key()), c.value());
                                    count++;
                                }
                                assertEquals(item.expected().size(), count);
                            }
                            verifiedReads.incrementAndGet();
                        } finally {
                            if (item.remainingReaders().decrementAndGet() == 0) {
                                item.snap().close();
                            }
                        }
                    }
                } catch (Throwable t) {
                    readerError.compareAndSet(null, t);
                }
            }));
        }

        try {
            final int totalSnapshots = 400;
            for (int s = 0; s < totalSnapshots; s++) {
                if (readerError.get() != null) {
                    break;
                }
                for (int step = 0; step < 60; step++) {
                    final long k = keys[rnd.nextInt(keyCount)];
                    final int op = rnd.nextInt(10);
                    if (op < 5) {
                        final var v = map.edit(k);
                        if (v != null) {
                            final long d = rnd.nextLong();
                            v.append(d);
                            oracle.get(k).append(d);
                        }
                    } else if (op < 7) {
                        final var rec = pool.allocate(rnd.nextLong());
                        pool.trackInserted(rec);
                        map.set(k, rec);
                        oracle.put(k, rec.deepCopy());
                    } else if (op < 9) {
                        assertEquals(oracle.remove(k) != null, map.delete(k));
                    } else {
                        final var taken = map.remove(k);
                        final var ov = oracle.remove(k);
                        if (ov != null) {
                            assertEquals(ov, taken);
                            pool.trackTaken(taken);
                            taken.append(123L);
                        }
                    }
                }
                map.reclaim(32);

                final var item = new WorkItem(map.snapshot(s), deepCopyTree(oracle), new AtomicInteger(readerCount));
                for (int r = 0; r < readerCount; r++) {
                    while (!queues.get(r).offer(item, 10, TimeUnit.MILLISECONDS)) {
                        if (readerError.get() != null) {
                            break;
                        }
                    }
                }
            }
        } finally {
            writerDone.set(true);
            for (final Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
            exec.shutdownNow();
        }

        if (readerError.get() != null) {
            throw new AssertionError("concurrent reader failed", readerError.get());
        }
        assertEquals(400 * readerCount, verifiedReads.get());
        assertTrue("expected substantial copies, got " + pool.copyCount, pool.copyCount > 1000);

        map.clear();
        map.reclaim();
        assertEquals(0, map.retiredCount());
        assertEquals(0, map.retiredNodesCount());
        assertEquals(0, pool.liveOwnedByMap.size());
        map.validateInternalState();
    }

    /* ------------------------- 15. Concurrent close race termination ------------------------- */

    @Test
    public void concurrentCloseDuringReadsTerminatesWithIllegalStateException() throws Exception {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<MutableRecord>builder(MutableRecord::deepCopy)
                .poolCapacity(64)
                .build();

        for (int i = 0; i < 300; i++) {
            map.set(i, new MutableRecord(i));
        }

        final AtomicReference<LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord>> current =
                new AtomicReference<>(map.snapshot(0L));
        final AtomicBoolean stop = new AtomicBoolean();
        final AtomicReference<Throwable> unexpected = new AtomicReference<>();
        final AtomicInteger closedExceptions = new AtomicInteger();
        final CountDownLatch started = new CountDownLatch(2);

        final ExecutorService exec = Executors.newFixedThreadPool(2);
        final List<Future<?>> readers = new ArrayList<>();
        for (int r = 0; r < 2; r++) {
            final int id = r;
            readers.add(exec.submit(() -> {
                started.countDown();
                long k = 0;
                while (!stop.get()) {
                    final var s = current.get();
                    try {
                        if (id == 0) {
                            s.get((k++) % 300);
                            s.ceilingValue(k % 300);
                            s.floorValue(k % 300);
                        } else {
                            s.forEach((key, val) -> {}, 300);
                            final var c = s.cursor();
                            for (boolean on = c.seekFirst(); on; on = c.next()) {
                                c.key();
                            }
                        }
                    } catch (IllegalStateException expectedOnClose) {
                        closedExceptions.incrementAndGet();
                    } catch (Throwable t) {
                        unexpected.compareAndSet(null, t);
                        return;
                    }
                }
            }));
        }

        assertTrue(started.await(5, TimeUnit.SECONDS));
        final SplittableRandom rnd = new SplittableRandom(77L);
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(600);
        long seq = 1;
        while (System.nanoTime() < deadline && unexpected.get() == null) {
            final var prev = current.get();
            final var next = map.snapshot(seq++);
            current.set(next);
            prev.close();
            // Aggressively mutate and recycle nodes right after closing prev
            for (int i = 0; i < 20; i++) {
                final long key = rnd.nextInt(300);
                if (rnd.nextBoolean()) {
                    map.set(key, new MutableRecord(seq + i));
                } else {
                    map.delete(key);
                }
            }
            map.reclaim();
        }

        stop.set(true);
        current.get().close();
        for (final Future<?> f : readers) {
            f.get(10, TimeUnit.SECONDS);
        }
        exec.shutdownNow();

        if (unexpected.get() != null) {
            throw new AssertionError("unexpected exception on concurrent close", unexpected.get());
        }
        assertTrue("expected concurrent close ISEs to be exercised", closedExceptions.get() > 0);
        map.validateInternalState();
    }

    /* ------------------------- Helpers ------------------------- */

    private static TreeMap<Long, MutableRecord> deepCopyTree(TreeMap<Long, MutableRecord> src) {
        final TreeMap<Long, MutableRecord> copy = new TreeMap<>();
        for (final var e : src.entrySet()) {
            copy.put(e.getKey(), e.getValue().deepCopy());
        }
        return copy;
    }

    private static void assertSnapshotEqualsOracle(
            LongAdaptiveRadixTreeSnapshotMap.Snapshot<MutableRecord> snap,
            TreeMap<Long, MutableRecord> oracle) {
        assertEquals(oracle.size(), snap.size());
        assertEquals(oracle.isEmpty(), snap.isEmpty());
        if (oracle.isEmpty()) {
            assertNull(snap.firstValue());
            assertNull(snap.lastValue());
            assertThrows(NoSuchElementException.class, snap::firstKey);
            assertThrows(NoSuchElementException.class, snap::lastKey);
            assertEquals(0, snap.forEach((k, v) -> {}, Integer.MAX_VALUE));
            return;
        }
        assertEquals((long) oracle.firstKey(), snap.firstKey());
        assertEquals((long) oracle.lastKey(), snap.lastKey());
        assertEquals(oracle.firstEntry().getValue(), snap.firstValue());
        assertEquals(oracle.lastEntry().getValue(), snap.lastValue());

        // Ascending forEach
        final List<Long> expectedKeys = new ArrayList<>(oracle.keySet());
        final List<Long> actualKeys = new ArrayList<>(expectedKeys.size());
        final int visited = snap.forEach((k, v) -> {
            assertEquals("forEach value mismatch for key=" + k, oracle.get(k), v);
            actualKeys.add(k);
        }, Integer.MAX_VALUE);
        assertEquals(expectedKeys.size(), visited);
        assertEquals(expectedKeys, actualKeys);

        // Spot-check point get, ceiling, floor, higher, lower, bounded forEach, and SnapshotCursor
        final long midKey = expectedKeys.get(expectedKeys.size() / 2);
        assertEquals(oracle.get(midKey), snap.get(midKey));
        assertEquals(oracle.ceilingEntry(midKey).getValue(), snap.ceilingValue(midKey));
        assertEquals(oracle.floorEntry(midKey).getValue(), snap.floorValue(midKey));
        final var hi = oracle.higherEntry(midKey);
        assertEquals(hi == null ? null : hi.getValue(), snap.higherValue(midKey));
        final var lo = oracle.lowerEntry(midKey);
        assertEquals(lo == null ? null : lo.getValue(), snap.lowerValue(midKey));

        final List<Long> fromMid = new ArrayList<>();
        snap.forEach(midKey, (k, v) -> fromMid.add(k), 5);
        final List<Long> expFromMid = new ArrayList<>();
        for (final Long k : oracle.tailMap(midKey, true).keySet()) {
            expFromMid.add(k);
            if (expFromMid.size() == 5) break;
        }
        assertEquals(expFromMid, fromMid);

        final List<Long> descFromMid = new ArrayList<>();
        snap.forEachDesc(midKey, (k, v) -> descFromMid.add(k), 5);
        final List<Long> expDescFromMid = new ArrayList<>();
        for (final Long k : oracle.headMap(midKey, true).descendingKeySet()) {
            expDescFromMid.add(k);
            if (expDescFromMid.size() == 5) break;
        }
        assertEquals(expDescFromMid, descFromMid);

        final var cursor = snap.cursor();
        int cursorCount = 0;
        for (boolean on = cursor.seekFirst(); on; on = cursor.next()) {
            assertEquals(expectedKeys.get(cursorCount).longValue(), cursor.key());
            assertEquals(oracle.get(cursor.key()), cursor.value());
            cursorCount++;
        }
        assertEquals(expectedKeys.size(), cursorCount);
    }

    private static void assertLiveEqualsOracle(
            LongAdaptiveRadixTreeSnapshotMap<MutableRecord> map,
            TreeMap<Long, MutableRecord> oracle) {
        assertEquals(oracle.size(), map.size());
        final List<Long> expectedKeys = new ArrayList<>(oracle.keySet());
        final List<Long> actualKeys = new ArrayList<>(expectedKeys.size());
        map.forEach((k, v) -> {
            assertEquals(oracle.get(k), v);
            actualKeys.add(k);
        });
        assertEquals(expectedKeys, actualKeys);
    }
}
