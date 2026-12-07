package tests.pref;

import exchange.core2.collections.affinity.CpuAffinity;
import exchange.core2.collections.art.LongAdaptiveRadixTreeMap;
import exchange.core2.collections.art.LongAdaptiveRadixTreeSnapshotMap;
import exchange.core2.collections.hashtable.SnapshotValues;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayDeque;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks for {@link LongAdaptiveRadixTreeSnapshotMap} against {@link LongAdaptiveRadixTreeMap} across the key
 * distributions of {@link ArtKeyProfiles}:
 * <ul>
 *     <li>{@code getPlain} / {@code editPlain} / {@code removeInsertPlain} - baseline on
 *     {@link LongAdaptiveRadixTreeMap}.</li>
 *     <li>{@code getNormal} / {@code editNormal} / {@code deleteSetNormal} - {@link LongAdaptiveRadixTreeSnapshotMap}
 *     with no open snapshot.</li>
 *     <li>{@code getDuringSnapshot} - {@code get} while a snapshot is open.</li>
 *     <li>{@code editRepeatDuringSnapshot} - repeated {@code edit} of already-copied keys during an open snapshot.</li>
 *     <li>{@code snapshotTakeAndClose} - O(1) cost of {@code snapshot()} + {@code close()}.</li>
 *     <li>{@code firstEditAfterSnapshot} / {@code firstDeleteSetAfterSnapshot} time the first write to a freshly
 *     frozen path in GC mode. JMH runs snapshot capture, close and node reclamation outside the timed operation.
 *     Read these scores directly. Each invocation incurs the cost of an individual timer sample.</li>
 *     <li>{@code editPeriodicSnapshot} / {@code deleteSetPeriodicSnapshot} - sustained value edits and structural
 *     delete+set churn with periodic snapshots, pooled values, and bounded {@code reclaim()}.</li>
 *     <li>{@code editWithReader} / {@code deleteSetWithReader} - same with a live background reader walking every
 *     snapshot in key order and closing it (run with {@code -prof gc} to check steady-state allocation).</li>
 * </ul>
 * <pre>
 * java -cp test-classes:lib/* org.openjdk.jmh.Main LongAdaptiveRadixTreeSnapshotMapJmh -prof gc -rf json -rff out.json
 * </pre>
 * With {@code -Daffinity.reserved} (isolated CPUs) the benchmark thread and reader thread pin to reserved cores.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
public class LongAdaptiveRadixTreeSnapshotMapJmh {

    /** 10-long mutable record (matches UuidObjectSnapshotHashtableJmh). */
    public static final class Record10 {
        long f0, f1, f2, f3, f4, f5, f6, f7, f8, f9;

        void copyFrom(Record10 o) {
            f0 = o.f0;
            f1 = o.f1;
            f2 = o.f2;
            f3 = o.f3;
            f4 = o.f4;
            f5 = o.f5;
            f6 = o.f6;
            f7 = o.f7;
            f8 = o.f8;
            f9 = o.f9;
        }
    }

    static final class RecordPool implements SnapshotValues<Record10> {
        private final ArrayDeque<Record10> free = new ArrayDeque<>();

        Record10 borrow(long key) {
            Record10 c = free.pollFirst();
            if (c == null) {
                c = new Record10();
            }
            c.f0 = key;
            return c;
        }

        @Override
        public Record10 copy(Record10 value) {
            Record10 c = free.pollFirst();
            if (c == null) {
                c = new Record10();
            }
            c.copyFrom(value);
            return c;
        }

        @Override
        public void release(Record10 value) {
            free.addLast(value);
        }
    }

    private static final int RING = 1 << 16;
    private static final int RING_MASK = RING - 1;

    @State(Scope.Thread)
    public static class PlainState {

        @Param({"book-20k", "ids-50k", "random-1m"})
        public String keys;

        LongAdaptiveRadixTreeMap<Record10> map;
        long[] ring;
        int idx;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var profile = ArtKeyProfiles.parse(keys, 42L);
            map = LongAdaptiveRadixTreeMap.builder().poolCapacity(4096).build();
            for (int i = 0; i < profile.keys.length; i++) {
                final var r = new Record10();
                r.f0 = profile.keys[i];
                map.put(profile.keys[i], r);
            }
            ring = sampleRing(profile, RING, new SplittableRandom(43L));
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class SnapshotMapState {

        @Param({"book-20k", "ids-50k", "random-1m"})
        public String keys;

        RecordPool normalPool;
        LongAdaptiveRadixTreeSnapshotMap<Record10> normalMap;
        LongAdaptiveRadixTreeSnapshotMap<Record10> activeMap;
        LongAdaptiveRadixTreeSnapshotMap.Snapshot<Record10> openSnapshot;
        long[] readRing;
        long[] hotRing;
        int idx;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var profile = ArtKeyProfiles.parse(keys, 42L);
            normalPool = new RecordPool();
            normalMap = buildPopulated(profile.keys, normalPool);
            activeMap = buildPopulated(profile.keys, new RecordPool());
            openSnapshot = activeMap.snapshot(0L);

            final int hotCount = Math.min(1000, profile.keys.length);
            final long[] hotKeys = new long[hotCount];
            for (int i = 0; i < hotCount; i++) {
                hotKeys[i] = profile.keys[i];
                activeMap.edit(hotKeys[i]).f1 = i;
            }
            final var rand = new SplittableRandom(43L);
            readRing = sampleRing(profile, RING, rand);
            hotRing = new long[RING];
            for (int i = 0; i < RING; i++) {
                hotRing[i] = hotKeys[rand.nextInt(hotCount)];
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (openSnapshot != null) {
                openSnapshot.close();
            }
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class FirstWriteState {

        @Param({"book-20k", "ids-50k", "random-1m"})
        public String keys;

        LongAdaptiveRadixTreeSnapshotMap<Record10> map;
        LongAdaptiveRadixTreeSnapshotMap.Snapshot<Record10> snapshot;
        long[] ring;
        int idx;
        long key;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var profile = ArtKeyProfiles.parse(keys, 42L);
            map = buildPopulatedGc(profile.keys);
            ring = sampleRing(profile, RING, new SplittableRandom(43L));
        }

        @Setup(Level.Invocation)
        public void freeze() {
            key = ring[idx++ & RING_MASK];
            snapshot = map.snapshot(++seq);
        }

        @TearDown(Level.Invocation)
        public void releaseSnapshot() {
            snapshot.close();
            // Drain the previous write's nodes before the next timed operation can recycle them.
            map.reclaim();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class PeriodicState {

        @Param({"book-20k", "ids-50k", "random-1m"})
        public String keys;

        @Param({"1000", "100000"})
        public int snapshotEvery;

        RecordPool pool;
        LongAdaptiveRadixTreeSnapshotMap<Record10> map;
        LongAdaptiveRadixTreeSnapshotMap.Snapshot<Record10> held;
        long[] ring;
        int idx;
        int untilSnapshot;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var profile = ArtKeyProfiles.parse(keys, 42L);
            pool = new RecordPool();
            map = buildPopulated(profile.keys, pool);
            ring = sampleRing(profile, RING, new SplittableRandom(43L));
            untilSnapshot = snapshotEvery;
            held = map.snapshot(0L);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (held != null) {
                held.close();
            }
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class ReaderState {

        @Param({"book-20k", "random-1m"})
        public String keys;

        @Param({"100000"})
        public int snapshotEvery;

        RecordPool pool;
        LongAdaptiveRadixTreeSnapshotMap<Record10> map;
        long[] ring;
        int idx;
        int untilSnapshot;
        long seq;
        volatile LongAdaptiveRadixTreeSnapshotMap.Snapshot<Record10> published;
        volatile long checksum;
        private volatile boolean stopped;
        private Thread reader;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var profile = ArtKeyProfiles.parse(keys, 42L);
            pool = new RecordPool();
            map = buildPopulated(profile.keys, pool);
            ring = sampleRing(profile, RING, new SplittableRandom(43L));
            untilSnapshot = snapshotEvery;
            published = map.snapshot(0L);
            reader = new Thread(this::readLoop, "art-snapshot-reader");
            reader.setDaemon(true);
            reader.start();
        }

        private void readLoop() {
            final CpuAffinity readerAffinity = maybeAcquireCore();
            try {
                LongAdaptiveRadixTreeSnapshotMap.Snapshot<Record10> last = null;
                while (!stopped) {
                    final var snap = published;
                    if (snap == last) {
                        Thread.onSpinWait();
                        continue;
                    }
                    final long[] acc = {0L};
                    try (snap) {
                        snap.forEach((k, r) -> acc[0] += k ^ r.f0 ^ r.f1);
                    }
                    checksum = acc[0];
                    last = snap;
                }
            } finally {
                release(readerAffinity);
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() throws InterruptedException {
            stopped = true;
            reader.join();
            release(affinity);
        }
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class SnapshotCounter {
        public long snapshots;

        @Setup(Level.Iteration)
        public void reset() {
            snapshots = 0;
        }
    }

    @Benchmark
    public long getPlain(PlainState s) {
        return s.map.get(s.ring[s.idx++ & RING_MASK]).f0;
    }

    @Benchmark
    public long editPlain(PlainState s) {
        final Record10 r = s.map.get(s.ring[s.idx++ & RING_MASK]);
        return r.f1 = ++s.seq;
    }

    @Benchmark
    public long removeInsertPlain(PlainState s) {
        final long key = s.ring[s.idx++ & RING_MASK];
        final Record10 r = s.map.remove(key);
        r.f1 = ++s.seq;
        s.map.put(key, r);
        return r.f1;
    }

    @Benchmark
    public long getNormal(SnapshotMapState s) {
        return s.normalMap.get(s.readRing[s.idx++ & RING_MASK]).f0;
    }

    @Benchmark
    public long editNormal(SnapshotMapState s) {
        final Record10 r = s.normalMap.edit(s.readRing[s.idx++ & RING_MASK]);
        return r.f1 = ++s.seq;
    }

    @Benchmark
    public long deleteSetNormal(SnapshotMapState s) {
        final long key = s.readRing[s.idx++ & RING_MASK];
        s.normalMap.delete(key);
        final Record10 r = s.normalPool.borrow(key);
        r.f1 = ++s.seq;
        s.normalMap.set(key, r);
        return r.f1;
    }

    @Benchmark
    public long getDuringSnapshot(SnapshotMapState s) {
        return s.activeMap.get(s.readRing[s.idx++ & RING_MASK]).f0;
    }

    @Benchmark
    public long editRepeatDuringSnapshot(SnapshotMapState s) {
        final Record10 r = s.activeMap.edit(s.hotRing[s.idx++ & RING_MASK]);
        return r.f1 = ++s.seq;
    }

    @Benchmark
    public long snapshotTakeAndClose(SnapshotMapState s) {
        final var snap = s.normalMap.snapshot(++s.seq);
        final long sz = snap.size();
        snap.close();
        return sz;
    }

    /** Includes copying the frozen path and the existing value. */
    @Benchmark
    public long firstEditAfterSnapshot(FirstWriteState s) {
        final Record10 r = s.map.edit(s.key);
        return r.f1 = s.seq;
    }

    /** Includes deleting the key, allocating a replacement value and reinserting it. */
    @Benchmark
    public long firstDeleteSetAfterSnapshot(FirstWriteState s) {
        s.map.delete(s.key);
        final Record10 r = new Record10();
        r.f0 = s.key;
        r.f1 = s.seq;
        s.map.set(s.key, r);
        return r.f1;
    }

    @Benchmark
    public long editPeriodicSnapshot(PeriodicState s) {
        final Record10 r = s.map.edit(s.ring[s.idx++ & RING_MASK]);
        r.f1 = ++s.seq;
        s.map.reclaim(2);
        if (--s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            s.held.close();
            s.held = s.map.snapshot(s.seq);
        }
        return r.f1;
    }

    @Benchmark
    public long deleteSetPeriodicSnapshot(PeriodicState s) {
        final long key = s.ring[s.idx++ & RING_MASK];
        s.map.delete(key);
        final Record10 r = s.pool.borrow(key);
        r.f1 = ++s.seq;
        s.map.set(key, r);
        s.map.reclaim(2);
        if (--s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            s.held.close();
            s.held = s.map.snapshot(s.seq);
        }
        return r.f1;
    }

    @Benchmark
    public long editWithReader(ReaderState s, SnapshotCounter counter) {
        final Record10 r = s.map.edit(s.ring[s.idx++ & RING_MASK]);
        r.f1 = ++s.seq;
        s.map.reclaim(2);
        if (--s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            if (s.published.isClosed()) {
                s.published = s.map.snapshot(s.seq);
                counter.snapshots++;
            }
        }
        return r.f1;
    }

    @Benchmark
    public long deleteSetWithReader(ReaderState s, SnapshotCounter counter) {
        final long key = s.ring[s.idx++ & RING_MASK];
        s.map.delete(key);
        final Record10 r = s.pool.borrow(key);
        r.f1 = ++s.seq;
        s.map.set(key, r);
        s.map.reclaim(2);
        if (--s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            if (s.published.isClosed()) {
                s.published = s.map.snapshot(s.seq);
                counter.snapshots++;
            }
        }
        return r.f1;
    }

    private static LongAdaptiveRadixTreeSnapshotMap<Record10> buildPopulated(
            long[] keys, SnapshotValues<Record10> values) {
        final var map = LongAdaptiveRadixTreeSnapshotMap.builder(values)
                .poolCapacity(Math.max(4096, keys.length / 4))
                .build();
        for (int i = 0; i < keys.length; i++) {
            final var r = new Record10();
            r.f0 = keys[i];
            map.set(keys[i], r);
        }
        return map;
    }

    private static LongAdaptiveRadixTreeSnapshotMap<Record10> buildPopulatedGc(long[] keys) {
        final var map = LongAdaptiveRadixTreeSnapshotMap.<Record10>builder(v -> {
                    final Record10 c = new Record10();
                    c.copyFrom(v);
                    return c;
                })
                .poolCapacity(Math.max(4096, keys.length / 4))
                .build();
        for (int i = 0; i < keys.length; i++) {
            final var r = new Record10();
            r.f0 = keys[i];
            map.set(keys[i], r);
        }
        return map;
    }

    private static long[] sampleRing(ArtKeyProfiles.Profile profile, int count, SplittableRandom rand) {
        final long[] out = new long[count];
        for (int i = 0; i < count; i++) {
            final int idx = profile.nearest(profile.sample(rand));
            out[i] = profile.keys[idx];
        }
        return out;
    }

    private static CpuAffinity maybeAcquireCore() {
        if (System.getProperty("affinity.reserved") != null) {
            final CpuAffinity affinity = CpuAffinity.acquireCore();
            System.out.println(Thread.currentThread().getName() + ": " + affinity);
            return affinity;
        }
        return null;
    }

    private static void release(CpuAffinity affinity) {
        if (affinity != null) {
            affinity.close();
        }
    }
}
