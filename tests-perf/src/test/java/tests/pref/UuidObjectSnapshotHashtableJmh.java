package tests.pref;

import exchange.core2.collections.affinity.CpuAffinity;
import exchange.core2.collections.hashtable.SnapshotValues;
import exchange.core2.collections.hashtable.UuidObjectHashtable;
import exchange.core2.collections.hashtable.UuidObjectSnapshotHashtable;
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
 * Benchmarks for {@link UuidObjectSnapshotHashtable} against {@link UuidObjectHashtable} across page sizes 16, 32, 64:
 * <ul>
 *     <li>{@code getPlain} / {@code editPlain} - baseline on {@link UuidObjectHashtable}.</li>
 *     <li>{@code getNormal} / {@code editNormal} - {@link UuidObjectSnapshotHashtable} with no open snapshot.</li>
 *     <li>{@code getDuringSnapshot} - {@code get} while a snapshot is open (must match {@code getPlain}).</li>
 *     <li>{@code editRepeatDuringSnapshot} - repeated {@code edit} of already-copied entries during an open
 *     snapshot.</li>
 *     <li>{@code snapshotTakeAndClose} - cost of {@code snapshot()} + {@code close()} (page directory allocation).</li>
 *     <li>{@code editPeriodicSnapshot} / {@code editWithReader} - sustained edits with periodic snapshots (and a live
 *     background reader iterating every snapshot and closing it), with pooled values and {@code reclaim()}.</li>
 * </ul>
 * <pre>
 * java -cp test-classes:lib/* org.openjdk.jmh.Main UuidObjectSnapshotHashtableJmh -prof gc -rf json -rff out.json
 * </pre>
 * With {@code -Daffinity.reserved} (isolated CPUs) the benchmark thread and reader thread pin to reserved cores.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
public class UuidObjectSnapshotHashtableJmh {

    /** 10-long mutable record (matches the prototype profile size). */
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

    private static final class KeyRing {
        private final long[] keys; // hi at 2i, lo at 2i + 1
        private final int count;
        private int next;

        KeyRing(long[] keys) {
            this.keys = keys;
            this.count = keys.length >>> 1;
        }

        int nextIndex() {
            final int i = next;
            next = i + 1 == count ? 0 : i + 1;
            return i;
        }

        long hi(int i) {
            return keys[i << 1];
        }

        long lo(int i) {
            return keys[(i << 1) + 1];
        }
    }

    @State(Scope.Thread)
    public static class PlainState {

        @Param({"10000", "1000000"})
        public int size;

        UuidObjectHashtable<Record10> table;
        KeyRing ring;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var rand = new SplittableRandom(42L);
            final long[] keys = randomKeys(size, rand);
            table = UuidObjectHashtable.builder().expectedSize(size).build();
            for (int i = 0; i < size; i++) {
                final var r = new Record10();
                r.f0 = i;
                table.put(keys[i << 1], keys[(i << 1) + 1], r);
            }
            ring = new KeyRing(shuffledKeys(keys, size, rand));
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class SnapshotTableState {

        @Param({"10000", "1000000"})
        public int size;

        @Param({"16", "32", "64"})
        public int pageSize;

        UuidObjectSnapshotHashtable<Record10> normalTable;
        UuidObjectSnapshotHashtable<Record10> activeTable;
        UuidObjectSnapshotHashtable.Snapshot<Record10> openSnapshot;
        KeyRing readRing;
        KeyRing hotRing;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var rand = new SplittableRandom(42L);
            final long[] keys = randomKeys(size, rand);

            normalTable = buildPopulated(keys, pageSize, new RecordPool());
            activeTable = buildPopulated(keys, pageSize, new RecordPool());
            openSnapshot = activeTable.snapshot(0L);

            final int hotCount = Math.min(1000, size);
            for (int i = 0; i < hotCount; i++) {
                activeTable.edit(keys[i << 1], keys[(i << 1) + 1]).f1 = i;
            }
            readRing = new KeyRing(shuffledKeys(keys, size, rand));
            hotRing = new KeyRing(shuffledKeys(keys, hotCount, rand));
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
    public static class PeriodicState {

        @Param({"10000", "1000000"})
        public int size;

        @Param({"16", "32", "64"})
        public int pageSize;

        @Param({"1000", "100000"})
        public int snapshotEvery;

        UuidObjectSnapshotHashtable<Record10> table;
        UuidObjectSnapshotHashtable.Snapshot<Record10> held;
        KeyRing ring;
        int untilSnapshot;
        long seq;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var rand = new SplittableRandom(42L);
            final long[] keys = randomKeys(size, rand);
            table = buildPopulated(keys, pageSize, new RecordPool());
            ring = new KeyRing(shuffledKeys(keys, size, rand));
            untilSnapshot = snapshotEvery;
            held = table.snapshot(0L);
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

        @Param({"10000", "1000000"})
        public int size;

        @Param({"16", "32", "64"})
        public int pageSize;

        @Param({"100000"})
        public int snapshotEvery;

        UuidObjectSnapshotHashtable<Record10> table;
        KeyRing ring;
        int untilSnapshot;
        long seq;
        volatile UuidObjectSnapshotHashtable.Snapshot<Record10> published;
        volatile long checksum;
        private volatile boolean stopped;
        private Thread reader;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var rand = new SplittableRandom(42L);
            final long[] keys = randomKeys(size, rand);
            table = buildPopulated(keys, pageSize, new RecordPool());
            ring = new KeyRing(shuffledKeys(keys, size, rand));
            untilSnapshot = snapshotEvery;
            published = table.snapshot(0L);
            reader = new Thread(this::readLoop, "uuid-snapshot-reader");
            reader.setDaemon(true);
            reader.start();
        }

        private void readLoop() {
            final CpuAffinity readerAffinity = maybeAcquireCore();
            try {
                UuidObjectSnapshotHashtable.Snapshot<Record10> last = null;
                while (!stopped) {
                    final var snap = published;
                    if (snap == last) {
                        Thread.onSpinWait();
                        continue;
                    }
                    final long[] acc = {0L};
                    try (snap) {
                        snap.forEach((hi, lo, r) -> acc[0] += hi ^ lo ^ r.f0 ^ r.f1);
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
        final int i = s.ring.nextIndex();
        return s.table.get(s.ring.hi(i), s.ring.lo(i)).f0;
    }

    @Benchmark
    public long editPlain(PlainState s) {
        final int i = s.ring.nextIndex();
        final Record10 r = s.table.get(s.ring.hi(i), s.ring.lo(i));
        return r.f1 = ++s.seq;
    }

    @Benchmark
    public long getNormal(SnapshotTableState s) {
        final int i = s.readRing.nextIndex();
        return s.normalTable.get(s.readRing.hi(i), s.readRing.lo(i)).f0;
    }

    @Benchmark
    public long editNormal(SnapshotTableState s) {
        final int i = s.readRing.nextIndex();
        final Record10 r = s.normalTable.edit(s.readRing.hi(i), s.readRing.lo(i));
        return r.f1 = ++s.seq;
    }

    @Benchmark
    public long getDuringSnapshot(SnapshotTableState s) {
        final int i = s.readRing.nextIndex();
        return s.activeTable.get(s.readRing.hi(i), s.readRing.lo(i)).f0;
    }

    @Benchmark
    public long editRepeatDuringSnapshot(SnapshotTableState s) {
        final int i = s.hotRing.nextIndex();
        final Record10 r = s.activeTable.edit(s.hotRing.hi(i), s.hotRing.lo(i));
        return r.f1 = ++s.seq;
    }

    @Benchmark
    public long snapshotTakeAndClose(SnapshotTableState s) {
        final var snap = s.normalTable.snapshot(++s.seq);
        final long sz = snap.size();
        snap.close();
        return sz;
    }

    @Benchmark
    public long editPeriodicSnapshot(PeriodicState s) {
        final int i = s.ring.nextIndex();
        final Record10 r = s.table.edit(s.ring.hi(i), s.ring.lo(i));
        r.f1 = ++s.seq;
        s.table.reclaim(2);
        if (--s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            s.held.close();
            s.held = s.table.snapshot(s.seq);
        }
        return r.f1;
    }

    @Benchmark
    public long editWithReader(ReaderState s, SnapshotCounter counter) {
        final int i = s.ring.nextIndex();
        final Record10 r = s.table.edit(s.ring.hi(i), s.ring.lo(i));
        r.f1 = ++s.seq;
        s.table.reclaim(2);
        if (--s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            if (s.published.isClosed()) {
                s.published = s.table.snapshot(s.seq);
                counter.snapshots++;
            }
        }
        return r.f1;
    }

    private static UuidObjectSnapshotHashtable<Record10> buildPopulated(
            long[] keys, int pageSize, SnapshotValues<Record10> values) {
        final int size = keys.length >>> 1;
        final var table = UuidObjectSnapshotHashtable.builder(values)
                .expectedSize(size)
                .pageSize(pageSize)
                .build();
        for (int i = 0; i < size; i++) {
            final var r = new Record10();
            r.f0 = i;
            table.set(keys[i << 1], keys[(i << 1) + 1], r);
        }
        return table;
    }

    private static long[] randomKeys(int size, SplittableRandom rand) {
        final long[] keys = new long[size << 1];
        for (int i = 0; i < size; i++) {
            long hi;
            long lo;
            do {
                hi = rand.nextLong();
                lo = rand.nextLong();
            } while ((hi | lo) == 0L);
            keys[i << 1] = hi;
            keys[(i << 1) + 1] = lo;
        }
        return keys;
    }

    private static long[] shuffledKeys(long[] keys, int count, SplittableRandom rand) {
        final int[] order = new int[count];
        for (int i = 0; i < count; i++) {
            final int j = rand.nextInt(i + 1);
            order[i] = order[j];
            order[j] = i;
        }
        final long[] out = new long[count << 1];
        for (int i = 0; i < count; i++) {
            final int src = order[i];
            out[i << 1] = keys[src << 1];
            out[(i << 1) + 1] = keys[(src << 1) + 1];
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
