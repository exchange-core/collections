package tests.pref;

import exchange.core2.collections.affinity.CpuAffinity;
import exchange.core2.collections.hashtable.LongLongHashtable;
import exchange.core2.collections.hashtable.LongLongSnapshotHashtable;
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

import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks for {@link LongLongSnapshotHashtable}:
 * <ul>
 *     <li>{@code getPlain} / {@code putPlain} - the baseline: {@link LongLongHashtable} with the same keys.</li>
 *     <li>{@code getNormal} / {@code putNormal} - the same outside a snapshot: what the check for one costs.</li>
 *     <li>{@code getDuringSnapshot} / {@code putDuringSnapshot} - while a snapshot is open and the delta holds
 *     {@code deltaKeys} keys. The reads go over all keys, the writes over those in the delta.</li>
 *     <li>{@code snapshotAndEmptyMerge} - taking, closing and merging a snapshot without a write in between.</li>
 *     <li>{@code mergePause} - one {@code mergeIfReleased()} of {@code deltaKeys} updated keys, percentiles: each
 *     invocation is a merge, the writes before it are not timed. No growth of the base table in it.</li>
 *     <li>{@code writePeriodicMerge} - the mean of a write, its share of a snapshot and merge every
 *     {@code snapshotEvery} writes included. Sampling single writes would not show the pause: JMH times at most 20
 *     operations per millisecond, one write in hundreds, and one in {@code snapshotEvery} merges.</li>
 *     <li>{@code writeWithReader} - the same with a thread that iterates over every snapshot and closes it; the writer
 *     asks every {@code snapshotEvery} writes whether it may merge and take the next one. {@code snapshots}: how many
 *     it took in an iteration.</li>
 * </ul>
 * The keys are random and every round goes over all of them in one random order: {@code deltaKeys} is exactly the
 * number of different keys in the delta at the merge, where {@code snapshotEvery} is not less.
 * <pre>
 * java -cp test-classes:lib/* org.openjdk.jmh.Main LongLongSnapshotHashtableJmh -prof gc -rf json -rff out.json
 * </pre>
 * With {@code -Daffinity.reserved} (isolated CPUs) the benchmark thread pins itself to one of them, and the reader to
 * another one.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {"-Xms4g", "-Xmx4g"})
public class LongLongSnapshotHashtableJmh {

    /** Keys in a random order, endlessly. */
    private static final class Ring {

        private final long[] keys;
        private int next;

        Ring(long[] keys) {
            this.keys = keys;
        }

        long next() {
            final long key = keys[next];
            next = next + 1 == keys.length ? 0 : next + 1;
            return key;
        }
    }

    @State(Scope.Thread)
    public static class PlainState {

        @Param({"10000", "1000000"})
        public int size;

        LongLongHashtable table;
        Ring ring;
        long sequence;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var random = new SplittableRandom(42);
            final long[] keys = randomKeys(size, random);
            table = new LongLongHashtable(size);
            for (int i = 0; i < size; i++) {
                table.put(keys[i], i);
            }
            ring = new Ring(shuffled(keys, size, random));
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class NormalState {

        @Param({"10000", "1000000"})
        public int size;

        LongLongSnapshotHashtable table;
        Ring ring;
        long sequence;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final var random = new SplittableRandom(42);
            final long[] keys = randomKeys(size, random);
            table = tableOf(keys, 0);
            ring = new Ring(shuffled(keys, size, random));
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class ActiveSnapshotState {

        /** size/deltaKeys */
        @Param({"10000/1", "10000/1000", "1000000/1", "1000000/1000", "1000000/100000"})
        public String load;

        LongLongSnapshotHashtable table;
        Ring readRing;
        Ring writeRing;
        long sequence;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final int[] params = ints(load, 2);
            final int deltaKeys = params[1];
            final var random = new SplittableRandom(42);
            final long[] keys = randomKeys(params[0], random);
            table = tableOf(keys, 0);
            readRing = new Ring(shuffled(keys, keys.length, random));
            writeRing = new Ring(shuffled(keys, deltaKeys, random));
            table.snapshot(); // stays open
            for (int i = 0; i < deltaKeys; i++) {
                table.put(keys[i], i + 1L);
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class MergeState {

        /** size/deltaKeys */
        @Param({"10000/1", "10000/1000", "1000000/1", "1000000/1000", "1000000/100000"})
        public String load;

        LongLongSnapshotHashtable table;
        private Ring ring;
        private int deltaKeys;
        private long sequence;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final int[] params = ints(load, 2);
            deltaKeys = params[1];
            final var random = new SplittableRandom(42);
            final long[] keys = randomKeys(params[0], random);
            table = tableOf(keys, deltaKeys);
            ring = new Ring(shuffled(keys, keys.length, random)); // other keys in each delta, all over the base table
        }

        @Setup(Level.Invocation)
        public void fillDelta() {
            final var snapshot = table.snapshot(++sequence);
            for (int i = 0; i < deltaKeys; i++) {
                table.put(ring.next(), sequence);
            }
            snapshot.close();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class PeriodicMergeState {

        /** size/deltaKeys/snapshotEvery, 0 - no snapshots: the same writes into the base table */
        @Param({"10000/1000/0", "10000/1/1000", "10000/1000/1000", "10000/1000/100000",
                "1000000/1000/0", "1000000/100000/0", "1000000/1/1000", "1000000/1000/1000", "1000000/1000/100000",
                "1000000/100000/100000"})
        public String load;

        LongLongSnapshotHashtable table;
        LongLongSnapshotHashtable.Snapshot held;
        Ring ring;
        int snapshotEvery;
        int untilSnapshot;
        long sequence;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final int[] params = ints(load, 3);
            snapshotEvery = params[2];
            final var random = new SplittableRandom(42);
            final long[] keys = randomKeys(params[0], random);
            table = tableOf(keys, params[1]);
            ring = new Ring(shuffled(keys, params[1], random));
            untilSnapshot = snapshotEvery;
            if (snapshotEvery != 0) {
                held = table.snapshot();
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            release(affinity);
        }
    }

    @State(Scope.Thread)
    public static class ReaderState {

        /** size/deltaKeys/snapshotEvery; the delta holds all deltaKeys when the reader is slower than one round */
        @Param({"10000/1000/1000", "1000000/1000/1000", "1000000/100000/100000"})
        public String load;

        LongLongSnapshotHashtable table;
        Ring ring;
        int snapshotEvery;
        int untilCheck;
        long sequence;
        volatile LongLongSnapshotHashtable.Snapshot published;
        volatile long sum;
        private volatile boolean stopped;
        private Thread reader;
        private CpuAffinity affinity;

        @Setup(Level.Trial)
        public void setUp() {
            affinity = maybeAcquireCore();
            final int[] params = ints(load, 3);
            snapshotEvery = params[2];
            untilCheck = snapshotEvery;
            final var random = new SplittableRandom(42);
            final long[] keys = randomKeys(params[0], random);
            table = tableOf(keys, params[1]);
            ring = new Ring(shuffled(keys, params[1], random));
            published = table.snapshot();
            reader = new Thread(this::readSnapshots, "snapshot-reader");
            reader.setDaemon(true);
            reader.start();
        }

        private void readSnapshots() {
            final CpuAffinity readerAffinity = maybeAcquireCore();
            try {
                LongLongSnapshotHashtable.Snapshot last = null;
                while (!stopped) {
                    final var snapshot = published;
                    if (snapshot == last) {
                        Thread.onSpinWait();
                        continue;
                    }
                    final long[] total = {0};
                    try (snapshot) {
                        snapshot.forEach((k, v) -> total[0] += k ^ v);
                    }
                    sum = total[0];
                    last = snapshot;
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
    public static class SnapshotCount {
        public long snapshots;

        @Setup(Level.Iteration)
        public void reset() {
            snapshots = 0;
        }
    }

    @Benchmark
    public long getPlain(PlainState s) {
        return s.table.get(s.ring.next());
    }

    @Benchmark
    public long putPlain(PlainState s) {
        return s.table.put(s.ring.next(), ++s.sequence);
    }

    @Benchmark
    public long getNormal(NormalState s) {
        return s.table.get(s.ring.next());
    }

    @Benchmark
    public long putNormal(NormalState s) {
        return s.table.put(s.ring.next(), ++s.sequence);
    }

    @Benchmark
    public boolean snapshotAndEmptyMerge(NormalState s) {
        s.table.snapshot(++s.sequence).close();
        return s.table.mergeIfReleased();
    }

    @Benchmark
    public long getDuringSnapshot(ActiveSnapshotState s) {
        return s.table.get(s.readRing.next());
    }

    @Benchmark
    public long putDuringSnapshot(ActiveSnapshotState s) {
        return s.table.put(s.writeRing.next(), ++s.sequence);
    }

    @Benchmark
    @BenchmarkMode(Mode.SampleTime)
    public boolean mergePause(MergeState s) {
        return s.table.mergeIfReleased();
    }

    @Benchmark
    public long writePeriodicMerge(PeriodicMergeState s) {
        final long prev = s.table.put(s.ring.next(), ++s.sequence);
        if (s.snapshotEvery != 0 && --s.untilSnapshot == 0) {
            s.untilSnapshot = s.snapshotEvery;
            s.held.close();
            s.table.mergeIfReleased();
            s.held = s.table.snapshot(s.sequence);
        }
        return prev;
    }

    @Benchmark
    public long writeWithReader(ReaderState s, SnapshotCount count) {
        final long prev = s.table.put(s.ring.next(), ++s.sequence);
        if (--s.untilCheck == 0) {
            s.untilCheck = s.snapshotEvery;
            if (s.table.mergeIfReleased()) {
                s.published = s.table.snapshot(s.sequence);
                count.snapshots++;
            }
        }
        return prev;
    }

    private static long[] randomKeys(int size, SplittableRandom random) {
        final long[] keys = new long[size];
        for (int i = 0; i < size; i++) {
            keys[i] = random.nextLong();
        }
        return keys;
    }

    private static LongLongSnapshotHashtable tableOf(long[] keys, int expectedDeltaSize) {
        final var table = LongLongSnapshotHashtable.builder()
                .expectedSize(keys.length)
                .expectedDeltaSize(expectedDeltaSize)
                .build();
        for (int i = 0; i < keys.length; i++) {
            table.put(keys[i], i);
        }
        return table;
    }

    /** The first count keys in a random order. */
    private static long[] shuffled(long[] keys, int count, SplittableRandom random) {
        final long[] result = new long[count];
        for (int i = 0; i < count; i++) {
            final int j = random.nextInt(i + 1);
            result[i] = result[j];
            result[j] = keys[i];
        }
        return result;
    }

    private static int[] ints(String load, int count) {
        final String[] parts = load.split("/");
        if (parts.length != count) {
            throw new IllegalArgumentException(load);
        }
        final int[] values = new int[count];
        for (int i = 0; i < count; i++) {
            values[i] = Integer.parseInt(parts[i]);
        }
        if (values[1] < 1 || values[1] > values[0]) {
            throw new IllegalArgumentException("deltaKeys must be from 1 to size: " + load);
        }
        return values;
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
