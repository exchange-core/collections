package exchange.core2.collections.hashtable;

import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongUnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static exchange.core2.collections.hashtable.HashingUtils.NOT_ALLOWED_KEY;
import static exchange.core2.collections.hashtable.HashingUtils.SEED;

/**
 * Experimental single-writer {@code long} to {@code long} hashtable with O(1) point-in-time snapshots.
 * <p>
 * Outside a snapshot, all operations delegate directly to the underlying {@link LongLongHashtable}. Calling
 * {@link #snapshot()} (or {@link #snapshot(long)}) freezes the base table in O(1) and returns an immutable
 * {@link Snapshot} view safe to read from another thread (for example, to serialize the map in the background). While
 * the snapshot is active, writes go into a primitive delta table and reads combine the delta with the frozen base.
 * <p>
 * Usage pattern:
 * <pre>{@code
 * var snapshot = table.snapshot(sequence); // owner thread
 * try {
 *     executor.execute(() -> {
 *         try (snapshot) {
 *             snapshot.forEach(destination::put);
 *         }
 *     });
 * } catch (RuntimeException e) {
 *     snapshot.close();
 *     table.mergeIfReleased();
 *     throw e;
 * }
 * // later, on the owner thread at a point where a merge pause is acceptable:
 * table.mergeIfReleased();
 * }</pre>
 * <p>
 * Constraints and threading:
 * <ul>
 *     <li>One owner thread performs all operations on the table, including {@link #snapshot()} and
 *     {@link #mergeIfReleased()}.</li>
 *     <li>One snapshot is open at a time. {@link #snapshot()} does not refuse while an earlier one is open: it waits on
 *     the owner thread until the reader has closed it, merges its delta and takes the new snapshot, with every change
 *     made up to this call. So the shards of one process all take theirs at the same command, late perhaps, but none
 *     without the others. The earlier snapshot must be closed by another thread: the owner, waiting, can not.</li>
 *     <li>A {@link Snapshot}, once safely published, may be read concurrently by any number of reader threads. It is
 *     closed once, after the last read of all of them: several readers must agree on who closes it, a
 *     {@code try (snapshot)} in each is a bug. {@link Snapshot#close()} publishes a volatile flag that
 *     {@link #mergeIfReleased()} reads before it changes the base table. A read that a close overtakes throws
 *     {@link IllegalStateException}, see {@link Snapshot}.</li>
 *     <li>A snapshot that is never closed (a task dropped by {@code ExecutorService.shutdownNow()}, for example) keeps
 *     the table in two-table mode, the delta grows on, and the next {@link #snapshot()} waits forever. Any thread may
 *     close it to let the owner go on: a reader still at work then ends with {@link IllegalStateException}, and what it
 *     has written is to be thrown away.</li>
 * </ul>
 * <p>
 * Iteration order. {@link #forEach}, the streams and {@code toString} follow the slots. While a snapshot is active,
 * that is the base table, then the delta; a merge puts the changed keys into the base in the order of the delta, not
 * in the order of the operations. So the order - and {@link #capacity()}: a burst of keys put and removed within one
 * snapshot never reaches the base - depends on <i>when</i> the merge runs, with any hash seed. Polling
 * {@link #mergeIfReleased()} makes that the timing of the reader thread: the same operations replayed, or applied by
 * a replica, give the same entries in another order. Where the order matters (a state hash, files compared byte by
 * byte) do not poll: leave the merge to the next {@link #snapshot()}, which comes at a sequence the operations define -
 * the delta then holds the changes of the whole time between two snapshots - or do not depend on the order.
 * <p>
 * Cost:
 * <ul>
 *     <li>{@link #snapshot()} is O(1), unless it has to merge the previous one, or to wait for its reader first.</li>
 *     <li>While a snapshot is active, an operation probes the delta and, for a key not in it, the base table.</li>
 *     <li>The delta starts at {@link Builder#expectedDeltaSize} keys and doubles on the calling thread, as
 *     {@link LongLongHashtable} does. {@link #ensureCapacity(int)} does not change that: during a snapshot it
 *     validates the argument and leaves the rehash of the base table to the merge. The delta is reused from snapshot
 *     to snapshot; one left too large by a burst is replaced after 8 merges in a row that used less than 1/16 of
 *     it.</li>
 *     <li>A merge is a pause of the owner thread: a walk over the slots of the delta, one put or removal in the base
 *     table per changed key - a cache miss each, in a large table - and, if the base has to grow, a rehash of it
 *     ({@link LongLongHashtable}: ~7ns per slot). After a {@link #clear()} during the snapshot it clears the whole
 *     base array as well. Measured with 1M entries and no growth, p50: 12us for 1000 changed keys, 1.6ms for 100 000
 *     (AMD EPYC 9R05, 5 GHz).</li>
 * </ul>
 */
public final class LongLongSnapshotHashtable implements ILongLongHashtable {

    public static final int DEFAULT_ARRAY_SIZE = LongLongHashtable.DEFAULT_ARRAY_SIZE;

    private static final float LOAD_FACTOR = 0.65f;

    /** a delta up to this capacity is never replaced by a smaller one */
    private static final int SMALL_DELTA_CAPACITY = 4096;
    /** a larger one is, after that many merges in a row that used less than 1/16 of it */
    private static final int QUIET_MERGES_TO_SHRINK = 8;

    /** snapshot() waiting for the previous one to be closed: spins below a millisecond, then parks */
    private static final int SPINS_BEFORE_PARK = 1 << 14;
    private static final long PARK_NANOS = 50_000L;

    // Delta entry states; while a snapshot is active, whether a key exists in the effective base
    // (!baseCleared && base.containsKey(key)) is immutable, so each state preserves that fact:
    //   EMPTY         - not in delta; defer to effective base
    //   PUT_NEW       - absent from effective base, present in combined view
    //   PUT_OVERWRITE - present in effective base, overridden in combined view
    //   DELETE        - present in effective base, removed in combined view
    private static final byte EMPTY = 0;
    private static final byte PUT_NEW = 1;
    private static final byte PUT_OVERWRITE = 2;
    private static final byte DELETE = 3;

    private final LongLongHashtable base;
    private final long missingValue;
    private final int maxCapacity;
    private final double maxLoad;
    private final long maxArrayEntries;
    private final int initialDeltaCapacity;

    private Snapshot activeSnapshot;
    /** empty outside a snapshot */
    private DeltaTable delta;
    private int quietMerges;
    private long quietMergesMaxKeys;
    private boolean baseCleared;
    private long combinedArrayKeys;
    private boolean combinedHasZeroKey;
    private int pendingMinCapacity;

    public LongLongSnapshotHashtable() {
        this(DEFAULT_ARRAY_SIZE);
    }

    /**
     * @param expectedSize expected number of entries - that many fit without a resize
     */
    public LongLongSnapshotHashtable(int expectedSize) {
        this(builder().expectedSize(expectedSize));
    }

    private LongLongSnapshotHashtable(Builder builder) {
        final LongLongHashtable.Builder baseBuilder = LongLongHashtable.builder()
                .expectedSize(builder.expectedSize)
                .missingValue(builder.missingValue)
                .maxCapacity(builder.maxCapacity)
                .maxLoad(builder.maxLoad);
        if (builder.fixedCapacity) {
            baseBuilder.fixedCapacity();
        }
        this.base = baseBuilder.build();
        this.missingValue = builder.missingValue;
        this.maxCapacity = builder.fixedCapacity ? this.base.capacity() : builder.maxCapacity;
        this.maxLoad = builder.maxLoad;
        this.maxArrayEntries = HashingUtils.maxEntries(this.maxCapacity, this.maxLoad);
        this.initialDeltaCapacity = DeltaTable.capacityFor(builder.expectedDeltaSize);
        this.delta = new DeltaTable(initialDeltaCapacity);
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Parameters of a {@link LongLongSnapshotHashtable}, all optional.
     */
    public static final class Builder {

        private int expectedSize = DEFAULT_ARRAY_SIZE;
        private long missingValue = 0L;
        private int maxCapacity = HashingUtils.MAX_CAPACITY;
        private boolean fixedCapacity;
        private double maxLoad = HashingUtils.DEFAULT_MAX_LOAD;
        private int expectedDeltaSize;

        private Builder() {
        }

        /**
         * See {@link LongLongHashtable.Builder#expectedSize}.
         */
        public Builder expectedSize(int expectedSize) {
            this.expectedSize = expectedSize;
            return this;
        }

        /**
         * Distinct keys changed - put or removed - during one snapshot that fit into the delta without a resize on the
         * calling thread (default 0: the smallest delta, 16 slots). Allocated with the table, 17 bytes a slot, and
         * kept: the delta never gets smaller than that.
         */
        public Builder expectedDeltaSize(int expectedDeltaSize) {
            this.expectedDeltaSize = expectedDeltaSize;
            return this;
        }

        /**
         * See {@link LongLongHashtable.Builder#missingValue}.
         */
        public Builder missingValue(long missingValue) {
            this.missingValue = missingValue;
            return this;
        }

        /**
         * See {@link LongLongHashtable.Builder#maxCapacity}. During a snapshot the limit is of the entries the owner
         * sees; the delta is not a part of it.
         */
        public Builder maxCapacity(int maxCapacity) {
            this.maxCapacity = HashingUtils.checkMaxCapacity(maxCapacity);
            return this;
        }

        /**
         * See {@link LongLongHashtable.Builder#fixedCapacity}. It is the base table that never resizes, the delta does:
         * see {@link #expectedDeltaSize}.
         */
        public Builder fixedCapacity() {
            this.fixedCapacity = true;
            return this;
        }

        /**
         * See {@link LongLongHashtable.Builder#maxLoad}.
         */
        public Builder maxLoad(double maxLoad) {
            this.maxLoad = HashingUtils.checkMaxLoad(maxLoad);
            return this;
        }

        public LongLongSnapshotHashtable build() {
            return new LongLongSnapshotHashtable(this);
        }
    }

    /**
     * {@link #snapshot(long)} with sequence {@code 0}.
     */
    public Snapshot snapshot() {
        return snapshot(0L);
    }

    /**
     * Freezes the current state with the caller's sequence label. O(1), if no snapshot is active.
     * <p>
     * An earlier snapshot that is closed and not yet merged is merged first, with the pause of
     * {@link #mergeIfReleased()}: call that one before, where the pause is acceptable. For one that is still open this
     * call waits, as long as it takes the reader to close it, and then merges it. In both cases the new snapshot has
     * every change made before this call. Interrupts do not end the wait, the interrupt status is left as it is. To
     * find out beforehand whether the call would wait: {@link #isSnapshotActive()} and not
     * {@link #isSnapshotReleased()}.
     * <p>
     * Never returns if the earlier snapshot is to be closed by the calling thread itself, or by a task that waits for
     * it. A snapshot whose reader is lost can be closed by any thread.
     * <p>
     * The one way to fail is the {@link OutOfMemoryError} of a merge, see {@link #mergeIfReleased()}: no snapshot is
     * taken then, and the call can be repeated.
     */
    public Snapshot snapshot(long sequence) {
        if (activeSnapshot != null) {
            awaitClosed(activeSnapshot);
            mergeReleased();
        }
        final boolean zeroPresent = base.hasZeroKey();
        final long size = base.size();
        combinedHasZeroKey = zeroPresent;
        combinedArrayKeys = zeroPresent ? size - 1L : size;
        baseCleared = false;
        pendingMinCapacity = 0;

        final Snapshot snapshot = new Snapshot(
                base.dataArray(),
                base.capacity() - 1,
                zeroPresent,
                base.zeroKeyValue(),
                size,
                missingValue,
                sequence);
        activeSnapshot = snapshot;
        return snapshot;
    }

    private static void awaitClosed(Snapshot snapshot) {
        for (int i = 0; i < SPINS_BEFORE_PARK; i++) {
            if (snapshot.closed) {
                return;
            }
            Thread.onSpinWait();
        }
        boolean interrupted = false;
        while (!snapshot.closed) {
            interrupted |= Thread.interrupted(); // with the status set parkNanos returns at once
            LockSupport.parkNanos(snapshot, PARK_NANOS); // a thread dump shows what the owner waits for
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * If the active snapshot has been closed by its consumer, merges all accumulated delta changes back into the base
     * table (deletions first, then puts) and returns to single-table mode. The pause, and why the iteration order
     * depends on when this runs - see the class description.
     * <p>
     * Where the base table has to grow and the memory is not there, throws {@link OutOfMemoryError} before anything is
     * merged: the table goes on in two-table mode and the next call tries again, without the capacity asked for by
     * {@link #ensureCapacity(int)} during the snapshot.
     *
     * @return {@code true} if a closed snapshot was merged, {@code false} if no snapshot was active or it is still open
     */
    public boolean mergeIfReleased() {
        if (activeSnapshot == null || !activeSnapshot.isClosed()) {
            return false;
        }
        mergeReleased();
        return true;
    }

    /**
     * @return {@code true} while operating in split base + delta mode (a snapshot has been taken and not yet merged)
     */
    public boolean isSnapshotActive() {
        return activeSnapshot != null;
    }

    /**
     * @return {@code true} if a snapshot is active and has been closed, ready for {@link #mergeIfReleased()}
     */
    public boolean isSnapshotReleased() {
        return activeSnapshot != null && activeSnapshot.isClosed();
    }

    /**
     * @return number of distinct keys currently recorded in the delta table ({@code 0} outside a snapshot)
     */
    public long deltaSize() {
        return delta.size();
    }

    private void mergeReleased() {
        // a reader still reading after the close sees the flag, if it sees any of the writes below
        VarHandle.releaseFence();
        final int requestedCapacity = pendingMinCapacity;
        pendingMinCapacity = 0; // one too large for the heap fails this merge, not every one after it

        if (baseCleared) {
            base.clear();
        }
        // the only step that allocates and may fail - before the delta goes into the base
        growBaseForMerge(requestedCapacity);

        if (delta.zeroKeyState == DELETE) {
            base.remove(SEED);
        } else if (holdsValue(delta.zeroKeyState)) {
            base.put(SEED, delta.zeroKeyValue);
        }
        // deletions before puts: they free the slots of a full base of fixed capacity
        if (delta.arrayDeleteCount > 0) {
            delta.applyDeletesTo(base);
        }
        if (delta.arrayPutCount() > 0) {
            delta.applyPutsTo(base);
        }
        baseCleared = false;
        activeSnapshot = null;
        recycleDelta();
    }

    /** One rehash to what the merged entries need, instead of a series of resizes in the middle of the merge. */
    private void growBaseForMerge(int requestedCapacity) {
        int target = requestedCapacity;
        if (combinedArrayKeys > 0 && base.capacity() < maxCapacity) {
            target = Math.max(target,
                    HashingUtils.capacityFor((int) combinedArrayKeys, LOAD_FACTOR, maxCapacity, maxLoad));
        }
        base.ensureCapacitySlots(target);
    }

    /**
     * Empties the delta for the next snapshot. One that stays much larger than needed is replaced, but not at the first
     * quiet snapshot: busy ones in between would grow it from the start again, on the path of the puts.
     */
    private void recycleDelta() {
        final long keys = delta.occupied;
        delta.clear();
        final int capacity = delta.capacity();
        if (capacity <= Math.max(SMALL_DELTA_CAPACITY, initialDeltaCapacity) || keys >= capacity >> 4) {
            quietMerges = 0;
            quietMergesMaxKeys = 0;
            return;
        }
        quietMergesMaxKeys = Math.max(quietMergesMaxKeys, keys);
        if (++quietMerges >= QUIET_MERGES_TO_SHRINK) {
            final int needed = DeltaTable.capacityFor((int) quietMergesMaxKeys);
            quietMerges = 0;
            quietMergesMaxKeys = 0;
            delta = new DeltaTable(Math.max(initialDeltaCapacity, needed));
        }
    }

    /*
     * The operations during a snapshot: the delta first, then - for a key it knows nothing about - the base table. The
     * delta makes room before it stores a key, so a failed allocation changes nothing; the counters follow the store.
     */

    private static boolean holdsValue(byte state) {
        return state == PUT_NEW || state == PUT_OVERWRITE;
    }

    /**
     * @param state state in the delta of a key that has no value there
     * @return offset of the key in the base table, or -1 if it is absent from the combined view
     */
    private int baseOffset(long k, byte state) {
        return state == EMPTY && !baseCleared ? base.findSlot(k) : -1;
    }

    /**
     * Stores a key absent from the combined view.
     *
     * @param offset where the probe of the delta stopped: at a free slot (state EMPTY) or at the removed key (DELETE)
     * @throws IllegalStateException if the table is full; nothing is changed then
     */
    private void insertAbsent(int offset, long k, byte state, long value) {
        if (combinedArrayKeys >= maxArrayEntries) {
            throw new IllegalStateException("table is full: " + combinedArrayKeys + " keys in the array at the maximum"
                    + " capacity of " + maxCapacity + " slots");
        }
        if (state == DELETE) {
            delta.setStateAndValueAt(offset, PUT_OVERWRITE, value);
        } else {
            delta.insertAt(offset, k, PUT_NEW, value);
        }
        combinedArrayKeys++;
    }

    /** Removes a key that has its value in the delta. */
    private void removeFromDelta(int offset, byte state) {
        if (state == PUT_NEW) {
            delta.deleteAt(offset);
        } else {
            delta.setStateAndValueAt(offset, DELETE, 0L);
        }
        combinedArrayKeys--;
    }

    /** Removes a key that has its value in the base table, offset - the free slot for it in the delta. */
    private void removeFromBase(int offset, long k) {
        delta.insertAt(offset, k, DELETE, 0L);
        combinedArrayKeys--;
    }

    private boolean zeroKeyInBase() {
        return !baseCleared && base.hasZeroKey();
    }

    /** @return the value of the key kept outside the arrays; combinedHasZeroKey must be set */
    private long currentZeroKeyValue() {
        return holdsValue(delta.zeroKeyState) ? delta.zeroKeyValue : base.zeroKeyValue();
    }

    private void putZeroKey(long value) {
        delta.zeroKeyState = zeroKeyInBase() ? PUT_OVERWRITE : PUT_NEW;
        delta.zeroKeyValue = value;
        combinedHasZeroKey = true;
    }

    private void removeZeroKey() {
        delta.zeroKeyState = zeroKeyInBase() ? DELETE : EMPTY;
        delta.zeroKeyValue = 0L;
        combinedHasZeroKey = false;
    }

    @Override
    public long put(long key, long value) {
        if (activeSnapshot == null) {
            return base.put(key, value);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            final long prev = combinedHasZeroKey ? currentZeroKeyValue() : missingValue;
            putZeroKey(value);
            return prev;
        }
        final int offset = delta.findOffset(k);
        final byte state = delta.stateAt(offset);
        if (holdsValue(state)) {
            final long prev = delta.valueAt(offset);
            delta.setValueAt(offset, value);
            return prev;
        }
        final int baseOffset = baseOffset(k, state);
        if (baseOffset >= 0) {
            final long prev = base.valueAt(baseOffset);
            delta.insertAt(offset, k, PUT_OVERWRITE, value);
            return prev;
        }
        insertAbsent(offset, k, state, value);
        return missingValue;
    }

    @Override
    public long putIfAbsent(long key, long value) {
        if (activeSnapshot == null) {
            return base.putIfAbsent(key, value);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            if (combinedHasZeroKey) {
                return currentZeroKeyValue();
            }
            putZeroKey(value);
            return missingValue;
        }
        final int offset = delta.findOffset(k);
        final byte state = delta.stateAt(offset);
        if (holdsValue(state)) {
            return delta.valueAt(offset);
        }
        final int baseOffset = baseOffset(k, state);
        if (baseOffset >= 0) {
            return base.valueAt(baseOffset);
        }
        insertAbsent(offset, k, state, value);
        return missingValue;
    }

    @Override
    public long addAndGet(long key, long deltaValue) {
        if (activeSnapshot == null) {
            return base.addAndGet(key, deltaValue);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            final long next = (combinedHasZeroKey ? currentZeroKeyValue() : 0L) + deltaValue;
            putZeroKey(next);
            return next;
        }
        final int offset = delta.findOffset(k);
        final byte state = delta.stateAt(offset);
        if (holdsValue(state)) {
            final long next = delta.valueAt(offset) + deltaValue;
            delta.setValueAt(offset, next);
            return next;
        }
        final int baseOffset = baseOffset(k, state);
        if (baseOffset >= 0) {
            final long next = base.valueAt(baseOffset) + deltaValue;
            delta.insertAt(offset, k, PUT_OVERWRITE, next);
            return next;
        }
        insertAbsent(offset, k, state, deltaValue);
        return deltaValue;
    }

    @Override
    public long computeIfAbsent(long key, LongUnaryOperator mappingFunction) {
        final long k = key ^ SEED;
        if (activeSnapshot == null) {
            // not base.computeIfAbsent: that would put into the base, frozen if the mapping function took a snapshot
            if (k == NOT_ALLOWED_KEY) {
                if (base.hasZeroKey()) {
                    return base.zeroKeyValue();
                }
            } else {
                final int baseOffset = base.findSlot(k);
                if (baseOffset >= 0) {
                    return base.valueAt(baseOffset);
                }
            }
        } else if (k == NOT_ALLOWED_KEY) {
            if (combinedHasZeroKey) {
                return currentZeroKeyValue();
            }
        } else {
            final int offset = delta.findOffset(k);
            final byte state = delta.stateAt(offset);
            if (holdsValue(state)) {
                return delta.valueAt(offset);
            }
            final int baseOffset = baseOffset(k, state);
            if (baseOffset >= 0) {
                return base.valueAt(baseOffset);
            }
        }
        final long value = mappingFunction.applyAsLong(key);
        // Re-enter put(key, value): the mapping function may have modified the table, taken a snapshot or merged one.
        put(key, value);
        return value;
    }

    @Override
    public long get(long key) {
        if (activeSnapshot == null) {
            return base.get(key);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            return combinedHasZeroKey ? currentZeroKeyValue() : missingValue;
        }
        if (delta.occupied != 0) {
            final int offset = delta.findOffset(k);
            final byte state = delta.stateAt(offset);
            if (state != EMPTY) {
                return state == DELETE ? missingValue : delta.valueAt(offset);
            }
        }
        return baseCleared ? missingValue : base.get(key);
    }

    @Override
    public long getOrDefault(long key, long defaultValue) {
        if (activeSnapshot == null) {
            return base.getOrDefault(key, defaultValue);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            return combinedHasZeroKey ? currentZeroKeyValue() : defaultValue;
        }
        if (delta.occupied != 0) {
            final int offset = delta.findOffset(k);
            final byte state = delta.stateAt(offset);
            if (state != EMPTY) {
                return state == DELETE ? defaultValue : delta.valueAt(offset);
            }
        }
        return baseCleared ? defaultValue : base.getOrDefault(key, defaultValue);
    }

    @Override
    public boolean containsKey(long key) {
        if (activeSnapshot == null) {
            return base.containsKey(key);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            return combinedHasZeroKey;
        }
        if (delta.occupied != 0) {
            final byte state = delta.stateOf(k);
            if (state != EMPTY) {
                return state != DELETE;
            }
        }
        return !baseCleared && base.containsKey(key);
    }

    @Override
    public long remove(long key) {
        if (activeSnapshot == null) {
            return base.remove(key);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            if (!combinedHasZeroKey) {
                return missingValue;
            }
            final long prev = currentZeroKeyValue();
            removeZeroKey();
            return prev;
        }
        final int offset = delta.findOffset(k);
        final byte state = delta.stateAt(offset);
        if (holdsValue(state)) {
            final long prev = delta.valueAt(offset);
            removeFromDelta(offset, state);
            return prev;
        }
        final int baseOffset = baseOffset(k, state);
        if (baseOffset < 0) {
            return missingValue;
        }
        final long prev = base.valueAt(baseOffset);
        removeFromBase(offset, k);
        return prev;
    }

    @Override
    public boolean remove(long key, long value) {
        if (activeSnapshot == null) {
            return base.remove(key, value);
        }
        final long k = key ^ SEED;
        if (k == NOT_ALLOWED_KEY) {
            if (!combinedHasZeroKey || currentZeroKeyValue() != value) {
                return false;
            }
            removeZeroKey();
            return true;
        }
        final int offset = delta.findOffset(k);
        final byte state = delta.stateAt(offset);
        if (holdsValue(state)) {
            if (delta.valueAt(offset) != value) {
                return false;
            }
            removeFromDelta(offset, state);
            return true;
        }
        final int baseOffset = baseOffset(k, state);
        if (baseOffset < 0 || base.valueAt(baseOffset) != value) {
            return false;
        }
        removeFromBase(offset, k);
        return true;
    }

    /**
     * Removes all entries from the owner's view. While a snapshot is active, the base table stays untouched so the
     * snapshot still observes all pre-clear entries; the base table is cleared on merge.
     */
    @Override
    public void clear() {
        if (activeSnapshot == null) {
            base.clear();
            return;
        }
        delta.clear();
        baseCleared = true;
        combinedArrayKeys = 0;
        combinedHasZeroKey = false;
    }

    /**
     * Keys in the order of {@link #forEach}. The stream reads the table lazily - do not modify it, merge included,
     * until the stream is consumed.
     */
    @Override
    public LongStream keysStream() {
        if (activeSnapshot == null) {
            return base.keysStream();
        }
        final DeltaTable d = delta.occupied != 0 ? delta : null;
        LongStream stream = combinedHasZeroKey ? LongStream.of(SEED) : LongStream.empty();
        if (!baseCleared) {
            final long[] baseData = base.dataArray();
            final LongStream baseKeys = IntStream.range(0, baseData.length >> 1)
                    .filter(i -> {
                        final long k = baseData[i << 1];
                        return k != NOT_ALLOWED_KEY && (d == null || d.stateOf(k) == EMPTY);
                    })
                    .mapToLong(i -> baseData[i << 1] ^ SEED);
            stream = LongStream.concat(stream, baseKeys);
        }
        if (d != null && d.arrayPutCount() > 0) {
            final long[] deltaData = d.data;
            final byte[] deltaStates = d.states;
            final LongStream deltaKeys = IntStream.range(0, deltaStates.length)
                    .filter(i -> holdsValue(deltaStates[i]))
                    .mapToLong(i -> deltaData[i << 1] ^ SEED);
            stream = LongStream.concat(stream, deltaKeys);
        }
        return stream;
    }

    /**
     * Values in the same order as {@link #keysStream()}, with the same restriction.
     */
    @Override
    public LongStream valuesStream() {
        if (activeSnapshot == null) {
            return base.valuesStream();
        }
        final DeltaTable d = delta.occupied != 0 ? delta : null;
        LongStream stream = combinedHasZeroKey ? LongStream.of(currentZeroKeyValue()) : LongStream.empty();
        if (!baseCleared) {
            final long[] baseData = base.dataArray();
            final LongStream baseValues = IntStream.range(0, baseData.length >> 1)
                    .filter(i -> {
                        final long k = baseData[i << 1];
                        return k != NOT_ALLOWED_KEY && (d == null || d.stateOf(k) == EMPTY);
                    })
                    .mapToLong(i -> baseData[(i << 1) + 1]);
            stream = LongStream.concat(stream, baseValues);
        }
        if (d != null && d.arrayPutCount() > 0) {
            final long[] deltaData = d.data;
            final byte[] deltaStates = d.states;
            final LongStream deltaValues = IntStream.range(0, deltaStates.length)
                    .filter(i -> holdsValue(deltaStates[i]))
                    .mapToLong(i -> deltaData[(i << 1) + 1]);
            stream = LongStream.concat(stream, deltaValues);
        }
        return stream;
    }

    /**
     * Allocation-free iteration over all entries: the key equal to the hash seed, the base table, then - while a
     * snapshot is active - the delta. The order depends on when the snapshots were merged, see the class description.
     * The consumer must not modify the table.
     */
    @Override
    public void forEach(LongLongConsumer consumer) {
        if (activeSnapshot == null) {
            base.forEach(consumer);
            return;
        }
        if (combinedHasZeroKey) {
            consumer.accept(SEED, currentZeroKeyValue());
        }
        final DeltaTable d = delta.occupied != 0 ? delta : null;
        if (!baseCleared) {
            final long[] baseData = base.dataArray();
            for (int i = 0; i < baseData.length; i += 2) {
                final long k = baseData[i];
                if (k != NOT_ALLOWED_KEY && (d == null || d.stateOf(k) == EMPTY)) {
                    consumer.accept(k ^ SEED, baseData[i + 1]);
                }
            }
        }
        if (d != null && d.arrayPutCount() > 0) {
            final long[] deltaData = d.data;
            final byte[] deltaStates = d.states;
            for (int i = 0; i < deltaData.length; i += 2) {
                if (holdsValue(deltaStates[i >> 1])) {
                    consumer.accept(deltaData[i] ^ SEED, deltaData[i + 1]);
                }
            }
        }
    }

    @Override
    public long size() {
        if (activeSnapshot == null) {
            return base.size();
        }
        return combinedHasZeroKey ? combinedArrayKeys + 1L : combinedArrayKeys;
    }

    @Override
    public long missingValue() {
        return missingValue;
    }

    /**
     * @return the number of slots of the base table; during a snapshot it does not change
     */
    @Override
    public int capacity() {
        return base.capacity();
    }

    /**
     * {@inheritDoc}
     * <p>
     * While a snapshot is active, the argument is validated immediately and the actual base rehash is deferred until
     * {@link #mergeIfReleased()}. Until then new keys go into the delta, which this call does not grow: it doubles as
     * they come, unless {@link Builder#expectedDeltaSize} made it large enough.
     */
    @Override
    public void ensureCapacity(int expectedSize) {
        if (activeSnapshot == null) {
            base.ensureCapacity(expectedSize);
            return;
        }
        final int needed = HashingUtils.capacityFor(HashingUtils.keysInArray(expectedSize, combinedHasZeroKey),
                LOAD_FACTOR, maxCapacity, maxLoad);
        if (needed > pendingMinCapacity) {
            pendingMinCapacity = needed;
        }
    }

    public long seed() {
        return SEED;
    }

    @Override
    public String toString() {
        if (activeSnapshot == null) {
            return base.toString();
        }
        final StringBuilder sb = new StringBuilder("{");
        forEach((k, v) -> {
            if (sb.length() > 1) {
                sb.append(", ");
            }
            sb.append(k).append('=').append(v);
        });
        return sb.append('}').toString();
    }

    /* for tests */

    long[] baseDataArray() {
        return base.dataArray();
    }

    int deltaCapacity() {
        return delta.capacity();
    }

    void integrityCheck() {
        base.integrityCheck();
        if (activeSnapshot == null) {
            if (baseCleared) {
                throw new IllegalStateException("integrityCheck: baseCleared set outside snapshot");
            }
            delta.integrityCheck();
            if (!delta.isEmpty()) {
                throw new IllegalStateException("integrityCheck: non-empty delta outside snapshot");
            }
            return;
        }
        final DeltaTable d = delta;
        d.integrityCheck();
        final boolean baseHasZero = zeroKeyInBase();
        if (d.zeroKeyState == PUT_NEW && baseHasZero) {
            throw new IllegalStateException("integrityCheck: zeroKey PUT_NEW while in effective base");
        }
        if ((d.zeroKeyState == PUT_OVERWRITE || d.zeroKeyState == DELETE) && !baseHasZero) {
            throw new IllegalStateException("integrityCheck: zeroKey state " + d.zeroKeyState
                    + " while absent from base");
        }
        for (int i = 0; i < d.data.length; i += 2) {
            final byte state = d.states[i >> 1];
            if (state == EMPTY) {
                continue;
            }
            final boolean inBase = !baseCleared && base.findSlot(d.data[i]) >= 0;
            if (state == PUT_NEW && inBase) {
                throw new IllegalStateException("integrityCheck: PUT_NEW key exists in effective base");
            }
            if ((state == PUT_OVERWRITE || state == DELETE) && !inBase) {
                throw new IllegalStateException("integrityCheck: state " + state + " key absent from effective base");
            }
        }
        final long[] count = {0};
        forEach((k, v) -> count[0]++);
        if (count[0] != size()) {
            throw new IllegalStateException("integrityCheck: size()=" + size() + " but forEach visited " + count[0]);
        }
    }

    /**
     * Immutable point-in-time view of a {@link LongLongSnapshotHashtable}. Safe to read concurrently from any number
     * of threads once safely published. Call {@link #close()} after the last read so the owning thread can merge its
     * delta back into the base table via {@link LongLongSnapshotHashtable#mergeIfReleased()}.
     * <p>
     * The merge writes into the array a late reader would still be reading, so every read checks before and after
     * that the snapshot is open: one that a close overtakes ends with {@link IllegalStateException}, never with a
     * value of a later state. {@link #forEach} checks once, after the last entry - what it handed to the consumer is
     * valid only if it returns normally.
     */
    public static final class Snapshot implements AutoCloseable {

        private final long[] data;
        private final int mask;
        private final boolean hasZeroKey;
        private final long zeroKeyValue;
        private final long size;
        private final long missingValue;
        private final long sequence;

        private volatile boolean closed;

        private Snapshot(long[] data, int mask, boolean hasZeroKey, long zeroKeyValue,
                         long size, long missingValue, long sequence) {
            this.data = data;
            this.mask = mask;
            this.hasZeroKey = hasZeroKey;
            this.zeroKeyValue = zeroKeyValue;
            this.size = size;
            this.missingValue = missingValue;
            this.sequence = sequence;
        }

        public long sequence() {
            return sequence;
        }

        public long size() {
            return size;
        }

        public long missingValue() {
            return missingValue;
        }

        public long get(long key) {
            checkOpen();
            final long k = key ^ SEED;
            if (k == NOT_ALLOWED_KEY) {
                return hasZeroKey ? zeroKeyValue : missingValue;
            }
            final long value = data[HashingUtils.findFreeOffset(k, data, mask) + 1];
            checkStillOpen();
            return value;
        }

        public long getOrDefault(long key, long defaultValue) {
            checkOpen();
            final long k = key ^ SEED;
            if (k == NOT_ALLOWED_KEY) {
                return hasZeroKey ? zeroKeyValue : defaultValue;
            }
            final int offset = HashingUtils.findFreeOffset(k, data, mask);
            final long value = data[offset] == k ? data[offset + 1] : defaultValue;
            checkStillOpen();
            return value;
        }

        public boolean containsKey(long key) {
            checkOpen();
            final long k = key ^ SEED;
            if (k == NOT_ALLOWED_KEY) {
                return hasZeroKey;
            }
            final boolean present = data[HashingUtils.findFreeOffset(k, data, mask)] == k;
            checkStillOpen();
            return present;
        }

        /**
         * Allocation-free iteration over all entries as of the snapshot, in table order (the key equal to the hash
         * seed first).
         *
         * @throws IllegalStateException if the snapshot is closed, or was closed before the iteration ended, by the
         *                               consumer included: the entries handed out may be of a later state then
         */
        public void forEach(LongLongConsumer consumer) {
            Objects.requireNonNull(consumer);
            checkOpen();
            LinearProbing.forEach(hasZeroKey, zeroKeyValue, data, SEED, consumer);
            checkStillOpen();
        }

        /**
         * Releases this snapshot so the owner thread may merge accumulated changes back into the base table.
         * Idempotent. Must be called after the last read of this snapshot, by whichever thread reads it last.
         */
        @Override
        public void close() {
            closed = true;
        }

        public boolean isClosed() {
            return closed;
        }

        private void checkOpen() {
            if (closed) {
                throw new IllegalStateException("snapshot " + sequence + " is closed");
            }
        }

        private void checkStillOpen() {
            VarHandle.acquireFence(); // the flag is read after the data, pairs with the fence in mergeReleased()
            if (closed) {
                throw new IllegalStateException("snapshot " + sequence + " was closed while it was being read");
            }
        }
    }

    /**
     * Open-addressing primitive table holding per-key modifications accumulated while a snapshot is active.
     */
    private static final class DeltaTable {

        private static final int MIN_CAPACITY = 16;

        private long[] data;
        private byte[] states;
        private int mask;
        private long occupied;
        private long upsizeThreshold;
        private long arrayDeleteCount;

        private byte zeroKeyState;
        private long zeroKeyValue;

        DeltaTable(int capacity) {
            this.data = new long[capacity * 2];
            this.states = new byte[capacity];
            this.mask = capacity - 1;
            this.upsizeThreshold = (int) (capacity * LOAD_FACTOR);
        }

        static int capacityFor(int expectedKeys) {
            return Math.max(MIN_CAPACITY, HashingUtils.capacityFor(expectedKeys, LOAD_FACTOR,
                    HashingUtils.MAX_CAPACITY, HashingUtils.DEFAULT_MAX_LOAD));
        }

        boolean isEmpty() {
            return occupied == 0 && zeroKeyState == EMPTY;
        }

        long size() {
            return zeroKeyState != EMPTY ? occupied + 1L : occupied;
        }

        int capacity() {
            return mask + 1;
        }

        long arrayPutCount() {
            return occupied - arrayDeleteCount;
        }

        int findOffset(long k) {
            return HashingUtils.findFreeOffset(k, data, mask);
        }

        byte stateOf(long k) {
            return states[HashingUtils.findFreeOffset(k, data, mask) >> 1];
        }

        byte stateAt(int offset) {
            return states[offset >> 1];
        }

        long valueAt(int offset) {
            return data[offset + 1];
        }

        void setValueAt(int offset, long value) {
            data[offset + 1] = value;
        }

        void setStateAndValueAt(int offset, byte newState, long value) {
            final int slot = offset >> 1;
            final byte oldState = states[slot];
            if (oldState == DELETE && newState != DELETE) {
                arrayDeleteCount--;
            } else if (oldState != DELETE && newState == DELETE) {
                arrayDeleteCount++;
            }
            states[slot] = newState;
            data[offset + 1] = value;
        }

        /**
         * Stores a new key in the free slot its probe stopped at. Makes room first: if that fails, nothing is changed.
         */
        void insertAt(int offset, long k, byte state, long value) {
            int dst = offset;
            if (occupied + 1 >= upsizeThreshold) {
                makeRoomForOneMore();
                dst = findOffset(k);
            }
            data[dst] = k;
            data[dst + 1] = value;
            states[dst >> 1] = state;
            occupied++;
            if (state == DELETE) {
                arrayDeleteCount++;
            }
        }

        void deleteAt(int offset) {
            final int idxMask = data.length - 1;
            final int slotMask = idxMask >> 1;
            int gap = offset;
            int pos = offset;
            for (int i = 0; ; i++) {
                pos = (pos + 2) & idxMask;
                final long key = data[pos];
                if (key == NOT_ALLOWED_KEY) {
                    break;
                }
                if (LinearProbing.canFillGap(gap, (HashingUtils.hash(key) & slotMask) << 1, pos, idxMask)) {
                    data[gap] = key;
                    data[gap + 1] = data[pos + 1];
                    states[gap >> 1] = states[pos >> 1];
                    gap = pos;
                }
                if (i > slotMask) {
                    throw new IllegalStateException("delta deleteAt: no gap found, offset=" + offset
                            + " capacity=" + (slotMask + 1));
                }
            }
            data[gap] = NOT_ALLOWED_KEY;
            data[gap + 1] = 0L;
            states[gap >> 1] = EMPTY;
            occupied--;
        }

        void clear() {
            if (occupied != 0) {
                if (occupied < capacity() >> 4) {
                    // few keys: the scan is of the states alone, 1 byte a slot of 17
                    for (int slot = 0; slot < states.length; slot++) {
                        if (states[slot] != EMPTY) {
                            states[slot] = EMPTY;
                            data[slot << 1] = NOT_ALLOWED_KEY;
                            data[(slot << 1) + 1] = 0L;
                        }
                    }
                } else {
                    Arrays.fill(data, 0L);
                    Arrays.fill(states, EMPTY);
                }
                occupied = 0;
                arrayDeleteCount = 0;
            }
            zeroKeyState = EMPTY;
            zeroKeyValue = 0L;
        }

        /** Doubles the table, or at the maximum capacity raises the threshold up to the maximum load, or throws. */
        private void makeRoomForOneMore() {
            final int oldCapacity = mask + 1;
            if (oldCapacity >= HashingUtils.MAX_CAPACITY) {
                final long limit = HashingUtils.maxEntries(oldCapacity, HashingUtils.DEFAULT_MAX_LOAD);
                if (occupied + 1 <= limit) {
                    upsizeThreshold = limit + 1;
                    return;
                }
                throw new IllegalStateException("delta table is full: " + occupied + " keys at capacity "
                        + oldCapacity);
            }
            final int newCapacity = oldCapacity << 1;
            final long[] newData = new long[newCapacity * 2];
            final byte[] newStates = new byte[newCapacity];
            final int newMask = newCapacity - 1;
            for (int i = 0; i < data.length; i += 2) {
                final long key = data[i];
                if (key != NOT_ALLOWED_KEY) {
                    final int dst = HashingUtils.findFreeOffset(key, newData, newMask);
                    newData[dst] = key;
                    newData[dst + 1] = data[i + 1];
                    newStates[dst >> 1] = states[i >> 1];
                }
            }
            this.data = newData;
            this.states = newStates;
            this.mask = newMask;
            this.upsizeThreshold = (int) (newCapacity * LOAD_FACTOR);
        }

        void applyDeletesTo(LongLongHashtable base) {
            for (int i = 0; i < data.length; i += 2) {
                if (states[i >> 1] == DELETE) {
                    base.remove(data[i] ^ SEED);
                }
            }
        }

        void applyPutsTo(LongLongHashtable base) {
            for (int i = 0; i < data.length; i += 2) {
                if (holdsValue(states[i >> 1])) {
                    base.put(data[i] ^ SEED, data[i + 1]);
                }
            }
        }

        void integrityCheck() {
            long found = 0;
            long foundDeletes = 0;
            for (int i = 0; i < data.length; i += 2) {
                final long key = data[i];
                final byte state = states[i >> 1];
                if (key == NOT_ALLOWED_KEY) {
                    if (state != EMPTY) {
                        throw new IllegalStateException("delta integrityCheck: empty key slot " + i
                                + " has state " + state);
                    }
                    continue;
                }
                if (state != PUT_NEW && state != PUT_OVERWRITE && state != DELETE) {
                    throw new IllegalStateException("delta integrityCheck: occupied slot " + i
                            + " has state " + state);
                }
                found++;
                if (state == DELETE) {
                    foundDeletes++;
                }
                final int reachableAt = HashingUtils.findFreeOffset(key, data, mask);
                if (reachableAt != i) {
                    throw new IllegalStateException("delta integrityCheck: key=" + key + " stored at " + i
                            + " but probing reaches " + reachableAt);
                }
            }
            if (found != occupied) {
                throw new IllegalStateException("delta integrityCheck: occupied=" + occupied + " but found=" + found);
            }
            if (foundDeletes != arrayDeleteCount) {
                throw new IllegalStateException("delta integrityCheck: arrayDeleteCount=" + arrayDeleteCount
                        + " but found=" + foundDeletes);
            }
            if (found > mask) {
                throw new IllegalStateException("delta integrityCheck: no free slot left, capacity=" + (mask + 1));
            }
        }
    }
}
