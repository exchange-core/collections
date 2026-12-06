package exchange.core2.collections.art;

import exchange.core2.collections.hashtable.SnapshotValues;
import exchange.core2.collections.objpool.ObjectsPool;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import java.util.function.ToLongFunction;
import java.util.function.UnaryOperator;

/**
 * Experimental single-writer sorted {@code long -> mutable object} Adaptive Radix Tree with O(1), non-blocking,
 * multi-version point-in-time snapshots and zero merge pause.
 * <p>
 * Layout and copy-on-write:
 * <ul>
 *     <li>Keys are ordered as signed {@code long}s (same order as {@link LongAdaptiveRadixTreeMap} and
 *     {@code TreeMap<Long, V>}). Values must not be {@code null}.</li>
 *     <li>{@link #snapshot(long)} is O(1): it captures the current root reference, size, and caller sequence and
 *     advances the writer's epoch. Multiple snapshots may be open simultaneously and closed in any order;
 *     {@code snapshot()} never refuses and never waits.</li>
 *     <li>Structural mutations use bottom-up path copying: nodes created at or before the newest open snapshot are
 *     never modified in place; replaced frozen nodes are retired and automatically returned to {@link ObjectsPool} in
 *     small bounded batches across subsequent writes once no open snapshot can reach them. Live {@code forEach*}
 *     traversals use a reusable cursor that transparently re-seeks on copy-on-write node replacement.</li>
 *     <li>Snapshot readers traverse immutable frozen nodes directly through the shared ART read paths (no page copies,
 *     no delta merges, no per-node fences), preserving signed key order independent of reader timing.</li>
 * </ul>
 * <p>
 * Object ownership contract (identical to {@code UuidObjectSnapshotHashtable}):
 * <ul>
 *     <li>{@link #get}, neighbour lookups, traversals, {@link Cursor#value()}, and {@link #putIfAbsent} (when present)
 *     return a <b>read-only</b> reference. Never mutate an object obtained through them — including before passing it
 *     back to {@link #set}, because setting the same instance already stored under the key is a no-op and would
 *     silently corrupt open snapshots.</li>
 *     <li>{@link #edit}, {@link #editOrCreate}, and {@link Cursor#edit()} return a writable instance that may be
 *     mutated <b>only until the next {@link #snapshot()}</b>. After a snapshot is taken, earlier references become
 *     read-only again: call {@code edit} again before mutating.</li>
 *     <li>References obtained earlier for the same key are stale after {@link #edit} (which may replace the stored
 *     instance with a copy). Repeated {@code edit} calls for the same key before the next snapshot return the same
 *     instance without copying again.</li>
 *     <li>{@link #set}, {@link #putIfAbsent} (when absent), {@link #setAndGetLowerValue},
 *     {@link #setAndGetHigherValue}, and {@link #putAllSorted} transfer ownership of supplied values to the map; do
 *     not mutate them afterwards without calling {@link #edit}.</li>
 *     <li>{@link #delete}, {@link #deleteFirst}, {@link #deleteLast}, {@link #deleteRange}, and
 *     {@link Cursor#delete()} are fast removals: they never copy values and dispose of them when no open snapshot
 *     sees them.</li>
 *     <li>{@link #remove}, {@link #pollFirstValue}, {@link #pollLastValue}, and {@link Cursor#remove()} transfer a
 *     writable value back to the caller: they copy the value before unlinking if an open snapshot can still see
 *     it.</li>
 * </ul>
 * <p>
 * GC mode vs pool mode for values (configured explicitly on the builder — no reflection):
 * <ul>
 *     <li>{@link #builder(UnaryOperator)} runs in GC mode: no retired value queue is kept and {@link #reclaim}
 *     returns {@code 0}. Internal ART nodes are still pooled via {@link ObjectsPool} and drained automatically across
 *     writes.</li>
 *     <li>{@link #builder(SnapshotValues)} or {@link Builder#releaser(Consumer)} enables pool mode for values:
 *     replaced, deleted, and cleared values visible to open snapshots are queued in a zero-wrapper ring buffer and
 *     returned via {@link #reclaim(int)} once those snapshots end.</li>
 * </ul>
 * <p>
 * Verification mode (for tests): supply {@link Builder#verifyWith(ToLongFunction)} so each snapshot captures expected
 * value hashes and a structural hash of the frozen tree, reporting any forgotten {@link #edit}, stale-reference write,
 * or frozen-node mutation.
 * <p>
 * Threads: one owner thread performs all map operations, including {@link #snapshot(long)} and {@link #reclaim(int)}.
 * A {@link Snapshot}, once safely published, may be read concurrently by any number of reader threads and must be
 * closed once, after the last read of all of them. Closing a snapshot immediately drops its reference to the tree
 * root. A snapshot dropped without {@code close()} counts as ended once garbage-collected.
 *
 * @param <V> the mutable value type
 */
public final class LongAdaptiveRadixTreeSnapshotMap<V> {

    private static final int INITIAL_LEVEL = 56;
    private static final int AUTO_RECLAIM_ON_WRITE = 4;
    private static final int AUTO_RECLAIM_ON_FORGET = 8;
    private static final int DRAIN_POLL_MASK = 15;

    /**
     * Once {@link #epoch} reaches this threshold (2^30), the first {@link #snapshot} called when no snapshots are open
     * opportunistically rebases epochs back to 0, preventing exhaustion unless snapshots stay continuously overlapping
     * for another 2^30 captures up to {@link Integer#MAX_VALUE}.
     */
    static final int EPOCH_REBASE_THRESHOLD = 1 << 30;

    private final UnaryOperator<V> copier;
    /** null in GC mode; non-null in explicit pool mode */
    private final Consumer<? super V> releaser;
    private final ToLongFunction<? super V> stateHash;
    final ObjectsPool objectsPool;

    private ArtNode<V> root;
    private int size;

    /** counts key-set changes (insert, remove, clear) for cursor fail-fast and walk checks */
    int modCount;
    /** counts physical node replacements (including COW copies without key-set changes) for live cursor & walk re-seek */
    int structModCount;

    /** id that the next snapshot gets; starts at 0 and increments per snapshot (rebased opportunistically at 2^30) */
    int epoch;
    /** id of the newest non-ended snapshot in allOpen, or -1 if no snapshot is open */
    int newestOpen = -1;
    /** cached id of the oldest open snapshot in allOpen, or Integer.MAX_VALUE if allOpen is empty */
    private int oldestOpen = Integer.MAX_VALUE;
    /** -1 iff newestOpen < 0 && retiredNodes.isEmpty(); 0 otherwise (single-check fast path for edit) */
    private int fastEditFlag = -1;
    /** periodic poll counter so update-only workloads notice closed snapshots and drain retired nodes */
    private int drainPollTick;

    /** tracked snapshots in strictly increasing id order (ended ends trimmed lazily) */
    private final ArrayDeque<Tracked> allOpen = new ArrayDeque<>();

    /** zero-wrapper FIFO of retired internal ART nodes, automatically drained back to objectsPool */
    private final RetiredQueue retiredNodes = new RetiredQueue();
    /** zero-wrapper FIFO of retired values; non-null only in explicit pool mode (releaser != null) */
    private final RetiredQueue retiredValues;

    /** out-parameters for cowSet / cowRemove / findForEdit (always cleared before returning to caller) */
    V previousValue;
    boolean previousValueOwned;
    boolean setNoOp;
    V editFoundValue;
    int editFoundNodeEpoch;
    boolean editFoundSlotOwn;

    /** fused set + neighbour tracking (setAndGetLowerValue / setAndGetHigherValue) */
    private boolean rememberPut;
    private ArtNode<V> lastPutNode;

    /** reusable cursor for deleteRange */
    private Cursor<V> rangeCursor;

    /** reusable path cursor for live forEach* (nested walks allocate a temporary cursor) */
    private LongAdaptiveRadixTreeMap.Cursor<V> walkPath;
    private boolean walkPathInUse;

    /** Creates a GC-mode snapshot ART with the default node pool capacity. */
    public LongAdaptiveRadixTreeSnapshotMap(final UnaryOperator<V> copier) {
        this(builder(copier));
    }

    /** Creates a pool-mode snapshot ART backed by {@link SnapshotValues} with the default node pool capacity. */
    public LongAdaptiveRadixTreeSnapshotMap(final SnapshotValues<V> values) {
        this(builder(values));
    }

    private LongAdaptiveRadixTreeSnapshotMap(final Builder<V> builder) {
        this.copier = builder.copier;
        this.releaser = builder.releaser;
        this.stateHash = builder.stateHash;
        this.retiredValues = releaser != null ? new RetiredQueue() : null;
        if (builder.sharedPool == null) {
            final int cap = builder.poolCapacity < 0
                    ? LongAdaptiveRadixTreeMap.Builder.DEFAULT_POOL_CAPACITY
                    : builder.poolCapacity;
            this.objectsPool = ObjectsPool.forArt(cap);
        } else {
            if (builder.poolCapacity >= 0) {
                throw new IllegalStateException(
                        "a pool capacity and a shared pool: the shared pool has sizes of its own");
            }
            this.objectsPool = builder.sharedPool;
        }
    }

    /**
     * Builder for a GC-mode snapshot ART (no retired value queue). Call {@link Builder#releaser(Consumer)} to enable
     * pool mode for values.
     */
    public static <V> Builder<V> builder(final UnaryOperator<V> copier) {
        return new Builder<>(Objects.requireNonNull(copier, "copier"), null);
    }

    /**
     * Builder for a pool-mode snapshot ART backed by {@link SnapshotValues#copy} and {@link SnapshotValues#release}.
     */
    public static <V> Builder<V> builder(final SnapshotValues<V> values) {
        Objects.requireNonNull(values, "values");
        return new Builder<>(values::copy, values::release);
    }

    /**
     * Parameters of a {@link LongAdaptiveRadixTreeSnapshotMap}.
     *
     * @param <V> the mutable value type
     */
    public static final class Builder<V> {

        private final UnaryOperator<V> copier;
        private Consumer<? super V> releaser;
        private int poolCapacity = -1;
        private ObjectsPool sharedPool;
        private ToLongFunction<? super V> stateHash;

        private Builder(final UnaryOperator<V> copier, final Consumer<? super V> releaser) {
            this.copier = copier;
            this.releaser = releaser;
        }

        /**
         * Enables explicit pool mode for values: replaced, deleted, and cleared values are queued until no open
         * snapshot can see them and then passed to {@code releaser} via {@link #reclaim(int)} (or immediately when no
         * open snapshot sees them).
         */
        public Builder<V> releaser(final Consumer<? super V> releaser) {
            this.releaser = Objects.requireNonNull(releaser, "releaser");
            return this;
        }

        /**
         * Capacity of the map's own {@link ObjectsPool} for ART nodes (0 disables node caching). Mutually exclusive
         * with {@link #sharedPool(ObjectsPool)}.
         */
        public Builder<V> poolCapacity(final int nodes) {
            if (nodes < 0) {
                throw new IllegalArgumentException("pool capacity must not be negative: " + nodes);
            }
            this.poolCapacity = nodes;
            return this;
        }

        /**
         * Shared single-thread {@link ObjectsPool} for ART nodes. Mutually exclusive with {@link #poolCapacity(int)}.
         */
        public Builder<V> sharedPool(final ObjectsPool pool) {
            this.sharedPool = Objects.requireNonNull(pool, "pool");
            return this;
        }

        /**
         * Enables verification mode (for tests): each {@link #snapshot(long)} records expected value hashes and a
         * structural hash of the frozen tree, validating them on snapshot reads and {@link Snapshot#close()}.
         */
        public Builder<V> verifyWith(final ToLongFunction<? super V> stateHash) {
            this.stateHash = Objects.requireNonNull(stateHash, "stateHash");
            return this;
        }

        public LongAdaptiveRadixTreeSnapshotMap<V> build() {
            return new LongAdaptiveRadixTreeSnapshotMap<>(this);
        }
    }

    private static long flipSignBit(final long key) {
        return LongAdaptiveRadixTreeMap.flipSignBit(key);
    }

    /* ------------------------- Snapshot lifecycle & reclamation ------------------------- */

    /**
     * Captures an immutable point-in-time snapshot with sequence {@code 0}. Any writable reference obtained earlier
     * from {@link #edit} becomes read-only after this call.
     */
    public Snapshot<V> snapshot() {
        return snapshot(0L);
    }

    /**
     * Captures an immutable point-in-time snapshot with the caller's sequence label in O(1) time (when verification
     * mode is off). Never refuses and never waits; multiple snapshots may be open simultaneously.
     */
    public Snapshot<V> snapshot(final long sequence) {
        forgetEnded();
        if (epoch >= EPOCH_REBASE_THRESHOLD && allOpen.isEmpty()) {
            rebaseEpochs();
        } else if (epoch == Integer.MAX_VALUE) {
            rebaseEpochs();
        }

        final VerificationData verification = stateHash != null
                ? captureVerification(root, size, stateHash)
                : null;

        final Lifetime lifetime = new Lifetime();
        final int id = epoch;
        final Snapshot<V> snapshot = new Snapshot<>(root, size, sequence, lifetime, stateHash, verification);
        final Tracked tracked = new Tracked(snapshot, id, lifetime);

        allOpen.addLast(tracked);
        newestOpen = id;
        oldestOpen = allOpen.peekFirst().id;
        fastEditFlag = 0;
        epoch = id + 1;
        return snapshot;
    }

    private void rebaseEpochs() {
        if (!allOpen.isEmpty()) {
            throw new IllegalStateException("snapshot epoch limit reached while snapshots are still open");
        }
        // all snapshots have ended: drain all retired nodes and mark pending retired values immediately reclaimable
        drainRetiredNodes(Integer.MAX_VALUE);
        if (retiredValues != null) {
            retiredValues.resetLastSeenBy(-1);
        }
        if (root != null) {
            root.resetEpochs();
        }
        epoch = 0;
        newestOpen = -1;
        oldestOpen = Integer.MAX_VALUE;
        updateFastEditFlag();
    }

    /** Package-private test hook to simulate reaching the epoch rebase threshold without taking 2^30 snapshots. */
    void forceEpochForTest(final int forcedEpoch) {
        if (forcedEpoch < epoch) {
            throw new IllegalArgumentException("forcedEpoch < current epoch");
        }
        this.epoch = forcedEpoch;
    }

    /**
     * Releases up to {@code max} retired values (in pool mode) that no open snapshot can see any more, and also drains
     * up to {@code max} eligible retired internal ART nodes back to {@link ObjectsPool}.
     *
     * @return the number of values released (always {@code 0} in GC mode)
     */
    @SuppressWarnings("unchecked")
    public int reclaim(final int max) {
        if (max < 0) {
            throw new IllegalArgumentException("max must not be negative: " + max);
        }
        if (max == 0) {
            return 0;
        }
        forgetEnded();
        drainRetiredNodes(max);
        if (retiredValues == null || retiredValues.isEmpty()) {
            return 0;
        }
        int released = 0;
        while (released < max && !retiredValues.isEmpty() && retiredValues.peekLastSeenBy() < oldestOpen) {
            final V value = (V) retiredValues.pollFirst();
            releaser.accept(value);
            released++;
        }
        return released;
    }

    /** Releases all retired values (in pool mode) and retired internal nodes that no open snapshot can see. */
    public int reclaim() {
        return reclaim(Integer.MAX_VALUE);
    }

    /**
     * @return number of retired values waiting for open snapshots to end (or for {@link #reclaim(int)}); always
     * {@code 0} in GC mode
     */
    public int retiredCount() {
        return retiredValues == null ? 0 : retiredValues.size();
    }

    /** Package-private diagnostics: number of retired internal ART nodes waiting to return to {@link ObjectsPool}. */
    int retiredNodesCount() {
        return retiredNodes.size();
    }

    /**
     * @return number of snapshots currently open (not yet closed or garbage-collected)
     */
    public int openSnapshots() {
        forgetEnded();
        int count = 0;
        for (final Tracked t : allOpen) {
            if (!t.ended()) {
                count++;
            }
        }
        return count;
    }

    void forgetEnded() {
        boolean endedAny = false;
        while (!allOpen.isEmpty() && allOpen.peekFirst().ended()) {
            allOpen.pollFirst();
            endedAny = true;
        }
        while (!allOpen.isEmpty() && allOpen.peekLast().ended()) {
            allOpen.pollLast();
            endedAny = true;
        }
        if (allOpen.isEmpty()) {
            newestOpen = -1;
            oldestOpen = Integer.MAX_VALUE;
        } else {
            newestOpen = allOpen.peekLast().id;
            oldestOpen = allOpen.peekFirst().id;
        }
        if (endedAny) {
            // Pairs with reader's acquireFence() + closed check before any subsequent in-place write or node reuse
            VarHandle.releaseFence();
            drainRetiredNodes(AUTO_RECLAIM_ON_FORGET);
        }
        updateFastEditFlag();
    }

    private void updateFastEditFlag() {
        fastEditFlag = (newestOpen < 0 && retiredNodes.isEmpty()) ? -1 : 0;
    }

    private void drainRetiredNodes(final int max) {
        if (retiredNodes.isEmpty()) {
            return;
        }
        int drained = 0;
        while (drained < max && !retiredNodes.isEmpty() && retiredNodes.peekLastSeenBy() < oldestOpen) {
            ((ArtNode<?>) retiredNodes.pollFirst()).recycleSingle(objectsPool);
            drained++;
        }
        if (drained > 0) {
            updateFastEditFlag();
        }
    }

    /**
     * Guarantees steady progress draining retired nodes across any write workload (including update-only {@code edit}
     * loops with no new node allocations and no explicit {@code reclaim()} calls).
     */
    private void maintainRetiredNodes(final int max) {
        if (retiredNodes.isEmpty()) {
            return;
        }
        if (retiredNodes.peekLastSeenBy() < oldestOpen) {
            drainRetiredNodes(max);
            return;
        }
        if ((++drainPollTick & DRAIN_POLL_MASK) == 0 && !allOpen.isEmpty() && allOpen.peekFirst().ended()) {
            forgetEnded();
        }
    }

    /* ------------------------- Package-private COW helpers for ArtNode ------------------------- */

    boolean canMutateInPlace(final ArtNode<V> node) {
        if (node.epoch > newestOpen) {
            return true;
        }
        forgetEnded();
        return node.epoch > newestOpen;
    }

    ArtLeaf<V> takeLeaf(final long internalKey, final V value, final int nodeEpoch) {
        maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        structModCount++;
        final ArtLeaf<V> leaf = objectsPool.get(ObjectsPool.ART_LEAF, ArtLeaf::new);
        leaf.key = internalKey;
        leaf.value = value;
        leaf.epoch = nodeEpoch;
        return leaf;
    }

    ArtNode4<V> takeNode4() {
        maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        structModCount++;
        return objectsPool.get(ObjectsPool.ART_NODE_4, ArtNode4::new);
    }

    ArtNode16<V> takeNode16() {
        maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        structModCount++;
        return objectsPool.get(ObjectsPool.ART_NODE_16, ArtNode16::new);
    }

    ArtNode48<V> takeNode48() {
        maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        structModCount++;
        return objectsPool.get(ObjectsPool.ART_NODE_48, ArtNode48::new);
    }

    ArtNode256<V> takeNode256() {
        maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        structModCount++;
        return objectsPool.get(ObjectsPool.ART_NODE_256, ArtNode256::new);
    }

    void retireNode(final ArtNode<V> node) {
        structModCount++;
        retiredNodes.add(node, newestOpen);
        fastEditFlag = 0;
    }

    void retireNodeForClear(final ArtNode<V> node, final int lastSeenBy) {
        retiredNodes.add(node, lastSeenBy);
        fastEditFlag = 0;
    }

    void retireValueForClear(final V value, final int lastSeenBy) {
        if (retiredValues != null) {
            retiredValues.add(value, lastSeenBy);
        }
    }

    void rememberPut(final ArtNode<V> node) {
        if (rememberPut) {
            lastPutNode = node;
        }
    }

    static <V> ArtNode<V> cowBranchIfRequired(final long key, final V value, final long nodeKey, final int nodeLevel,
                                              final ArtNode<V> caller, final LongAdaptiveRadixTreeSnapshotMap<V> map) {
        final long keyDiff = key ^ nodeKey;
        if ((keyDiff & (-1L << nodeLevel)) == 0) {
            return null;
        }
        final int newLevel = (63 - Long.numberOfLeadingZeros(keyDiff)) & 0xF8;
        if (newLevel == nodeLevel) {
            return null;
        }
        final ArtLeaf<V> newSubNode = map.takeLeaf(key, value, map.epoch);
        final ArtNode4<V> newNode = map.takeNode4();
        newNode.initTwoKeys(nodeKey, caller, key, newSubNode, newLevel);
        newNode.epoch = map.epoch;
        newNode.own = 0;
        return newNode;
    }

    private V copyValue(final V original) {
        final V copy = Objects.requireNonNull(copier.apply(original), "copier returned null");
        if (copy == original) {
            throw new IllegalStateException("copier returned the same instance");
        }
        return copy;
    }

    private void ensureRetiredValueRoom(final int count) {
        if (retiredValues != null) {
            retiredValues.ensureRoom(count);
        }
    }

    private void retireValuePrepared(final V value, final int lastSeenBy) {
        if (retiredValues != null) {
            retiredValues.addPrepared(value, lastSeenBy);
        }
    }

    private void releaseNow(final V value) {
        if (releaser != null) {
            releaser.accept(value);
        }
    }

    private V takePreviousValue() {
        final V v = previousValue;
        previousValue = null;
        return v;
    }

    private boolean takePreviousValueOwned() {
        final boolean owned = previousValueOwned;
        previousValueOwned = false;
        return owned;
    }

    private V takeEditFoundValue() {
        final V v = editFoundValue;
        editFoundValue = null;
        return v;
    }

    /* ------------------------- Read operations (borrowed read-only values) ------------------------- */

    /**
     * Returns the value for {@code key}, or {@code null} if absent. <b>Read-only</b>: never mutate the returned object
     * (not even before passing it back to {@link #set}); call {@link #edit} before modifying it.
     */
    public V get(final long key) {
        return root != null ? root.getValue(flipSignBit(key), INITIAL_LEVEL) : null;
    }

    public V getOrDefault(final long key, final V defaultValue) {
        final V value = get(key);
        return value != null ? value : defaultValue;
    }

    public boolean containsKey(final long key) {
        return get(key) != null;
    }

    public V higherValue(final long key) {
        if (root != null && key != Long.MAX_VALUE) {
            return root.getCeilingValue(flipSignBit(key) + 1, INITIAL_LEVEL);
        }
        return null;
    }

    public V lowerValue(final long key) {
        if (root != null && key != Long.MIN_VALUE) {
            return root.getFloorValue(flipSignBit(key) - 1, INITIAL_LEVEL);
        }
        return null;
    }

    public V ceilingValue(final long key) {
        return root != null ? root.getCeilingValue(flipSignBit(key), INITIAL_LEVEL) : null;
    }

    public V floorValue(final long key) {
        return root != null ? root.getFloorValue(flipSignBit(key), INITIAL_LEVEL) : null;
    }

    public V firstValue() {
        return ceilingValue(Long.MIN_VALUE);
    }

    public V lastValue() {
        return floorValue(Long.MAX_VALUE);
    }

    public long firstKey() {
        if (root == null) {
            throw new NoSuchElementException();
        }
        return flipSignBit(root.firstKey());
    }

    public long lastKey() {
        if (root == null) {
            throw new NoSuchElementException();
        }
        return flipSignBit(root.lastKey());
    }

    public void forEach(final LongObjConsumer<V> consumer) {
        forEach(consumer, Integer.MAX_VALUE);
    }

    public int forEach(final LongObjConsumer<V> consumer, final int limit) {
        Objects.requireNonNull(consumer, "consumer");
        if (root == null || limit <= 0) {
            return 0;
        }
        return walk(true, false, 0L, consumer, limit);
    }

    public int forEachDesc(final LongObjConsumer<V> consumer, final int limit) {
        Objects.requireNonNull(consumer, "consumer");
        if (root == null || limit <= 0) {
            return 0;
        }
        return walk(false, false, 0L, consumer, limit);
    }

    public int forEach(final long fromInclusive, final LongObjConsumer<V> consumer, final int limit) {
        Objects.requireNonNull(consumer, "consumer");
        if (root == null || limit <= 0) {
            return 0;
        }
        return walk(true, true, fromInclusive, consumer, limit);
    }

    public int forEachDesc(final long fromInclusive, final LongObjConsumer<V> consumer, final int limit) {
        Objects.requireNonNull(consumer, "consumer");
        if (root == null || limit <= 0) {
            return 0;
        }
        return walk(false, true, fromInclusive, consumer, limit);
    }

    /**
     * Walks the live tree using a reusable cursor path that transparently re-seeks whenever copy-on-write replaces
     * nodes ({@link #structModCount}), so in-callback {@link #edit}/{@link #set} never causes subsequent entries to
     * read stale/retired nodes or released values, and node reclamation keeps making progress during mass-edit walks.
     */
    private int walk(final boolean ascending, final boolean hasFrom, final long fromInclusive,
                     final LongObjConsumer<V> consumer, final int limit) {
        final LongAdaptiveRadixTreeMap.Cursor<V> path;
        final boolean borrowed;
        if (!walkPathInUse) {
            if (walkPath == null) {
                walkPath = new LongAdaptiveRadixTreeMap.Cursor<>();
            }
            path = walkPath;
            walkPathInUse = true;
            borrowed = true;
        } else {
            path = new LongAdaptiveRadixTreeMap.Cursor<>();
            borrowed = false;
        }
        path.resetPath();
        final int expectedMod = modCount;
        int expectedStruct = structModCount;
        try {
            boolean on;
            if (ascending) {
                if (hasFrom) {
                    on = root.seekCeiling(path, flipSignBit(fromInclusive), INITIAL_LEVEL);
                } else {
                    root.pushFirst(path);
                    on = true;
                }
            } else {
                if (hasFrom) {
                    on = root.seekFloor(path, flipSignBit(fromInclusive), INITIAL_LEVEL);
                } else {
                    root.pushLast(path);
                    on = true;
                }
            }
            int visited = 0;
            while (on && visited < limit) {
                final long k = path.rawKey();
                final V v = path.rawValue();
                consumer.accept(k, v);
                visited++;
                if (modCount != expectedMod) {
                    throw new ConcurrentModificationException("the consumer changed the key set during the walk");
                }
                if (visited >= limit) {
                    break;
                }
                if (structModCount != expectedStruct) {
                    expectedStruct = structModCount;
                    if (root == null || (ascending ? k == Long.MAX_VALUE : k == Long.MIN_VALUE)) {
                        break;
                    }
                    path.resetPath();
                    on = ascending
                            ? root.seekCeiling(path, flipSignBit(k) + 1, INITIAL_LEVEL)
                            : root.seekFloor(path, flipSignBit(k) - 1, INITIAL_LEVEL);
                } else {
                    on = ascending ? path.nextRaw() : path.prevRaw();
                }
            }
            return visited;
        } finally {
            path.resetPath();
            if (borrowed) {
                walkPathInUse = false;
            }
        }
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    public Cursor<V> cursor() {
        return new Cursor<>(this);
    }

    /* ------------------------- Write operations (ownership contract) ------------------------- */

    /**
     * Returns a writable instance for {@code key}, or {@code null} if absent. If any open snapshot can see the current
     * instance, replaces it with a copy via the copier (at most once per key per snapshot) and returns the copy.
     * <p>
     * The returned instance may be mutated <b>only until the next {@link #snapshot()}</b>.
     */
    public V edit(final long key) {
        if (root == null) {
            return null;
        }
        final long internalKey = flipSignBit(key);
        if (fastEditFlag < 0) {
            return root.getValue(internalKey, INITIAL_LEVEL);
        }
        return editSlowOrActive(internalKey);
    }

    @SuppressWarnings("unchecked")
    private V editSlowOrActive(final long internalKey) {
        maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        if (newestOpen < 0) {
            return root.getValue(internalKey, INITIAL_LEVEL);
        }
        final Object probe = root.findForEdit(internalKey, INITIAL_LEVEL, newestOpen, this);
        if (probe != ArtNode.NEEDS_COW) {
            return (V) probe;
        }
        final V current = takeEditFoundValue();
        final int nodeEpoch = editFoundNodeEpoch;
        final boolean slotOwn = editFoundSlotOwn;
        // Refresh ended snapshots FIRST without an extra tree descent
        forgetEnded();
        if (newestOpen < 0 || (nodeEpoch > newestOpen && slotOwn)) {
            return current;
        }
        ensureRetiredValueRoom(1);
        final V copy = copyValue(current);
        final ArtNode<V> replaced = root.cowReplaceValue(internalKey, INITIAL_LEVEL, copy, this);
        if (replaced != null) {
            root = replaced;
        }
        retireValuePrepared(current, newestOpen);
        return copy;
    }

    /**
     * Returns a writable instance for {@code key}; if absent, invokes {@code creator}, installs its non-null result,
     * and returns it. Valid for mutation only until the next {@link #snapshot()}.
     */
    public V editOrCreate(final long key, final LongFunction<? extends V> creator) {
        Objects.requireNonNull(creator, "creator");
        final V existing = edit(key);
        if (existing != null) {
            return existing;
        }
        final int expectedModCount = modCount;
        final V created = creator.apply(key);
        if (modCount != expectedModCount) {
            throw new ConcurrentModificationException("creator changed the key set");
        }
        if (created != null) {
            set(key, created);
        }
        return created;
    }

    /**
     * Installs {@code value} under {@code key}, transferring ownership of {@code value} to the map and disposing of
     * any displaced value when no open snapshot sees it. Setting the exact instance already stored under {@code key}
     * is a no-op.
     *
     * @throws NullPointerException if {@code value} is {@code null}
     */
    public void set(final long key, final V value) {
        Objects.requireNonNull(value, "value");
        if (fastEditFlag >= 0) {
            maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        }
        final long internalKey = flipSignBit(key);
        if (root == null) {
            root = takeLeaf(internalKey, value, epoch);
            size = 1;
            modCount++;
            return;
        }
        if (newestOpen >= 0) {
            ensureRetiredValueRoom(1);
        }
        final ArtNode<V> replaced = root.cowSet(internalKey, INITIAL_LEVEL, value, this);
        if (setNoOp) {
            setNoOp = false;
            return;
        }
        if (replaced != null) {
            root = replaced;
        }
        final V previous = takePreviousValue();
        final boolean prevOwned = takePreviousValueOwned();
        if (previous == null) {
            size++;
            modCount++;
        } else {
            disposeValue(previous, prevOwned);
        }
    }

    /**
     * Installs {@code value} only if {@code key} is absent.
     *
     * @return {@code null} if {@code value} was inserted (ownership transferred to the map), or the existing
     * <b>read-only</b> value if {@code key} was already present (caller retains ownership of {@code value})
     */
    public V putIfAbsent(final long key, final V value) {
        Objects.requireNonNull(value, "value");
        final V existing = get(key);
        if (existing != null) {
            return existing;
        }
        set(key, value);
        return null;
    }

    /**
     * Installs {@code value} under {@code key} and returns the <b>read-only</b> value of the closest key strictly
     * below {@code key}, or {@code null} if none.
     */
    public V setAndGetLowerValue(final long key, final V value) {
        return setAndGetNeighbour(key, value, true);
    }

    /**
     * Installs {@code value} under {@code key} and returns the <b>read-only</b> value of the closest key strictly
     * above {@code key}, or {@code null} if none.
     */
    public V setAndGetHigherValue(final long key, final V value) {
        return setAndGetNeighbour(key, value, false);
    }

    private V setAndGetNeighbour(final long key, final V value, final boolean lower) {
        Objects.requireNonNull(value, "value");
        rememberPut = true;
        lastPutNode = null;
        final ArtNode<V> node;
        try {
            set(key, value);
            node = lastPutNode;
        } finally {
            rememberPut = false;
            lastPutNode = null;
        }
        if (node != null) {
            final V next = node.valueNextTo((int) (key & 0xFF), lower);
            if (next != null) {
                return next;
            }
        }
        return lower ? lowerValue(key) : higherValue(key);
    }

    /**
     * Bulk-installs strictly ascending keys and non-null values (transferring ownership to the map). Into an empty map
     * this builds the tree bottom-up in one pass per level; into a non-empty map it calls {@link #set} for each entry.
     */
    public void putAllSorted(final long[] keys, final V[] values) {
        if (keys.length != values.length) {
            throw new IllegalArgumentException(keys.length + " keys, but " + values.length + " values");
        }
        for (int i = 0; i < keys.length; i++) {
            if (values[i] == null) {
                throw new NullPointerException("values[" + i + "]");
            }
            if (i > 0 && keys[i] <= keys[i - 1]) {
                throw new IllegalArgumentException("keys not ascending: keys[" + (i - 1) + "] = " + keys[i - 1]
                        + ", keys[" + i + "] = " + keys[i]);
            }
        }
        if (keys.length == 0) {
            return;
        }
        if (root != null) {
            for (int i = 0; i < keys.length; i++) {
                set(keys[i], values[i]);
            }
            return;
        }
        root = buildSubtree(keys, values, 0, keys.length);
        size = keys.length;
        modCount++;
    }

    private ArtNode<V> buildSubtree(final long[] keys, final V[] values, final int from, final int to) {
        final long first = flipSignBit(keys[from]);
        if (to - from == 1) {
            return takeLeaf(first, values[from], epoch);
        }
        final int level = (63 - Long.numberOfLeadingZeros(first ^ flipSignBit(keys[to - 1]))) & 0xF8;
        int children = 1;
        for (int i = from + 1; i < to; i++) {
            if (keyByte(keys[i], level) != keyByte(keys[i - 1], level)) {
                children++;
            }
        }

        final ArtNode<V> node;
        if (children <= 4) {
            final ArtNode4<V> n = takeNode4();
            n.initForAppend(first, level);
            node = n;
        } else if (children <= 16) {
            final ArtNode16<V> n = takeNode16();
            n.initForAppend(first, level);
            node = n;
        } else if (children <= 48) {
            final ArtNode48<V> n = takeNode48();
            n.initForAppend(first, level);
            node = n;
        } else {
            final ArtNode256<V> n = takeNode256();
            n.initForAppend(first, level);
            node = n;
        }
        node.epoch = epoch;

        int run = from;
        for (int i = from + 1; i <= to; i++) {
            if (i == to || keyByte(keys[i], level) != keyByte(keys[run], level)) {
                node.append(keyByte(keys[run], level),
                        level == 0 ? values[run] : buildSubtree(keys, values, run, i));
                run = i;
            }
        }
        node.markAllValuesOwned();
        return node;
    }

    private static int keyByte(final long key, final int level) {
        return (int) ((flipSignBit(key) >>> level) & 0xFF);
    }

    /**
     * Fast removal: removes {@code key} without copying its value and disposes of the value once no open snapshot can
     * see it.
     *
     * @return {@code true} if {@code key} was present
     */
    public boolean delete(final long key) {
        if (root == null) {
            return false;
        }
        if (fastEditFlag >= 0) {
            maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        }
        if (newestOpen >= 0) {
            ensureRetiredValueRoom(1);
        }
        final ArtNode<V> oldRoot = root;
        final ArtNode<V> newRoot = oldRoot.cowRemove(flipSignBit(key), INITIAL_LEVEL, this);
        if (newRoot != oldRoot) {
            root = newRoot;
            structModCount++;
        }
        final V removed = takePreviousValue();
        final boolean removedOwned = takePreviousValueOwned();
        if (removed == null) {
            return false;
        }
        size--;
        modCount++;
        disposeValue(removed, removedOwned);
        return true;
    }

    /**
     * Slow removal: removes {@code key} and transfers a writable value to the caller (copying the value before
     * unlinking if an open snapshot can still see it).
     *
     * @return the writable value, or {@code null} if {@code key} was absent
     */
    public V remove(final long key) {
        if (root == null) {
            return null;
        }
        if (fastEditFlag >= 0) {
            maintainRetiredNodes(AUTO_RECLAIM_ON_WRITE);
        }
        final long internalKey = flipSignBit(key);
        if (newestOpen >= 0) {
            final Object probe = root.findForEdit(internalKey, INITIAL_LEVEL, newestOpen, this);
            if (probe == null) {
                return null;
            }
            if (probe == ArtNode.NEEDS_COW) {
                final V current = takeEditFoundValue();
                final int nodeEpoch = editFoundNodeEpoch;
                final boolean slotOwn = editFoundSlotOwn;
                forgetEnded();
                if (newestOpen >= 0 && !(nodeEpoch > newestOpen && slotOwn)) {
                    ensureRetiredValueRoom(1);
                    // Copy BEFORE mutating the tree so a copier failure leaves the map untouched
                    final V copy = copyValue(current);
                    final ArtNode<V> oldRoot = root;
                    final ArtNode<V> newRoot = oldRoot.cowRemove(internalKey, INITIAL_LEVEL, this);
                    if (newRoot != oldRoot) {
                        root = newRoot;
                        structModCount++;
                    }
                    takePreviousValue();
                    takePreviousValueOwned();
                    size--;
                    modCount++;
                    retireValuePrepared(current, newestOpen);
                    return copy;
                }
            }
        }
        final ArtNode<V> oldRoot = root;
        final ArtNode<V> newRoot = oldRoot.cowRemove(internalKey, INITIAL_LEVEL, this);
        if (newRoot != oldRoot) {
            root = newRoot;
            structModCount++;
        }
        final V removed = takePreviousValue();
        takePreviousValueOwned();
        if (removed == null) {
            return null;
        }
        size--;
        modCount++;
        return removed;
    }

    /** Fast removal of the lowest key without copying its value. */
    public boolean deleteFirst() {
        return root != null && delete(firstKey());
    }

    /** Fast removal of the highest key without copying its value. */
    public boolean deleteLast() {
        return root != null && delete(lastKey());
    }

    /** Removes the lowest key and returns a writable value (copying if an open snapshot sees it). */
    public V pollFirstValue() {
        return root != null ? remove(firstKey()) : null;
    }

    /** Removes the highest key and returns a writable value (copying if an open snapshot sees it). */
    public V pollLastValue() {
        return root != null ? remove(lastKey()) : null;
    }

    /**
     * Fast range removal: deletes all keys in {@code [keyFromInclusive, keyToExclusive)} without copying values.
     *
     * @return the number of keys deleted
     */
    public int deleteRange(final long keyFromInclusive, final long keyToExclusive) {
        if (root == null || keyFromInclusive >= keyToExclusive) {
            return 0;
        }
        if (rangeCursor == null) {
            rangeCursor = cursor();
        }
        final Cursor<V> c = rangeCursor;
        int deleted = 0;
        for (boolean on = c.seekCeiling(keyFromInclusive); on && c.key() < keyToExclusive; on = c.isValid()) {
            c.delete();
            deleted++;
        }
        return deleted;
    }

    /**
     * Removes all entries. Finishes resetting the map's own state before invoking the user {@code releaser} on any
     * immediately releasable values so a throwing releaser never leaves the map partially cleared.
     */
    public void clear() {
        if (root == null) {
            modCount++;
            structModCount++;
            return;
        }
        forgetEnded();
        final ArtNode<V> oldRoot = root;
        final int oldSize = size;
        final int oldNewestOpen = newestOpen;
        final ArrayList<V> immediateRelease = releaser != null ? new ArrayList<>(Math.min(oldSize, 64)) : null;

        // Finish table state first before any user releaser callback can throw
        root = null;
        size = 0;
        modCount++;
        structModCount++;

        oldRoot.cowClear(oldNewestOpen, this, immediateRelease);

        if (immediateRelease != null) {
            for (int i = 0, n = immediateRelease.size(); i < n; i++) {
                releaser.accept(immediateRelease.get(i));
            }
        }
    }

    private void disposeValue(final V value, final boolean owned) {
        if (releaser == null) {
            return;
        }
        if (owned || newestOpen < 0) {
            releaseNow(value);
            return;
        }
        forgetEnded();
        if (newestOpen < 0) {
            releaseNow(value);
        } else {
            retireValuePrepared(value, newestOpen);
        }
    }

    /* ------------------------- Diagnostics ------------------------- */

    public List<Map.Entry<Long, V>> entriesList() {
        return root != null ? root.entries() : Collections.emptyList();
    }

    @Override
    public String toString() {
        final StringBuilder sb = new StringBuilder("{");
        forEach((key, value) -> {
            if (sb.length() > 1) {
                sb.append(", ");
            }
            sb.append(key).append('=').append(value == this ? "(this Map)" : value);
        });
        return sb.append('}').toString();
    }

    public String printDiagram() {
        return root != null ? root.printDiagram("", INITIAL_LEVEL) : "";
    }

    public void validateInternalState() {
        if (previousValue != null || previousValueOwned || setNoOp || editFoundValue != null
                || lastPutNode != null || rememberPut) {
            throw new IllegalStateException("internal transient state retained");
        }
        if (allOpen.isEmpty()) {
            if (newestOpen != -1 || oldestOpen != Integer.MAX_VALUE) {
                throw new IllegalStateException("open bounds wrong with empty allOpen: newestOpen="
                        + newestOpen + ", oldestOpen=" + oldestOpen);
            }
        } else if (oldestOpen != allOpen.peekFirst().id) {
            throw new IllegalStateException("oldestOpen=" + oldestOpen + " != " + allOpen.peekFirst().id);
        }
        final boolean expectedFast = newestOpen < 0 && retiredNodes.isEmpty();
        if ((fastEditFlag < 0) != expectedFast) {
            throw new IllegalStateException("fastEditFlag=" + fastEditFlag + " inconsistent with newestOpen="
                    + newestOpen + ", retiredNodes=" + retiredNodes.size());
        }
        if (root != null) {
            root.validateInternalState(INITIAL_LEVEL);
            root.validateSnapshotState(epoch);
            final int counted = root.size(Integer.MAX_VALUE);
            if (counted != size) {
                throw new IllegalStateException("size is " + size + ", but the tree holds " + counted);
            }
        } else if (size != 0) {
            throw new IllegalStateException("size is " + size + ", but the tree is empty");
        }
    }

    /* ------------------------- Live cursor ------------------------- */

    /**
     * Reusable, allocation-free position in the live map. Any key-set change made outside this cursor causes the next
     * call to throw {@link ConcurrentModificationException}; copy-on-write node replacements that leave the key set
     * unchanged (such as {@link #edit} or {@link #set} of an existing key) are absorbed transparently via re-seek.
     *
     * @param <V> the mutable value type
     */
    public static final class Cursor<V> {

        private final LongAdaptiveRadixTreeSnapshotMap<V> map;
        private final LongAdaptiveRadixTreeMap.Cursor<V> path = new LongAdaptiveRadixTreeMap.Cursor<>();
        private int expectedModCount;
        private int expectedStructModCount;
        private long positionedKey;

        Cursor(final LongAdaptiveRadixTreeSnapshotMap<V> map) {
            this.map = map;
            this.expectedModCount = map.modCount;
            this.expectedStructModCount = map.structModCount;
        }

        public boolean isValid() {
            checkAndSync();
            return path.hasTop();
        }

        public boolean seekFirst() {
            start();
            if (map.root == null) {
                return false;
            }
            map.root.pushFirst(path);
            positionedKey = path.rawKey();
            return true;
        }

        public boolean seekLast() {
            start();
            if (map.root == null) {
                return false;
            }
            map.root.pushLast(path);
            positionedKey = path.rawKey();
            return true;
        }

        public boolean seekCeiling(final long key) {
            start();
            if (map.root == null || !map.root.seekCeiling(path, flipSignBit(key), INITIAL_LEVEL)) {
                return false;
            }
            positionedKey = path.rawKey();
            return true;
        }

        public boolean seekFloor(final long key) {
            start();
            if (map.root == null || !map.root.seekFloor(path, flipSignBit(key), INITIAL_LEVEL)) {
                return false;
            }
            positionedKey = path.rawKey();
            return true;
        }

        public boolean seekHigher(final long key) {
            if (key == Long.MAX_VALUE) {
                start();
                return false;
            }
            return seekCeiling(key + 1);
        }

        public boolean seekLower(final long key) {
            if (key == Long.MIN_VALUE) {
                start();
                return false;
            }
            return seekFloor(key - 1);
        }

        public boolean next() {
            checkAndSync();
            if (!path.nextRaw()) {
                return false;
            }
            positionedKey = path.rawKey();
            return true;
        }

        public boolean prev() {
            checkAndSync();
            if (!path.prevRaw()) {
                return false;
            }
            positionedKey = path.rawKey();
            return true;
        }

        public long key() {
            checkPosition();
            return positionedKey;
        }

        /** Returns the <b>read-only</b> value at the cursor's current position. */
        public V value() {
            checkPosition();
            return path.rawValue();
        }

        /** Returns a writable instance for the key at the cursor's current position. */
        public V edit() {
            final long k = key();
            final V writable = map.edit(k);
            syncIfStructuralChange();
            return writable;
        }

        /** Fast removal of the current key without copying its value, advancing to the next higher key. */
        public void delete() {
            final long k = key();
            map.delete(k);
            seekCeiling(k);
        }

        /** Removes the current key, returning a writable value, and advances to the next higher key. */
        public V remove() {
            final long k = key();
            final V removed = map.remove(k);
            seekCeiling(k);
            return removed;
        }

        private void start() {
            path.resetPath();
            expectedModCount = map.modCount;
            expectedStructModCount = map.structModCount;
        }

        private void checkAndSync() {
            if (expectedModCount != map.modCount) {
                throw new ConcurrentModificationException();
            }
            syncIfStructuralChange();
        }

        private void syncIfStructuralChange() {
            if (path.hasTop() && expectedStructModCount != map.structModCount) {
                path.resetPath();
                final boolean found = map.root != null
                        && map.root.seekCeiling(path, flipSignBit(positionedKey), INITIAL_LEVEL);
                if (!found || path.rawKey() != positionedKey) {
                    throw new ConcurrentModificationException();
                }
                expectedStructModCount = map.structModCount;
            }
        }

        private void checkPosition() {
            checkAndSync();
            if (!path.hasTop()) {
                throw new NoSuchElementException();
            }
        }
    }

    /* ------------------------- Snapshot & SnapshotCursor ------------------------- */

    /**
     * Immutable point-in-time view of a {@link LongAdaptiveRadixTreeSnapshotMap}.
     * <p>
     * Once safely published to reader threads, any number of threads may read concurrently. Call {@link #close()} once
     * after the last read completes; closing drops the root reference so no tree memory is pinned.
     *
     * @param <V> the value type
     */
    public static final class Snapshot<V> implements AutoCloseable {

        private volatile ArtNode<V> root;
        private final int size;
        private final long sequence;
        private final Lifetime lifetime;
        private final ToLongFunction<? super V> stateHash;
        private volatile VerificationData verification;

        Snapshot(final ArtNode<V> root, final int size, final long sequence, final Lifetime lifetime,
                 final ToLongFunction<? super V> stateHash, final VerificationData verification) {
            this.root = root;
            this.size = size;
            this.sequence = sequence;
            this.lifetime = lifetime;
            this.stateHash = stateHash;
            this.verification = verification;
        }

        public int size() {
            return size;
        }

        public boolean isEmpty() {
            return size == 0;
        }

        public long sequence() {
            return sequence;
        }

        public boolean isClosed() {
            return lifetime.isClosedOrClosing();
        }

        public V get(final long key) {
            final ArtNode<V> r = beginRead();
            if (r == null) {
                finishRead();
                return null;
            }
            try {
                final V value = r.getValue(flipSignBit(key), INITIAL_LEVEL);
                finishRead();
                final VerificationData v = this.verification;
                if (value != null && v != null) {
                    v.verifyValue(key, value, stateHash);
                }
                return value;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public V getOrDefault(final long key, final V defaultValue) {
            final V v = get(key);
            return v != null ? v : defaultValue;
        }

        public boolean containsKey(final long key) {
            return get(key) != null;
        }

        public V ceilingValue(final long key) {
            return readBound(flipSignBit(key), true);
        }

        public V floorValue(final long key) {
            return readBound(flipSignBit(key), false);
        }

        public V higherValue(final long key) {
            if (key == Long.MAX_VALUE) {
                beginRead();
                finishRead();
                return null;
            }
            return readBound(flipSignBit(key) + 1, true);
        }

        public V lowerValue(final long key) {
            if (key == Long.MIN_VALUE) {
                beginRead();
                finishRead();
                return null;
            }
            return readBound(flipSignBit(key) - 1, false);
        }

        public V firstValue() {
            return ceilingValue(Long.MIN_VALUE);
        }

        public V lastValue() {
            return floorValue(Long.MAX_VALUE);
        }

        public long firstKey() {
            final ArtNode<V> r = beginRead();
            if (r == null) {
                finishRead();
                throw new NoSuchElementException();
            }
            try {
                final long key = flipSignBit(r.firstKey());
                finishRead();
                return key;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public long lastKey() {
            final ArtNode<V> r = beginRead();
            if (r == null) {
                finishRead();
                throw new NoSuchElementException();
            }
            try {
                final long key = flipSignBit(r.lastKey());
                finishRead();
                return key;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public void forEach(final LongObjConsumer<V> consumer) {
            forEach(consumer, Integer.MAX_VALUE);
        }

        public int forEach(final LongObjConsumer<V> consumer, final int limit) {
            Objects.requireNonNull(consumer, "consumer");
            final ArtNode<V> r = beginRead();
            if (r == null || limit <= 0) {
                finishRead();
                return 0;
            }
            try {
                final int visited = r.forEach(wrapConsumer(consumer), limit);
                finishRead();
                return visited;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public int forEachDesc(final LongObjConsumer<V> consumer, final int limit) {
            Objects.requireNonNull(consumer, "consumer");
            final ArtNode<V> r = beginRead();
            if (r == null || limit <= 0) {
                finishRead();
                return 0;
            }
            try {
                final int visited = r.forEachDesc(wrapConsumer(consumer), limit);
                finishRead();
                return visited;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public int forEach(final long fromInclusive, final LongObjConsumer<V> consumer, final int limit) {
            Objects.requireNonNull(consumer, "consumer");
            final ArtNode<V> r = beginRead();
            if (r == null || limit <= 0) {
                finishRead();
                return 0;
            }
            try {
                final int visited = r.forEachFrom(flipSignBit(fromInclusive), INITIAL_LEVEL, wrapConsumer(consumer), limit);
                finishRead();
                return visited;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public int forEachDesc(final long fromInclusive, final LongObjConsumer<V> consumer, final int limit) {
            Objects.requireNonNull(consumer, "consumer");
            final ArtNode<V> r = beginRead();
            if (r == null || limit <= 0) {
                finishRead();
                return 0;
            }
            try {
                final int visited = r.forEachDescFrom(flipSignBit(fromInclusive), INITIAL_LEVEL, wrapConsumer(consumer), limit);
                finishRead();
                return visited;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        public SnapshotCursor<V> cursor() {
            beginRead();
            finishRead();
            return new SnapshotCursor<>(this);
        }

        /** Package-private test hook to verify frozen-tree structural integrity while snapshot is still open. */
        void verifyFrozenTree() {
            final ArtNode<V> r = beginRead();
            final VerificationData v = this.verification;
            if (v != null) {
                final long actual = structuralHash(r, stateHash);
                if (actual != v.treeHash) {
                    throw new IllegalStateException("snapshot frozen tree was mutated while open: expectedHash="
                            + v.treeHash + ", actualHash=" + actual);
                }
            }
            finishRead();
        }

        @Override
        public void close() {
            if (!lifetime.beginClose()) {
                return;
            }
            final ArtNode<V> r = this.root;
            final VerificationData v = this.verification;
            try {
                if (v != null) {
                    final long actual = structuralHash(r, stateHash);
                    if (actual != v.treeHash) {
                        throw new IllegalStateException("snapshot frozen tree was mutated while open: expectedHash="
                                + v.treeHash + ", actualHash=" + actual);
                    }
                }
            } finally {
                this.root = null;
                this.verification = null;
                lifetime.finishClose();
            }
        }

        private V readBound(final long internalKey, final boolean ceil) {
            final ArtNode<V> r = beginRead();
            if (r == null) {
                finishRead();
                return null;
            }
            final VerificationData v = this.verification;
            try {
                if (v == null) {
                    final V value = ceil
                            ? r.getCeilingValue(internalKey, INITIAL_LEVEL)
                            : r.getFloorValue(internalKey, INITIAL_LEVEL);
                    finishRead();
                    return value;
                }
                final LongAdaptiveRadixTreeMap.Cursor<V> path = new LongAdaptiveRadixTreeMap.Cursor<>();
                final boolean found = ceil
                        ? r.seekCeiling(path, internalKey, INITIAL_LEVEL)
                        : r.seekFloor(path, internalKey, INITIAL_LEVEL);
                if (!found) {
                    finishRead();
                    return null;
                }
                final long key = path.rawKey();
                final V value = path.rawValue();
                finishRead();
                v.verifyValue(key, value, stateHash);
                return value;
            } catch (RuntimeException | StackOverflowError e) {
                throw rethrowOrClosed(e);
            }
        }

        private LongObjConsumer<V> wrapConsumer(final LongObjConsumer<V> consumer) {
            final VerificationData v = this.verification;
            if (v == null) {
                return consumer;
            }
            return (k, val) -> {
                v.verifyValue(k, val, stateHash);
                consumer.accept(k, val);
            };
        }

        ArtNode<V> beginRead() {
            if (lifetime.isClosedOrClosing()) {
                throw new IllegalStateException("snapshot is closed");
            }
            return this.root;
        }

        void finishRead() {
            VarHandle.acquireFence();
            if (lifetime.isClosedOrClosing()) {
                throw new IllegalStateException("snapshot is closed");
            }
            Reference.reachabilityFence(this);
        }

        void verifyCursorEntry(final long key, final V value) {
            final VerificationData v = this.verification;
            if (v != null) {
                v.verifyValue(key, value, stateHash);
            }
        }

        RuntimeException rethrowOrClosed(final Throwable e) {
            VarHandle.acquireFence();
            if (lifetime.isClosedOrClosing()) {
                return new IllegalStateException("snapshot is closed", e);
            }
            if (e instanceof RuntimeException re) {
                return re;
            }
            throw (Error) e;
        }
    }

    /**
     * Reusable, allocation-free read-only cursor over an immutable {@link Snapshot}. Not thread-safe on its own; each
     * reader thread should create its own cursor from the shared {@link Snapshot}.
     *
     * @param <V> the value type
     */
    public static final class SnapshotCursor<V> {

        private final Snapshot<V> snapshot;
        private final LongAdaptiveRadixTreeMap.Cursor<V> path = new LongAdaptiveRadixTreeMap.Cursor<>();

        SnapshotCursor(final Snapshot<V> snapshot) {
            this.snapshot = snapshot;
        }

        public boolean isValid() {
            snapshot.beginRead();
            final boolean valid = path.hasTop();
            snapshot.finishRead();
            return valid;
        }

        public boolean seekFirst() {
            path.resetPath();
            final ArtNode<V> r = snapshot.beginRead();
            if (r == null) {
                snapshot.finishRead();
                return false;
            }
            try {
                r.pushFirst(path);
                snapshot.finishRead();
                return true;
            } catch (RuntimeException | StackOverflowError e) {
                path.resetPath();
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public boolean seekLast() {
            path.resetPath();
            final ArtNode<V> r = snapshot.beginRead();
            if (r == null) {
                snapshot.finishRead();
                return false;
            }
            try {
                r.pushLast(path);
                snapshot.finishRead();
                return true;
            } catch (RuntimeException | StackOverflowError e) {
                path.resetPath();
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public boolean seekCeiling(final long key) {
            path.resetPath();
            final ArtNode<V> r = snapshot.beginRead();
            if (r == null) {
                snapshot.finishRead();
                return false;
            }
            try {
                final boolean found = r.seekCeiling(path, flipSignBit(key), INITIAL_LEVEL);
                snapshot.finishRead();
                return found;
            } catch (RuntimeException | StackOverflowError e) {
                path.resetPath();
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public boolean seekFloor(final long key) {
            path.resetPath();
            final ArtNode<V> r = snapshot.beginRead();
            if (r == null) {
                snapshot.finishRead();
                return false;
            }
            try {
                final boolean found = r.seekFloor(path, flipSignBit(key), INITIAL_LEVEL);
                snapshot.finishRead();
                return found;
            } catch (RuntimeException | StackOverflowError e) {
                path.resetPath();
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public boolean seekHigher(final long key) {
            if (key == Long.MAX_VALUE) {
                path.resetPath();
                snapshot.beginRead();
                snapshot.finishRead();
                return false;
            }
            return seekCeiling(key + 1);
        }

        public boolean seekLower(final long key) {
            if (key == Long.MIN_VALUE) {
                path.resetPath();
                snapshot.beginRead();
                snapshot.finishRead();
                return false;
            }
            return seekFloor(key - 1);
        }

        public boolean next() {
            snapshot.beginRead();
            try {
                final boolean moved = path.nextRaw();
                snapshot.finishRead();
                return moved;
            } catch (RuntimeException | StackOverflowError e) {
                path.resetPath();
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public boolean prev() {
            snapshot.beginRead();
            try {
                final boolean moved = path.prevRaw();
                snapshot.finishRead();
                return moved;
            } catch (RuntimeException | StackOverflowError e) {
                path.resetPath();
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public long key() {
            snapshot.beginRead();
            if (!path.hasTop()) {
                snapshot.finishRead();
                throw new NoSuchElementException();
            }
            try {
                final long k = path.rawKey();
                snapshot.finishRead();
                return k;
            } catch (RuntimeException | StackOverflowError e) {
                throw snapshot.rethrowOrClosed(e);
            }
        }

        public V value() {
            snapshot.beginRead();
            if (!path.hasTop()) {
                snapshot.finishRead();
                throw new NoSuchElementException();
            }
            try {
                final long k = path.rawKey();
                final V v = path.rawValue();
                snapshot.finishRead();
                snapshot.verifyCursorEntry(k, v);
                return v;
            } catch (RuntimeException | StackOverflowError e) {
                throw snapshot.rethrowOrClosed(e);
            }
        }
    }

    /* ------------------------- Verification mode helpers ------------------------- */

    private static final class VerificationData {
        final long[] keys;
        final long[] valueHashes;
        final long treeHash;

        VerificationData(final long[] keys, final long[] valueHashes, final long treeHash) {
            this.keys = keys;
            this.valueHashes = valueHashes;
            this.treeHash = treeHash;
        }

        <V> void verifyValue(final long mapKey, final V value, final ToLongFunction<? super V> stateHash) {
            final int idx = Arrays.binarySearch(keys, mapKey);
            if (idx < 0) {
                throw new IllegalStateException("snapshot verification failed: unexpected key=" + mapKey);
            }
            final long actual = stateHash.applyAsLong(value);
            if (actual != valueHashes[idx]) {
                throw new IllegalStateException("snapshot value modified without edit for key=" + mapKey
                        + ": expectedHash=" + valueHashes[idx] + ", actualHash=" + actual);
            }
        }
    }

    private static <V> VerificationData captureVerification(final ArtNode<V> root, final int size,
                                                            final ToLongFunction<? super V> stateHash) {
        final long[] keys = new long[size];
        final long[] hashes = new long[size];
        if (root != null) {
            final int[] pos = new int[1];
            root.forEach((k, v) -> {
                final int i = pos[0]++;
                keys[i] = k;
                hashes[i] = stateHash.applyAsLong(v);
            }, Integer.MAX_VALUE);
            if (pos[0] != size) {
                throw new IllegalStateException("snapshot size mismatch: expected=" + size + ", found=" + pos[0]);
            }
        }
        return new VerificationData(keys, hashes, structuralHash(root, stateHash));
    }

    private static long mix(long h, final long v) {
        h ^= v + 0x9e3779b97f4a7c15L + (h << 6) + (h >>> 2);
        return h;
    }

    @SuppressWarnings("unchecked")
    private static <V> long structuralHash(final ArtNode<V> node, final ToLongFunction<? super V> stateHash) {
        if (node == null) {
            return 0x123456789abcdef0L;
        }
        long h = mix(0x243f6a8885a308d3L, System.identityHashCode(node));
        return switch (node) {
            case ArtLeaf<V> leaf -> {
                h = mix(h, 1L);
                h = mix(h, leaf.key);
                h = mix(h, System.identityHashCode(leaf.value));
                if (stateHash != null) {
                    h = mix(h, stateHash.applyAsLong(leaf.value));
                }
                yield h;
            }
            case ArtNode4<V> n4 -> {
                h = mix(mix(mix(mix(mix(h, 4L), n4.nodeLevel), n4.nodeKey), n4.numChildren), n4.keys);
                for (int i = 0; i < n4.numChildren; i++) {
                    final Object child = n4.childAt(i);
                    h = mix(h, System.identityHashCode(child));
                    h = n4.nodeLevel == 0
                            ? (stateHash != null ? mix(h, stateHash.applyAsLong((V) child)) : h)
                            : mix(h, structuralHash((ArtNode<V>) child, stateHash));
                }
                yield h;
            }
            case ArtNode16<V> n16 -> {
                h = mix(mix(mix(mix(h, 16L), n16.nodeLevel), n16.nodeKey), n16.numChildren);
                for (int i = 0; i < n16.numChildren; i++) {
                    final Object child = n16.nodes[i];
                    h = mix(mix(h, n16.keys[i]), System.identityHashCode(child));
                    h = n16.nodeLevel == 0
                            ? (stateHash != null ? mix(h, stateHash.applyAsLong((V) child)) : h)
                            : mix(h, structuralHash((ArtNode<V>) child, stateHash));
                }
                yield h;
            }
            case ArtNode48<V> n48 -> {
                h = mix(mix(mix(mix(mix(h, 48L), n48.nodeLevel), n48.nodeKey), n48.numChildren), n48.freeBitMask);
                for (int i = n48.nextOccupied(0); i >= 0; i = n48.nextOccupied(i + 1)) {
                    final byte slot = n48.indexes[i];
                    final Object child = n48.nodes[slot];
                    h = mix(mix(h, (i << 8) | (slot & 0xFF)), System.identityHashCode(child));
                    h = n48.nodeLevel == 0
                            ? (stateHash != null ? mix(h, stateHash.applyAsLong((V) child)) : h)
                            : mix(h, structuralHash((ArtNode<V>) child, stateHash));
                }
                yield h;
            }
            case ArtNode256<V> n256 -> {
                h = mix(mix(mix(mix(h, 256L), n256.nodeLevel), n256.nodeKey), n256.numChildren);
                for (int i = n256.nextOccupied(0); i >= 0; i = n256.nextOccupied(i + 1)) {
                    final Object child = n256.nodes[i];
                    h = mix(mix(h, i), System.identityHashCode(child));
                    h = n256.nodeLevel == 0
                            ? (stateHash != null ? mix(h, stateHash.applyAsLong((V) child)) : h)
                            : mix(h, structuralHash((ArtNode<V>) child, stateHash));
                }
                yield h;
            }
        };
    }

    /* ------------------------- Internal lifetime & retirement queues ------------------------- */

    private static final class Lifetime {
        private static final int OPEN = 0;
        private static final int CLOSING = 1;
        private static final int CLOSED = 2;

        private static final VarHandle STATE;

        static {
            try {
                STATE = MethodHandles.lookup().findVarHandle(Lifetime.class, "state", int.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        @SuppressWarnings("unused")
        private volatile int state;

        boolean beginClose() {
            return STATE.compareAndSet(this, OPEN, CLOSING);
        }

        void finishClose() {
            STATE.setVolatile(this, CLOSED);
        }

        boolean isClosedOrClosing() {
            return state != OPEN;
        }

        boolean isFullyClosed() {
            return state == CLOSED;
        }
    }

    private static final class Tracked extends WeakReference<Snapshot<?>> {
        final int id;
        final Lifetime lifetime;

        Tracked(final Snapshot<?> snapshot, final int id, final Lifetime lifetime) {
            super(snapshot);
            this.id = id;
            this.lifetime = lifetime;
        }

        boolean ended() {
            return lifetime.isFullyClosed() || refersTo(null);
        }
    }

    /** Zero-wrapper FIFO ring buffer of retired objects and the newest snapshot id that could still see each. */
    private static final class RetiredQueue {
        private Object[] items = new Object[16];
        private int[] lastSeenBy = new int[16];
        private int head;
        private int tail;
        private int size;

        boolean isEmpty() {
            return size == 0;
        }

        int size() {
            return size;
        }

        void ensureRoom(final int additional) {
            final int needed = size + additional;
            if (needed <= items.length) {
                return;
            }
            int newCap = items.length;
            while (newCap < needed) {
                newCap <<= 1;
                if (newCap <= 0) {
                    throw new OutOfMemoryError("retired queue capacity overflow");
                }
            }
            final Object[] newItems = new Object[newCap];
            final int[] newIds = new int[newCap];
            final int firstPart = Math.min(size, items.length - head);
            System.arraycopy(items, head, newItems, 0, firstPart);
            System.arraycopy(lastSeenBy, head, newIds, 0, firstPart);
            final int secondPart = size - firstPart;
            if (secondPart > 0) {
                System.arraycopy(items, 0, newItems, firstPart, secondPart);
                System.arraycopy(lastSeenBy, 0, newIds, firstPart, secondPart);
            }
            this.items = newItems;
            this.lastSeenBy = newIds;
            this.head = 0;
            this.tail = size;
        }

        void add(final Object item, final int lastSeenById) {
            ensureRoom(1);
            addPrepared(item, lastSeenById);
        }

        void addPrepared(final Object item, final int lastSeenById) {
            items[tail] = item;
            lastSeenBy[tail] = lastSeenById;
            tail = (tail + 1) & (items.length - 1);
            size++;
        }

        int peekLastSeenBy() {
            return lastSeenBy[head];
        }

        Object pollFirst() {
            final Object item = items[head];
            items[head] = null;
            head = (head + 1) & (items.length - 1);
            size--;
            return item;
        }

        void resetLastSeenBy(final int value) {
            final int mask = items.length - 1;
            for (int i = 0; i < size; i++) {
                lastSeenBy[(head + i) & mask] = value;
            }
        }
    }
}
