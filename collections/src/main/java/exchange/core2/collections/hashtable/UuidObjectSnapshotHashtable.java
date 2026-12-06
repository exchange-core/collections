package exchange.core2.collections.hashtable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Experimental single-writer {@code UUID -> mutable object} hashtable with non-blocking, multi-version point-in-time
 * snapshots and zero merge pause.
 * <p>
 * Layout and copy-on-write:
 * <ul>
 *     <li>One flat live table of {@code keys} (two longs per slot) and {@code values} ({@code Object[]}), linear
 *     probing and backward-shift deletion, as in {@link UuidObjectHashtable}. {@link #get} is a single probe whether
 *     any snapshot is open or not.</li>
 *     <li>Slots are grouped into pages of {@link Builder#pageSize} slots (16, 32, or 64; default
 *     {@value #DEFAULT_PAGE_SIZE}). Before the first mutation to a page after a snapshot, the owner saves a copy of
 *     that page's keys and object references into the newest snapshot's page directory. There is no delta table and no
 *     merge pause.</li>
 *     <li>Multiple snapshots may be open at once; {@link #snapshot(long)} never refuses and never waits.</li>
 *     <li>Iteration order is always the slot order of the live table at the moment of the snapshot, depending solely
 *     on the owner's operations and never on reader timing (safe for deterministic replay and replicas).</li>
 * </ul>
 * <p>
 * Object ownership contract — rules the caller must follow:
 * <ul>
 *     <li>{@link #get} and {@link #putIfAbsent} (when the key is present) return a <b>read-only</b> reference. Never
 *     mutate an object obtained through them — including before passing it back to {@link #set}, because setting the
 *     same instance already stored under the key is a no-op and would silently corrupt open snapshots.</li>
 *     <li>{@link #edit} and {@link #editOrCreate} return a writable instance that may be mutated <b>only until the
 *     next {@link #snapshot()}</b>. After a new snapshot is taken, any earlier reference from {@code edit} is frozen
 *     and read-only again: call {@code edit} again before mutating.</li>
 *     <li>References obtained earlier for the same key are stale after {@link #edit} (which may replace the stored
 *     instance with a copy). Repeated {@code edit} calls for the same key before the next snapshot return the same
 *     instance without copying again.</li>
 *     <li>{@link #set} and {@link #putIfAbsent} (when absent) transfer ownership of the supplied value to the table;
 *     do not mutate it afterwards without calling {@link #edit}.</li>
 *     <li>{@link #delete} is fast removal: never copies the value and disposes of it when no open snapshot sees
 *     it.</li>
 *     <li>{@link #remove} transfers a writable value back to the caller: returns a copy if an open snapshot sees the
 *     stored instance, or the stored instance itself if no open snapshot can see it.</li>
 * </ul>
 * <p>
 * GC mode vs pool mode (configured explicitly on the builder — no reflection):
 * <ul>
 *     <li>{@link #builder(UnaryOperator)} runs in GC mode: no retired queue is kept and {@link #reclaim} is a
 *     no-op.</li>
 *     <li>{@link #builder(SnapshotValues)} or {@link Builder#releaser(Consumer)} enables pool mode: replaced, deleted,
 *     and cleared values are queued in a zero-wrapper ring buffer while any open snapshot can see them, and returned
 *     via {@link #reclaim(int)} once those snapshots end.</li>
 * </ul>
 * <p>
 * Verification mode (for tests): supply {@link Builder#verifyWith(ToLongFunction)} so each snapshot records value
 * hashes at capture time and validates them on read, reporting any forgotten {@link #edit} (or mutation after a
 * subsequent {@link #snapshot()}) with its UUID key.
 * <p>
 * Threads: one owner thread performs all table operations, including {@link #snapshot(long)} and {@link #reclaim(int)}.
 * A {@link Snapshot}, once safely published, may be read concurrently by any number of reader threads and must be
 * closed once, after the last read of all of them. Closing a snapshot immediately drops its internal references to
 * table arrays and saved pages. A snapshot dropped without {@code close()} counts as ended once garbage-collected.
 *
 * @param <V> the mutable value type
 */
public final class UuidObjectSnapshotHashtable<V> {

    public static final int DEFAULT_ARRAY_SIZE = UuidObjectHashtable.DEFAULT_ARRAY_SIZE;
    public static final double DEFAULT_LOAD_FACTOR = UuidObjectHashtable.DEFAULT_LOAD_FACTOR;
    public static final double DEFAULT_SMALL_TABLE_LOAD_FACTOR = UuidObjectHashtable.DEFAULT_SMALL_TABLE_LOAD_FACTOR;
    public static final int DEFAULT_SMALL_TABLE_CAPACITY = UuidObjectHashtable.DEFAULT_SMALL_TABLE_CAPACITY;
    public static final int DEFAULT_PAGE_SIZE = 32;

    private final UnaryOperator<V> copier;
    /** null in GC mode; non-null in explicit pool mode */
    private final Consumer<? super V> releaser;
    private final ToLongFunction<? super V> stateHash;
    private final LoadFactors loadFactors;
    private final int maxCapacity;
    private final double maxLoad;
    private final int pageSize;
    private final int pageShift;
    private final int pageMask;

    /** slot s: hi at 2s, lo at 2s + 1; both 0 in a free slot */
    private long[] keys;
    /** value of slot s at s; null in a free slot */
    private Object[] values;
    /** epoch at which page p was prepared for writes in the current array generation */
    private long[] pageEpoch;
    /** bit (slot & pageMask) is 1 iff pageEpoch[p] > newestOpen and the value appeared after newestOpen */
    private long[] pageOwn;
    private int mask;
    /** keys in the array (excluding nil UUID) */
    private long occupied;
    private long upsizeThreshold;

    /** value of the nil UUID (0, 0), kept outside the array; null if absent */
    private Object nilKeyValue;
    /** epoch at which nilKeyValue was placed/copied; > newestOpen iff no open snapshot can see it */
    private long nilKeyEpoch;

    /** id that the next snapshot gets; strictly monotonic, >= 1 once any snapshot has been taken */
    private long epoch;

    /** id of the newest non-ended snapshot in allOpen, or -1 if no snapshot is open */
    private long newestOpen = -1L;

    /** newest snapshot's page node on the current (keys, values) arrays; null if no open snapshot sees them */
    private PageNode newestNode;

    /** tracked snapshots across all generations in strictly increasing id order (ended ends trimmed) */
    private final ArrayDeque<Tracked> allOpen = new ArrayDeque<>();
    /** tracked snapshots pointing at the current (keys, values) arrays in strictly increasing id order */
    private final ArrayDeque<Tracked> currentGenOpen = new ArrayDeque<>();

    /** non-null only in explicit pool mode (when releaser != null) */
    private final RetiredQueue retired;

    /** Creates a GC-mode table with the default initial capacity. */
    public UuidObjectSnapshotHashtable(UnaryOperator<V> copier) {
        this(DEFAULT_ARRAY_SIZE, copier);
    }

    /** Creates a GC-mode table pre-sized for {@code expectedSize} entries. */
    public UuidObjectSnapshotHashtable(int expectedSize, UnaryOperator<V> copier) {
        this(builder(copier).expectedSize(expectedSize));
    }

    /** Creates a pool-mode table with the default initial capacity. */
    public UuidObjectSnapshotHashtable(SnapshotValues<V> values) {
        this(DEFAULT_ARRAY_SIZE, values);
    }

    /** Creates a pool-mode table pre-sized for {@code expectedSize} entries. */
    public UuidObjectSnapshotHashtable(int expectedSize, SnapshotValues<V> values) {
        this(builder(values).expectedSize(expectedSize));
    }

    private UuidObjectSnapshotHashtable(Builder<V> builder) {
        this.copier = builder.copier;
        this.releaser = builder.releaser;
        this.stateHash = builder.stateHash;
        this.loadFactors = new LoadFactors(builder.smallTableLoadFactor, DEFAULT_SMALL_TABLE_LOAD_FACTOR,
                builder.smallTableCapacity, builder.loadFactor);
        final int capacity = loadFactors.capacityFor(builder.expectedSize, builder.maxCapacity, builder.maxLoad);
        this.maxCapacity = builder.fixedCapacity ? capacity : builder.maxCapacity;
        this.maxLoad = loadFactors.checkMaxLoad(builder.maxLoad, maxCapacity);
        this.pageSize = builder.pageSize;
        this.pageShift = Integer.numberOfTrailingZeros(pageSize);
        this.pageMask = pageSize - 1;
        this.retired = releaser != null ? new RetiredQueue() : null;

        final int pageCount = pageCountFor(capacity);
        this.keys = new long[capacity << 1];
        this.values = new Object[capacity];
        this.pageEpoch = new long[pageCount];
        this.pageOwn = new long[pageCount];
        this.mask = capacity - 1;
        this.upsizeThreshold = loadFactors.threshold(capacity);
    }

    /**
     * Builder for a GC-mode table (no retired queue). Call {@link Builder#releaser(Consumer)} to enable pool mode.
     */
    public static <V> Builder<V> builder(UnaryOperator<V> copier) {
        return new Builder<>(Objects.requireNonNull(copier, "copier"), null);
    }

    /**
     * Builder for a pool-mode table backed by {@link SnapshotValues#copy} and {@link SnapshotValues#release}.
     */
    public static <V> Builder<V> builder(SnapshotValues<V> values) {
        Objects.requireNonNull(values, "values");
        return new Builder<>(values::copy, values::release);
    }

    /**
     * Parameters of a {@link UuidObjectSnapshotHashtable}.
     *
     * @param <V> the mutable value type
     */
    public static final class Builder<V> {

        private final UnaryOperator<V> copier;
        private Consumer<? super V> releaser;
        private int expectedSize = DEFAULT_ARRAY_SIZE;
        private int maxCapacity = HashingUtils.MAX_CAPACITY;
        private boolean fixedCapacity;
        private double maxLoad = HashingUtils.DEFAULT_MAX_LOAD;
        private double loadFactor = DEFAULT_LOAD_FACTOR;
        private double smallTableLoadFactor = Double.NaN;
        private int smallTableCapacity = DEFAULT_SMALL_TABLE_CAPACITY;
        private int pageSize = DEFAULT_PAGE_SIZE;
        private ToLongFunction<? super V> stateHash;

        private Builder(UnaryOperator<V> copier, Consumer<? super V> releaser) {
            this.copier = copier;
            this.releaser = releaser;
        }

        /**
         * Enables explicit pool mode: replaced, deleted, and cleared values are queued until no open snapshot can see
         * them and then passed to {@code releaser} via {@link UuidObjectSnapshotHashtable#reclaim(int)} (or
         * immediately when no open snapshot sees them).
         */
        public Builder<V> releaser(Consumer<? super V> releaser) {
            this.releaser = Objects.requireNonNull(releaser, "releaser");
            return this;
        }

        public Builder<V> loadFactor(double loadFactor) {
            this.loadFactor = LoadFactors.check(loadFactor, "load factor");
            return this;
        }

        public Builder<V> smallTableLoadFactor(double loadFactor) {
            this.smallTableLoadFactor = LoadFactors.check(loadFactor, "small table load factor");
            return this;
        }

        public Builder<V> smallTableCapacity(int capacity) {
            this.smallTableCapacity = LoadFactors.checkSmallTableCapacity(capacity);
            return this;
        }

        public Builder<V> expectedSize(int expectedSize) {
            this.expectedSize = expectedSize;
            return this;
        }

        public Builder<V> maxCapacity(int maxCapacity) {
            this.maxCapacity = HashingUtils.checkMaxCapacity(maxCapacity);
            return this;
        }

        public Builder<V> fixedCapacity() {
            this.fixedCapacity = true;
            return this;
        }

        public Builder<V> maxLoad(double maxLoad) {
            this.maxLoad = maxLoad;
            return this;
        }

        /**
         * Slots per copy-on-write page: 16, 32, or 64 (default {@value #DEFAULT_PAGE_SIZE}). Smaller pages copy less
         * per first write and make each snapshot's page directory proportionally larger.
         */
        public Builder<V> pageSize(int pageSize) {
            if (pageSize != 16 && pageSize != 32 && pageSize != 64) {
                throw new IllegalArgumentException("page size must be 16, 32, or 64: " + pageSize);
            }
            this.pageSize = pageSize;
            return this;
        }

        /**
         * Enables verification mode (for tests): each {@link #snapshot(long)} computes the hash of every value and
         * snapshot reads verify it, throwing {@link IllegalStateException} with the offending key if a value was
         * mutated without calling {@link #edit} (or mutated via a stale reference after a subsequent snapshot).
         */
        public Builder<V> verifyWith(ToLongFunction<? super V> stateHash) {
            this.stateHash = Objects.requireNonNull(stateHash, "stateHash");
            return this;
        }

        public UuidObjectSnapshotHashtable<V> build() {
            return new UuidObjectSnapshotHashtable<>(this);
        }
    }

    private int pageCountFor(int capacity) {
        return Math.max(1, capacity >>> pageShift);
    }

    private static boolean isNil(long hi, long lo) {
        return (hi | lo) == 0L;
    }

    private static int probe(long hi, long lo, long[] keys, int mask) {
        int slot = HashingUtils.hash(hi, lo) & mask;
        int steps = 0;
        while (true) {
            final int pos = slot << 1;
            final long h = keys[pos];
            final long l = keys[pos + 1];
            if (((h ^ hi) | (l ^ lo)) == 0L || (h | l) == 0L) {
                return slot;
            }
            slot = (slot + 1) & mask;
            if (++steps > mask) {
                throw new IllegalStateException("probe: no free slot for key=" + new UUID(hi, lo)
                        + " capacity=" + (mask + 1));
            }
        }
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
     * Captures an immutable point-in-time snapshot with the caller's sequence label. Never refuses and never waits;
     * multiple snapshots may be open simultaneously. Any writable reference obtained earlier from {@link #edit}
     * becomes read-only after this call: call {@link #edit} again before mutating.
     */
    @SuppressWarnings("unchecked")
    public Snapshot<V> snapshot(long sequence) {
        forgetEnded();
        final int capacity = values.length;
        final PageNode node = new PageNode(pageCountFor(capacity));

        long nilHash = 0L;
        long[] expectedHashes = null;
        if (stateHash != null) {
            if (nilKeyValue != null) {
                nilHash = stateHash.applyAsLong((V) nilKeyValue);
            }
            expectedHashes = new long[capacity];
            for (int s = 0; s < capacity; s++) {
                final Object v = values[s];
                if (v != null) {
                    expectedHashes[s] = stateHash.applyAsLong((V) v);
                }
            }
        }

        final Lifetime lifetime = new Lifetime();
        final long id = epoch;
        final Snapshot<V> snapshot = new Snapshot<>(
                keys, values, mask, pageShift, pageMask,
                nilKeyValue, size(), sequence, node, lifetime,
                stateHash, nilHash, expectedHashes);
        final Tracked tracked = new Tracked(snapshot, id, lifetime, node);

        // Publish after all allocations succeed so OOM leaves state unchanged
        if (newestNode != null) {
            newestNode.next = node;
        }
        newestNode = node;
        allOpen.addLast(tracked);
        currentGenOpen.addLast(tracked);
        newestOpen = id;
        epoch = id + 1;
        return snapshot;
    }

    /**
     * Releases up to {@code max} retired objects that no open snapshot can see any more. Returns the number of objects
     * released. Always returns {@code 0} in GC mode (when no releaser is configured).
     */
    @SuppressWarnings("unchecked")
    public int reclaim(int max) {
        if (max < 0) {
            throw new IllegalArgumentException("max must not be negative: " + max);
        }
        if (max == 0 || retired == null || retired.isEmpty()) {
            return 0;
        }
        forgetEnded();
        final long oldestOpen = allOpen.isEmpty() ? Long.MAX_VALUE : allOpen.peekFirst().id;
        int released = 0;
        while (released < max && !retired.isEmpty() && retired.peekLastSeenBy() < oldestOpen) {
            final V value = (V) retired.pollFirst();
            releaser.accept(value);
            released++;
        }
        return released;
    }

    /**
     * Releases all retired objects that no open snapshot can see any more.
     */
    public int reclaim() {
        return reclaim(Integer.MAX_VALUE);
    }

    /**
     * @return number of retired values waiting for open snapshots to end (or for {@link #reclaim(int)}); always
     * {@code 0} in GC mode
     */
    public int retiredCount() {
        return retired == null ? 0 : retired.size();
    }

    /**
     * @return number of snapshots currently open (not yet closed or garbage-collected)
     */
    public int openSnapshots() {
        forgetEnded();
        int count = 0;
        for (Tracked t : allOpen) {
            if (!t.ended()) {
                count++;
            }
        }
        return count;
    }

    private boolean hasOpenSnapshots() {
        if (allOpen.isEmpty()) {
            return false;
        }
        forgetEnded();
        return !allOpen.isEmpty();
    }

    private void forgetEnded() {
        boolean endedAny = false;
        while (!allOpen.isEmpty() && allOpen.peekFirst().ended()) {
            allOpen.pollFirst();
            endedAny = true;
        }
        while (!allOpen.isEmpty() && allOpen.peekLast().ended()) {
            allOpen.pollLast();
            endedAny = true;
        }
        newestOpen = allOpen.isEmpty() ? -1L : allOpen.peekLast().id;

        boolean droppedCurrentGen = false;
        while (!currentGenOpen.isEmpty() && currentGenOpen.peekFirst().ended()) {
            final Tracked popped = currentGenOpen.pollFirst();
            popped.node.next = null; // break transitive PageNode chain so dead snapshots cannot pin later pages
            droppedCurrentGen = true;
        }
        if (droppedCurrentGen && currentGenOpen.isEmpty() && newestNode != null) {
            newestNode = null;
        }
        if (endedAny || droppedCurrentGen) {
            // Pairs with reader's acquireFence() + closed check before any subsequent unsaved write or object reuse
            VarHandle.releaseFence();
        }
    }

    /* ------------------------- Page-COW & ownership helpers ------------------------- */

    private boolean isOwned(int slot) {
        final int p = slot >>> pageShift;
        return pageEpoch[p] > newestOpen && (pageOwn[p] & (1L << (slot & pageMask))) != 0L;
    }

    private boolean isNilOwned() {
        return nilKeyEpoch > newestOpen;
    }

    private void markOwned(int slot) {
        pageOwn[slot >>> pageShift] |= 1L << (slot & pageMask);
    }

    /**
     * Ensures page {@code page} is safe to mutate: if any open snapshot has {@code id >= pageEpoch[page]} (so the page
     * has not yet been saved since the newest open snapshot), copies and publishes its image before clearing its own
     * bits.
     */
    private void preparePageForWrite(int page) {
        if (pageEpoch[page] > newestOpen) {
            return;
        }
        if (newestNode != null) {
            newestNode.publish(page, copyPage(page));
            VarHandle.releaseFence();
        }
        pageEpoch[page] = epoch;
        pageOwn[page] = 0L;
    }

    private PageImage copyPage(int page) {
        final int startSlot = page << pageShift;
        final int len = Math.min(pageSize, values.length - startSlot);
        final long[] pageKeys = new long[len << 1];
        final Object[] pageValues = new Object[len];
        System.arraycopy(keys, startSlot << 1, pageKeys, 0, len << 1);
        System.arraycopy(values, startSlot, pageValues, 0, len);
        return new PageImage(pageKeys, pageValues);
    }

    private V copyValue(V original) {
        final V copy = Objects.requireNonNull(copier.apply(original), "copy returned null");
        if (copy == original) {
            throw new IllegalStateException("copier returned the same instance");
        }
        return copy;
    }

    @SuppressWarnings("unchecked")
    private void releaseNow(Object value) {
        if (releaser != null) {
            releaser.accept((V) value);
        }
    }

    private void ensureRetiredRoom(int count) {
        if (retired != null) {
            retired.ensureRoom(count);
        }
    }

    private void retirePrepared(Object value, long lastSeenBy) {
        if (retired != null) {
            retired.addPrepared(value, lastSeenBy);
        }
    }

    /* ------------------------- Read operations ------------------------- */

    /**
     * Returns the value for the key, or {@code null} if absent. <b>Read-only</b>: never mutate the returned object
     * (not even before calling {@link #set} with the same reference); call {@link #edit} before modifying it.
     */
    @SuppressWarnings("unchecked")
    public V get(long mostSigBits, long leastSigBits) {
        if (isNil(mostSigBits, leastSigBits)) {
            return (V) nilKeyValue;
        }
        return (V) values[probe(mostSigBits, leastSigBits, keys, mask)];
    }

    public V get(UUID key) {
        return get(key.getMostSignificantBits(), key.getLeastSignificantBits());
    }

    public V getOrDefault(long mostSigBits, long leastSigBits, V defaultValue) {
        final V value = get(mostSigBits, leastSigBits);
        return value != null ? value : defaultValue;
    }

    public V getOrDefault(UUID key, V defaultValue) {
        return getOrDefault(key.getMostSignificantBits(), key.getLeastSignificantBits(), defaultValue);
    }

    public boolean containsKey(long mostSigBits, long leastSigBits) {
        if (isNil(mostSigBits, leastSigBits)) {
            return nilKeyValue != null;
        }
        final int pos = probe(mostSigBits, leastSigBits, keys, mask) << 1;
        return (keys[pos] | keys[pos + 1]) != 0L;
    }

    public boolean containsKey(UUID key) {
        return containsKey(key.getMostSignificantBits(), key.getLeastSignificantBits());
    }

    /* ------------------------- Write operations ------------------------- */

    /**
     * Returns a writable instance for the key, or {@code null} if absent. If any open snapshot can see the current
     * instance, replaces it with a copy via the copier and returns the copy (at most once per key per snapshot).
     * <p>
     * The returned instance may be mutated <b>only until the next {@link #snapshot()}</b>; after a snapshot is taken,
     * call {@code edit} again before mutating.
     */
    @SuppressWarnings("unchecked")
    public V edit(long mostSigBits, long leastSigBits) {
        if (isNil(mostSigBits, leastSigBits)) {
            final Object v = nilKeyValue;
            if (v == null || !hasOpenSnapshots() || isNilOwned()) {
                return (V) v;
            }
            ensureRetiredRoom(1);
            final V copy = copyValue((V) v);
            nilKeyValue = copy;
            nilKeyEpoch = epoch;
            retirePrepared(v, newestOpen);
            return copy;
        }
        final int slot = probe(mostSigBits, leastSigBits, keys, mask);
        final Object v = values[slot];
        if (v == null || !hasOpenSnapshots() || isOwned(slot)) {
            return (V) v;
        }
        // Prepare page and retired queue before invoking copier so OOM leaves copier uncalled and table untouched
        ensureRetiredRoom(1);
        preparePageForWrite(slot >>> pageShift);
        final V copy = copyValue((V) v);
        values[slot] = copy;
        markOwned(slot);
        retirePrepared(v, newestOpen);
        return copy;
    }

    public V edit(UUID key) {
        return edit(key.getMostSignificantBits(), key.getLeastSignificantBits());
    }

    /**
     * Returns a writable instance for the key; if absent, creates one via {@code creator}, installs it in the table
     * (unless {@code creator} returns {@code null}), and returns it. Valid for mutation only until the next
     * {@link #snapshot()}.
     */
    public V editOrCreate(long mostSigBits, long leastSigBits, UuidFunction<? extends V> creator) {
        Objects.requireNonNull(creator, "creator");
        final V existing = edit(mostSigBits, leastSigBits);
        if (existing != null) {
            return existing;
        }
        final V created = creator.apply(mostSigBits, leastSigBits);
        if (created != null) {
            set(mostSigBits, leastSigBits, created);
        }
        return created;
    }

    public V editOrCreate(UUID key, Function<? super UUID, ? extends V> creator) {
        Objects.requireNonNull(creator, "creator");
        final long hi = key.getMostSignificantBits();
        final long lo = key.getLeastSignificantBits();
        final V existing = edit(hi, lo);
        if (existing != null) {
            return existing;
        }
        final V created = creator.apply(key);
        if (created != null) {
            set(hi, lo, created);
        }
        return created;
    }

    /**
     * Inserts {@code value} only if the key is absent, taking ownership of it and returning {@code null}. If the key
     * is already present, leaves the table unchanged (ownership of {@code value} stays with the caller) and returns
     * the existing value as a <b>read-only</b> reference (do not mutate it; call {@link #edit} to modify).
     *
     * @return the existing read-only value if present, or {@code null} if inserted
     * @throws NullPointerException  if {@code value} is {@code null}
     * @throws IllegalStateException if inserting a new key would exceed maximum capacity at {@code maxLoad}
     */
    @SuppressWarnings("unchecked")
    public V putIfAbsent(long mostSigBits, long leastSigBits, V value) {
        Objects.requireNonNull(value, "value");
        if (isNil(mostSigBits, leastSigBits)) {
            if (nilKeyValue != null) {
                return (V) nilKeyValue;
            }
            if (hasOpenSnapshots()) {
                nilKeyEpoch = epoch;
            }
            nilKeyValue = value;
            return null;
        }

        int slot = probe(mostSigBits, leastSigBits, keys, mask);
        final Object prev = values[slot];
        if (prev != null) {
            return (V) prev;
        }
        insertNewAt(slot, mostSigBits, leastSigBits, value);
        return null;
    }

    public V putIfAbsent(UUID key, V value) {
        return putIfAbsent(key.getMostSignificantBits(), key.getLeastSignificantBits(), value);
    }

    /**
     * Installs {@code value} under the key, taking ownership of it and disposing of any displaced value. Setting the
     * exact same instance already stored under the key is a no-op (do not mutate an object obtained via {@link #get}
     * and pass it back here; call {@link #edit} before mutating).
     *
     * @throws NullPointerException  if {@code value} is {@code null}
     * @throws IllegalStateException if inserting a new key would exceed maximum capacity at {@code maxLoad}
     */
    public void set(long mostSigBits, long leastSigBits, V value) {
        Objects.requireNonNull(value, "value");
        if (isNil(mostSigBits, leastSigBits)) {
            final Object prev = nilKeyValue;
            if (prev == value) {
                return;
            }
            if (!hasOpenSnapshots()) {
                nilKeyValue = value;
                if (prev != null) {
                    releaseNow(prev);
                }
                return;
            }
            final boolean prevShared = prev != null && !isNilOwned();
            if (prevShared) {
                ensureRetiredRoom(1);
            }
            nilKeyValue = value;
            nilKeyEpoch = epoch;
            if (prev != null) {
                if (prevShared) {
                    retirePrepared(prev, newestOpen);
                } else {
                    releaseNow(prev);
                }
            }
            return;
        }

        final int slot = probe(mostSigBits, leastSigBits, keys, mask);
        final Object prev = values[slot];
        if (prev == value) {
            return;
        }
        if (prev != null) {
            if (!hasOpenSnapshots()) {
                values[slot] = value;
                releaseNow(prev);
                return;
            }
            final boolean wasOwned = isOwned(slot);
            if (!wasOwned) {
                ensureRetiredRoom(1);
            }
            preparePageForWrite(slot >>> pageShift);
            values[slot] = value;
            markOwned(slot);
            if (wasOwned) {
                releaseNow(prev);
            } else {
                retirePrepared(prev, newestOpen);
            }
            return;
        }

        insertNewAt(slot, mostSigBits, leastSigBits, value);
    }

    public void set(UUID key, V value) {
        set(key.getMostSignificantBits(), key.getLeastSignificantBits(), value);
    }

    private void insertNewAt(int slot, long hi, long lo, V value) {
        if (occupied + 1 >= upsizeThreshold) {
            if (makeRoomForOneMore()) {
                slot = probe(hi, lo, keys, mask);
            }
        }
        if (hasOpenSnapshots()) {
            preparePageForWrite(slot >>> pageShift);
            keys[slot << 1] = hi;
            keys[(slot << 1) + 1] = lo;
            values[slot] = value;
            occupied++;
            markOwned(slot);
        } else {
            keys[slot << 1] = hi;
            keys[(slot << 1) + 1] = lo;
            values[slot] = value;
            occupied++;
        }
    }

    /**
     * Fast removal: deletes the key without copying its value and disposes of the value when safe.
     *
     * @return {@code true} if the key was present
     */
    public boolean delete(long mostSigBits, long leastSigBits) {
        if (isNil(mostSigBits, leastSigBits)) {
            final Object prev = nilKeyValue;
            if (prev == null) {
                return false;
            }
            if (!hasOpenSnapshots()) {
                nilKeyValue = null;
                releaseNow(prev);
                return true;
            }
            final boolean wasOwned = isNilOwned();
            if (!wasOwned) {
                ensureRetiredRoom(1);
            }
            nilKeyValue = null;
            nilKeyEpoch = 0L;
            if (wasOwned) {
                releaseNow(prev);
            } else {
                retirePrepared(prev, newestOpen);
            }
            return true;
        }

        final int slot = probe(mostSigBits, leastSigBits, keys, mask);
        final Object prev = values[slot];
        if (prev == null) {
            return false;
        }
        if (!hasOpenSnapshots()) {
            deleteAtPlain(slot);
            occupied--;
            releaseNow(prev);
            return true;
        }
        final boolean wasOwned = isOwned(slot);
        if (!wasOwned) {
            ensureRetiredRoom(1);
        }
        prepareClusterPagesForDelete(slot);
        deleteAtWithOwn(slot);
        occupied--;
        if (wasOwned) {
            releaseNow(prev);
        } else {
            retirePrepared(prev, newestOpen);
        }
        return true;
    }

    public boolean delete(UUID key) {
        return delete(key.getMostSignificantBits(), key.getLeastSignificantBits());
    }

    /**
     * Slow removal: removes the key and transfers a writable value to the caller. If an open snapshot can see the
     * stored instance, makes a copy for the caller and retires the original; otherwise transfers the stored instance
     * directly without copying or releasing it.
     *
     * @return the removed value (or detached copy), or {@code null} if absent
     */
    @SuppressWarnings("unchecked")
    public V remove(long mostSigBits, long leastSigBits) {
        if (isNil(mostSigBits, leastSigBits)) {
            final Object prev = nilKeyValue;
            if (prev == null) {
                return null;
            }
            if (!hasOpenSnapshots() || isNilOwned()) {
                nilKeyValue = null;
                nilKeyEpoch = 0L;
                return (V) prev;
            }
            ensureRetiredRoom(1);
            final V copy = copyValue((V) prev);
            nilKeyValue = null;
            nilKeyEpoch = 0L;
            retirePrepared(prev, newestOpen);
            return copy;
        }

        final int slot = probe(mostSigBits, leastSigBits, keys, mask);
        final Object prev = values[slot];
        if (prev == null) {
            return null;
        }
        if (!hasOpenSnapshots()) {
            deleteAtPlain(slot);
            occupied--;
            return (V) prev;
        }
        final boolean wasOwned = isOwned(slot);
        if (wasOwned) {
            prepareClusterPagesForDelete(slot);
            deleteAtWithOwn(slot);
            occupied--;
            return (V) prev;
        }
        // Snapshot may see prev: prepare pages + retired queue + copy BEFORE unlinking so failure changes nothing
        ensureRetiredRoom(1);
        prepareClusterPagesForDelete(slot);
        final V copy = copyValue((V) prev);
        deleteAtWithOwn(slot);
        occupied--;
        retirePrepared(prev, newestOpen);
        return copy;
    }

    public V remove(UUID key) {
        return remove(key.getMostSignificantBits(), key.getLeastSignificantBits());
    }

    /* ------------------------- Deletion & growth internals ------------------------- */

    private void deleteAtPlain(int slot) {
        final long[] keys = this.keys;
        final Object[] values = this.values;
        final int mask = this.mask;
        int gap = slot;
        int pos = slot;
        for (int i = 0; ; i++) {
            pos = (pos + 1) & mask;
            final long hi = keys[pos << 1];
            final long lo = keys[(pos << 1) + 1];
            if ((hi | lo) == 0L) {
                break;
            }
            if (LinearProbing.canFillGap(gap, HashingUtils.hash(hi, lo) & mask, pos, mask)) {
                keys[gap << 1] = hi;
                keys[(gap << 1) + 1] = lo;
                values[gap] = values[pos];
                gap = pos;
            }
            if (i > mask) {
                throw new IllegalStateException("deleteAt: no free slot, slot=" + slot + " capacity=" + (mask + 1));
            }
        }
        keys[gap << 1] = 0L;
        keys[(gap << 1) + 1] = 0L;
        values[gap] = null;
    }

    private void prepareClusterPagesForDelete(int slot) {
        final long[] keys = this.keys;
        final int mask = this.mask;
        int pos = slot;
        int lastPage = -1;
        for (int i = 0; ; i++) {
            final int page = pos >>> pageShift;
            if (page != lastPage) {
                preparePageForWrite(page);
                lastPage = page;
            }
            pos = (pos + 1) & mask;
            if ((keys[pos << 1] | keys[(pos << 1) + 1]) == 0L) {
                return;
            }
            if (i > mask) {
                throw new IllegalStateException("deleteAt: no free slot, slot=" + slot + " capacity=" + (mask + 1));
            }
        }
    }

    private void deleteAtWithOwn(int slot) {
        final long[] keys = this.keys;
        final Object[] values = this.values;
        final long[] pageOwn = this.pageOwn;
        final int mask = this.mask;
        final int pageShift = this.pageShift;
        final int pageMask = this.pageMask;
        int gap = slot;
        int pos = slot;
        for (int i = 0; ; i++) {
            pos = (pos + 1) & mask;
            final long hi = keys[pos << 1];
            final long lo = keys[(pos << 1) + 1];
            if ((hi | lo) == 0L) {
                break;
            }
            if (LinearProbing.canFillGap(gap, HashingUtils.hash(hi, lo) & mask, pos, mask)) {
                keys[gap << 1] = hi;
                keys[(gap << 1) + 1] = lo;
                values[gap] = values[pos];
                final int posPage = pos >>> pageShift;
                final int gapPage = gap >>> pageShift;
                final long gapBit = 1L << (gap & pageMask);
                if ((pageOwn[posPage] & (1L << (pos & pageMask))) != 0L) {
                    pageOwn[gapPage] |= gapBit;
                } else {
                    pageOwn[gapPage] &= ~gapBit;
                }
                gap = pos;
            }
            if (i > mask) {
                throw new IllegalStateException("deleteAt: no free slot, slot=" + slot + " capacity=" + (mask + 1));
            }
        }
        keys[gap << 1] = 0L;
        keys[(gap << 1) + 1] = 0L;
        values[gap] = null;
        pageOwn[gap >>> pageShift] &= ~(1L << (gap & pageMask));
    }

    private boolean makeRoomForOneMore() {
        if (mask + 1 >= maxCapacity) {
            final long limit = HashingUtils.maxEntries(mask + 1, maxLoad);
            if (occupied + 1 <= limit) {
                upsizeThreshold = limit + 1;
                return false;
            }
            throw new IllegalStateException("table is full: " + occupied + " keys in the array at the maximum"
                    + " capacity of " + (mask + 1) + " slots");
        }
        rehash((mask + 1) << 1);
        return true;
    }

    private void rehash(int newCapacity) {
        final boolean snapshotsOpen = hasOpenSnapshots();
        final long newestOpenAtRehash = this.newestOpen;
        final long[] oldKeys = this.keys;
        final Object[] oldValues = this.values;
        final long[] oldPageEpoch = this.pageEpoch;
        final long[] oldPageOwn = this.pageOwn;

        final long[] newKeys = new long[newCapacity << 1];
        final Object[] newValues = new Object[newCapacity];
        final int newPageCount = pageCountFor(newCapacity);
        final long[] newPageEpoch = new long[newPageCount];
        final long[] newPageOwn = new long[newPageCount];
        final int newMask = newCapacity - 1;

        for (int s = 0; s < oldValues.length; s++) {
            final long hi = oldKeys[s << 1];
            final long lo = oldKeys[(s << 1) + 1];
            if ((hi | lo) != 0L) {
                final int dst = probe(hi, lo, newKeys, newMask);
                newKeys[dst << 1] = hi;
                newKeys[(dst << 1) + 1] = lo;
                newValues[dst] = oldValues[s];
                if (snapshotsOpen) {
                    final int oldPage = s >>> pageShift;
                    if (oldPageEpoch[oldPage] > newestOpenAtRehash
                            && (oldPageOwn[oldPage] & (1L << (s & pageMask))) != 0L) {
                        final int newPage = dst >>> pageShift;
                        newPageEpoch[newPage] = epoch;
                        newPageOwn[newPage] |= 1L << (dst & pageMask);
                    }
                }
            }
        }
        this.keys = newKeys;
        this.values = newValues;
        this.pageEpoch = newPageEpoch;
        this.pageOwn = newPageOwn;
        this.mask = newMask;
        this.upsizeThreshold = loadFactors.threshold(newCapacity);
        this.currentGenOpen.clear();
        this.newestNode = null;
    }

    /* ------------------------- Bulk, capacity & iteration ------------------------- */

    public int capacity() {
        return mask + 1;
    }

    public int pageSize() {
        return pageSize;
    }

    public void ensureCapacity(int expectedSize) {
        final int capacity = loadFactors.capacityFor(HashingUtils.keysInArray(expectedSize, nilKeyValue != null),
                maxCapacity, maxLoad);
        if (capacity > mask + 1) {
            rehash(capacity);
        }
    }

    /**
     * Removes all entries, keeping the current capacity. Never copies values. Open snapshots continue to see all
     * pre-clear entries. Finishes clearing the table completely before invoking any {@code releaser}, so an exception
     * from the releaser leaves the table empty and consistent.
     */
    @SuppressWarnings("unchecked")
    public void clear() {
        if (!hasOpenSnapshots()) {
            final int total = (int) size();
            if (total == 0) {
                return;
            }
            Object[] toRelease = null;
            if (releaser != null) {
                // Allocate staging array BEFORE clearing so OOM leaves table intact
                toRelease = new Object[total];
                int idx = 0;
                if (nilKeyValue != null) {
                    toRelease[idx++] = nilKeyValue;
                }
                for (int s = 0; s < values.length; s++) {
                    final Object v = values[s];
                    if (v != null) {
                        toRelease[idx++] = v;
                    }
                }
            }
            Arrays.fill(keys, 0L);
            Arrays.fill(values, null);
            nilKeyValue = null;
            nilKeyEpoch = 0L;
            occupied = 0;
            if (toRelease != null) {
                for (Object v : toRelease) {
                    releaser.accept((V) v);
                }
            }
            return;
        }

        // Open snapshots exist: pre-allocate arrays, staging buffer, and retired room BEFORE mutating
        final int capacity = values.length;
        final int pageCount = pageEpoch.length;
        final boolean swapArrays = newestNode != null;
        final long lastSeenBy = this.newestOpen;

        final long[] newKeys = swapArrays ? new long[capacity << 1] : null;
        final Object[] newValues = swapArrays ? new Object[capacity] : null;
        final long[] newPageEpoch = swapArrays ? new long[pageCount] : null;
        final long[] newPageOwn = swapArrays ? new long[pageCount] : null;

        Object[] toRelease = null;
        int immediateCount = 0;
        if (releaser != null) {
            int retireCount = 0;
            if (nilKeyValue != null) {
                if (isNilOwned()) {
                    immediateCount++;
                } else {
                    retireCount++;
                }
            }
            for (int s = 0; s < values.length; s++) {
                if (values[s] != null) {
                    if (isOwned(s)) {
                        immediateCount++;
                    } else {
                        retireCount++;
                    }
                }
            }
            if (retireCount > 0) {
                ensureRetiredRoom(retireCount);
            }
            if (immediateCount > 0) {
                toRelease = new Object[immediateCount];
            }
        }

        // All allocations succeeded; collect toRelease / enqueue retired BEFORE clearing arrays
        if (releaser != null) {
            int idx = 0;
            if (nilKeyValue != null) {
                if (isNilOwned()) {
                    toRelease[idx++] = nilKeyValue;
                } else {
                    retirePrepared(nilKeyValue, lastSeenBy);
                }
            }
            for (int s = 0; s < values.length; s++) {
                final Object v = values[s];
                if (v != null) {
                    if (isOwned(s)) {
                        toRelease[idx++] = v;
                    } else {
                        retirePrepared(v, lastSeenBy);
                    }
                }
            }
        }

        // Finish clearing the table completely before calling releaser
        if (swapArrays) {
            this.keys = newKeys;
            this.values = newValues;
            this.pageEpoch = newPageEpoch;
            this.pageOwn = newPageOwn;
            this.currentGenOpen.clear();
            this.newestNode = null;
        } else {
            Arrays.fill(this.keys, 0L);
            Arrays.fill(this.values, null);
            Arrays.fill(this.pageEpoch, 0L);
            Arrays.fill(this.pageOwn, 0L);
        }
        this.nilKeyValue = null;
        this.nilKeyEpoch = 0L;
        this.occupied = 0;

        if (toRelease != null) {
            for (Object v : toRelease) {
                releaser.accept((V) v);
            }
        }
    }

    public long size() {
        return nilKeyValue != null ? occupied + 1 : occupied;
    }

    public long seed() {
        return HashingUtils.SEED;
    }

    @SuppressWarnings("unchecked")
    public void forEach(UuidObjectConsumer<? super V> consumer) {
        if (nilKeyValue != null) {
            consumer.accept(0L, 0L, (V) nilKeyValue);
        }
        final long[] keys = this.keys;
        final Object[] values = this.values;
        for (int s = 0; s < values.length; s++) {
            final Object value = values[s];
            if (value != null) {
                consumer.accept(keys[s << 1], keys[(s << 1) + 1], (V) value);
            }
        }
    }

    public Stream<UUID> keysStream() {
        final long[] keys = this.keys;
        final Object[] values = this.values;
        final Stream<UUID> slots = IntStream.range(0, values.length)
                .filter(s -> values[s] != null)
                .mapToObj(s -> new UUID(keys[s << 1], keys[(s << 1) + 1]));
        return nilKeyValue != null ? Stream.concat(Stream.of(new UUID(0L, 0L)), slots) : slots;
    }

    @SuppressWarnings("unchecked")
    public Stream<V> valuesStream() {
        final Object[] values = this.values;
        final Stream<V> slots = IntStream.range(0, values.length)
                .filter(s -> values[s] != null)
                .mapToObj(s -> (V) values[s]);
        return nilKeyValue != null ? Stream.concat(Stream.of((V) nilKeyValue), slots) : slots;
    }

    @Override
    public String toString() {
        final StringBuilder sb = new StringBuilder("{");
        forEach((hi, lo, value) -> {
            if (sb.length() > 1) {
                sb.append(", ");
            }
            sb.append(new UUID(hi, lo)).append('=').append(value);
        });
        return sb.append('}').toString();
    }

    /* ------------------------- Test helpers & invariant check ------------------------- */

    void integrityCheck() {
        long found = 0;
        final boolean snapshotsOpen = hasOpenSnapshots();
        for (int s = 0; s < values.length; s++) {
            final long hi = keys[s << 1];
            final long lo = keys[(s << 1) + 1];
            final int p = s >>> pageShift;
            if (pageEpoch[p] > epoch) {
                throw new IllegalStateException("integrityCheck: pageEpoch[" + p + "]=" + pageEpoch[p]
                        + " > epoch=" + epoch);
            }
            if ((hi | lo) == 0L) {
                if (values[s] != null) {
                    throw new IllegalStateException("integrityCheck: free slot " + s + " holds a value");
                }
                if (snapshotsOpen && pageEpoch[p] > newestOpen && (pageOwn[p] & (1L << (s & pageMask))) != 0L) {
                    throw new IllegalStateException("integrityCheck: free slot " + s + " has own bit set");
                }
                continue;
            }
            if (values[s] == null) {
                throw new IllegalStateException("integrityCheck: slot " + s + " of key " + new UUID(hi, lo)
                        + " holds null");
            }
            found++;
            final int reachableAt = probe(hi, lo, keys, mask);
            if (reachableAt != s) {
                throw new IllegalStateException("integrityCheck: key=" + new UUID(hi, lo) + " stored at " + s
                        + " but probing from its home reaches " + reachableAt);
            }
        }
        if (found != occupied) {
            throw new IllegalStateException("integrityCheck: " + occupied + " keys counted in the array but "
                    + found + " found");
        }
        if (found > mask) {
            throw new IllegalStateException("integrityCheck: no free slot left, capacity=" + (mask + 1));
        }
        if (nilKeyEpoch > epoch) {
            throw new IllegalStateException("integrityCheck: nilKeyEpoch=" + nilKeyEpoch + " > epoch=" + epoch);
        }
        if (allOpen.isEmpty() && (!currentGenOpen.isEmpty() || newestNode != null || newestOpen != -1L)) {
            throw new IllegalStateException("integrityCheck: open tracking not cleared when no open snapshots");
        }
        if (currentGenOpen.isEmpty() && newestNode != null) {
            throw new IllegalStateException("integrityCheck: newestNode set with empty currentGenOpen");
        }
    }

    /* ------------------------- Snapshot & internal structures ------------------------- */

    private static final class PageImage {
        final long[] keys;
        final Object[] values;

        PageImage(long[] keys, Object[] values) {
            this.keys = keys;
            this.values = values;
        }
    }

    private static final class PageNode {
        private static final VarHandle IMAGES = MethodHandles.arrayElementVarHandle(PageImage[].class);

        final PageImage[] images;
        volatile PageNode next;

        PageNode(int pageCount) {
            this.images = new PageImage[pageCount];
        }

        void publish(int page, PageImage image) {
            IMAGES.setRelease(images, page, image);
        }

        PageImage get(int page) {
            return (PageImage) IMAGES.getAcquire(images, page);
        }

        PageImage find(int page) {
            for (PageNode n = this; n != null; n = n.next) {
                final PageImage img = n.get(page);
                if (img != null) {
                    return img;
                }
            }
            return null;
        }
    }

    private static final class Lifetime {
        volatile boolean closed;
    }

    private static final class Tracked extends WeakReference<Snapshot<?>> {
        final long id;
        final Lifetime lifetime;
        final PageNode node;

        Tracked(Snapshot<?> snapshot, long id, Lifetime lifetime, PageNode node) {
            super(snapshot);
            this.id = id;
            this.lifetime = lifetime;
            this.node = node;
        }

        boolean ended() {
            return lifetime.closed || refersTo(null);
        }
    }

    /**
     * Zero-wrapper FIFO ring buffer of retired values and the newest snapshot id that could still see each value.
     */
    private static final class RetiredQueue {
        private Object[] values = new Object[16];
        private long[] lastSeenBy = new long[16];
        private int head;
        private int tail;
        private int size;

        boolean isEmpty() {
            return size == 0;
        }

        int size() {
            return size;
        }

        long peekLastSeenBy() {
            return lastSeenBy[head];
        }

        void ensureRoom(int additional) {
            final long required = (long) size + additional;
            if (required <= values.length) {
                return;
            }
            int newCap = values.length;
            while (newCap < required) {
                newCap <<= 1;
                if (newCap < 0) {
                    throw new IllegalStateException("retired queue overflow");
                }
            }
            final Object[] newValues = new Object[newCap];
            final long[] newSeen = new long[newCap];
            final int mask = values.length - 1;
            for (int i = 0; i < size; i++) {
                final int idx = (head + i) & mask;
                newValues[i] = values[idx];
                newSeen[i] = lastSeenBy[idx];
            }
            this.values = newValues;
            this.lastSeenBy = newSeen;
            this.head = 0;
            this.tail = size;
        }

        void addPrepared(Object value, long seenBy) {
            values[tail] = value;
            lastSeenBy[tail] = seenBy;
            tail = (tail + 1) & (values.length - 1);
            size++;
        }

        Object pollFirst() {
            final Object value = values[head];
            values[head] = null;
            head = (head + 1) & (values.length - 1);
            size--;
            return value;
        }
    }

    /**
     * Immutable point-in-time view of a {@link UuidObjectSnapshotHashtable}. Once safely published, may be read
     * concurrently by any number of reader threads; call {@link #close()} once after all readers have finished.
     * <p>
     * {@link #close()} immediately releases this snapshot's references to table arrays and saved pages, so retaining a
     * reference to a closed snapshot does not retain heap memory.
     * <p>
     * A read overtaken by {@link #close()} throws {@link IllegalStateException}. In {@link #forEach}, what was handed
     * to the consumer is valid only if {@code forEach} returns normally.
     *
     * @param <V> the value type (treat returned values as read-only)
     */
    public static final class Snapshot<V> implements AutoCloseable {

        private long[] keys;
        private Object[] values;
        private final int mask;
        private final int pageSize;
        private final int pageShift;
        private final int pageMask;
        private Object nilKeyValue;
        private final long size;
        private final long sequence;
        private PageNode node;
        private final Lifetime lifetime;
        private final ToLongFunction<? super V> stateHash;
        private final long nilHash;
        private long[] expectedHashes;

        private Snapshot(long[] keys, Object[] values, int mask, int pageShift, int pageMask,
                         Object nilKeyValue, long size, long sequence, PageNode node, Lifetime lifetime,
                         ToLongFunction<? super V> stateHash, long nilHash, long[] expectedHashes) {
            this.keys = keys;
            this.values = values;
            this.mask = mask;
            this.pageSize = pageMask + 1;
            this.pageShift = pageShift;
            this.pageMask = pageMask;
            this.nilKeyValue = nilKeyValue;
            this.size = size;
            this.sequence = sequence;
            this.node = node;
            this.lifetime = lifetime;
            this.stateHash = stateHash;
            this.nilHash = nilHash;
            this.expectedHashes = expectedHashes;
        }

        public long sequence() {
            return sequence;
        }

        public long size() {
            return size;
        }

        public V get(long mostSigBits, long leastSigBits) {
            return findValue(mostSigBits, leastSigBits);
        }

        public V get(UUID key) {
            return findValue(key.getMostSignificantBits(), key.getLeastSignificantBits());
        }

        public V getOrDefault(long mostSigBits, long leastSigBits, V defaultValue) {
            final V value = findValue(mostSigBits, leastSigBits);
            return value != null ? value : defaultValue;
        }

        public V getOrDefault(UUID key, V defaultValue) {
            return getOrDefault(key.getMostSignificantBits(), key.getLeastSignificantBits(), defaultValue);
        }

        public boolean containsKey(long mostSigBits, long leastSigBits) {
            return findValue(mostSigBits, leastSigBits) != null;
        }

        public boolean containsKey(UUID key) {
            return containsKey(key.getMostSignificantBits(), key.getLeastSignificantBits());
        }

        @SuppressWarnings("unchecked")
        private V findValue(long hi, long lo) {
            checkOpen();
            try {
                final long[] keys = this.keys;
                final Object[] values = this.values;
                final PageNode node = this.node;
                final Object nilKeyValue = this.nilKeyValue;
                final long[] expectedHashes = this.expectedHashes;
                if (keys == null || values == null || node == null || (stateHash != null && expectedHashes == null)) {
                    checkStillOpen();
                    throw new IllegalStateException("snapshot " + sequence + " is closed");
                }
                if (isNil(hi, lo)) {
                    final V v = (V) nilKeyValue;
                    if (v != null) {
                        verifyHash(0L, 0L, -1, v, expectedHashes);
                    }
                    checkStillOpen();
                    return v;
                }
                int slot = HashingUtils.hash(hi, lo) & mask;
                int steps = 0;
                while (true) {
                    final int p = slot >>> pageShift;
                    final int offset = slot & pageMask;
                    long h;
                    long l;
                    Object v;
                    PageImage img = node.find(p);
                    if (img != null) {
                        h = img.keys[offset << 1];
                        l = img.keys[(offset << 1) + 1];
                        v = img.values[offset];
                    } else {
                        final int pos = slot << 1;
                        h = keys[pos];
                        l = keys[pos + 1];
                        v = values[slot];
                        checkStillOpen();
                        img = node.find(p);
                        if (img != null) {
                            h = img.keys[offset << 1];
                            l = img.keys[(offset << 1) + 1];
                            v = img.values[offset];
                        }
                    }
                    if (((h ^ hi) | (l ^ lo)) == 0L) {
                        final V result = (V) v;
                        verifyHash(hi, lo, slot, result, expectedHashes);
                        checkStillOpen();
                        return result;
                    }
                    if ((h | l) == 0L) {
                        checkStillOpen();
                        return null;
                    }
                    slot = (slot + 1) & mask;
                    if (++steps > mask) {
                        checkStillOpen();
                        throw new IllegalStateException("snapshot probe: no free slot for key=" + new UUID(hi, lo));
                    }
                }
            } finally {
                Reference.reachabilityFence(this);
            }
        }

        /**
         * Visits all entries as of the snapshot in deterministic slot order (the nil UUID first).
         *
         * @throws IllegalStateException if the snapshot is closed, closed during iteration, or (in verification mode)
         *                               a value was mutated after the snapshot without calling {@code edit}
         */
        @SuppressWarnings("unchecked")
        public void forEach(UuidObjectConsumer<? super V> consumer) {
            Objects.requireNonNull(consumer, "consumer");
            checkOpen();
            try {
                final long[] keys = this.keys;
                final Object[] values = this.values;
                final PageNode node = this.node;
                final Object nilKeyValue = this.nilKeyValue;
                final long[] expectedHashes = this.expectedHashes;
                if (keys == null || values == null || node == null || (stateHash != null && expectedHashes == null)) {
                    checkStillOpen();
                    throw new IllegalStateException("snapshot " + sequence + " is closed");
                }
                if (nilKeyValue != null) {
                    final V v = (V) nilKeyValue;
                    verifyHash(0L, 0L, -1, v, expectedHashes);
                    consumer.accept(0L, 0L, v);
                }
                final int capacity = values.length;
                final int scratchLen = Math.min(pageSize, capacity);
                final long[] scratchKeys = new long[scratchLen << 1];
                final Object[] scratchValues = new Object[scratchLen];
                final int pageCount = node.images.length;
                for (int p = 0; p < pageCount; p++) {
                    final int startSlot = p << pageShift;
                    final int len = Math.min(pageSize, capacity - startSlot);
                    PageImage img = node.find(p);
                    final long[] pKeys;
                    final Object[] pValues;
                    if (img != null) {
                        pKeys = img.keys;
                        pValues = img.values;
                    } else {
                        System.arraycopy(keys, startSlot << 1, scratchKeys, 0, len << 1);
                        System.arraycopy(values, startSlot, scratchValues, 0, len);
                        checkStillOpen();
                        img = node.find(p);
                        if (img != null) {
                            pKeys = img.keys;
                            pValues = img.values;
                        } else {
                            pKeys = scratchKeys;
                            pValues = scratchValues;
                        }
                    }
                    for (int i = 0; i < len; i++) {
                        final Object val = pValues[i];
                        if (val != null) {
                            final long hi = pKeys[i << 1];
                            final long lo = pKeys[(i << 1) + 1];
                            final V v = (V) val;
                            verifyHash(hi, lo, startSlot + i, v, expectedHashes);
                            consumer.accept(hi, lo, v);
                        }
                    }
                }
                checkStillOpen();
            } finally {
                Reference.reachabilityFence(this);
            }
        }

        private void verifyHash(long hi, long lo, int slot, V value, long[] expectedHashes) {
            if (stateHash == null) {
                return;
            }
            final long expected = slot < 0 ? nilHash : expectedHashes[slot];
            final long actual = stateHash.applyAsLong(value);
            if (actual != expected) {
                checkStillOpen();
                throw new IllegalStateException("snapshot " + sequence + ": value for key " + new UUID(hi, lo)
                        + " changed after snapshot (forgotten edit?): expected hash " + expected
                        + ", actual " + actual);
            }
        }

        /**
         * Marks this snapshot as closed and drops its references to table arrays and saved pages so retaining a
         * closed snapshot does not retain memory. Idempotent. Must be called once, after the last read of all reader
         * threads.
         */
        @Override
        public void close() {
            lifetime.closed = true;
            keys = null;
            values = null;
            nilKeyValue = null;
            node = null;
            expectedHashes = null;
        }

        public boolean isClosed() {
            return lifetime.closed;
        }

        /* for tests */
        boolean holdsInternalReferences() {
            return keys != null || values != null || nilKeyValue != null || node != null || expectedHashes != null;
        }

        private void checkOpen() {
            if (lifetime.closed) {
                throw new IllegalStateException("snapshot " + sequence + " is closed");
            }
        }

        private void checkStillOpen() {
            VarHandle.acquireFence();
            if (lifetime.closed) {
                throw new IllegalStateException("snapshot " + sequence + " was closed while it was being read");
            }
        }
    }
}
