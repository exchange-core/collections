package exchange.core2.collections.hashtable;

/**
 * Pool-backed value lifecycle for single-writer snapshot collections ({@code UuidObjectSnapshotHashtable},
 * {@link exchange.core2.collections.art.LongAdaptiveRadixTreeSnapshotMap}): copies a mutable value on first
 * modification after a snapshot and returns retired values to the pool once no open snapshot can see them any more.
 * <p>
 * Both methods are always called on the owner thread of the collection.
 * <p>
 * Pass a {@link SnapshotValues} implementation to the collection's {@code builder(SnapshotValues)} when values are
 * pooled (retired values are queued and released via {@code reclaim(int)}). When values are garbage-collected and do
 * not need {@link #release}, use {@code builder(UnaryOperator)} instead so no retired value queue is kept.
 *
 * @param <V> the mutable value type
 */
public interface SnapshotValues<V> {

    /**
     * Returns an independent copy of {@code value} that shares no mutable state read by snapshot readers. Must return
     * a non-null instance distinct from {@code value}. May update references held by the owner's own auxiliary
     * structures, but must not call back into the collection.
     */
    V copy(V value);

    /**
     * Returns a value to the pool once it is no longer reachable from the collection, any caller, or any open snapshot.
     */
    void release(V value);
}
