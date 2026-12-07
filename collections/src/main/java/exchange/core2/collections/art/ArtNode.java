/*
 * Copyright 2019-2020 Maksim Zheravin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package exchange.core2.collections.art;


import exchange.core2.collections.objpool.ObjectsPool;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * A node of the tree: ArtNode4 / 16 / 48 / 256, or an ArtLeaf in place of a child. An abstract class, not an
 * interface: a call on a node whose class the JIT can not predict (most of them - five classes meet at every
 * level) goes through the vtable, one indexed load, where an interface call searches the itable of the class.
 */
sealed abstract class ArtNode<V> permits ArtLeaf, ArtNode4, ArtNode16, ArtNode48, ArtNode256 {

    /**
     * Sentinel returned by {@link #findForEdit} when the key is present, but its value is still visible to an
     * open snapshot (or its node may be frozen) and requires the copy-on-write slow path.
     */
    static final Object NEEDS_COW = new Object();

    /**
     * Snapshot epoch at which this node was created or copied. Stays {@code 0} in plain
     * {@link LongAdaptiveRadixTreeMap}; in {@link LongAdaptiveRadixTreeSnapshotMap}, a node is owned by the writer iff
     * {@code epoch > newestOpen}.
     */
    int epoch;

    public abstract V getValue(long key, int level);

    /**
     * @param map receives the value the put replaced in {@code map.previousValue} (stays null for a new key)
     * @return the node that replaces this one (grown or branched), or null if this node stays
     */
    public abstract ArtNode<V> put(long key, int level, V value, LongAdaptiveRadixTreeMap<V> map);

    /**
     * @param map receives the removed value in {@code map.previousValue} (stays null if the key is absent)
     * @return the node that replaces this one (shrunk or collapsed), this node, or null if it became empty
     */
    public abstract ArtNode<V> remove(long key, int level, LongAdaptiveRadixTreeMap<V> map);

    public abstract V getCeilingValue(long key, int level);

    public abstract V getFloorValue(long key, int level);

    /**
     * For a node of the last level (its children are values): the value next to the key byte in this node.
     *
     * @param lower the closest one below, otherwise above
     * @return the value, or null if this node has none on that side
     */
    public abstract V valueNextTo(int idx, boolean lower);

    /** @return the lowest internal key of this subtree (the subtree is never empty) */
    public abstract long firstKey();

    /** @return the highest internal key of this subtree (the subtree is never empty) */
    public abstract long lastKey();

    /** hands out map keys (signed), not the internal ones */
    public abstract int forEach(LongObjConsumer<V> consumer, int limit);

    /** hands out map keys (signed), not the internal ones */
    public abstract int forEachDesc(LongObjConsumer<V> consumer, int limit);

    /**
     * Visits the keys at or above the internal key, ascending - map keys (signed) to the consumer.
     *
     * @return the number of keys visited, at most limit (positive)
     */
    public abstract int forEachFrom(long key, int level, LongObjConsumer<V> consumer, int limit);

    /** Visits the keys at or below the internal key, descending - as {@link #forEachFrom}. */
    public abstract int forEachDescFrom(long key, int level, LongObjConsumer<V> consumer, int limit);

    /**
     * Returns this node and its whole subtree into the pool. The node must be unreachable afterwards.
     *
     * @param pool the pool of the map: a leaf keeps no reference to it, the other nodes use their own (the same)
     */
    public abstract void recycle(ObjectsPool pool);

    /**
     * Get number of elements
     * Slow operation - O(n) complexity
     *
     * @param limit - can provide value to operation increase performance
     * @return if returned value less than limit - it is precise size of the node
     */
    public abstract int size(int limit);

    /**
     * For testing only
     *
     * @param level level
     */
    public abstract void validateInternalState(int level);

    /**
     * For testing only
     *
     * @param prefix prefix
     * @param level  level
     * @return internal diagram part
     */
    public abstract String printDiagram(String prefix, int level);

    /**
     * For testing only
     *
     * @return list of entries, map keys (signed)
     */
    public abstract List<Map.Entry<Long, V>> entries();


    /** @return the pool of an inner node; a leaf keeps none and throws */
    public abstract ObjectsPool getObjectsPool();

    /*
     * For the cursor. A seek is a recursion like a lookup: each node finds its slot and pushes itself onto the path of
     * the cursor, a subtree without a key on that side pops it again. The slots are the children in key order: the
     * low byte is the key byte of the child (ArtNode48 / 256 use the key byte alone), ArtNode4 / 16 put the position
     * above it - the cursor gets the key byte without asking the node.
     */

    /** pushes the path to the lowest key at or above the internal key; false (nothing pushed) if there is none */
    abstract boolean seekCeiling(LongAdaptiveRadixTreeMap.Cursor<V> cursor, long key, int level);

    /** pushes the path to the highest key at or below the internal key; false (nothing pushed) if there is none */
    abstract boolean seekFloor(LongAdaptiveRadixTreeMap.Cursor<V> cursor, long key, int level);

    /** pushes the path to the lowest key of this subtree */
    abstract void pushFirst(LongAdaptiveRadixTreeMap.Cursor<V> cursor);

    /** pushes the path to the highest key of this subtree */
    abstract void pushLast(LongAdaptiveRadixTreeMap.Cursor<V> cursor);

    /** @return the slot after this one, or -1 */
    int slotNext(int slot) {
        throw new UnsupportedOperationException();
    }

    /** @return the slot before this one, or -1 */
    int slotPrev(int slot) {
        throw new UnsupportedOperationException();
    }

    /** @return the child at the slot: a node, or a value at level 0 */
    Object childAtSlot(int slot) {
        throw new UnsupportedOperationException();
    }

    /**
     * Bulk load (putAllSorted): the next child of a node being built - its key byte above the ones appended before.
     * The node gets it right after initForAppend, as many children as its size takes.
     */
    void append(int keyByte, Object child) {
        throw new UnsupportedOperationException();
    }

    /* ------------------------- Copy-on-write snapshot support ------------------------- */

    /**
     * Fast read-only probe for {@link LongAdaptiveRadixTreeSnapshotMap#edit} and {@code remove}: returns {@code null}
     * if the key is absent, the writable value directly if the node and slot are already owned past {@code newestOpen},
     * or {@link #NEEDS_COW} (populating {@code map.editFoundValue / editFoundNodeEpoch / editFoundSlotOwn}) if the key
     * is present and requires the slow copy-on-write check.
     */
    abstract Object findForEdit(long key, int level, int newestOpen, LongAdaptiveRadixTreeSnapshotMap<V> map);

    /**
     * Copy-on-write set: installs {@code value} at internal {@code key}, leaving any frozen node untouched.
     *
     * @return the replacement node (copied, branched, grown, or leaf-to-Node4), or {@code null} if this node stays
     */
    abstract ArtNode<V> cowSet(long key, int level, V value, LongAdaptiveRadixTreeSnapshotMap<V> map);

    /**
     * Copy-on-write replacement of an existing key's value (used by {@code edit} after copying the value).
     *
     * @return the replacement node (copied), or {@code null} if this node stays
     */
    abstract ArtNode<V> cowReplaceValue(long key, int level, V newValue, LongAdaptiveRadixTreeSnapshotMap<V> map);

    /**
     * Copy-on-write remove: removes internal {@code key} without mutating any frozen node.
     *
     * @return this node if unchanged, the replacement node (copied, shrunk, or collapsed), or {@code null} if empty
     */
    abstract ArtNode<V> cowRemove(long key, int level, LongAdaptiveRadixTreeSnapshotMap<V> map);

    /**
     * Walks this live subtree during {@code clear()}: recycles owned nodes immediately, retires frozen nodes, collects
     * owned values for post-clear release, and retires frozen values.
     */
    abstract void cowClear(int newestOpen, LongAdaptiveRadixTreeSnapshotMap<V> map, ArrayList<V> immediateRelease);

    /**
     * Clears only this node (never recursing into children) and returns it to its {@link ObjectsPool}. Used when
     * reclaiming a retired node whose children are still shared with other versions or retired separately.
     *
     * @param pool the pool of the map, as in {@link #recycle}
     */
    abstract void recycleSingle(ObjectsPool pool);

    /**
     * Resets {@link #epoch} and value-ownership bits across this subtree when rebasing epochs with no open snapshots.
     */
    abstract void resetEpochs();

    /**
     * Marks all currently occupied value slots at level 0 as owned (used after bulk-building into an empty snapshot
     * map).
     */
    void markAllValuesOwned() {
        // default no-op for leaves and non-level-0 nodes
    }

    /**
     * Validates snapshot-specific invariants (epoch bounds, no own bits on empty slots) across this subtree.
     */
    abstract void validateSnapshotState(int maxEpoch);
}
