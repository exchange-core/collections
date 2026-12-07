package exchange.core2.collections.hashtable;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The contract of {@link ILongLongHashtable} with a snapshot open all the time: the operations run on the delta and the
 * frozen base table, where {@link LongLongSnapshotHashtableTest} runs the same tests on the base table alone.
 */
@RunWith(Parameterized.class)
public class LongLongSnapshotHashtableActiveTest extends LongLongHashtableAbstractTest {

    /** The table is empty for its owner in all of them - as the contract tests expect a new one to be. */
    public enum Start {
        /** the snapshot is of an empty table */
        EMPTY,
        /** the base table holds keys the tests use, cleared by the owner after the snapshot */
        CLEARED,
        /** the same keys, removed one by one: the delta starts with their DELETE entries */
        REMOVED
    }

    private static final int OLD_KEYS = 5;

    @Parameterized.Parameters(name = "{0}")
    public static Object[] starts() {
        return Start.values();
    }

    private final Start start;
    private final Map<ILongLongHashtable, LongLongSnapshotHashtable.Snapshot> snapshots = new IdentityHashMap<>();

    public LongLongSnapshotHashtableActiveTest(Start start) {
        this.start = start;
    }

    @Override
    protected ILongLongHashtable create(int expectedSize) {
        return withOpenSnapshot(new LongLongSnapshotHashtable(expectedSize), expectedSize);
    }

    @Override
    protected ILongLongHashtable create(int expectedSize, long missingValue) {
        return withOpenSnapshot(LongLongSnapshotHashtable.builder()
                .expectedSize(expectedSize).missingValue(missingValue).build(), expectedSize);
    }

    @Override
    protected ILongLongHashtable createLimited(int expectedSize, int maxCapacity) {
        return withOpenSnapshot(LongLongSnapshotHashtable.builder()
                .expectedSize(expectedSize).maxCapacity(maxCapacity).build(), expectedSize);
    }

    @Override
    protected ILongLongHashtable createFixed(int expectedSize) {
        return withOpenSnapshot(LongLongSnapshotHashtable.builder()
                .expectedSize(expectedSize).fixedCapacity().build(), expectedSize);
    }

    private LongLongSnapshotHashtable withOpenSnapshot(LongLongSnapshotHashtable table, int expectedSize) {
        final int oldKeys = Math.min(expectedSize, OLD_KEYS);
        if (start != Start.EMPTY) {
            table.put(HashingUtils.SEED, -100L);
            for (long key = 1; key <= oldKeys; key++) {
                table.put(key, -key);
            }
        }
        snapshots.put(table, table.snapshot());
        if (start == Start.CLEARED) {
            table.clear();
        } else if (start == Start.REMOVED) {
            assertEquals(-100L, table.remove(HashingUtils.SEED));
            for (long key = 1; key <= oldKeys; key++) {
                assertEquals(-key, table.remove(key));
            }
        }
        assertEquals(0L, table.size());
        return table;
    }

    private void merge(ILongLongHashtable table) {
        snapshots.get(table).close();
        assertTrue(((LongLongSnapshotHashtable) table).mergeIfReleased());
    }

    @Override
    protected void settle(ILongLongHashtable table) {
        merge(table);
    }

    /** The base table is frozen: the rehash comes with the merge, the checks of the argument at once. */
    @Override
    @Test
    public void should_ensure_capacity() {
        hashtable = create(9);
        final int capacity = hashtable.capacity();
        final Map<Long, Long> ref = new HashMap<>();
        for (long key = 1; key <= 9; key++) {
            hashtable.put(key * 7919, key);
            ref.put(key * 7919, key);
        }
        hashtable.ensureCapacity(10_000);
        assertThrows(IllegalArgumentException.class, () -> hashtable.ensureCapacity(-1));
        assertThrows(IllegalArgumentException.class, () -> hashtable.ensureCapacity(520_000_000));
        assertEquals(capacity, hashtable.capacity());
        checkIntegrity(hashtable);

        merge(hashtable);
        assertEquals(16384, hashtable.capacity());
        for (long key = 1; hashtable.size() < 10_000; key++) {
            hashtable.put(-key, key);
        }
        assertEquals(16384, hashtable.capacity());
        ref.forEach((k, v) -> assertEquals((long) v, hashtable.get(k)));
        checkIntegrity(hashtable);
    }
}
