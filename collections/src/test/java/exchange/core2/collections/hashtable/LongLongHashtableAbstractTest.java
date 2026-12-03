package exchange.core2.collections.hashtable;

import org.agrona.BitUtil;
import org.agrona.collections.MutableInteger;
import org.junit.After;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Contract tests, run against every implementation through {@link #create(int)}.
 */
public abstract class LongLongHashtableAbstractTest {


    private static final Logger log = LoggerFactory.getLogger(LongLongHashtableAbstractTest.class);

    /**
     * Expected size giving a 16-slot table, which the collision tests below rely on: it resizes at the 10th entry
     * (16 * 0.65 = 10.4), so it takes up to 9.
     */
    private static final int SMALL_SIZE = 9;
    private static final int SMALL_CAPACITY = 16;

    private final List<ILongLongHashtable> created = new ArrayList<>();

    ILongLongHashtable hashtable;

    /**
     * @param expectedSize number of entries the table is pre-sized for
     */
    protected abstract ILongLongHashtable create(int expectedSize);

    /**
     * @param missingValue what get, put and remove return for a missing key
     */
    protected abstract ILongLongHashtable create(int expectedSize, long missingValue);

    /**
     * @param maxCapacity slots the table stops growing at, instead of the real 2^29
     */
    protected abstract ILongLongHashtable createLimited(int expectedSize, int maxCapacity);

    /**
     * A table that never resizes: the builder's fixedCapacity().
     */
    protected abstract ILongLongHashtable createFixed(int expectedSize);

    private ILongLongHashtable newHashtable(int expectedSize) {
        final ILongLongHashtable table = create(expectedSize);
        created.add(table);
        return table;
    }

    /**
     * The tables' own invariant check: every key reachable from its home, size = occupied slots, a free slot left.
     * LL2 checks only between migrations - close() finishes one in flight, the table stays usable.
     */
    static void checkIntegrity(ILongLongHashtable table) {
        if (table instanceof LongLongHashtable t) {
            t.integrityCheck();
        } else if (table instanceof LongLongLL2Hashtable t) {
            t.finishMigration();
            t.integrityCheck();
        } else if (table instanceof LongLongSnapshotHashtable t) {
            t.integrityCheck();
        }
    }

    @After
    public void closeAll() throws Exception {
        for (ILongLongHashtable table : created) {
            if (table instanceof AutoCloseable closeable) {
                closeable.close();
            }
        }
    }


    @Test
    public void should_add_number() {

        hashtable = newHashtable(SMALL_SIZE);
        assertFalse(hashtable.containsKey(1L));
        hashtable.put(1L, 2529L);
        assertTrue(hashtable.containsKey(1L));

        assertThat(hashtable.get(1L), is(2529L));

    }


    @Test
    public void should_add_collision_numbers() {

        hashtable = newHashtable(SMALL_SIZE);
        assertFalse(hashtable.containsKey(1L));
        hashtable.put(1L, 2529L);
        assertTrue(hashtable.containsKey(1L));

        long key2 = findCollision(1L, SMALL_CAPACITY);
        assertFalse(hashtable.containsKey(key2));

        hashtable.put(key2, 9384L);
        assertTrue(hashtable.containsKey(1L));
        assertTrue(hashtable.containsKey(key2));

        assertThat(hashtable.get(1L), is(2529L));
        assertThat(hashtable.get(key2), is(9384L));

    }


    @Test
    public void should_remove_simple() {

        hashtable = newHashtable(SMALL_SIZE);
        assertFalse(hashtable.containsKey(39L));
        hashtable.put(39L, 2529L);

        final long removed = hashtable.remove(39L);
        assertThat(removed, is(2529L));
        assertFalse(hashtable.containsKey(39L));
    }


    @Test
    public void should_not_remove_another_key() {

        hashtable = newHashtable(SMALL_SIZE);
        assertFalse(hashtable.containsKey(39L));
        hashtable.put(39L, 2529L);
        long key2 = findCollision(39L, SMALL_CAPACITY);

        final long removed = hashtable.remove(key2);
        assertThat(removed, is(0L));
        assertTrue(hashtable.containsKey(39L));
    }

    @Test
    public void should_remove_simple_collision_first() {

        hashtable = newHashtable(SMALL_SIZE);

        long key1 = findKeyForPosition(5, 98712634L, SMALL_CAPACITY);
        assertFalse(hashtable.containsKey(key1));
        hashtable.put(key1, 5429182349871232876L);
        long key2 = findCollision(key1, SMALL_CAPACITY);
        hashtable.put(key2, -7928349273546258723L);

        final long removed = hashtable.remove(key1);
        assertThat(removed, is(5429182349871232876L));
        assertFalse(hashtable.containsKey(key1));
        assertThat(hashtable.get(key2), is(-7928349273546258723L));

    }

    @Test
    public void should_remove_simple_collision_second() {

        hashtable = newHashtable(SMALL_SIZE);

        long key1 = findKeyForPosition(5, 98712634L, SMALL_CAPACITY);
        assertFalse(hashtable.containsKey(key1));
        hashtable.put(key1, 5429182349871232876L);
        long key2 = findCollision(key1, SMALL_CAPACITY);
        hashtable.put(key2, -7928349273546258723L);

        final long removed = hashtable.remove(key2);
        assertThat(removed, is(-7928349273546258723L));
        assertFalse(hashtable.containsKey(key2));
        assertThat(hashtable.get(key1), is(5429182349871232876L));
    }




    @Test
    public void should_remove_full_collision_series() {

        for (int startPos = 0; startPos < SMALL_CAPACITY; startPos++) {

            log.info("----------------------------- {} FORWARD ------------------ ", startPos);

            hashtable = newHashtable(SMALL_SIZE);

            final long[] keys = findKeysForPosition(startPos, 7434L, 4, SMALL_CAPACITY);
            Arrays.stream(keys).forEach(key -> hashtable.put(key, -key));

            for (int i = 0; i < 4; i++) {
                final long removed = hashtable.remove(keys[i]);
                assertThat(removed, is(-keys[i]));
                assertFalse(hashtable.containsKey(keys[i]));
                for (int j = i + 1; j < 4; j++) {
                    assertThat(hashtable.get(keys[j]), is(-keys[j]));
                }
            }

            log.info("----------------------------- {} BACKWARDS------------------ ", startPos);

            hashtable = newHashtable(SMALL_SIZE);

            Arrays.stream(keys).forEach(key -> hashtable.put(key, -key));

            for (int i = 3; i >= 0; i--) {
                final long removed = hashtable.remove(keys[i]);
                assertThat(removed, is(-keys[i]));
                assertFalse(hashtable.containsKey(keys[i]));
                for (int j = 0; j < i; j++) {
                    assertThat(hashtable.get(keys[j]), is(-keys[j]));
                }
            }

        }
    }

    // todo add more complex collision removal tests

    /**
     * Key 0 marks the empty slots, so with seed 0 its entry is kept outside the array - with every operation working
     * on it as on any other key, also next to keys homed at slot 0 (hash(0) = 0). Under another seed it is a regular
     * key, and the same holds.
     */
    @Test
    public void should_store_key_zero() {

        hashtable = newHashtable(SMALL_SIZE);
        final long atSlot0 = findKeyForPosition(0, 100L, SMALL_CAPACITY);
        hashtable.put(atSlot0, 7L);
        assertFalse(hashtable.containsKey(0L));
        assertThat(hashtable.get(0L), is(0L));

        assertThat(hashtable.put(0L, 50L), is(0L));
        assertTrue(hashtable.containsKey(0L));
        assertThat(hashtable.get(0L), is(50L));
        assertThat(hashtable.size(), is(2L));
        assertThat(hashtable.put(0L, 51L), is(50L));
        assertThat(hashtable.size(), is(2L));
        assertThat(hashtable.get(atSlot0), is(7L));
        assertTrue(hashtable.toString(), hashtable.toString().matches("\\{(.*, )?0=51(, .*)?}"));

        assertThat(hashtable.putIfAbsent(0L, 1L), is(51L));
        assertThat(hashtable.addAndGet(0L, 9L), is(60L));
        assertThat(hashtable.computeIfAbsent(0L, k -> 1L), is(60L));
        assertFalse(hashtable.remove(0L, 59L));
        assertTrue(hashtable.remove(0L, 60L));
        assertFalse(hashtable.containsKey(0L));
        assertThat(hashtable.size(), is(1L));

        assertThat(hashtable.addAndGet(0L, 3L), is(3L));
        assertThat(hashtable.remove(0L), is(3L));
        assertThat(hashtable.putIfAbsent(0L, 4L), is(0L));
        assertThat(hashtable.remove(0L), is(4L));
        assertThat(hashtable.computeIfAbsent(0L, k -> 5L), is(5L));
        assertThat(hashtable.remove(0L), is(5L));
        assertThat(hashtable.remove(0L), is(0L));

        // a stored value 0 is still present
        hashtable.put(0L, 0L);
        assertTrue(hashtable.containsKey(0L));
        assertThat(hashtable.size(), is(2L));
        assertThat(hashtable.get(atSlot0), is(7L));
        checkIntegrity(hashtable);
    }

    /**
     * A missing key reads as missingValue - in get, put, remove and putIfAbsent, for key 0 as well. addAndGet counts a
     * missing key as 0. A key stored with the missing value itself is present.
     */
    @Test
    public void should_return_missing_value_for_absent_keys() {

        final long missing = -1L;
        hashtable = create(SMALL_SIZE, missing);
        created.add(hashtable);
        assertThat(hashtable.missingValue(), is(missing));

        for (long key : new long[]{5L, 0L}) {
            assertThat(hashtable.get(key), is(missing));
            assertThat(hashtable.remove(key), is(missing));
            assertThat(hashtable.put(key, 50L), is(missing));
            assertThat(hashtable.put(key, 51L), is(50L));
            assertThat(hashtable.remove(key), is(51L));
            assertThat(hashtable.putIfAbsent(key, 52L), is(missing));
            assertThat(hashtable.putIfAbsent(key, 53L), is(52L));
            assertThat(hashtable.remove(key), is(52L));
            assertThat(hashtable.addAndGet(key, 3L), is(3L));
            assertThat(hashtable.remove(key), is(3L));

            assertThat(hashtable.put(key, missing), is(missing));
            assertTrue(hashtable.containsKey(key));
            assertThat(hashtable.get(key), is(missing));
            assertTrue(hashtable.remove(key, missing));
            assertFalse(hashtable.containsKey(key));
        }
        assertThat(hashtable.size(), is(0L));
        assertThat(create(SMALL_SIZE).missingValue(), is(0L));
    }

    /**
     * hash(0) = 0, and an empty slot holds key 0 - removeInternal used to take that gap for the key and decrement
     * size. A negative size never reaches the resize threshold, so the table then filled up completely.
     */
    @Test
    public void should_not_change_size_on_remove_of_key_zero() {

        hashtable = newHashtable(SMALL_SIZE);
        assertThat(hashtable.remove(0L), is(0L));
        assertThat(hashtable.size(), is(0L));

        hashtable.put(5L, 50L);
        for (int i = 0; i < 3; i++) {
            assertThat(hashtable.remove(0L), is(0L));
        }
        assertThat(hashtable.size(), is(1L));
        assertThat(hashtable.get(5L), is(50L));

        // a key 0 remove must not get in the way of the resize either
        final Random rand = new Random(3L);
        final long[] keys = new long[1000];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = rand.nextLong() | 1L;
            hashtable.put(keys[i], i);
            hashtable.remove(0L);
        }
        assertThat(hashtable.size(), is(keys.length + 1L));
        for (int i = 0; i < keys.length; i++) {
            assertThat(hashtable.get(keys[i]), is((long) i));
        }
    }

    @Test
    public void should_contain_key_with_value_zero() {

        hashtable = newHashtable(SMALL_SIZE);
        assertThat(hashtable.put(7L, 0L), is(0L));

        assertTrue(hashtable.containsKey(7L));
        assertThat(hashtable.get(7L), is(0L));
        assertThat(hashtable.size(), is(1L));

        // the same through a collision chain: key2 sits behind key 7
        final long key2 = findCollision(7L, SMALL_CAPACITY);
        hashtable.put(key2, 0L);
        assertTrue(hashtable.containsKey(key2));

        assertThat(hashtable.remove(7L), is(0L));
        assertFalse(hashtable.containsKey(7L));
        assertTrue(hashtable.containsKey(key2));
        assertThat(hashtable.size(), is(1L));
    }

    @Test
    public void should_validate_expected_size() {

        assertThrows(IllegalArgumentException.class, () -> create(-1));
        // used to overflow to a zero-length array (AIOOBE on the first put) or to a negative one
        assertThrows(IllegalArgumentException.class, () -> create(Integer.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> create(520_000_000)); // above 2^29 slots at max load 0.95

        hashtable = newHashtable(0);
        for (long key = 1; key <= 100; key++) {
            hashtable.put(key, key * 10);
        }
        for (long key = 1; key <= 100; key++) {
            assertThat(hashtable.get(key), is(key * 10));
        }
        assertThat(hashtable.size(), is(100L));
    }

    @Test
    public void should_upsize() {
        Random rand = new Random(14232313L);
        for (int iteration = 0; iteration < 10; iteration++) {

            hashtable = newHashtable(16);
            Map<Long, Long> refMap = new HashMap<>();

            final long size = 50000L;
            for (long i = 0; i < size; i++) {
                final long key = rand.nextLong();
                final long value = rand.nextLong();

                //log.info("=============== put {}={}", key, value);
                Long prevRef = refMap.put(key, value);
                long prev = hashtable.put(key, value);

                try {
                    assertThat(prev, is(prevRef == null ? 0L : prevRef));

                    //log.info("--------------- get {} expected {}", key, value);
                    assertThat(hashtable.get(key), is(value));
                    assertThat(hashtable.remove(key), is(value));
                    assertThat(hashtable.get(key), is(0L));
                    assertThat(hashtable.remove(key), is(0L));

                    assertThat(hashtable.size(), is(i));
                    hashtable.put(key, value);
//                    agronaMap.put(key, value);


                } catch (Throwable er) {
                    log.error("ERR: KEY={} VALUE={} i={} iter={}", key, value, i, iteration);
                    throw er;
                }
                //refMap.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));

                if (BitUtil.isPowerOfTwo(i)) {


                    assertThat(hashtable.size(), is(i + 1L));
                    log.info("Periodic validating get - size={} iteration={}...", hashtable.size(), iteration);
                    log.debug("refMap size = {}", refMap.size());
//                    log.debug("agronaMap size = {}", agronaMap.size());
                    log.debug("hashtable size = {}", hashtable.size());
                    MutableInteger errCnt = new MutableInteger(0);
                    refMap.forEach((k, v) -> {
                        try {
                            assertThat(hashtable.get(k), is(v));
                        } catch (Throwable er) {
                            log.info("PERIODIC: KEY={} VALUE={} {} {}", k, v, er.getClass(), er.getMessage());
                            if (errCnt.incrementAndGet() > 40) {
                                throw er;
                            }
                        }
                    });

                    if (errCnt.get() != 0) {
                        throw new IllegalStateException();
                    }
                }

            }

            assertThat(hashtable.size(), is(size));
            log.info("DONE iteration: {}", iteration);
            log.info("validating get...");
            refMap.forEach((k, v) -> {
                try {
                    assertThat(hashtable.get(k), is(v));
                } catch (Throwable er) {
                    log.info("PERIODIC: KEY={} VALUE={} {} {}", k, v, er.getClass(), er.getMessage());
                    throw er;
                }
            });
            checkIntegrity(hashtable);
            log.info("validating remove...");
            refMap.forEach((k, v) -> assertThat(hashtable.remove(k), is(v)));
            assertThat(hashtable.size(), is(0L));
            log.info("validating remove 0...");
            refMap.forEach((k, v) -> assertThat(hashtable.remove(k), is(0L)));
            log.info("confirm empty...");
            refMap.forEach((k, v) -> assertFalse(hashtable.containsKey(k)));
            assertThat(hashtable.size(), is(0L));
            log.info("done");
        }
    }

    @Test
    public void should_correctly_compare_gap() {
        int size = 8;
        int mask = size - 1;

        for (int k = 0; k < size; k++) {
            for (int h = 0; h < size; h++) {
                for (int g = 0; g < size; g++) {
                    if (g == k) {
                        continue;
                    }
                    assertThat("k:" + k + " h:" + h + " g:" + g,
                            LinearProbing.canFillGap(g, h, k, mask), is(canFillGapAndFinish(k, h, g)));
                }
            }
        }
    }


    /** reference: the gap g lies within [h, k) on the ring - empty for an entry at its home (h == k) */
    public boolean canFillGapAndFinish(int k, int h, int g) {

        if (g == k) {
            throw new IllegalStateException("gap == k, should finish");
        }

        if (h == k) {
            return false;
        } else if (h < k) {
            return g >= h && g < k;
        } else {
            return g >= h || g < k;
        }
    }

    /**
     * Removal fuzz on a 16-slot table: keys homed in the last and first slots form clusters that wrap around the
     * end of the array, removed in random order. After every removal all remaining keys must still be found.
     */
    @Test
    public void should_keep_keys_reachable_after_removals_in_wrapping_clusters() {

        final Random rand = new Random(21L);
        final int[] homes = {12, 13, 14, 15, 0, 1, 2};
        for (int round = 0; round < 2000; round++) {

            hashtable = newHashtable(SMALL_SIZE);
            final Map<Long, Long> ref = new HashMap<>();
            final int count = 2 + rand.nextInt(SMALL_SIZE - 1); // up to 9 entries - the 10th would resize
            long next = rand.nextInt(1_000_000) + 1;
            for (int i = 0; i < count; i++) {
                final long key = findKeyForPosition(homes[rand.nextInt(homes.length)], next, SMALL_CAPACITY);
                next = key;
                hashtable.put(key, -key);
                ref.put(key, -key);
            }

            final List<Long> order = new ArrayList<>(ref.keySet());
            java.util.Collections.shuffle(order, rand);
            for (long removed : order) {
                assertThat(hashtable.remove(removed), is(-removed));
                ref.remove(removed);
                assertFalse(hashtable.containsKey(removed));
                for (Map.Entry<Long, Long> e : ref.entrySet()) {
                    assertThat("round " + round + " key " + e.getKey(), hashtable.get(e.getKey()), is(e.getValue()));
                }
                assertThat(hashtable.size(), is((long) ref.size()));
                checkIntegrity(hashtable);
            }
        }
    }

    /**
     * At its maximum capacity a table can not grow: it takes new keys up to maxLoad (0.95) and refuses the next one,
     * unchanged - instead of filling up completely, with ever longer probes, and failing only at 100%.
     */
    @Test
    public void should_refuse_new_keys_at_full_load_of_the_maximum_capacity() {

        final int maxCapacity = 64;
        final int limit = (int) HashingUtils.maxEntries(maxCapacity, HashingUtils.DEFAULT_MAX_LOAD); // 60
        hashtable = createLimited(SMALL_SIZE, maxCapacity);             // 16 -> 32 -> 64 slots, then stops
        created.add(hashtable);

        final Map<Long, Long> ref = new HashMap<>();
        for (long key = 1; key <= limit; key++) {
            assertThat(hashtable.put(key, key * 10), is(0L));
            ref.put(key, key * 10);
        }
        assertThat(hashtable.size(), is((long) limit));

        final long refused = limit + 1;
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> hashtable.put(refused, 1L));
        assertTrue(e.getMessage(), e.getMessage().contains("table is full"));
        assertFalse(hashtable.containsKey(refused));
        assertThat(hashtable.size(), is((long) limit));
        ref.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));
        checkIntegrity(hashtable);

        // updates still work, and a removal makes room for one new key
        assertThat(hashtable.put(1L, 11L), is(10L));
        assertThat(hashtable.remove(2L), is(20L));
        assertThat(hashtable.put(refused, 1L), is(0L));
        assertThat(hashtable.size(), is((long) limit));
        assertThrows(IllegalStateException.class, () -> hashtable.put(refused + 1, 1L));
        checkIntegrity(hashtable);
    }

    /**
     * A fixed capacity: the capacity for the expected size, kept - past the expected size new keys go in up to
     * maxLoad (0.95; at 16 slots two slots stay free: 14), then they are refused, as at the maximum capacity.
     */
    @Test
    public void should_never_resize_with_a_fixed_capacity() {

        hashtable = createFixed(SMALL_SIZE);
        created.add(hashtable);
        assertThat(hashtable.capacity(), is(SMALL_CAPACITY));
        final int limit = (int) HashingUtils.maxEntries(SMALL_CAPACITY, HashingUtils.DEFAULT_MAX_LOAD); // 14

        for (long key = 1; key <= limit; key++) {
            assertThat(hashtable.put(key, key * 10), is(0L));
        }
        assertThat(hashtable.capacity(), is(SMALL_CAPACITY));
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> hashtable.put(100L, 1L));
        assertTrue(e.getMessage(), e.getMessage().contains("table is full"));
        assertThat(hashtable.size(), is((long) limit));
        for (long key = 1; key <= limit; key++) {
            assertThat(hashtable.get(key), is(key * 10));
        }

        // up to what the table takes at max load ensureCapacity changes nothing - what it holds, too - beyond it refuses
        hashtable.ensureCapacity(SMALL_SIZE);
        hashtable.ensureCapacity(limit);
        assertThrows(IllegalArgumentException.class, () -> hashtable.ensureCapacity(limit + 1));
        assertThat(hashtable.capacity(), is(SMALL_CAPACITY));
        checkIntegrity(hashtable);
    }

    /**
     * The key equal to the seed is kept outside the array: whether it comes first or last, a full table holds the
     * same keys of the array next to it, and after a removal takes a new one again - by any of the inserting calls.
     */
    @Test
    public void the_key_kept_outside_does_not_count_towards_the_max_load() {
        final long outside = HashingUtils.SEED;
        final int limit = (int) HashingUtils.maxEntries(SMALL_CAPACITY, HashingUtils.DEFAULT_MAX_LOAD); // 14
        for (boolean first : new boolean[]{true, false}) {
            hashtable = createFixed(SMALL_SIZE);
            created.add(hashtable);
            if (first) {
                hashtable.put(outside, 1L);
            }
            for (long key = 1; key <= limit; key++) {
                hashtable.put(key, key);
            }
            if (!first) {
                hashtable.put(outside, 1L);
            }
            final String msg = first ? "outside key first" : "outside key last";
            assertThat(msg, hashtable.size(), is(limit + 1L));
            assertThrows(msg, IllegalStateException.class, () -> hashtable.put(100L, 1L));
            assertThrows(msg, IllegalStateException.class, () -> hashtable.putIfAbsent(100L, 1L));
            assertThrows(msg, IllegalStateException.class, () -> hashtable.addAndGet(100L, 1L));
            assertThrows(msg, IllegalStateException.class, () -> hashtable.computeIfAbsent(100L, k -> 1L));
            assertThat(msg, hashtable.size(), is(limit + 1L));
            assertFalse(msg, hashtable.containsKey(100L));
            hashtable.ensureCapacity((int) hashtable.size());
            assertThrows(msg, IllegalArgumentException.class,
                    () -> hashtable.ensureCapacity((int) hashtable.size() + 1));
            checkIntegrity(hashtable);

            // a removal makes room for one key, whichever call inserts it
            long removed = 1;
            for (int call = 0; call < 4; call++, removed++) {
                assertThat(msg, hashtable.remove(removed), is(removed));
                final long key = 100L + call;
                switch (call) {
                    case 0 -> hashtable.put(key, key);
                    case 1 -> hashtable.putIfAbsent(key, key);
                    case 2 -> hashtable.addAndGet(key, key);
                    default -> hashtable.computeIfAbsent(key, k -> k);
                }
                assertThat(msg, hashtable.get(key), is(key));
                assertThrows(msg, IllegalStateException.class, () -> hashtable.put(200L, 1L));
            }
            assertThat(msg, hashtable.size(), is(limit + 1L));

            // the key outside goes and comes back at a full array
            assertThat(msg, hashtable.remove(outside), is(1L));
            assertThat(msg, hashtable.size(), is((long) limit));
            assertThat(msg, hashtable.putIfAbsent(outside, 2L), is(0L));
            assertThat(msg, hashtable.get(outside), is(2L));
            assertThat(msg, hashtable.capacity(), is(SMALL_CAPACITY));
            checkIntegrity(hashtable);
        }
    }

    @Test
    public void should_get_or_default() {

        hashtable = create(SMALL_SIZE, -1L);
        created.add(hashtable);
        hashtable.put(5L, -1L);   // the missing value, stored
        hashtable.put(6L, 60L);
        hashtable.put(0L, 7L);
        hashtable.put(HashingUtils.SEED, 8L); // the entry kept outside the array (key 0 under seed 0)

        assertThat(hashtable.getOrDefault(5L, 99L), is(-1L));
        assertThat(hashtable.getOrDefault(6L, 99L), is(60L));
        assertThat(hashtable.getOrDefault(7L, 99L), is(99L));
        assertThat(hashtable.getOrDefault(0L, 99L), is(HashingUtils.SEED == 0 ? 8L : 7L));
        assertThat(hashtable.getOrDefault(HashingUtils.SEED, 99L), is(8L));

        hashtable.remove(6L);
        hashtable.remove(HashingUtils.SEED);
        assertThat(hashtable.getOrDefault(6L, 99L), is(99L));
        assertThat(hashtable.getOrDefault(HashingUtils.SEED, 99L), is(99L));
        checkIntegrity(hashtable);
    }


    @Test
    public void should_put_if_absent() {

        hashtable = newHashtable(SMALL_SIZE);
        assertThat(hashtable.putIfAbsent(5L, 50L), is(0L));
        assertThat(hashtable.putIfAbsent(5L, 51L), is(50L));
        assertThat(hashtable.get(5L), is(50L));

        // behind a collision, and a present key with value 0 - present, so unchanged
        final long key2 = findCollision(5L, SMALL_CAPACITY);
        assertThat(hashtable.putIfAbsent(key2, 0L), is(0L));
        assertThat(hashtable.putIfAbsent(key2, 61L), is(0L));
        assertTrue(hashtable.containsKey(key2));
        assertThat(hashtable.get(key2), is(0L));
        assertThat(hashtable.size(), is(2L));

    }

    @Test
    public void should_add_and_get() {

        hashtable = newHashtable(SMALL_SIZE);
        assertThat(hashtable.addAndGet(5L, 7L), is(7L));
        assertThat(hashtable.addAndGet(5L, -10L), is(-3L));
        assertThat(hashtable.get(5L), is(-3L));

        // reaching 0 keeps the entry, adding 0 to a missing key puts it
        assertThat(hashtable.addAndGet(5L, 3L), is(0L));
        assertTrue(hashtable.containsKey(5L));
        final long key2 = findCollision(5L, SMALL_CAPACITY);
        assertThat(hashtable.addAndGet(key2, 0L), is(0L));
        assertTrue(hashtable.containsKey(key2));
        assertThat(hashtable.addAndGet(key2, 4L), is(4L));
        assertThat(hashtable.size(), is(2L));

        // wraps around like +
        assertThat(hashtable.addAndGet(7L, Long.MAX_VALUE), is(Long.MAX_VALUE));
        assertThat(hashtable.addAndGet(7L, 1L), is(Long.MIN_VALUE));

        assertThat(hashtable.size(), is(3L));
    }

    @Test
    public void should_compute_if_absent() {

        hashtable = newHashtable(SMALL_SIZE);
        final int[] calls = {0};
        assertThat(hashtable.computeIfAbsent(5L, k -> ++calls[0] * k), is(5L));
        assertThat(hashtable.computeIfAbsent(5L, k -> ++calls[0] * k), is(5L));
        assertThat(calls[0], is(1));

        final long key2 = findCollision(5L, SMALL_CAPACITY);
        hashtable.put(key2, 0L);
        assertThat(hashtable.computeIfAbsent(key2, k -> ++calls[0]), is(0L));
        assertThat(calls[0], is(1));

        assertThat(hashtable.size(), is(2L));
    }

    /**
     * The function grows the table through resizes: the offset found before calling it is stale, the computed value
     * must still land under the key.
     */
    @Test
    public void should_compute_if_absent_when_the_function_modifies_the_table() {

        hashtable = newHashtable(SMALL_SIZE);
        final long key = 1_000_001L;
        assertThat(hashtable.computeIfAbsent(key, k -> {
            for (long i = 1; i <= 100; i++) {
                hashtable.put(i, i);
            }
            return 77L;
        }), is(77L));

        assertThat(hashtable.get(key), is(77L));
        assertThat(hashtable.size(), is(101L));
        for (long i = 1; i <= 100; i++) {
            assertThat(hashtable.get(i), is(i));
        }
        checkIntegrity(hashtable);
    }

    @Test
    public void should_remove_only_with_matching_value() {

        hashtable = newHashtable(SMALL_SIZE);
        hashtable.put(5L, 50L);
        final long key2 = findCollision(5L, SMALL_CAPACITY);
        hashtable.put(key2, 0L);

        assertFalse(hashtable.remove(5L, 51L));
        assertThat(hashtable.get(5L), is(50L));
        assertTrue(hashtable.remove(5L, 50L));
        assertFalse(hashtable.containsKey(5L));
        assertFalse(hashtable.remove(5L, 50L));

        // value 0: matches a key stored with 0, not a missing key
        assertFalse(hashtable.remove(6L, 0L));
        assertTrue(hashtable.containsKey(key2));
        assertTrue(hashtable.remove(key2, 0L));
        assertFalse(hashtable.containsKey(key2));

        assertThat(hashtable.size(), is(0L));
    }

    @Test
    public void should_print_entries() {

        hashtable = newHashtable(SMALL_SIZE);
        assertThat(hashtable.toString(), is("{}"));
        hashtable.put(5L, 50L);
        assertThat(hashtable.toString(), is("{5=50}"));
        hashtable.put(-7L, 0L);
        final String s = hashtable.toString();
        assertTrue(s, s.equals("{5=50, -7=0}") || s.equals("{-7=0, 5=50}"));
    }

    /**
     * A table sized for n entries takes n without a resize, with the smallest capacity that does. Expected sizes
     * right at a threshold, (int) (capacity * 0.65), used to get that capacity - and to resize at the last entry.
     */
    @Test
    public void should_fit_the_expected_size_without_resize() {

        final List<Integer> sizes = new ArrayList<>();
        for (int n = 0; n <= 100; n++) {
            sizes.add(n);
        }
        for (int capacity = 128; capacity <= 1 << 16; capacity <<= 1) {
            final int threshold = (int) (capacity * 0.65f);
            sizes.add(threshold - 1);
            sizes.add(threshold);
            sizes.add(threshold + 1);
        }

        for (int n : sizes) {
            final ILongLongHashtable table = newHashtable(n);
            final int capacity = table.capacity();
            assertTrue("n=" + n + " capacity=" + capacity, (int) (capacity * 0.65f) > n);
            assertTrue("n=" + n + " capacity=" + capacity, (int) ((capacity >> 1) * 0.65f) <= n);
            for (long key = 1; key <= n; key++) {
                table.put(key, key);
            }
            assertThat("n=" + n, table.capacity(), is(capacity));
        }
    }

    @Test
    public void should_ensure_capacity() {

        hashtable = newHashtable(SMALL_SIZE);
        final Map<Long, Long> ref = new HashMap<>();
        for (long key = 1; key <= SMALL_SIZE; key++) {
            hashtable.put(key * 7919, key);
            ref.put(key * 7919, key);
        }
        assertThat(hashtable.capacity(), is(SMALL_CAPACITY));

        hashtable.ensureCapacity(5); // fits already
        assertThat(hashtable.capacity(), is(SMALL_CAPACITY));

        hashtable.ensureCapacity(10_000); // 10001 / 0.65 = 15386 slots needed - one rehash to 16384
        assertThat(hashtable.capacity(), is(16384));
        ref.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));
        checkIntegrity(hashtable);

        for (long key = 1; hashtable.size() < 10_000; key++) {
            hashtable.put(-key, key);
        }
        assertThat(hashtable.capacity(), is(16384));
        ref.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));

        assertThrows(IllegalArgumentException.class, () -> hashtable.ensureCapacity(-1));
        assertThrows(IllegalArgumentException.class, () -> hashtable.ensureCapacity(520_000_000));
        assertThat(hashtable.capacity(), is(16384));
        checkIntegrity(hashtable);
    }

    /**
     * All operations against a reference map while the table grows through resizes - asynchronous ones in LL2, past
     * 8200 entries, so that the compound operations run during migrations too. Key 0 is one of the keys.
     */
    @Test
    public void should_match_reference_map_with_all_operations() {
        matchReferenceMap(0L);
    }

    @Test
    public void should_match_reference_map_with_a_missing_value() {
        matchReferenceMap(Long.MIN_VALUE);
    }

    /**
     * Key 0 and the key equal to the hash seed (the one kept in fields - the same key unless the tests run with
     * -Dexchange.hashtable.seed, as the second surefire execution does) are among the keys.
     */
    private void matchReferenceMap(long missing) {

        final Random rand = new Random(5L);
        hashtable = create(16, missing);
        created.add(hashtable);
        final Map<Long, Long> ref = new HashMap<>();
        final long[] keys = new long[40_000];
        for (int i = 2; i < keys.length; i++) {
            keys[i] = rand.nextLong() | 1L;
        }
        keys[1] = HashingUtils.SEED;

        for (int op = 0; op < 400_000; op++) {
            // a growing set of keys, so that the table keeps resizing
            final long key = keys[rand.nextInt(Math.min(keys.length, 100 + op / 8))];
            final long value = rand.nextInt(4) == 0 ? 0L : rand.nextLong();
            final int kind = rand.nextInt(9);
            switch (kind) {
                case 0 -> check(op, kind, hashtable.put(key, value), orElse(ref.put(key, value), missing));
                case 1 -> check(op, kind, hashtable.putIfAbsent(key, value),
                        orElse(ref.putIfAbsent(key, value), missing));
                case 2 -> check(op, kind, hashtable.addAndGet(key, value), ref.merge(key, value, Long::sum));
                case 3 -> check(op, kind, hashtable.computeIfAbsent(key, k -> k ^ value),
                        ref.computeIfAbsent(key, k -> k ^ value));
                case 4 -> check(op, kind, hashtable.remove(key), orElse(ref.remove(key), missing));
                case 5 -> {
                    final long expected = rand.nextBoolean() ? orElse(ref.get(key), missing) : value;
                    final boolean removed = hashtable.remove(key, expected);
                    check(op, kind, removed ? 1 : 0, ref.remove(key, expected) ? 1 : 0);
                }
                case 6 -> check(op, kind, hashtable.containsKey(key) ? 1 : 0, ref.containsKey(key) ? 1 : 0);
                default -> check(op, kind, hashtable.get(key), orElse(ref.get(key), missing));
            }
            check(op, -1, hashtable.size(), ref.size());
        }

        log.info("size={} capacity={} key 0 present: {}", hashtable.size(), hashtable.capacity(),
                hashtable.containsKey(0L));
        ref.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));
        checkIntegrity(hashtable);
    }

    /** assertThat with a message built only on failure - the reference test runs millions of checks */
    private static void check(int op, int kind, long actual, long expected) {
        if (actual != expected) {
            throw new AssertionError("op " + op + " kind " + kind + ": expected " + expected + " but was " + actual);
        }
    }

    private static long orElse(Long value, long missing) {
        return value == null ? missing : value;
    }


    /**
     * forEach and both streams see every entry once, key 0 included, and the streams in the same order. In
     * LongLongLL2Hashtable they used to throw UnsupportedOperationException.
     */
    @Test
    public void should_iterate_all_entries() {

        hashtable = newHashtable(16);
        final Map<Long, Long> ref = fillWithRandomEntries(hashtable);

        final Map<Long, Long> visited = new HashMap<>();
        hashtable.forEach((k, v) -> assertEquals("duplicate key " + k, null, visited.put(k, v)));
        assertEquals(ref, visited);

        final long[] keys = hashtable.keysStream().toArray();
        final long[] values = hashtable.valuesStream().toArray();
        assertThat(keys.length, is(ref.size()));
        assertThat(values.length, is(ref.size()));
        for (int i = 0; i < keys.length; i++) {
            // both streams walk the table in the same order
            assertThat(values[i], is(ref.get(keys[i])));
        }
        assertEquals(ref.keySet(), hashtable.keysStream().boxed().collect(Collectors.toSet()));
    }

    @Test
    public void should_iterate_empty_table() {

        hashtable = newHashtable(16);
        hashtable.forEach((k, v) -> {
            throw new AssertionError("unexpected entry " + k);
        });
        assertThat(hashtable.keysStream().count(), is(0L));
        assertThat(hashtable.valuesStream().count(), is(0L));
    }

    @Test
    public void should_clear() {

        hashtable = newHashtable(16);
        final Map<Long, Long> ref = fillWithRandomEntries(hashtable);
        final int capacity = hashtable.capacity();

        hashtable.clear();

        assertThat(hashtable.size(), is(0L));
        assertThat(hashtable.capacity(), is(capacity));
        assertThat(hashtable.keysStream().count(), is(0L));
        for (long key : ref.keySet()) {
            assertFalse(hashtable.containsKey(key));
            assertThat(hashtable.get(key), is(0L));
        }

        // still usable, at the capacity it had grown to
        final Map<Long, Long> ref2 = fillWithRandomEntries(hashtable);
        assertThat(hashtable.size(), is((long) ref2.size()));
        ref2.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));
        checkIntegrity(hashtable);
    }

    /** free slots hold the missing value, also after clear */
    @Test
    public void should_clear_with_missing_value() {

        hashtable = create(16, -1L);
        created.add(hashtable);
        final Map<Long, Long> ref = fillWithRandomEntries(hashtable);

        hashtable.clear();

        assertThat(hashtable.size(), is(0L));
        for (long key : ref.keySet()) {
            assertThat(hashtable.get(key), is(-1L));
        }
        checkIntegrity(hashtable);
        final Map<Long, Long> ref2 = fillWithRandomEntries(hashtable);
        ref2.forEach((k, v) -> assertThat(hashtable.get(k), is(v)));
        checkIntegrity(hashtable);
    }

    /**
     * The point of the seed: keys picked to share one home slot through the public hash function - with seed 0 -
     * pile up into a single cluster, and every probe for them walks it. Under another seed (the second surefire
     * execution) they spread out.
     */
    @Test
    public void should_spread_keys_picked_to_collide_unless_the_seed_is_0() throws Exception {

        final int capacity = 1 << 13;
        final long[] keys = new long[2000];
        long key = 1;
        for (int i = 0; i < keys.length; i++, key++) {
            while ((HashingUtils.hash(key) & (capacity - 1)) != 5) {
                key++;
            }
            keys[i] = key;
        }

        hashtable = newHashtable(4000);
        for (long k : keys) {
            hashtable.put(k, k);
        }
        assertThat(hashtable.capacity(), is(capacity));
        for (long k : keys) {
            assertThat(hashtable.get(k), is(k));
        }

        final int cluster = longestCluster(hashtable);
        if (HashingUtils.SEED == 0) {
            assertThat(cluster, is(keys.length));
        } else {
            assertTrue("longest cluster with seed " + HashingUtils.SEED + ": " + cluster, cluster < 30);
        }
        checkIntegrity(hashtable);
    }

    @Test
    public void should_iterate_original_keys() {

        final long seed = HashingUtils.SEED;
        hashtable = newHashtable(16);
        final Map<Long, Long> ref = new HashMap<>();
        for (long key : new long[]{seed, 0L, 1L, -1L, seed ^ 1L, Long.MIN_VALUE}) {
            hashtable.put(key, key * 3);
            ref.put(key, key * 3);
        }

        final Map<Long, Long> visited = new HashMap<>();
        hashtable.forEach((k, v) -> assertEquals("duplicate key " + k, null, visited.put(k, v)));
        assertEquals(ref, visited);
        assertEquals(ref.keySet(), hashtable.keysStream().boxed().collect(Collectors.toSet()));
        // the key equal to the seed is the one kept in fields - it comes first
        assertThat(hashtable.keysStream().findFirst().getAsLong(), is(seed));
        assertTrue(hashtable.toString(), hashtable.toString().startsWith("{" + seed + "=" + seed * 3 + ", "));
        assertThat(hashtable.size(), is((long) ref.size()));
        checkIntegrity(hashtable);
    }

    /** Leaves the table with all its entries in one array, before the array is read directly. */
    protected void settle(ILongLongHashtable table) throws Exception {
        if (table instanceof LongLongLL2Hashtable t) {
            t.close();
        }
    }

    /** cluster: occupied slots in a row (the table array is read directly) */
    private int longestCluster(ILongLongHashtable table) throws Exception {
        settle(table);
        final long[] data;
        if (table instanceof LongLongSnapshotHashtable t) {
            data = t.baseDataArray();
        } else {
            final java.lang.reflect.Field field = table.getClass().getDeclaredField("data");
            field.setAccessible(true);
            data = (long[]) field.get(table);
        }
        int longest = 0;
        int run = 0;
        for (int i = 0; i < 2 * data.length; i += 2) { // twice around: a cluster may wrap
            run = data[i % data.length] != 0 ? run + 1 : 0;
            longest = Math.max(longest, run);
        }
        return Math.min(longest, data.length / 2);
    }

    /**
     * Grows the table through several resizes and removes a part of the keys, so that iteration sees both
     * collision chains and the gaps left by removal - and key 0, kept outside the array.
     */
    private static Map<Long, Long> fillWithRandomEntries(ILongLongHashtable table) {
        final Random rand = new Random(7L);
        final Map<Long, Long> ref = new HashMap<>();
        table.put(0L, 77L);
        ref.put(0L, 77L);
        for (int i = 0; i < 5000; i++) {
            final long key = rand.nextLong() | 1L;
            final long value = rand.nextInt(4) == 0 ? 0L : rand.nextLong(); // value 0 is a regular value
            table.put(key, value);
            ref.put(key, value);
            if (rand.nextInt(3) == 0) {
                table.remove(key);
                ref.remove(key);
            }
        }
        return ref;
    }


    /*
     * The helpers below must use the tables' own hash: keys found with any other function (these used agrona's)
     * land in unrelated slots, and the collision tests silently stop colliding anything.
     */

    private static int homePosition(long key, int capacity) {
        return HashingUtils.hash(key ^ HashingUtils.SEED) & (capacity - 1);
    }

    private long findCollision(long key, int capacity) {

        final int keyPosition = homePosition(key, capacity);
        do {
            key++;

        } while (homePosition(key, capacity) != keyPosition);

        return key;
    }


    private long findKeyForPosition(int keyPosition, long afterKey, int capacity) {

        long key = afterKey;
        do {
            key++;

        } while (homePosition(key, capacity) != keyPosition);

        return key;
    }

    private long[] findKeysForPosition(int keyPosition, long afterKey, int keysNum, int capacity) {

        final long[] keys = new long[keysNum];
        for (int i = 0; i < keysNum; i++) {
            afterKey = findKeyForPosition(keyPosition, afterKey, capacity);
            keys[i] = afterKey;
        }

        return keys;
    }

}
