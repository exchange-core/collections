package exchange.core2.collections.price;

import org.junit.Test;

import java.math.BigInteger;
import java.util.Iterator;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.Assert.*;

public class LongPriceLadderTest {
    @Test
    public void visitsNonEmptyLevelsInPriceOrder() {
        for (LongPriceLadder ladder : new LongPriceLadder[]{
                new LongPriceLadder(-500, 1001), LongPriceLadder.withCosts(-500, 1001)}) {
            final Random random = new Random(99);
            final TreeMap<Long, Long> levels = new TreeMap<>();
            assertLevels(ladder, levels, 10);
            for (int i = 0; i < 500; i++) {
                final long tick = (random.nextInt(41) - 20) * 25L;
                final long volume = random.nextInt(5);
                ladder.setVolume(tick, volume);
                if (volume == 0) {
                    levels.remove(tick);
                } else {
                    levels.put(tick, volume);
                }
                assertLevels(ladder, levels, random.nextInt(45) - 2);
            }
            assertLevels(ladder, levels, -1);
            assertLevels(ladder, levels, 0);
            assertLevels(ladder, levels, Integer.MAX_VALUE);
        }
    }

    @Test
    public void visitsLevelsWithMaximumTotalVolume() {
        final LongPriceLadder ladder = new LongPriceLadder(0, 3);
        final TreeMap<Long, Long> levels = new TreeMap<>();
        levels.put(0L, Long.MAX_VALUE - 1);
        levels.put(2L, 1L);
        levels.forEach(ladder::setVolume);
        assertLevels(ladder, levels, 3);
    }

    private static void assertLevels(LongPriceLadder ladder, NavigableMap<Long, Long> levels, int limit) {
        final int count = Math.min(levels.size(), Math.max(0, limit));
        final Iterator<Map.Entry<Long, Long>> low = levels.entrySet().iterator();
        assertEquals(count, ladder.forEach((tick, volume) -> assertLevel(low.next(), tick, volume), limit));
        assertEquals(levels.size() > count, low.hasNext());

        final Iterator<Map.Entry<Long, Long>> high = levels.descendingMap().entrySet().iterator();
        assertEquals(count, ladder.forEachDesc((tick, volume) -> assertLevel(high.next(), tick, volume), limit));
        assertEquals(levels.size() > count, high.hasNext());
    }

    private static void assertLevel(Map.Entry<Long, Long> expected, long tick, long volume) {
        assertEquals(expected.getKey().longValue(), tick);
        assertEquals(expected.getValue().longValue(), volume);
    }

    @Test
    public void bothSidesMatchAnInclusiveScanAcrossEmptyLevels() {
        final long first = -25;
        final long[] levels = new long[51];
        final var ladder = LongPriceLadder.withCosts(first, levels.length);
        final var random = new Random(214);
        for (int i = 0; i < 8_000; i++) {
            final int level = random.nextInt(levels.length);
            final long volume = random.nextInt(10);
            if (i % 2 == 0) {
                ladder.setVolume(first + level, volume);
            } else {
                ladder.addVolume(first + level, volume - levels[level]);
            }
            levels[level] = volume;
            final int lo = random.nextInt(levels.length), hi = random.nextInt(lo, levels.length);
            long range = 0, total = 0;
            for (int j = 0; j < levels.length; j++) {
                total += levels[j];
                if (lo <= j && j <= hi) {
                    range += levels[j];
                }
            }
            assertEquals(range, ladder.volumeBetween(first + lo, first + hi));
            assertEquals(total, ladder.totalVolume());
            if (total > 0) {
                final long quantity = random.nextLong(total) + 1;
                int buy = 0, sell = levels.length - 1;
                long want = quantity;
                while (want > levels[buy]) {
                    want -= levels[buy++];
                }
                want = quantity;
                while (want > levels[sell]) {
                    want -= levels[sell--];
                }
                assertEquals(first + buy, ladder.priceFromLow(quantity));
                assertEquals(first + sell, ladder.priceFromHigh(quantity));
                assertEquals(scanCost(first, levels, quantity, true), ladder.costFromLow(quantity));
                assertEquals(scanCost(first, levels, quantity, false), ladder.costFromHigh(quantity));
                assertEquals(ladder.priceFromLow(1), ladder.lowestNonEmptyTick());
                assertEquals(ladder.priceFromHigh(1), ladder.highestNonEmptyTick());
            } else {
                assertThrows(NoSuchElementException.class, ladder::lowestNonEmptyTick);
                assertThrows(NoSuchElementException.class, ladder::highestNonEmptyTick);
            }
            final int at = random.nextInt(levels.length);
            assertEquals(ladder.volumeBetween(first, first + at), ladder.volumeAtOrBelow(first + at));
            assertEquals(ladder.volumeBetween(first + at, first + levels.length - 1), ladder.volumeAtOrAbove(first + at));
        }
    }

    /** Sum of tick * lots over the quantity lots nearest to one end. */
    private static long scanCost(long first, long[] levels, long quantity, boolean fromLow) {
        long cost = 0;
        for (int k = 0; k < levels.length && quantity > 0; k++) {
            final int j = fromLow ? k : levels.length - 1 - k;
            final long take = Math.min(quantity, levels[j]);
            cost += (first + j) * take;
            quantity -= take;
        }
        return cost;
    }

    @Test
    public void costsOfWideLevelsAndTheirLimits() {
        final var ladder = LongPriceLadder.withCosts(1_000_000, 1 << 20);
        final long top = ladder.highestTick();
        ladder.setVolume(1_000_000, 3);
        ladder.setVolume(top, 5);
        assertEquals(1_000_000L * 3 + top * 2, ladder.costFromLow(5));
        assertEquals(top * 5 + 1_000_000L, ladder.costFromHigh(6));
        assertEquals(1_000_000, ladder.lowestNonEmptyTick());
        assertEquals(top, ladder.highestNonEmptyTick());
        assertEquals(3, ladder.volumeAtOrBelow(top - 1));
        assertEquals(5, ladder.volumeAtOrAbove(1_000_001));

        // the weighted sum (tick - lowestTick) * volume must fit: the update that breaks it changes nothing
        assertThrows(ArithmeticException.class, () -> ladder.setVolume(top, Long.MAX_VALUE / 2));
        assertEquals(8, ladder.totalVolume());
        assertEquals(top * 5 + 1_000_000L, ladder.costFromHigh(6));
        // a cost below or above the long range
        final var low = LongPriceLadder.withCosts(Long.MIN_VALUE, 2);
        low.setVolume(Long.MIN_VALUE, 2);
        assertEquals(Long.MIN_VALUE, low.costFromLow(1));
        assertThrows(ArithmeticException.class, () -> low.costFromLow(2));

        final var plain = new LongPriceLadder(0, 4);
        plain.setVolume(1, 1);
        assertFalse(plain.keepsCosts());
        assertThrows(IllegalStateException.class, () -> plain.costFromLow(1));
        assertThrows(IllegalArgumentException.class, () -> LongPriceLadder.withCosts(0, (1 << 29) + 1));
        assertThrows(IllegalArgumentException.class, () -> new LongPriceLadder(0, (1 << 30) + 1));
    }

    @Test
    public void clearPlainLadderRetainsRangeAndSupportsNewUpdates() {
        checkClear(new LongPriceLadder(-2, 5));
    }

    @Test
    public void clearCostLadderRetainsRangeAndResetsWeightedAggregates() {
        final var ladder = LongPriceLadder.withCosts(-2, 5);
        checkClear(ladder);
        assertEquals(-4, ladder.costFromLow(2));
        assertEquals(4, ladder.costFromHigh(2));
        assertEquals(0, ladder.costFromHigh(4));

        // Clearing must reset both totals, including near the long limit.
        ladder.clear();
        ladder.setVolume(-1, Long.MAX_VALUE);
        ladder.clear();
        ladder.setVolume(-1, Long.MAX_VALUE);
        assertEquals(Long.MAX_VALUE, ladder.totalVolume());
        assertEquals(-1, ladder.costFromLow(1));
    }

    private static void checkClear(LongPriceLadder ladder) {
        final boolean costs = ladder.keepsCosts();
        // Also permit clearing an already empty ladder.
        ladder.clear();
        ladder.setVolume(-2, 5);
        ladder.addVolume(0, 7);
        ladder.setVolume(2, 3);
        ladder.clear();
        ladder.clear();

        assertEquals(-2, ladder.lowestTick());
        assertEquals(2, ladder.highestTick());
        assertEquals(costs, ladder.keepsCosts());
        assertEquals(0, ladder.totalVolume());
        for (long tick = -2; tick <= 2; tick++) {
            assertEquals(0, ladder.volumeAt(tick));
            assertEquals(0, ladder.volumeAtOrBelow(tick));
            assertEquals(0, ladder.volumeAtOrAbove(tick));
            for (long end = tick; end <= 2; end++) {
                assertEquals(0, ladder.volumeBetween(tick, end));
            }
        }
        assertThrows(NoSuchElementException.class, ladder::lowestNonEmptyTick);
        assertThrows(NoSuchElementException.class, ladder::highestNonEmptyTick);
        assertThrows(NoSuchElementException.class, () -> ladder.priceFromLow(1));
        assertThrows(NoSuchElementException.class, () -> ladder.priceFromHigh(1));
        if (costs) {
            assertThrows(NoSuchElementException.class, () -> ladder.costFromLow(1));
            assertThrows(NoSuchElementException.class, () -> ladder.costFromHigh(1));
        } else {
            assertThrows(IllegalStateException.class, () -> ladder.costFromLow(1));
            assertThrows(IllegalStateException.class, () -> ladder.costFromHigh(1));
        }

        ladder.addVolume(-2, 3);
        ladder.setVolume(0, 1);
        ladder.addVolume(0, -1);
        ladder.setVolume(2, 2);
        assertEquals(5, ladder.totalVolume());
        assertEquals(3, ladder.volumeBetween(-2, 0));
        assertEquals(2, ladder.volumeBetween(0, 2));
        assertEquals(-2, ladder.lowestNonEmptyTick());
        assertEquals(2, ladder.highestNonEmptyTick());
        assertEquals(2, ladder.priceFromLow(4));
        assertEquals(-2, ladder.priceFromHigh(3));
    }

    @Test
    public void negativeBaseProductMayUnderflowEvenWhenTheFinalCostFits() {
        final long first = Long.MIN_VALUE / 2 - 1;
        final var ladder = LongPriceLadder.withCosts(first, 3);
        ladder.setVolume(first, 1);
        ladder.setVolume(first + 2, 1);

        // The relative cost cancels the underflow of first * 2 exactly.
        assertEquals(Long.MIN_VALUE, ladder.costFromLow(2));
        assertEquals(Long.MIN_VALUE, ladder.costFromHigh(2));
        assertEquals(first, ladder.costFromLow(1));
        assertEquals(first + 2, ladder.costFromHigh(1));

        ladder.setVolume(first, 0);
        ladder.addVolume(first + 2, 1);
        assertEquals(Long.MIN_VALUE + 2, ladder.costFromLow(2));
        assertEquals(Long.MIN_VALUE + 2, ladder.costFromHigh(2));
    }

    @Test
    public void costStillThrowsWhenTheFinalSumIsOutsideALong() {
        final long first = Long.MIN_VALUE / 2 - 1;
        final var low = LongPriceLadder.withCosts(first, 3);
        low.setVolume(first, 1);
        low.setVolume(first + 1, 1);
        // The relative sum is one short of bringing the total into the long range.
        assertThrows(ArithmeticException.class, () -> low.costFromLow(2));
        assertThrows(ArithmeticException.class, () -> low.costFromHigh(2));

        final long median = Long.MAX_VALUE / 2;
        final var high = LongPriceLadder.withCosts(median, 2);
        high.setVolume(median, 1);
        high.setVolume(median + 1, 1);
        assertEquals(Long.MAX_VALUE, high.costFromLow(2));
        assertEquals(Long.MAX_VALUE, high.costFromHigh(2));
        high.setVolume(median, 0);
        high.addVolume(median + 1, 1);
        assertThrows(ArithmeticException.class, () -> high.costFromLow(2));
        assertThrows(ArithmeticException.class, () -> high.costFromHigh(2));
    }

    @Test
    public void costNearLongBoundsMatchesAnExactIntegerOracle() {
        final var random = new Random(821);
        final long[] levels = new long[8];
        for (int i = 0; i < 500; i++) {
            // Exercise products just above and below the signed boundaries, not only individual tick prices.
            final long quantity = random.nextLong(16) + 1;
            final long boundary = i % 2 == 0 ? Long.MIN_VALUE / quantity : Long.MAX_VALUE / quantity;
            // Keep the 8-tick range representable even when quantity == 1.
            final long clamped = Math.max(Long.MIN_VALUE + 8, Math.min(Long.MAX_VALUE - 16, boundary));
            final long first = clamped + random.nextInt(-8, 9);
            final var ladder = LongPriceLadder.withCosts(first, levels.length);
            long total = 0;
            for (int j = 0; j < levels.length; j++) {
                levels[j] = random.nextLong(5);
                total += levels[j];
                ladder.setVolume(first + j, levels[j]);
            }
            if (total < quantity) {
                final long extra = quantity - total;
                ladder.addVolume(first, extra);
                levels[0] += extra;
            }
            assertExactCost(first, levels, quantity, true, ladder);
            assertExactCost(first, levels, quantity, false, ladder);
        }
    }

    private static void assertExactCost(long first, long[] levels, long quantity, boolean fromLow,
                                        LongPriceLadder ladder) {
        BigInteger expected = BigInteger.ZERO;
        long remaining = quantity;
        for (int k = 0; k < levels.length && remaining > 0; k++) {
            final int j = fromLow ? k : levels.length - 1 - k;
            final long take = Math.min(remaining, levels[j]);
            expected = expected.add(BigInteger.valueOf(first + j).multiply(BigInteger.valueOf(take)));
            remaining -= take;
        }
        final long cost;
        try {
            cost = expected.longValueExact();
        } catch (ArithmeticException e) {
            assertThrows(ArithmeticException.class, () -> {
                if (fromLow) {
                    ladder.costFromLow(quantity);
                } else {
                    ladder.costFromHigh(quantity);
                }
            });
            return;
        }
        assertEquals(cost, fromLow ? ladder.costFromLow(quantity) : ladder.costFromHigh(quantity));
    }

    @Test
    public void rejectedUpdatesLeaveAllAggregatesUnchanged() {
        final var ladder = new LongPriceLadder(Long.MIN_VALUE, 3);
        ladder.setVolume(Long.MIN_VALUE, Long.MAX_VALUE);
        assertThrows(ArithmeticException.class, () -> ladder.addVolume(Long.MIN_VALUE + 1, 1));
        assertThrows(ArithmeticException.class, () -> ladder.addVolume(Long.MIN_VALUE, 1));
        assertThrows(IllegalArgumentException.class, () -> ladder.addVolume(Long.MIN_VALUE + 1, -1));
        assertThrows(IndexOutOfBoundsException.class, () -> ladder.setVolume(Long.MAX_VALUE, 2));
        assertEquals(Long.MAX_VALUE, ladder.volumeBetween(Long.MIN_VALUE, Long.MIN_VALUE + 2));
        assertEquals(Long.MIN_VALUE, ladder.priceFromHigh(1));
        assertEquals(Long.MIN_VALUE, ladder.priceFromLow(Long.MAX_VALUE));
        ladder.setVolume(Long.MIN_VALUE, 0);
        assertThrows(NoSuchElementException.class, () -> ladder.priceFromHigh(1));
        assertThrows(IllegalArgumentException.class, () -> ladder.priceFromLow(0));
        assertThrows(ArithmeticException.class, () -> new LongPriceLadder(Long.MAX_VALUE, 2));
}

@Test
public void toStringSummarizesRangeAndTotal() {
    assertEquals("LongPriceLadder{lowestTick=100, highestTick=109, totalVolume=0, keepsCosts=false}",
                new LongPriceLadder(100, 10).toString());
    final var ladder = LongPriceLadder.withCosts(100, 10);
    ladder.setVolume(103, 7);
    ladder.addVolume(105, 3);
    assertEquals("LongPriceLadder{lowestTick=100, highestTick=109, totalVolume=10, keepsCosts=true}",
                ladder.toString());
    }
}
