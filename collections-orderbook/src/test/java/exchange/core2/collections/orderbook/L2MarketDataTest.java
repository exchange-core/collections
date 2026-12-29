package exchange.core2.collections.orderbook;

import org.junit.Test;

import java.util.HashSet;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class L2MarketDataTest {

    private static L2MarketData snapshot() {
        return new L2MarketData(
                new long[]{11, 12}, new long[]{21, 22}, new long[]{1, 2},
                new long[]{9, 8}, new long[]{31, 32}, new long[]{3, 4});
    }

    @Test
    public void equalSnapshotsHaveEqualHashCodes() {
        L2MarketData a = snapshot();
        L2MarketData b = snapshot();

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertTrue(new HashSet<>(List.of(a)).contains(b));
    }

    @Test
    public void hashCodeIgnoresInactiveLevelsAndPublicationMetadata() {
        L2MarketData a = snapshot();
        L2MarketData b = new L2MarketData(
                new long[]{11, 12, 100}, new long[]{21, 22, 200}, new long[]{1, 2, 300},
                new long[]{9, 8, 400, 500}, new long[]{31, 32, 600, 700}, new long[]{3, 4, 800, 900});
        b.askSize = a.askSize;
        b.bidSize = a.bidSize;
        b.timestamp = 123;
        b.referenceSeq = 456;

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertTrue(new HashSet<>(List.of(a)).contains(b));
    }

    @Test
    public void activeLevelChangesAffectHashCode() {
        L2MarketData a = snapshot();
        L2MarketData b = snapshot();
        long[][] levels = {b.askPrices, b.askVolumes, b.askOrders, b.bidPrices, b.bidVolumes, b.bidOrders};

        int initialHash = b.hashCode();
        for (long[] level : levels) {
            level[1] += 1L << 40;
            assertNotEquals(a, b);
            assertNotEquals(initialHash, b.hashCode());
            level[1] -= 1L << 40;
            assertEquals(a, b);
            assertEquals(initialHash, b.hashCode());
        }
    }

    @Test
    public void copyKeepsTimestampAndReferenceSeq() {
        L2MarketData data = snapshot();
        data.timestamp = 11;
        data.referenceSeq = 22;

        L2MarketData copy = data.copy();

        assertEquals(11, copy.timestamp);
        assertEquals(22, copy.referenceSeq);
        assertEquals(data, copy);
    }

    @Test
    public void emptySnapshotsHaveEqualHashCodesRegardlessOfCapacity() {
        L2MarketData a = new L2MarketData(null, null, null, null, null, null);
        L2MarketData b = new L2MarketData(3, 5);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }
}
