package exchange.core2.collections.orderbook.naive;

import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.*;

public class MultiLevelMatchingTest {

    private static final byte ASK = 0;
    private static final byte BID = 1;

    private final OrderBookNaiveImpl<?> book = new OrderBookNaiveImpl<>(null, false, new ExpandableArrayBuffer());

    @Test
    public void iocBidFillsBothAskLevels() {
        place(1, ASK, ORDER_TYPE_GTC, 100, 1);
        place(2, ASK, ORDER_TYPE_GTC, 101, 1);
        place(3, BID, ORDER_TYPE_IOC, 200, 2);

        assertEquals(0, book.getL2MarketDataSnapshot().askSize);
        assertNull(book.getOrderById(1));
        assertNull(book.getOrderById(2));
        assertNull(book.getOrderById(3));
        book.validateInternalState();
    }

    @Test
    public void budgetAskPartiallyFillsTheSecondBidLevel() {
        place(1, BID, ORDER_TYPE_GTC, 100, 4);
        place(2, BID, ORDER_TYPE_GTC, 101, 1);
        place(3, ASK, ORDER_TYPE_FOK_BUDGET, 101 + 2 * 100, 3);

        final var snapshot = book.getL2MarketDataSnapshot();
        assertArrayEquals(new long[]{100}, snapshot.bidPrices);
        assertArrayEquals(new long[]{2}, snapshot.bidVolumes);
        assertEquals(2, book.getOrderById(1).getFilled());
        assertNull(book.getOrderById(2));
        book.validateInternalState();
    }

    @Test
    public void oversizedGtcBidRestsOnlyTheUnfilledQuantity() {
        place(1, ASK, ORDER_TYPE_GTC, 100, 1);
        place(2, ASK, ORDER_TYPE_GTC, 101, 2);
        place(3, BID, ORDER_TYPE_GTC, 101, 5);

        final var snapshot = book.getL2MarketDataSnapshot();
        assertEquals(0, snapshot.askSize);
        assertArrayEquals(new long[]{101}, snapshot.bidPrices);
        assertArrayEquals(new long[]{2}, snapshot.bidVolumes);
        assertEquals(3, book.getOrderById(3).getFilled());
        book.validateInternalState();
    }

    private void place(final long id, final byte action, final byte type, final long price, final long size) {
        final var command = new ExpandableArrayBuffer(PLACE_OFFSET_END);
        command.putLong(PLACE_OFFSET_UID, action == ASK ? 1 : 2);
        command.putLong(PLACE_OFFSET_ORDER_ID, id);
        command.putLong(PLACE_OFFSET_PRICE, price);
        command.putLong(PLACE_OFFSET_SIZE, size);
        command.putByte(PLACE_OFFSET_ACTION, action);
        command.putByte(PLACE_OFFSET_TYPE, type);
        book.newOrder(command, 0);
    }
}
