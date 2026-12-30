package exchange.core2.collections.orderbook.naive;

import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.*;

public class OrderBookNaiveImplBudgetOverflowTest {

    private static final byte ASK = 0;
    private static final byte BID = 1;

    private final OrderBookNaiveImpl<?> book = new OrderBookNaiveImpl<>(null, false, new ExpandableArrayBuffer());

    // 5 * 10^9 * 2 * 10^9 = 10^19 does not fit a long

    @Test
    public void bidIsRejectedWhenTheProductOverflows() {
        place(1, ASK, ORDER_TYPE_GTC, 5_000_000_000L, 2_000_000_000L);

        place(2, BID, ORDER_TYPE_FOK_BUDGET, 1_000, 2_000_000_000L);
        assertAskVolumes(2_000_000_000L);

        place(3, BID, ORDER_TYPE_FOK_BUDGET, Long.MAX_VALUE, 2_000_000_000L);
        assertAskVolumes(2_000_000_000L);
    }

    @Test
    public void askIsExecutedWhenTheProductOverflows() {
        place(1, BID, ORDER_TYPE_GTC, 5_000_000_000L, 2_000_000_000L);

        place(2, ASK, ORDER_TYPE_FOK_BUDGET, Long.MAX_VALUE, 2_000_000_000L);
        assertBidVolumes();
    }

    // 6 * 10^18 at each level fits a long, 12 * 10^18 does not

    @Test
    public void bidIsRejectedWhenTheSumOverflows() {
        place(1, ASK, ORDER_TYPE_GTC, 2_000_000_000L, 3_000_000_000L);
        place(2, ASK, ORDER_TYPE_GTC, 3_000_000_000L, 2_000_000_000L);

        place(3, BID, ORDER_TYPE_FOK_BUDGET, 1_000, 5_000_000_000L);
        assertAskVolumes(3_000_000_000L, 2_000_000_000L);
    }

    @Test
    public void askIsExecutedWhenTheSumOverflows() {
        place(1, BID, ORDER_TYPE_GTC, 2_000_000_000L, 3_000_000_000L);
        place(2, BID, ORDER_TYPE_GTC, 3_000_000_000L, 2_000_000_000L);

        place(3, ASK, ORDER_TYPE_FOK_BUDGET, 1_000, 5_000_000_000L);
        assertBidVolumes();
    }

    @Test
    public void askIsRejectedWhenTheAmountOverflowsWithoutEnoughLiquidity() {
        place(1, BID, ORDER_TYPE_GTC, 5_000_000_000L, 2_000_000_000L);

        place(2, ASK, ORDER_TYPE_FOK_BUDGET, 1_000, 2_000_000_001L);
        assertBidVolumes(2_000_000_000L);
    }

    @Test
    public void bidIsExecutedWhenTheCostIsTheLargestLong() {
        place(1, ASK, ORDER_TYPE_GTC, Long.MAX_VALUE, 1);

        place(2, BID, ORDER_TYPE_FOK_BUDGET, Long.MAX_VALUE - 1, 1);
        assertAskVolumes(1);

        place(3, BID, ORDER_TYPE_FOK_BUDGET, Long.MAX_VALUE, 1);
        assertAskVolumes();
    }

    private void assertAskVolumes(final long... expected) {
        assertArrayEquals(expected, book.getL2MarketDataSnapshot().askVolumes);
        book.validateInternalState();
    }

    private void assertBidVolumes(final long... expected) {
        assertArrayEquals(expected, book.getL2MarketDataSnapshot().bidVolumes);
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
