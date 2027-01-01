package exchange.core2.collections.orderbook.naive;

import exchange.core2.collections.orderbook.OrderAction;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.Arrays;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class OrderBookNaiveImplFokTest {

    private static final byte ASK = 0;
    private static final byte BID = 1;

    private static final int REJECT_EVENT_SIZE = 1 + 3 * Long.BYTES;

    private final Book book = new Book();
    // gets IOC orders instead of FOK, to compare the responses
    private final Book iocBook = new Book();

    @Test
    public void bidFillsOneLevelExactly() {
        rest(1, ASK, 100, 5);

        assertFilledLikeIoc(BID, 100, 5);
        assertVolumes(ASK);
    }

    @Test
    public void askFillsOneLevelExactly() {
        rest(1, BID, 100, 5);

        assertFilledLikeIoc(ASK, 100, 5);
        assertVolumes(BID);
    }

    @Test
    public void bidFillsSeveralLevels() {
        rest(1, ASK, 100, 2);
        rest(2, ASK, 101, 3);
        rest(3, ASK, 102, 4);

        assertFilledLikeIoc(BID, 102, 7);
        assertVolumes(ASK, 2);
    }

    @Test
    public void askFillsSeveralLevels() {
        rest(1, BID, 102, 2);
        rest(2, BID, 101, 3);
        rest(3, BID, 100, 4);

        assertFilledLikeIoc(ASK, 100, 7);
        assertVolumes(BID, 2);
    }

    @Test
    public void bidIsRejectedWhenOneLotIsMissing() {
        rest(1, ASK, 100, 2);
        rest(2, ASK, 101, 3);

        assertRejected(BID, 101, 6);
        assertVolumes(ASK, 2, 3);
    }

    @Test
    public void askIsRejectedWhenOneLotIsMissing() {
        rest(1, BID, 101, 2);
        rest(2, BID, 100, 3);

        assertRejected(ASK, 100, 6);
        assertVolumes(BID, 2, 3);
    }

    @Test
    public void bidIsRejectedWhenTheVolumeIsAboveThePriceCap() {
        rest(1, ASK, 100, 2);
        rest(2, ASK, 101, 3);

        assertRejected(BID, 100, 3);
        assertVolumes(ASK, 2, 3);
    }

    @Test
    public void askIsRejectedWhenTheVolumeIsBelowThePriceCap() {
        rest(1, BID, 101, 2);
        rest(2, BID, 100, 3);

        assertRejected(ASK, 101, 3);
        assertVolumes(BID, 2, 3);
    }

    @Test
    public void isRejectedWhenTheBookIsEmpty() {
        assertRejected(BID, 100, 1);
        assertRejected(ASK, 100, 1);
    }

    @Test
    public void onlyTheRemainingVolumeOfAnOrderCounts() {
        rest(1, ASK, 100, 5);
        assertFilledLikeIoc(BID, 100, 2);

        assertRejected(BID, 100, 4);
        assertFilledLikeIoc(BID, 100, 3);
        assertVolumes(ASK);
    }

    @Test
    public void canFillWhenTheTotalVolumeDoesNotFitALong() {
        rest(1, ASK, 100, 1);
        rest(2, ASK, 101, Long.MAX_VALUE);

        assertFilledLikeIoc(BID, 101, Long.MAX_VALUE);
        assertVolumes(ASK, 1);
    }

    private void rest(final long id, final byte action, final long price, final long size) {
        book.place(id, action, ORDER_TYPE_GTC, price, size);
        iocBook.place(id, action, ORDER_TYPE_GTC, price, size);
        assertNotNull(book.orders.getOrderById(id));
    }

    private void assertFilledLikeIoc(final byte action, final long price, final long size) {
        book.place(1000, action, ORDER_TYPE_FOK, price, size);
        iocBook.place(1000, action, ORDER_TYPE_IOC, price, size);

        assertEquals(MATCHER_EVENT_TRADE, book.response.getByte(RESPONSE_FIRST_MSG_OFFSET));
        assertArrayEquals(iocBook.responseBytes(), book.responseBytes());
    }

    private void assertRejected(final byte action, final long price, final long size) {
        book.place(1000, action, ORDER_TYPE_FOK, price, size);

        assertEquals(MATCHING_SUCCESS, book.response.getShort(0));
        assertEquals(RESPONSE_FIRST_MSG_OFFSET + REJECT_EVENT_SIZE, book.response.getInt(RESPONSE_CODE_SIZE));
        assertEquals(MATCHER_EVENT_REJECT, book.response.getByte(RESPONSE_FIRST_MSG_OFFSET));
        assertEquals(size, book.response.getLong(RESPONSE_FIRST_MSG_OFFSET + 1));
        assertEquals(price, book.response.getLong(RESPONSE_FIRST_MSG_OFFSET + 9));
    }

    // from the best price
    private void assertVolumes(final byte action, final long... expected) {
        final var snapshot = book.orders.getL2MarketDataSnapshot();
        assertArrayEquals(expected, action == ASK ? snapshot.askVolumes : snapshot.bidVolumes);
        // the order itself never rests in the book
        assertEquals(0, book.orders.getOrdersNum(action == ASK ? OrderAction.BID : OrderAction.ASK));
    }

    private static class Book {

        private final ExpandableArrayBuffer response = new ExpandableArrayBuffer();
        private final OrderBookNaiveImpl<?> orders = new OrderBookNaiveImpl<>(null, false, response);

        private void place(final long id, final byte action, final byte type, final long price, final long size) {
            final var command = new ExpandableArrayBuffer(PLACE_OFFSET_END);
            command.putLong(PLACE_OFFSET_UID, 1);
            command.putLong(PLACE_OFFSET_ORDER_ID, id);
            command.putLong(PLACE_OFFSET_PRICE, price);
            command.putLong(PLACE_OFFSET_RESERVED_BID_PRICE, price);
            command.putLong(PLACE_OFFSET_SIZE, size);
            command.putByte(PLACE_OFFSET_ACTION, action);
            command.putByte(PLACE_OFFSET_TYPE, type);
            orders.newOrder(command, 0);
            orders.validateInternalState();
        }

        private byte[] responseBytes() {
            return Arrays.copyOf(response.byteArray(), response.getInt(RESPONSE_CODE_SIZE));
        }
    }
}
