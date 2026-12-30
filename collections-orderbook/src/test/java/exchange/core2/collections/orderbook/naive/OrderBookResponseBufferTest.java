package exchange.core2.collections.orderbook.naive;

import exchange.core2.collections.orderbook.ISymbolSpecification;
import org.agrona.BitUtil;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.assertEquals;

public class OrderBookResponseBufferTest {

    private static final byte ASK = 0;
    private static final byte BID = 1;
    private static final int TRADE_SIZE = 3 * BitUtil.SIZE_OF_BYTE + 5 * BitUtil.SIZE_OF_LONG;
    private static final int REDUCE_SIZE = 3 * BitUtil.SIZE_OF_BYTE + 3 * BitUtil.SIZE_OF_LONG;
    private static final int REJECT_SIZE = BitUtil.SIZE_OF_BYTE + 3 * BitUtil.SIZE_OF_LONG;

    private final UnsafeBuffer response = new UnsafeBuffer(new byte[512]);
    private final OrderBookNaiveImpl<ISymbolSpecification> book = new OrderBookNaiveImpl<>(new ISymbolSpecification() {
        @Override
        public boolean isExchangeType() {
            return false;
        }

        @Override
        public int stateHash() {
            return 0;
        }
    }, false, response);

    @Test
    public void tradePreservesHeaderAndAllFields() {
        place(11, 101, 100, 5, ASK, ORDER_TYPE_GTC);
        place(22, 202, 105, 5, BID, ORDER_TYPE_IOC);

        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET + TRADE_SIZE);
        assertTrade(RESPONSE_FIRST_MSG_OFFSET, true, true, 101, 11, 5, 100, 105);
        book.validateInternalState();
    }

    @Test
    public void partialTradePreservesCompletionFlags() {
        place(11, 101, 100, 5, ASK, ORDER_TYPE_GTC);
        place(22, 202, 105, 2, BID, ORDER_TYPE_IOC);

        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET + TRADE_SIZE);
        assertTrade(RESPONSE_FIRST_MSG_OFFSET, true, false, 101, 11, 2, 100, 105);
        book.validateInternalState();
    }

    @Test
    public void reduceAndCancelPreserveTheirHeaderAndFields() {
        place(11, 101, 100, 7, BID, ORDER_TYPE_GTC);
        UnsafeBuffer reduce = new UnsafeBuffer(new byte[REDUCE_OFFSET_END]);
        reduce.putLong(REDUCE_OFFSET_UID, 11);
        reduce.putLong(REDUCE_OFFSET_ORDER_ID, 101);
        reduce.putLong(REDUCE_OFFSET_SIZE, 3);
        book.reduceOrder(reduce, 0);

        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET + REDUCE_SIZE);
        assertReduce(RESPONSE_FIRST_MSG_OFFSET, false, BID, 3, 100, 7);

        cancel(11, 101);
        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET + REDUCE_SIZE);
        assertReduce(RESPONSE_FIRST_MSG_OFFSET, true, BID, 4, 100, 7);
        book.validateInternalState();
    }

    @Test
    public void rejectedIocPreservesHeaderAndAllFields() {
        place(11, 101, 100, 5, BID, ORDER_TYPE_IOC);

        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET + REJECT_SIZE);
        assertReject(RESPONSE_FIRST_MSG_OFFSET, 5, 100, 100);
        book.validateInternalState();
    }

    @Test
    public void multipleEventsAreConsecutiveAfterTheHeader() {
        // One matching price level with two makers; this isolates response
        // framing from the separate multi-price-level matching behavior.
        place(11, 101, 100, 2, ASK, ORDER_TYPE_GTC);
        place(12, 102, 100, 3, ASK, ORDER_TYPE_GTC);
        place(22, 202, 105, 6, BID, ORDER_TYPE_IOC);

        int first = RESPONSE_FIRST_MSG_OFFSET;
        int second = first + TRADE_SIZE;
        int third = second + TRADE_SIZE;
        assertResponse(MATCHING_SUCCESS, third + REJECT_SIZE);
        assertTrade(first, false, true, 101, 11, 2, 100, 105);
        assertTrade(second, false, true, 102, 12, 3, 100, 105);
        assertReject(third, 1, 105, 105);
        book.validateInternalState();
    }

    @Test
    public void newResponseResetsOffsetEvenWhenNoEventsAreWritten() {
        place(11, 101, 100, 5, BID, ORDER_TYPE_IOC);
        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET + REJECT_SIZE);

        place(11, 102, 90, 7, BID, ORDER_TYPE_GTC);
        assertResponse(MATCHING_SUCCESS, RESPONSE_FIRST_MSG_OFFSET);

        cancel(99, 102);
        assertResponse(MATCHING_UNKNOWN_ORDER_ID, RESPONSE_FIRST_MSG_OFFSET);
        book.validateInternalState();
    }

    private void place(long uid, long id, long price, long size, byte action, byte type) {
        UnsafeBuffer command = new UnsafeBuffer(new byte[PLACE_OFFSET_END]);
        command.putLong(PLACE_OFFSET_UID, uid);
        command.putLong(PLACE_OFFSET_ORDER_ID, id);
        command.putLong(PLACE_OFFSET_PRICE, price);
        // Use equal values so this test is independent of the separately
        // reported aliasing of size and reserved-price command offsets.
        command.putLong(PLACE_OFFSET_RESERVED_BID_PRICE, size);
        command.putLong(PLACE_OFFSET_SIZE, size);
        command.putByte(PLACE_OFFSET_ACTION, action);
        command.putByte(PLACE_OFFSET_TYPE, type);
        book.newOrder(command, 0);
    }

    private void cancel(long uid, long id) {
        UnsafeBuffer command = new UnsafeBuffer(new byte[CANCEL_OFFSET_END]);
        command.putLong(CANCEL_OFFSET_UID, uid);
        command.putLong(CANCEL_OFFSET_ORDER_ID, id);
        book.cancelOrder(command, 0);
    }

    private void assertResponse(short code, int end) {
        assertEquals("result code", code, response.getShort(0));
        assertEquals("end offset", end, response.getInt(RESPONSE_CODE_SIZE));
    }

    private void assertTrade(int start, boolean takerCompleted, boolean makerCompleted,
                             long id, long uid, long size, long price, long reservePrice) {
        assertEquals(MATCHER_EVENT_TRADE, response.getByte(start));
        assertEquals(takerCompleted ? 1 : 0, response.getByte(start + 1));
        assertEquals(makerCompleted ? 1 : 0, response.getByte(start + 2));
        int fields = start + 3;
        assertEquals(id, response.getLong(fields));
        assertEquals(uid, response.getLong(fields + BitUtil.SIZE_OF_LONG));
        assertEquals(size, response.getLong(fields + 2 * BitUtil.SIZE_OF_LONG));
        assertEquals(price, response.getLong(fields + 3 * BitUtil.SIZE_OF_LONG));
        assertEquals(reservePrice, response.getLong(fields + 4 * BitUtil.SIZE_OF_LONG));
    }

    private void assertReduce(int start, boolean completed, byte action,
                              long size, long price, long reservePrice) {
        assertEquals(MATCHER_EVENT_REDUCE, response.getByte(start));
        assertEquals(completed ? 1 : 0, response.getByte(start + 1));
        assertEquals(action, response.getByte(start + 2));
        int fields = start + 3;
        assertEquals(size, response.getLong(fields));
        assertEquals(price, response.getLong(fields + BitUtil.SIZE_OF_LONG));
        assertEquals(reservePrice, response.getLong(fields + 2 * BitUtil.SIZE_OF_LONG));
    }

    private void assertReject(int start, long size, long price, long reservePrice) {
        assertEquals(MATCHER_EVENT_REJECT, response.getByte(start));
        int fields = start + 1;
        assertEquals(size, response.getLong(fields));
        assertEquals(price, response.getLong(fields + BitUtil.SIZE_OF_LONG));
        assertEquals(reservePrice, response.getLong(fields + 2 * BitUtil.SIZE_OF_LONG));
    }
}
