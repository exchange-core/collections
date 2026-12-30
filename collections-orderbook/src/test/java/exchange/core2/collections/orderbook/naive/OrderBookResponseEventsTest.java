/*
 * Copyright 2019 Maksim Zheravin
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
package exchange.core2.collections.orderbook.naive;

import exchange.core2.collections.orderbook.IOrderBook;
import exchange.core2.collections.orderbook.ISymbolSpecification;
import exchange.core2.collections.orderbook.OrderAction;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class OrderBookResponseEventsTest {

    private static final long UID = 1L;
    private static final long MAKER_UID = 2L;

    // event sizes, as written by OrderBookEventsHelper
    private static final int TRADE_EVENT_SIZE = 3 + 5 * Long.BYTES;
    private static final int REDUCE_EVENT_SIZE = 3 + 3 * Long.BYTES;
    private static final int REJECT_EVENT_SIZE = 1 + 3 * Long.BYTES;

    private final MutableDirectBuffer command = new UnsafeBuffer(new byte[128]);
    private final MutableDirectBuffer response = new UnsafeBuffer(new byte[1024]);

    private IOrderBook<ISymbolSpecification> orderBook;

    @Before
    public void before() {
        orderBook = new OrderBookNaiveImpl<>(null, false, response);
    }

    @Test
    public void shouldKeepResultCodeWhenNoEvents() {
        newOrder(MAKER_UID, 1L, OrderAction.ASK, IOrderBook.ORDER_TYPE_GTC, 100L, 5L);

        assertEquals(IOrderBook.MATCHING_SUCCESS, response.getShort(0));
        assertEquals(IOrderBook.RESPONSE_FIRST_MSG_OFFSET, endOffset());
    }

    @Test
    public void shouldWriteTradeEventAfterResultCode() {
        newOrder(MAKER_UID, 1L, OrderAction.ASK, IOrderBook.ORDER_TYPE_GTC, 100L, 5L);
        newOrder(UID, 2L, OrderAction.BID, IOrderBook.ORDER_TYPE_IOC, 100L, 5L);

        assertEquals(IOrderBook.MATCHING_SUCCESS, response.getShort(0));
        assertEquals(IOrderBook.RESPONSE_FIRST_MSG_OFFSET + TRADE_EVENT_SIZE, endOffset());

        final int event = IOrderBook.RESPONSE_FIRST_MSG_OFFSET;
        assertEquals(IOrderBook.MATCHER_EVENT_TRADE, response.getByte(event));
        assertEquals(1, response.getByte(event + 1)); // taker completed
        assertEquals(1, response.getByte(event + 2)); // maker completed
        assertEquals(1L, response.getLong(event + 3)); // maker order id
        assertEquals(MAKER_UID, response.getLong(event + 11)); // maker uid
        assertEquals(5L, response.getLong(event + 19)); // size
        assertEquals(100L, response.getLong(event + 27)); // price
        assertEquals(100L, response.getLong(event + 35)); // bidder hold price
    }

    @Test
    public void shouldWriteReduceEventAfterResultCodeOnCancel() {
        newOrder(UID, 1L, OrderAction.BID, IOrderBook.ORDER_TYPE_GTC, 100L, 5L);

        command.putLong(IOrderBook.CANCEL_OFFSET_UID, UID);
        command.putLong(IOrderBook.CANCEL_OFFSET_ORDER_ID, 1L);
        orderBook.cancelOrder(command, 0);

        assertEquals(IOrderBook.MATCHING_SUCCESS, response.getShort(0));
        assertEquals(IOrderBook.RESPONSE_FIRST_MSG_OFFSET + REDUCE_EVENT_SIZE, endOffset());

        final int event = IOrderBook.RESPONSE_FIRST_MSG_OFFSET;
        assertEquals(IOrderBook.MATCHER_EVENT_REDUCE, response.getByte(event));
        assertEquals(1, response.getByte(event + 1)); // completed
        assertEquals(1, response.getByte(event + 2)); // bid
        assertEquals(5L, response.getLong(event + 3)); // cancelled size
        assertEquals(100L, response.getLong(event + 11)); // price
        assertEquals(100L, response.getLong(event + 19)); // reserve bid price
    }

    @Test
    public void shouldWriteRejectEventAfterResultCode() {
        // IOC bid against an empty book: nothing to match, full size rejected
        newOrder(UID, 1L, OrderAction.BID, IOrderBook.ORDER_TYPE_IOC, 100L, 5L);

        assertEquals(IOrderBook.MATCHING_SUCCESS, response.getShort(0));
        assertEquals(IOrderBook.RESPONSE_FIRST_MSG_OFFSET + REJECT_EVENT_SIZE, endOffset());

        final int event = IOrderBook.RESPONSE_FIRST_MSG_OFFSET;
        assertEquals(IOrderBook.MATCHER_EVENT_REJECT, response.getByte(event));
        assertEquals(5L, response.getLong(event + 1)); // rejected size
        assertEquals(100L, response.getLong(event + 9)); // price
        assertEquals(100L, response.getLong(event + 17)); // bidder hold price
    }

    @Test
    public void shouldWriteSeveralEventsInARow() {
        newOrder(MAKER_UID, 1L, OrderAction.ASK, IOrderBook.ORDER_TYPE_GTC, 100L, 3L);
        newOrder(MAKER_UID, 2L, OrderAction.ASK, IOrderBook.ORDER_TYPE_GTC, 101L, 3L);
        newOrder(UID, 3L, OrderAction.BID, IOrderBook.ORDER_TYPE_IOC, 101L, 6L);

        assertEquals(IOrderBook.MATCHING_SUCCESS, response.getShort(0));
        assertEquals(IOrderBook.RESPONSE_FIRST_MSG_OFFSET + 2 * TRADE_EVENT_SIZE, endOffset());

        final int first = IOrderBook.RESPONSE_FIRST_MSG_OFFSET;
        assertEquals(IOrderBook.MATCHER_EVENT_TRADE, response.getByte(first));
        assertEquals(0, response.getByte(first + 1)); // taker not completed yet
        assertEquals(1, response.getByte(first + 2)); // maker completed
        assertEquals(1L, response.getLong(first + 3));
        assertEquals(3L, response.getLong(first + 19));
        assertEquals(100L, response.getLong(first + 27));

        final int second = first + TRADE_EVENT_SIZE;
        assertEquals(IOrderBook.MATCHER_EVENT_TRADE, response.getByte(second));
        assertEquals(1, response.getByte(second + 1)); // taker completed
        assertEquals(1, response.getByte(second + 2)); // maker completed
        assertEquals(2L, response.getLong(second + 3));
        assertEquals(3L, response.getLong(second + 19));
        assertEquals(101L, response.getLong(second + 27));
    }

    private int endOffset() {
        return response.getInt(IOrderBook.RESPONSE_CODE_SIZE);
    }

    private void newOrder(final long uid,
                          final long orderId,
                          final OrderAction action,
                          final byte orderType,
                          final long price,
                          final long size) {

        command.putLong(IOrderBook.PLACE_OFFSET_UID, uid);
        command.putLong(IOrderBook.PLACE_OFFSET_ORDER_ID, orderId);
        command.putLong(IOrderBook.PLACE_OFFSET_PRICE, price);
        command.putLong(IOrderBook.PLACE_OFFSET_RESERVED_BID_PRICE, price);
        command.putLong(IOrderBook.PLACE_OFFSET_SIZE, size);
        command.putByte(IOrderBook.PLACE_OFFSET_ACTION, (byte) (action == OrderAction.ASK ? 0 : 1));
        command.putByte(IOrderBook.PLACE_OFFSET_TYPE, orderType);
        orderBook.newOrder(command, 0);
    }
}
