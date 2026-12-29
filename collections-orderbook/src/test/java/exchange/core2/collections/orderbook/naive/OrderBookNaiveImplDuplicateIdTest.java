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
import static org.junit.Assert.assertNull;

public class OrderBookNaiveImplDuplicateIdTest {

    private static final long UID = 1L;
    private static final long MAKER_UID = 2L;

    private final MutableDirectBuffer command = new UnsafeBuffer(new byte[128]);
    private final MutableDirectBuffer response = new UnsafeBuffer(new byte[1024]);

    private IOrderBook<ISymbolSpecification> orderBook;

    @Before
    public void before() {
        orderBook = new OrderBookNaiveImpl<>(null, false, response);
    }

    @Test
    public void shouldNotPlaceDuplicateOrder() {
        placeGtc(UID, 1L, OrderAction.BID, 100L, 5L);
        placeGtc(UID, 1L, OrderAction.BID, 90L, 7L);

        assertOnlyFirstBidLeft(100L);
    }

    @Test
    public void shouldNotPlaceDuplicateOrderAtSamePrice() {
        placeGtc(UID, 1L, OrderAction.BID, 100L, 5L);
        placeGtc(UID, 1L, OrderAction.BID, 100L, 7L);

        assertOnlyFirstBidLeft(100L);
    }

    @Test
    public void shouldMatchDuplicateOrderButNotPlaceRemainingSize() {
        placeGtc(UID, 1L, OrderAction.BID, 90L, 5L);
        placeGtc(MAKER_UID, 2L, OrderAction.ASK, 100L, 3L);

        // 3 of 7 lots are matched, the remaining 4 are rejected
        placeGtc(UID, 1L, OrderAction.BID, 100L, 7L);

        assertEquals(0, orderBook.getOrdersNum(OrderAction.ASK));
        assertNull(orderBook.getOrderById(2L));
        assertOnlyFirstBidLeft(90L);
    }

    private void assertOnlyFirstBidLeft(final long price) {
        orderBook.validateInternalState();
        assertEquals(1, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(5L, orderBook.getTotalOrdersVolume(OrderAction.BID));
        assertEquals(price, orderBook.getOrderById(1L).getPrice());

        // the first order can still be cancelled
        command.putLong(IOrderBook.CANCEL_OFFSET_UID, UID);
        command.putLong(IOrderBook.CANCEL_OFFSET_ORDER_ID, 1L);
        orderBook.cancelOrder(command, 0);

        assertEquals(0, orderBook.getOrdersNum(OrderAction.BID));
        assertNull(orderBook.getOrderById(1L));
    }

    private void placeGtc(final long uid,
                          final long orderId,
                          final OrderAction action,
                          final long price,
                          final long size) {

        command.putLong(IOrderBook.PLACE_OFFSET_UID, uid);
        command.putLong(IOrderBook.PLACE_OFFSET_ORDER_ID, orderId);
        command.putLong(IOrderBook.PLACE_OFFSET_PRICE, price);
        command.putLong(IOrderBook.PLACE_OFFSET_RESERVED_BID_PRICE, price);
        command.putLong(IOrderBook.PLACE_OFFSET_SIZE, size);
        command.putByte(IOrderBook.PLACE_OFFSET_ACTION, (byte) (action == OrderAction.ASK ? 0 : 1));
        command.putByte(IOrderBook.PLACE_OFFSET_TYPE, IOrderBook.ORDER_TYPE_GTC);
        orderBook.newOrder(command, 0);
    }
}
