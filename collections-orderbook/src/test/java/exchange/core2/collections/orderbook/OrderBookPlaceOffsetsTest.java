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
package exchange.core2.collections.orderbook;

import exchange.core2.collections.orderbook.naive.OrderBookNaiveImpl;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

public class OrderBookPlaceOffsetsTest {

    private static final ISymbolSpecification EXCHANGE_SPEC = new ISymbolSpecification() {
        @Override
        public boolean isExchangeType() {
            return true;
        }

        @Override
        public int stateHash() {
            return 1;
        }
    };

    private static void putPlaceOrder(final MutableDirectBuffer buffer,
                                      final int offset,
                                      final long uid,
                                      final long orderId,
                                      final long price,
                                      final long reserveBidPrice,
                                      final long size,
                                      final OrderAction action,
                                      final byte orderType) {
        buffer.putLong(offset + IOrderBook.PLACE_OFFSET_UID, uid);
        buffer.putLong(offset + IOrderBook.PLACE_OFFSET_ORDER_ID, orderId);
        buffer.putLong(offset + IOrderBook.PLACE_OFFSET_PRICE, price);
        buffer.putLong(offset + IOrderBook.PLACE_OFFSET_RESERVED_BID_PRICE, reserveBidPrice);
        buffer.putLong(offset + IOrderBook.PLACE_OFFSET_SIZE, size);
        buffer.putByte(offset + IOrderBook.PLACE_OFFSET_ACTION, (byte) (action == OrderAction.BID ? 1 : 0));
        buffer.putByte(offset + IOrderBook.PLACE_OFFSET_TYPE, orderType);
    }

    @Test
    public void placeCommandFieldsDoNotOverlap() {
        assertEquals(0, IOrderBook.PLACE_OFFSET_UID);
        assertEquals(8, IOrderBook.PLACE_OFFSET_ORDER_ID);
        assertEquals(16, IOrderBook.PLACE_OFFSET_PRICE);
        assertEquals(24, IOrderBook.PLACE_OFFSET_RESERVED_BID_PRICE);
        assertEquals(32, IOrderBook.PLACE_OFFSET_SIZE);
        assertEquals(40, IOrderBook.PLACE_OFFSET_ACTION);
        assertEquals(41, IOrderBook.PLACE_OFFSET_TYPE);
        assertEquals(42, IOrderBook.PLACE_OFFSET_END);
    }

    @Test
    public void placeOrderKeepsEveryFieldAndMovesBelowReservedBidPrice() {
        final UnsafeBuffer results = new UnsafeBuffer(new byte[1024]);
        final OrderBookNaiveImpl<ISymbolSpecification> book =
                new OrderBookNaiveImpl<>(EXCHANGE_SPEC, false, results);

        final UnsafeBuffer place = new UnsafeBuffer(new byte[64]);
        putPlaceOrder(place, 0, 11L, 42L, 100L, 110L, 3L, OrderAction.BID, IOrderBook.ORDER_TYPE_GTC);

        book.newOrder(place, 0);

        assertEquals(IOrderBook.MATCHING_SUCCESS, results.getShort(0));
        assertEquals(1, book.getOrdersNum(OrderAction.BID));
        assertEquals(3L, book.getTotalOrdersVolume(OrderAction.BID));

        final IOrder order = book.getOrderById(42L);
        assertNotNull(order);
        assertEquals(11L, order.getUid());
        assertEquals(42L, order.getOrderId());
        assertEquals(100L, order.getPrice());
        assertEquals(3L, order.getSize());
        assertEquals(110L, order.getReserveBidPrice());
        assertEquals(OrderAction.BID, order.getAction());

        // a move to a price below the reserved bid price must be accepted
        final UnsafeBuffer move = new UnsafeBuffer(new byte[64]);
        move.putLong(IOrderBook.MOVE_OFFSET_UID, 11L);
        move.putLong(IOrderBook.MOVE_OFFSET_ORDER_ID, 42L);
        move.putLong(IOrderBook.MOVE_OFFSET_PRICE, 105L);
        book.moveOrder(move, 0);

        assertEquals(IOrderBook.MATCHING_SUCCESS, results.getShort(0));
        assertEquals(105L, book.getOrderById(42L).getPrice());
        book.validateInternalState();
    }
}
