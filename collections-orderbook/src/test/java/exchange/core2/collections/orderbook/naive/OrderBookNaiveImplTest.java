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

import exchange.core2.collections.orderbook.IOrder;
import exchange.core2.collections.orderbook.IOrderBook;
import exchange.core2.collections.orderbook.ISymbolSpecification;
import exchange.core2.collections.orderbook.L2MarketData;
import exchange.core2.collections.orderbook.OrderAction;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.Assert.*;

public class OrderBookNaiveImplTest {

    private OrderBookNaiveImpl<ISymbolSpecification> orderBook;
    private MutableDirectBuffer cmdBuffer;
    private MutableDirectBuffer resultsBuffer;

    @Before
    public void setUp() {
        ISymbolSpecification spec = new ISymbolSpecification() {
            @Override
            public boolean isExchangeType() {
                return true;
            }

            @Override
            public int stateHash() {
                return 1;
            }
        };
        cmdBuffer = new UnsafeBuffer(ByteBuffer.allocate(128));
        resultsBuffer = new UnsafeBuffer(ByteBuffer.allocate(4096));
        orderBook = new OrderBookNaiveImpl<>(spec, false, resultsBuffer);
    }

    private void placeGtc(long uid, long orderId, long price, long size, OrderAction action) {
        cmdBuffer.putLong(IOrderBook.PLACE_OFFSET_UID, uid);
        cmdBuffer.putLong(IOrderBook.PLACE_OFFSET_ORDER_ID, orderId);
        cmdBuffer.putLong(IOrderBook.PLACE_OFFSET_PRICE, price);
        cmdBuffer.putLong(IOrderBook.PLACE_OFFSET_SIZE, size);
        cmdBuffer.putByte(IOrderBook.PLACE_OFFSET_ACTION, (byte) (action == OrderAction.BID ? 1 : 0));
        cmdBuffer.putByte(IOrderBook.PLACE_OFFSET_TYPE, IOrderBook.ORDER_TYPE_GTC);
        orderBook.newOrder(cmdBuffer, 0);
    }

    private void cancel(long uid, long orderId) {
        cmdBuffer.putLong(IOrderBook.CANCEL_OFFSET_UID, uid);
        cmdBuffer.putLong(IOrderBook.CANCEL_OFFSET_ORDER_ID, orderId);
        orderBook.cancelOrder(cmdBuffer, 0);
    }

    @Test
    public void shouldPlaceGtcOrdersWithoutMatch() {
        placeGtc(101L, 1L, 100L, 10L, OrderAction.BID);
        assertEquals(IOrderBook.MATCHING_SUCCESS, resultsBuffer.getShort(0));

        placeGtc(102L, 2L, 110L, 5L, OrderAction.ASK);
        assertEquals(IOrderBook.MATCHING_SUCCESS, resultsBuffer.getShort(0));

        assertEquals(1, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(1, orderBook.getOrdersNum(OrderAction.ASK));
        assertEquals(10L, orderBook.getTotalOrdersVolume(OrderAction.BID));
        assertEquals(5L, orderBook.getTotalOrdersVolume(OrderAction.ASK));

        IOrder bid = orderBook.getOrderById(1L);
        assertNotNull(bid);
        assertEquals(100L, bid.getPrice());
        assertEquals(10L, bid.getSize());
        assertEquals(0L, bid.getFilled());

        IOrder ask = orderBook.getOrderById(2L);
        assertNotNull(ask);
        assertEquals(110L, ask.getPrice());
        assertEquals(5L, ask.getSize());
        assertEquals(0L, ask.getFilled());

        orderBook.validateInternalState();
    }

    @Test
    public void shouldBuildL2SnapshotAndFindUserOrders() {
        placeGtc(101L, 1L, 100L, 10L, OrderAction.BID);
        placeGtc(102L, 2L, 100L, 5L, OrderAction.BID);
        placeGtc(102L, 3L, 105L, 8L, OrderAction.BID);
        placeGtc(101L, 4L, 120L, 4L, OrderAction.ASK);
        placeGtc(103L, 5L, 115L, 6L, OrderAction.ASK);

        L2MarketData l2 = orderBook.getL2MarketDataSnapshot();
        assertArrayEquals(new long[]{105L, 100L}, l2.getBidPricesCopy());
        assertArrayEquals(new long[]{8L, 15L}, l2.getBidVolumesCopy());
        assertArrayEquals(new long[]{1L, 2L}, l2.getBidOrdersCopy());

        assertArrayEquals(new long[]{115L, 120L}, l2.getAskPricesCopy());
        assertArrayEquals(new long[]{6L, 4L}, l2.getAskVolumesCopy());
        assertArrayEquals(new long[]{1L, 1L}, l2.getAskOrdersCopy());

        L2MarketData topLevel = orderBook.getL2MarketDataSnapshot(1);
        assertArrayEquals(new long[]{105L}, topLevel.getBidPricesCopy());
        assertArrayEquals(new long[]{115L}, topLevel.getAskPricesCopy());

        List<IOrder> user101Orders = orderBook.findUserOrders(101L);
        Set<Long> user101Ids = user101Orders.stream()
                .map(IOrder::getOrderId)
                .collect(Collectors.toSet());
        assertEquals(Set.of(1L, 4L), user101Ids);
        assertTrue(orderBook.findUserOrders(999L).isEmpty());

        orderBook.validateInternalState();
    }

    @Test
    public void shouldMatchGtcPartiallyAndFullyAtSinglePriceLevel() {
        // Resting sell order: 10 @ 100
        placeGtc(101L, 1L, 100L, 10L, OrderAction.ASK);

        // Partial fill of resting ASK by smaller BID: 4 @ 100
        placeGtc(102L, 2L, 100L, 4L, OrderAction.BID);
        assertNull(orderBook.getOrderById(2L));
        assertEquals(0, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(1, orderBook.getOrdersNum(OrderAction.ASK));
        assertEquals(6L, orderBook.getTotalOrdersVolume(OrderAction.ASK));
        assertEquals(4L, orderBook.getOrderById(1L).getFilled());

        // Fill remaining 6 of ASK #1 and leave 3 of BID #3 resting
        placeGtc(103L, 3L, 100L, 9L, OrderAction.BID);
        assertNull(orderBook.getOrderById(1L));
        assertEquals(0, orderBook.getOrdersNum(OrderAction.ASK));
        assertEquals(0, orderBook.getTotalAskBuckets(10));
        assertEquals(1, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(3L, orderBook.getTotalOrdersVolume(OrderAction.BID));
        IOrder restingBid = orderBook.getOrderById(3L);
        assertNotNull(restingBid);
        assertEquals(9L, restingBid.getSize());
        assertEquals(6L, restingBid.getFilled());

        // Exact full match of remaining 3 on BID #3
        placeGtc(104L, 4L, 100L, 3L, OrderAction.ASK);
        assertNull(orderBook.getOrderById(3L));
        assertNull(orderBook.getOrderById(4L));
        assertEquals(0, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(0, orderBook.getOrdersNum(OrderAction.ASK));
        assertEquals(0L, orderBook.getTotalOrdersVolume(OrderAction.BID));
        assertEquals(0L, orderBook.getTotalOrdersVolume(OrderAction.ASK));

        orderBook.validateInternalState();
    }

    @Test
    public void shouldCancelOrderAndCleanUpEmptyBucket() {
        placeGtc(101L, 1L, 100L, 10L, OrderAction.BID);
        placeGtc(102L, 2L, 100L, 5L, OrderAction.BID);
        placeGtc(103L, 3L, 110L, 7L, OrderAction.ASK);

        // Cancel first of two orders at price 100 -> bucket remains
        cancel(101L, 1L);
        assertNull(orderBook.getOrderById(1L));
        assertNotNull(orderBook.getOrderById(2L));
        assertEquals(1, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(5L, orderBook.getTotalOrdersVolume(OrderAction.BID));
        assertEquals(1, orderBook.getTotalBidBuckets(10));

        // Cancel last BID at price 100 -> bucket removed
        cancel(102L, 2L);
        assertNull(orderBook.getOrderById(2L));
        assertEquals(0, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(0L, orderBook.getTotalOrdersVolume(OrderAction.BID));
        assertEquals(0, orderBook.getTotalBidBuckets(10));

        // Cancel ASK at price 110 -> ASK bucket removed
        cancel(103L, 3L);
        assertNull(orderBook.getOrderById(3L));
        assertEquals(0, orderBook.getOrdersNum(OrderAction.ASK));
        assertEquals(0L, orderBook.getTotalOrdersVolume(OrderAction.ASK));
        assertEquals(0, orderBook.getTotalAskBuckets(10));

        orderBook.validateInternalState();
    }

    @Test
    public void shouldRejectCancelForUnknownOrderAndWrongUser() {
        placeGtc(101L, 1L, 100L, 10L, OrderAction.BID);

        // Unknown order ID
        cancel(101L, 999L);
        assertEquals(IOrderBook.MATCHING_UNKNOWN_ORDER_ID, resultsBuffer.getShort(0));

        // Existing order ID, wrong user
        cancel(202L, 1L);
        assertEquals(IOrderBook.MATCHING_UNKNOWN_ORDER_ID, resultsBuffer.getShort(0));

        // Original order must remain untouched
        IOrder bid = orderBook.getOrderById(1L);
        assertNotNull(bid);
        assertEquals(10L, bid.getSize());
        assertEquals(1, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(10L, orderBook.getTotalOrdersVolume(OrderAction.BID));

        orderBook.validateInternalState();
    }

    @Test
    public void shouldHaveStableStateHash() {
        placeGtc(101L, 1L, 100L, 10L, OrderAction.BID);
        placeGtc(102L, 2L, 110L, 5L, OrderAction.ASK);

        // A constant, so that a JVM-dependent value in the hash is caught
        assertEquals(-641342517, orderBook.stateHash());
    }
}
