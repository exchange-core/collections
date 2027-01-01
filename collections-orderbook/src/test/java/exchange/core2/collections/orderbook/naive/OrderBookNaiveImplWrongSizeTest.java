package exchange.core2.collections.orderbook.naive;

import exchange.core2.collections.orderbook.IOrderBook;
import exchange.core2.collections.orderbook.ISymbolSpecification;
import exchange.core2.collections.orderbook.L2MarketData;
import exchange.core2.collections.orderbook.OrderAction;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(Parameterized.class)
public class OrderBookNaiveImplWrongSizeTest {

    private static final long MAKER_UID = 1L;
    private static final long TAKER_UID = 2L;
    private static final long MAKER_ORDER_ID = 1L;
    private static final long INVALID_ORDER_ID = 2L;
    private static final long PRIMING_ORDER_ID = 3L;
    private static final long RESTING_PRICE = 100L;
    private static final long RESTING_SIZE = 10L;
    private static final byte UNSUPPORTED_ORDER_TYPE = 99;

    private static final ISymbolSpecification SPEC = new ISymbolSpecification() {
        @Override
        public boolean isExchangeType() {
            return true;
        }

        @Override
        public int stateHash() {
            return 1;
        }
    };

    private final long invalidSize;
    private final byte orderType;
    private final boolean withMatchingOrder;
    private final OrderAction action;

    private final MutableDirectBuffer command = new UnsafeBuffer(new byte[PLACE_OFFSET_END]);
    private final MutableDirectBuffer response = new UnsafeBuffer(new byte[1024]);
    private IOrderBook<ISymbolSpecification> orderBook;

    @Parameterized.Parameters(name = "size={0}, type={1}, matching={2}, action={3}")
    public static Collection<Object[]> parameters() {
        final long[] sizes = {0L, -1L, Long.MIN_VALUE};
        final byte[] types = {ORDER_TYPE_GTC, ORDER_TYPE_IOC, ORDER_TYPE_FOK_BUDGET, UNSUPPORTED_ORDER_TYPE};
        final boolean[] bookStates = {false, true};
        final List<Object[]> cases = new ArrayList<>();
        for (final long size : sizes) {
            for (final byte type : types) {
                for (final boolean matching : bookStates) {
                    for (final OrderAction side : OrderAction.values()) {
                        cases.add(new Object[]{size, type, matching, side});
                    }
                }
            }
        }
        return cases;
    }

    public OrderBookNaiveImplWrongSizeTest(final long invalidSize,
                                           final byte orderType,
                                           final boolean withMatchingOrder,
                                           final OrderAction action) {
        this.invalidSize = invalidSize;
        this.orderType = orderType;
        this.withMatchingOrder = withMatchingOrder;
        this.action = action;
    }

    @Before
    public void setUp() {
        orderBook = new OrderBookNaiveImpl<>(SPEC, false, response);
    }

    @Test
    public void shouldRejectNonPositiveSizeWithoutEventsOrBookChanges() {
        if (withMatchingOrder) {
            // Seed a resting opposite order that would match a valid incoming order.
            final OrderAction makerAction = action.opposite();
            place(MAKER_UID, MAKER_ORDER_ID, makerAction, ORDER_TYPE_GTC, RESTING_PRICE, RESTING_PRICE, RESTING_SIZE + 1L);
            // Execute a small IOC trade so the response buffer holds a prior event.
            place(TAKER_UID, PRIMING_ORDER_ID, action, ORDER_TYPE_IOC, RESTING_PRICE, RESTING_PRICE, 1L);
        } else {
            // Trigger an IOC reject event on the empty book so the response buffer is non-empty.
            place(TAKER_UID, PRIMING_ORDER_ID, action, ORDER_TYPE_IOC, RESTING_PRICE, RESTING_PRICE, 1L);
        }
        assertTrue("expected prior event in response buffer", response.getInt(RESPONSE_CODE_SIZE) > RESPONSE_FIRST_MSG_OFFSET);

        final L2MarketData snapshotBefore = orderBook.getL2MarketDataSnapshot();
        final int stateHashBefore = orderBook.stateHash();
        final int asksBefore = orderBook.getOrdersNum(OrderAction.ASK);
        final int bidsBefore = orderBook.getOrdersNum(OrderAction.BID);
        final long askVolumeBefore = orderBook.getTotalOrdersVolume(OrderAction.ASK);
        final long bidVolumeBefore = orderBook.getTotalOrdersVolume(OrderAction.BID);

        final long price = orderType == ORDER_TYPE_FOK_BUDGET ? RESTING_PRICE * RESTING_SIZE : RESTING_PRICE;
        place(TAKER_UID, INVALID_ORDER_ID, action, orderType, price, price, invalidSize);

        assertEquals(MATCHING_PLACE_FAILED_WRONG_SIZE, response.getShort(0));
        assertEquals(RESPONSE_FIRST_MSG_OFFSET, response.getInt(RESPONSE_CODE_SIZE));

        assertEquals(snapshotBefore, orderBook.getL2MarketDataSnapshot());
        assertEquals(stateHashBefore, orderBook.stateHash());
        assertEquals(asksBefore, orderBook.getOrdersNum(OrderAction.ASK));
        assertEquals(bidsBefore, orderBook.getOrdersNum(OrderAction.BID));
        assertEquals(askVolumeBefore, orderBook.getTotalOrdersVolume(OrderAction.ASK));
        assertEquals(bidVolumeBefore, orderBook.getTotalOrdersVolume(OrderAction.BID));
        assertNull(orderBook.getOrderById(INVALID_ORDER_ID));
        if (withMatchingOrder) {
            assertEquals(RESTING_SIZE + 1L, orderBook.getOrderById(MAKER_ORDER_ID).getSize());
            assertEquals(1L, orderBook.getOrderById(MAKER_ORDER_ID).getFilled());
        }
        orderBook.validateInternalState();
    }

    private void place(final long uid,
                       final long orderId,
                       final OrderAction side,
                       final byte type,
                       final long price,
                       final long reserveBidPrice,
                       final long size) {
        command.putLong(PLACE_OFFSET_UID, uid);
        command.putLong(PLACE_OFFSET_ORDER_ID, orderId);
        command.putLong(PLACE_OFFSET_PRICE, price);
        command.putLong(PLACE_OFFSET_RESERVED_BID_PRICE, reserveBidPrice);
        command.putLong(PLACE_OFFSET_SIZE, size);
        command.putByte(PLACE_OFFSET_ACTION, (byte) (side == OrderAction.ASK ? 0 : 1));
        command.putByte(PLACE_OFFSET_TYPE, type);
        orderBook.newOrder(command, 0);
    }
}
