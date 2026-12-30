package exchange.core2.collections.orderbook.naive;

import exchange.core2.collections.orderbook.ISymbolSpecification;
import exchange.core2.collections.orderbook.L2MarketData;
import exchange.core2.collections.orderbook.OrderAction;
import exchange.core2.collections.orderbook.OrderBookEventsHelper;
import org.agrona.ExpandableArrayBuffer;
import org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.NavigableMap;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.*;

@RunWith(Parameterized.class)
public class OrderBookNaiveImplValidationTest {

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

    private final OrderAction side;
    private final ExpandableArrayBuffer command = new ExpandableArrayBuffer();
    private final ExpandableArrayBuffer response = new ExpandableArrayBuffer();
    private OrderBookNaiveImpl<ISymbolSpecification> book;

    @Parameterized.Parameters(name = "{0}")
    public static Object[] sides() {
        return OrderAction.values();
    }

    public OrderBookNaiveImplValidationTest(OrderAction side) {
        this.side = side;
    }

    @Before
    public void setUp() {
        book = new OrderBookNaiveImpl<>(SPEC, false, response);
    }

    @Test
    public void acceptsEmptyBook() {
        book.validateInternalState();
    }

    @Test
    public void leavesValidBookUnchanged() {
        place(42, side, 100, 10, ORDER_TYPE_GTC);
        place(43, side.opposite(), 100, 3, ORDER_TYPE_IOC);
        place(44, side, 100, 5, ORDER_TYPE_GTC);
        place(45, side.opposite(), side == OrderAction.ASK ? 90 : 110, 4, ORDER_TYPE_GTC);

        L2MarketData snapshot = book.getL2MarketDataSnapshot();
        int stateHash = book.stateHash();
        NaivePendingOrder order = (NaivePendingOrder) book.getOrderById(42);
        assertEquals(3, order.filled);

        book.validateInternalState();

        assertEquals(snapshot, book.getL2MarketDataSnapshot());
        assertEquals(stateHash, book.stateHash());
        assertSame(order, book.getOrderById(42));
    }

    @Test
    public void rejectsOrderMissingFromIndex() throws ReflectiveOperationException {
        placeRestingOrder();
        index().remove(42);
        assertInvalid("42");
    }

    @Test
    public void rejectsDifferentOrderInstanceInIndex() throws ReflectiveOperationException {
        placeRestingOrder();
        index().put(42, pendingOrder(42, side, 100));
        assertInvalid("42");
    }

    @Test
    public void rejectsIndexedOrderWithoutLevel() throws ReflectiveOperationException {
        index().put(42, pendingOrder(42, side, 100));
        assertInvalid("42");
    }

    @Test
    public void rejectsIndexedOrderMissingFromExistingLevel() throws ReflectiveOperationException {
        placeRestingOrder();
        place(43, side, 100, 10, ORDER_TYPE_GTC);
        levels(side).get(100L).remove(43, 1);
        assertInvalid("43");
    }

    @Test
    public void rejectsIndexEntryUnderWrongId() throws ReflectiveOperationException {
        NaivePendingOrder order = placeRestingOrder();
        index().put(43, order);
        assertInvalid("43");
    }

    @Test
    public void rejectsLevelUnderWrongPrice() throws ReflectiveOperationException {
        placeRestingOrder();
        NavigableMap<Long, OrdersBucketNaive> levels = levels(side);
        levels.put(101L, levels.remove(100L));
        assertInvalid("101");
    }

    @Test
    public void rejectsOrderAtWrongPrice() {
        placeRestingOrder().price = 101;
        assertInvalid("42");
    }

    @Test
    public void rejectsOrderOnWrongSide() throws ReflectiveOperationException {
        placeRestingOrder();
        levels(side.opposite()).put(100L, levels(side).remove(100L));
        assertInvalid("42");
    }

    @Test
    public void rejectsNegativeFilledSize() throws ReflectiveOperationException {
        NaivePendingOrder order = placeRestingOrder();
        order.filled = -1;
        levels(side).get(100L).reduceSize(-1);
        assertInvalid("42");
    }

    @Test
    public void rejectsFullyFilledOrder() throws ReflectiveOperationException {
        NaivePendingOrder order = placeRestingOrder();
        order.filled = order.size;
        levels(side).get(100L).reduceSize(order.filled);
        assertInvalid("42");
    }

    @Test
    public void rejectsOverfilledOrder() throws ReflectiveOperationException {
        NaivePendingOrder order = placeRestingOrder();
        order.filled = order.size + 1;
        levels(side).get(100L).reduceSize(order.filled);
        assertInvalid("42");
    }

    @Test
    public void rejectsEmptyLevel() throws ReflectiveOperationException {
        levels(side).put(100L, new OrdersBucketNaive(100, new OrderBookEventsHelper(response)));
        assertInvalid("100");
    }

    @Test
    public void rejectsLockedBook() throws ReflectiveOperationException {
        placeRestingOrder();
        addOppositeLevel(100);
        assertInvalid("100");
    }

    @Test
    public void rejectsCrossedBook() throws ReflectiveOperationException {
        placeRestingOrder();
        addOppositeLevel(side == OrderAction.ASK ? 101 : 99);
        assertInvalid("100");
    }

    @Test
    public void namesLevelWithIncorrectVolume() throws ReflectiveOperationException {
        placeRestingOrder();
        levels(side).get(100L).reduceSize(1);
        assertInvalid("100");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void rejectsDuplicateOrderUnderWrongBucketKey() throws ReflectiveOperationException {
        NaivePendingOrder order = placeRestingOrder();
        OrdersBucketNaive level = levels(side).get(100L);
        Field field = OrdersBucketNaive.class.getDeclaredField("entries");
        field.setAccessible(true);
        Map<Long, NaivePendingOrder> entries = (Map<Long, NaivePendingOrder>) field.get(level);
        entries.put(43L, order);
        level.reduceSize(-order.size);
        assertInvalid("43");
    }

    private void assertInvalid(String subject) {
        IllegalStateException error = assertThrows(IllegalStateException.class, book::validateInternalState);
        assertTrue(error.getMessage(), error.getMessage().contains(subject));
    }

    private NaivePendingOrder placeRestingOrder() {
        place(42, side, 100, 10, ORDER_TYPE_GTC);
        return (NaivePendingOrder) book.getOrderById(42);
    }

    private void place(long orderId, OrderAction action, long price, long size, byte type) {
        command.putLong(PLACE_OFFSET_UID, 1);
        command.putLong(PLACE_OFFSET_ORDER_ID, orderId);
        command.putLong(PLACE_OFFSET_PRICE, price);
        command.putLong(PLACE_OFFSET_RESERVED_BID_PRICE, price);
        command.putLong(PLACE_OFFSET_SIZE, size);
        command.putByte(PLACE_OFFSET_ACTION, (byte) (action == OrderAction.ASK ? 0 : 1));
        command.putByte(PLACE_OFFSET_TYPE, type);
        book.newOrder(command, 0);
    }

    private NaivePendingOrder pendingOrder(long orderId, OrderAction action, long price) {
        return new NaivePendingOrder(orderId, price, 10, 0, price, action, 1, 0);
    }

    private void addOppositeLevel(long price) throws ReflectiveOperationException {
        NaivePendingOrder order = pendingOrder(43, side.opposite(), price);
        OrdersBucketNaive level = new OrdersBucketNaive(price, new OrderBookEventsHelper(response));
        level.put(order);
        levels(side.opposite()).put(price, level);
        index().put(order.orderId, order);
    }

    @SuppressWarnings("unchecked")
    private LongObjectHashMap<NaivePendingOrder> index() throws ReflectiveOperationException {
        return (LongObjectHashMap<NaivePendingOrder>) field("idMap");
    }

    @SuppressWarnings("unchecked")
    private NavigableMap<Long, OrdersBucketNaive> levels(OrderAction action) throws ReflectiveOperationException {
        return (NavigableMap<Long, OrdersBucketNaive>) field(action == OrderAction.ASK ? "askBuckets" : "bidBuckets");
    }

    private Object field(String name) throws ReflectiveOperationException {
        Field field = OrderBookNaiveImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(book);
    }
}
