package tests.pref;

import exchange.core2.collections.affinity.CpuAffinity;
import exchange.core2.collections.orderbook.IOrderBook;
import exchange.core2.collections.orderbook.ISymbolSpecification;
import exchange.core2.collections.orderbook.OrderAction;
import exchange.core2.collections.orderbook.naive.OrderBookNaiveImpl;
import org.agrona.concurrent.UnsafeBuffer;
import org.openjdk.jmh.annotations.*;

import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

import static exchange.core2.collections.orderbook.IOrderBook.*;

/**
 * Time per operation including restoration of consumed liquidity. Each invocation starts
 * with the same number of unit asks. Moves alternate between two prices.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED")
@State(Scope.Thread)
public class OrderBookJmh {
    private static final int SWEEP_LEVELS = 4;
    private static final byte ASK = 0;
    private static final byte BID = 1;

    @Param({"16", "256"})
    public int levels;

    @Param({"1", "8"})
    public int ordersPerLevel;

    private IOrderBook<ISymbolSpecification> book;
    private UnsafeBuffer[] asks;
    private UnsafeBuffer post, cancel, buyOne, sweep, moveOut, moveBack;
    private int first;
    private boolean moved;
    private CpuAffinity affinity;

    @Setup(Level.Trial)
    public void setup() {
        if (levels < SWEEP_LEVELS || ordersPerLevel < 1) {
            throw new IllegalArgumentException("Need at least four levels and one order per level");
        }
        if (System.getProperty("affinity.reserved") != null) {
            affinity = CpuAffinity.acquireCore();
        }
        final ISymbolSpecification symbol = new ISymbolSpecification() {
            public boolean isExchangeType() { return true; }
            public int stateHash() { return 1; }
        };
        final int depth = SWEEP_LEVELS * ordersPerLevel;
        book = new OrderBookNaiveImpl<>(symbol, false, new UnsafeBuffer(new byte[128 * depth + RESPONSE_FIRST_MSG_OFFSET]));
        final SplittableRandom random = new SplittableRandom(101);
        asks = new UnsafeBuffer[levels * ordersPerLevel];
        long price = 10000;
        for (int level = 0; level < levels; level++) {
            price += random.nextInt(1, 10);
            for (int i = 0; i < ordersPerLevel; i++) {
                final int index = level * ordersPerLevel + i;
                asks[index] = place(index + 1L, price, 1, ASK, ORDER_TYPE_GTC);
                book.newOrder(asks[index], 0);
            }
        }

        final long id = asks.length + 1L;
        post = place(id, 9999, 1, BID, ORDER_TYPE_GTC);
        cancel = new UnsafeBuffer(new byte[CANCEL_OFFSET_END]);
        cancel.putLong(CANCEL_OFFSET_UID, 2);
        cancel.putLong(CANCEL_OFFSET_ORDER_ID, id);
        buyOne = place(id, price, 1, BID, ORDER_TYPE_IOC);
        sweep = place(id, price, depth, BID, ORDER_TYPE_IOC);
        moveOut = move(asks.length, price + 1);
        moveBack = move(asks.length, price);
        // Exercise each command outside the measured region. A full sweep resets FIFO order.
        book.newOrder(post, 0);
        if (book.getOrdersNum(OrderAction.BID) != 1) {
            throw new IllegalStateException("Bid did not rest");
        }
        book.cancelOrder(cancel, 0);
        checkDepth();
        book.newOrder(buyOne, 0);
        if (book.getOrderById(1) != null || book.getOrdersNum(OrderAction.ASK) != asks.length - 1) {
            throw new IllegalStateException("Expected a single fill");
        }
        book.newOrder(asks[0], 0);
        book.newOrder(sweep, 0);
        if (book.getOrdersNum(OrderAction.ASK) != asks.length - depth) {
            throw new IllegalStateException("Expected a four-level sweep");
        }
        restoreLevels();
        moveOrder();
        checkDepth();
        moveOrder();
        checkDepth();
    }

    private static UnsafeBuffer place(long id, long price, long size, byte side, byte type) {
        final UnsafeBuffer cmd = new UnsafeBuffer(new byte[PLACE_OFFSET_END]);
        cmd.putLong(PLACE_OFFSET_UID, side == ASK ? 1 : 2);
        cmd.putLong(PLACE_OFFSET_ORDER_ID, id);
        cmd.putLong(PLACE_OFFSET_PRICE, price);
        cmd.putLong(PLACE_OFFSET_RESERVED_BID_PRICE, side == BID ? price : 0);
        cmd.putLong(PLACE_OFFSET_SIZE, size);
        cmd.putByte(PLACE_OFFSET_ACTION, side);
        cmd.putByte(PLACE_OFFSET_TYPE, type);
        return cmd;
    }

    private static UnsafeBuffer move(long id, long price) {
        final UnsafeBuffer cmd = new UnsafeBuffer(new byte[MOVE_OFFSET_END]);
        cmd.putLong(MOVE_OFFSET_UID, 1);
        cmd.putLong(MOVE_OFFSET_ORDER_ID, id);
        cmd.putLong(MOVE_OFFSET_PRICE, price);
        return cmd;
    }

    @Benchmark
    public void placeAndCancel() {
        book.newOrder(post, 0);
        book.cancelOrder(cancel, 0);
    }

    @Benchmark
    public void matchOneAndRestore() {
        book.newOrder(buyOne, 0);
        // The restored order goes to the back of the best price's FIFO queue.
        book.newOrder(asks[first], 0);
        if (++first == ordersPerLevel) {
            first = 0;
        }
    }

    @Benchmark
    public void sweepAndRestore() {
        book.newOrder(sweep, 0);
        restoreLevels();
    }

    private void restoreLevels() {
        for (int i = 0; i < SWEEP_LEVELS * ordersPerLevel; i++) {
            book.newOrder(asks[i], 0);
        }
    }

    @Benchmark
    public void moveOrder() {
        book.moveOrder(moved ? moveBack : moveOut, 0);
        moved = !moved;
    }

    @TearDown(Level.Iteration)
    public void checkDepth() {
        if (book.getOrdersNum(OrderAction.ASK) != asks.length
                || book.getTotalOrdersVolume(OrderAction.ASK) != asks.length
                || book.getOrdersNum(OrderAction.BID) != 0
                || book.getOrderById(asks.length).getPrice() != (moved ? moveOut : moveBack).getLong(MOVE_OFFSET_PRICE)) {
            throw new IllegalStateException("Order book drifted during benchmark");
        }
    }

    @TearDown(Level.Trial)
    public void close() {
        if (affinity != null) {
            affinity.close();
        }
    }
}
