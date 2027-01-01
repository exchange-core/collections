package exchange.core2.collections.orderbook.naive;

import exchange.core2.collections.orderbook.IOrder;
import exchange.core2.collections.orderbook.ISymbolSpecification;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.Random;

import static exchange.core2.collections.orderbook.IOrderBook.*;
import static org.junit.Assert.assertTrue;

public class OrderBookNaiveImplRandomizedTest {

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

    @Test
    public void validatesAfterEveryRandomCommand() {
        for (long seed : new long[]{1, 42, 100, 0x5EEDC0DEL}) {
            Random random = new Random(seed);
            ExpandableArrayBuffer command = new ExpandableArrayBuffer();
            OrderBookNaiveImpl<ISymbolSpecification> book =
                    new OrderBookNaiveImpl<>(SPEC, false, new ExpandableArrayBuffer());
            int duplicateGtcOrders = 0;
            int[] existingOrderCommands = new int[3];

            for (int step = 0; step < 30_000; step++) {
                // A small ID range exercises duplicates and reuses IDs after orders leave the book.
                long orderId = random.nextInt(128) - 64;
                int operation = random.nextInt(6);
                IOrder existing = book.getOrderById(orderId);
                long uid = existing == null ? 1 + random.nextInt(4) : existing.getUid();
                long price = 80 + random.nextInt(61);
                long size = 1 + random.nextInt(20);

                try {
                    switch (operation) {
                        case 0:
                        case 1:
                        case 2:
                            byte type = operation == 0 ? ORDER_TYPE_GTC
                                    : operation == 1 ? ORDER_TYPE_IOC
                                    : random.nextBoolean() ? ORDER_TYPE_FOK : ORDER_TYPE_FOK_BUDGET;
                            if (type == ORDER_TYPE_GTC && existing != null) {
                                duplicateGtcOrders++;
                            }
                            command.putLong(PLACE_OFFSET_UID, uid);
                            command.putLong(PLACE_OFFSET_ORDER_ID, orderId);
                            command.putLong(PLACE_OFFSET_PRICE, type == ORDER_TYPE_FOK_BUDGET ? price * size : price);
                            command.putLong(PLACE_OFFSET_RESERVED_BID_PRICE, 140);
                            command.putLong(PLACE_OFFSET_SIZE, size);
                            command.putByte(PLACE_OFFSET_ACTION, (byte) random.nextInt(2));
                            command.putByte(PLACE_OFFSET_TYPE, type);
                            book.newOrder(command, 0);
                            break;
                        case 3:
                            command.putLong(CANCEL_OFFSET_UID, uid);
                            command.putLong(CANCEL_OFFSET_ORDER_ID, orderId);
                            book.cancelOrder(command, 0);
                            break;
                        case 4:
                            command.putLong(REDUCE_OFFSET_UID, uid);
                            command.putLong(REDUCE_OFFSET_ORDER_ID, orderId);
                            command.putLong(REDUCE_OFFSET_SIZE, size);
                            book.reduceOrder(command, 0);
                            break;
                        case 5:
                            command.putLong(MOVE_OFFSET_UID, uid);
                            command.putLong(MOVE_OFFSET_ORDER_ID, orderId);
                            command.putLong(MOVE_OFFSET_PRICE, price);
                            book.moveOrder(command, 0);
                            break;
                        default:
                            throw new AssertionError(operation);
                    }
                    book.validateInternalState();
                    if (operation >= 3 && existing != null) {
                        existingOrderCommands[operation - 3]++;
                    }
                } catch (RuntimeException | AssertionError error) {
                    throw new AssertionError("seed=" + seed + ", step=" + step
                            + ", operation=" + operation + ", orderId=" + orderId, error);
                }
            }

            assertTrue("No duplicate GTC orders for seed=" + seed, duplicateGtcOrders > 0);
            for (int operation = 0; operation < existingOrderCommands.length; operation++) {
                assertTrue("No existing-order command " + (operation + 3) + " for seed=" + seed,
                        existingOrderCommands[operation] > 0);
            }
        }
    }
}
