# Order book

[exchange collections](../README.md) › Order book

`collections-orderbook` contains the `IOrderBook` interface and a naive reference implementation
(`OrderBookNaiveImpl`), with the price levels in a `TreeMap`. Commands are passed as flat binary
records inside an Agrona `DirectBuffer`, so the hot path stays allocation-free:

```java
import exchange.core2.collections.orderbook.IOrderBook;

orderBook.newOrder(buffer, offset);     // place (and match) an order
orderBook.cancelOrder(buffer, offset);  // cancel completely
orderBook.reduceOrder(buffer, offset);  // decrease size by N lots
orderBook.moveOrder(buffer, offset);    // move to a new price
```

To place a GTC order, write its fields at the `PLACE_OFFSET_` positions, submit the buffer and read the
result code from the start of the results buffer:

```java
import exchange.core2.collections.orderbook.IOrderBook;
import exchange.core2.collections.orderbook.ISymbolSpecification;
import exchange.core2.collections.orderbook.naive.OrderBookNaiveImpl;
import org.agrona.concurrent.UnsafeBuffer;

// symbolSpec is your ISymbolSpecification
UnsafeBuffer results = new UnsafeBuffer(new byte[1024]);
IOrderBook<ISymbolSpecification> orderBook = new OrderBookNaiveImpl<>(symbolSpec, false, results);

UnsafeBuffer command = new UnsafeBuffer(new byte[IOrderBook.PLACE_OFFSET_END]);
command.putLong(IOrderBook.PLACE_OFFSET_UID, 11L);
command.putLong(IOrderBook.PLACE_OFFSET_ORDER_ID, 42L);
command.putLong(IOrderBook.PLACE_OFFSET_PRICE, 100L);
command.putLong(IOrderBook.PLACE_OFFSET_RESERVED_BID_PRICE, 110L);
command.putLong(IOrderBook.PLACE_OFFSET_SIZE, 3L);
command.putByte(IOrderBook.PLACE_OFFSET_ACTION, (byte) 1); // 0 = ASK, 1 = BID
command.putByte(IOrderBook.PLACE_OFFSET_TYPE, IOrderBook.ORDER_TYPE_GTC);

orderBook.newOrder(command, 0);

short resultCode = results.getShort(0); // IOrderBook.MATCHING_SUCCESS
```

`MATCHING_SUCCESS` does not mean that the whole order was accepted: a rejected size, for example because the order
ID is already in the book, is reported as a `MATCHER_EVENT_REJECT` event after the result code.

The exact command layouts are documented in the javadoc on `IOrderBook`.
