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

The exact command layouts are documented in the javadoc on `IOrderBook`.

## Internal validation

`orderBook.validateInternalState()` checks the resting orders without changing the book. In
`OrderBookNaiveImpl` it checks both directions between the ID index and the price levels, including that
they refer to the same order objects. It also checks each order's ID, price, side and filled size, the
volume and non-emptiness of each level, and that the best bid is strictly below the best ask.

An inconsistency throws `IllegalStateException` naming the affected order or price level. Previously
only the sum of each level's remaining volume was checked, so a missing index entry could pass validation.
This is a full scan for diagnostics and tests; call it on the book's owning thread between commands.

The validation tests deliberately corrupt each part of the state on both sides of the book. A separate
test validates after every command in fixed-seed random sequences of GTC, IOC and FOK_BUDGET orders,
duplicate IDs, cancellations, reductions and moves; failures include the seed and command position.
