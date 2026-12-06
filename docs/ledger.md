# Balances

[exchange collections](../README.md) › Balances

- [BalanceTable](#balancetable) stores balances under compound keys and applies batches across accounts.
- [AccountBalances](#accountbalances) keeps the open currencies of one account together.

## BalanceTable

`collections-ledger` contains `BalanceTable`: balances — an available and a reserved amount — under keys of a
fixed number of longs, (account, currency) or (user UUID, token, subaccount), in a [`LongTupleHashtable`](records.md#longtuplehashtable). Neither
amount ever goes below 0 and no sum overflows: an operation checks before it writes and returns a status — a
refusal is not an exception, and nothing allocates.

```java
import exchange.core2.collections.ledger.BalanceTable;

final BalanceTable balances = BalanceTable.builder()
        .keyLongs(2)                // (account, currency)
        .expectedSize(1_000_000)
        .build();

balances.deposit(balances.getOrCreate(buyer, USD), 1_000);        // OK

// an order holds what it may spend
balances.reserve(balances.find(buyer, USD), 500);                 // OK
int status = balances.reserve(balances.find(buyer, USD), 600);    // INSUFFICIENT_AVAILABLE, nothing changes
BalanceTable.statusName(status);                                  // "INSUFFICIENT_AVAILABLE"

// a trade: all the postings or none
final BalanceTable.Batch trade = balances.newBatch(8);  // made once, cleared and reused
trade.add(buyer, USD, 0, -240)       // (key, available delta, reserved delta): the buyer's hold spent
        .add(buyer, BTC, 1, 0)       // the base to the buyer - a new balance
        .add(seller, BTC, 0, -1)
        .add(seller, USD, 236, 0)    // the quote to the seller, minus the fee
        .add(FEES, USD, 4, 0);
balances.apply(trade);                 // OK, or the status of the posting refused - trade.failedPosting()
trade.clear();

// the rest of the order cancelled
balances.release(balances.find(buyer, USD), 260);
```

**References.** `find` and `getOrCreate` return a `long` reference to the balance, and the operations take it — one
probe, then the slot. A reference is valid until the entries move: a resize, a removal, `clear`. One used after
that throws `IllegalArgumentException` instead of reaching another balance; take it right before the operations.
In a table that never resizes (`expectedSize` enough, or `fixedCapacity()`) only a removal makes it stale.
`NO_REF` — `find` of a missing key — is a zero balance.

| Operation | available | reserved | refused with |
|---|---|---|---|
| `deposit(ref, x)` | + x | | `OVERFLOW`; `NO_BALANCE` for `NO_REF` (`getOrCreate` it) |
| `withdraw(ref, x)` | − x | | `INSUFFICIENT_AVAILABLE` |
| `reserve(ref, x)` | − x | + x | `INSUFFICIENT_AVAILABLE`, `OVERFLOW` |
| `release(ref, x)` | + x | − x | `INSUFFICIENT_RESERVED`, `OVERFLOW` |
| `settle(ref, x)` | | − x | `INSUFFICIENT_RESERVED` |
| `post(ref, dA, dR)` | + dA | + dR | any of these |
| `remove(ref)` | | | `NOT_ZERO`, `NO_BALANCE` |

A negative `x` is refused with `INVALID_AMOUNT`. Every refusal leaves the balance as it was.

**Batches.** `apply(batch)` takes the postings in their order, the same key any number of times; the first one
refused undoes those before it, the balances they created included. A posting to a missing key creates its balance
if it takes nothing (no negative delta). A new key that does not fit a full table: `IllegalStateException`, nothing
changed. New balances may resize the table — the references taken before are stale then.

**Notes**
- a probe for `find` / `getOrCreate` and for each posting of a batch; the undo of a refused batch probes again
- keys of 1 to 4 longs have methods of their own, any length goes through a `long[]`
- a balance takes a slot of `8 * (3 + keyLongs)` bytes; the table grows as `LongTupleHashtable` does
- not thread-safe

## AccountBalances

Use `AccountBalances` when several operations or a portfolio walk follow one account lookup. A
[`UuidObjectHashtable`](hashtables.md#uuidobjecthashtable) can map each UUID to its account balances.

```java
import exchange.core2.collections.hashtable.UuidObjectHashtable;
import exchange.core2.collections.ledger.AccountBalances;
import exchange.core2.collections.ledger.BalanceTable;

final long usd = 840, eur = 978, jpy = 392;
final var accounts = new UuidObjectHashtable<AccountBalances>(100_000);
final var account = accounts.computeIfAbsent(uuidHi, uuidLo,
        (hi, lo) -> new AccountBalances(4));

account.openCurrency(usd);
account.openCurrency(eur);
account.openCurrency(jpy);
account.deposit(usd, 10_000);

final var exchange = account.newBatch(2);
exchange.add(usd, -1_000, 0).add(eur, 900, 0);
int status = account.apply(exchange);
if (status != BalanceTable.OK) {
    throw new IllegalStateException(BalanceTable.statusName(status));
}
exchange.clear();

account.forEachBalance(portfolioConsumer);  // USD, EUR and the still-open zero JPY balance
account.closeCurrency(jpy);                 // OK
```

Each open currency occupies three adjacent longs (currency ID, available, reserved), with 24 bytes per
allocated currency slot plus array and object overhead. Currency IDs are caller-defined longs. Lookup
within the account is O(open currencies) and a complete walk reads the array sequentially in opening order.
The walk includes open currencies with zero balances. `available` and `reserved` return zero for a missing
currency, and `containsCurrency` distinguishes absence from an open zero balance.

`openCurrency` returns false for an existing currency. `closeCurrency` returns `NOT_ZERO` if either
amount is nonzero and `NO_BALANCE` for an absent currency. Closing a zero balance compacts the array
and retains its capacity. `new AccountBalances(n)` reserves room for `n` currencies and grows on demand.
`fixedCapacity(n)` sets an exact limit and rejects an open beyond it with `IllegalStateException`.

Postings use the same statuses and checked arithmetic as `BalanceTable`. Open the currency before a
credit in a single posting or a batch. A batch can contain repeated currencies, applies in order and
rolls back earlier postings on the first refusal. Reuse the batch to avoid allocating on each application.
The collection is single-threaded.
