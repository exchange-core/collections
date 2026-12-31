package exchange.core2.collections.ledger;

import exchange.core2.collections.hashtable.UuidObjectHashtable;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static exchange.core2.collections.ledger.BalanceTable.INSUFFICIENT_AVAILABLE;
import static exchange.core2.collections.ledger.BalanceTable.NOT_ZERO;
import static exchange.core2.collections.ledger.BalanceTable.NO_BALANCE;
import static exchange.core2.collections.ledger.BalanceTable.OK;
import static exchange.core2.collections.ledger.BalanceTable.OVERFLOW;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class AccountBalancesTest {

    @Test
    public void enumeratesOnlyOpenCurrenciesAndReusesClosedSlots() {
        final var account = AccountBalances.fixedCapacity(3);
        assertTrue(account.openCurrency(0));
        assertTrue(account.openCurrency(Long.MIN_VALUE));
        assertTrue(account.openCurrency(Long.MAX_VALUE));
        assertEquals(OK, account.deposit(0, 9));
        assertEquals(OK, account.reserve(0, 9));
        assertFalse(account.openCurrency(0));
        assertEquals(9, account.reserved(0));
        assertThrows(IllegalStateException.class, () -> account.openCurrency(10));
        assertEquals(NOT_ZERO, account.closeCurrency(0));
        assertEquals(OK, account.closeCurrency(Long.MIN_VALUE));
        assertEquals(NO_BALANCE, account.closeCurrency(Long.MIN_VALUE));
        assertTrue(account.openCurrency(10));

        final List<Long> currencies = new ArrayList<>();
        account.forEachBalance((currency, available, reserved) -> {
            currencies.add(currency);
            assertEquals(0, available);
            assertEquals(currency == 0 ? 9 : 0, reserved);
        });
        assertEquals(List.of(0L, Long.MAX_VALUE, 10L), currencies);
        assertEquals(3, account.currencyCount());
        assertEquals(OK, account.settle(0, 9));
        assertTrue(account.containsCurrency(0));
        assertEquals(OK, account.closeCurrency(0));
        assertFalse(account.containsCurrency(0));
        assertTrue(account.openCurrency(0));
        assertEquals(0, account.reserved(0));
    }

    @Test
    public void uuidDirectoryKeepsAccountsSeparateAndWalkCanPost() {
        final var accounts = new UuidObjectHashtable<AccountBalances>(1);
        final var first = accounts.computeIfAbsent(3, 7, (hi, lo) -> new AccountBalances(0));
        final var second = accounts.computeIfAbsent(4, 7, (hi, lo) -> new AccountBalances(0));
        for (int i = 0; i < 100; i++) {
            first.openCurrency(i);
            accounts.put(0, i, new AccountBalances(0));
        }
        assertSame(first, accounts.get(3, 7));
        assertEquals(100, first.currencyCount());
        second.openCurrency(0);
        assertEquals(OK, second.deposit(0, 20));
        assertThrows(IllegalStateException.class, () ->
                first.forEachBalance((currency, a, r) -> first.openCurrency(-1)));
        assertThrows(IllegalStateException.class, () ->
                first.forEachBalance((currency, a, r) -> first.closeCurrency(currency)));
        assertTrue(first.openCurrency(-1));
        first.forEachBalance((currency, a, r) -> assertEquals(OK, first.deposit(currency, 1)));
        assertEquals(1, first.available(0));
        assertEquals(20, second.available(0));
    }

    @Test
    public void batchRefusalsRestoreRepeatedPostingsAndPreserveMembership() {
        final var account = new AccountBalances(3);
        account.openCurrency(1);
        account.openCurrency(2);
        account.openCurrency(3);
        account.deposit(1, Long.MAX_VALUE);
        account.post(2, 0, Long.MAX_VALUE);
        final var batch = account.newBatch(5);
        batch.add(1, -Long.MAX_VALUE, Long.MAX_VALUE)
                .add(0, 0, 0)
                .add(1, 4, -4)
                .add(3, 12, 1)
                .add(2, 0, 1);
        assertThrows(IllegalStateException.class, () -> batch.add(2, 0, 0));
        assertEquals(OVERFLOW, account.apply(batch));
        assertEquals(4, batch.failedPosting());
        assertEquals(Long.MAX_VALUE, account.available(1));
        assertEquals(0, account.reserved(1));
        assertEquals(Long.MAX_VALUE, account.reserved(2));
        assertEquals(0, account.available(3));
        assertEquals(0, account.reserved(3));
        assertTrue(account.containsCurrency(3));
        assertFalse(account.containsCurrency(0));

        batch.clear();
        batch.add(1, -1, 1).add(42, 1, 0);
        assertEquals(NO_BALANCE, account.apply(batch));
        assertEquals(1, batch.failedPosting());
        assertEquals(Long.MAX_VALUE, account.available(1));
        assertFalse(account.containsCurrency(42));
        account.openCurrency(42);
        assertEquals(OK, account.apply(batch));
        assertEquals(-1, batch.failedPosting());
        assertEquals(Long.MAX_VALUE - 1, account.available(1));
        assertEquals(1, account.reserved(1));
        assertEquals(1, account.available(42));
        assertEquals(INSUFFICIENT_AVAILABLE, account.withdraw(42, 2));
    }

    @Test
    public void postingStatusesAndAmountsMatchBalanceTable() {
        final var account = new AccountBalances(0);
        final var flat = BalanceTable.builder().keyLongs(1).build();
        final long[] keys = {0, 1, -1, Long.MIN_VALUE, Long.MAX_VALUE};
        final long[] amounts = {Long.MIN_VALUE, -10, -1, 0, 1, 10, Long.MAX_VALUE};
        for (int i = 0; i < keys.length - 1; i++) {
            account.openCurrency(keys[i]);
            flat.getOrCreate(keys[i]);
        }
        final var random = new Random(387);
        for (int i = 0; i < 10_000; i++) {
            final long key = keys[random.nextInt(keys.length)];
            final long ref = flat.find(key);
            final long amount = amounts[random.nextInt(amounts.length)];
            final long reserved = amounts[random.nextInt(amounts.length)];
            switch (random.nextInt(6)) {
                case 0 -> assertEquals(flat.deposit(ref, amount), account.deposit(key, amount));
                case 1 -> assertEquals(flat.withdraw(ref, amount), account.withdraw(key, amount));
                case 2 -> assertEquals(flat.reserve(ref, amount), account.reserve(key, amount));
                case 3 -> assertEquals(flat.release(ref, amount), account.release(key, amount));
                case 4 -> assertEquals(flat.settle(ref, amount), account.settle(key, amount));
                default -> assertEquals(flat.post(ref, amount, reserved), account.post(key, amount, reserved));
            }
            assertEquals(flat.available(ref), account.available(key));
            assertEquals(flat.reserved(ref), account.reserved(key));
        }
    }

    @Test
    public void toStringShowsCurrenciesAndCapacity() {
        final var account = new AccountBalances(3);
        assertEquals("AccountBalances{currencies=0, capacity=3, fixed=false}", account.toString());
        account.openCurrency(1);
        assertEquals("AccountBalances{currencies=1, capacity=3, fixed=false}", account.toString());
    }
}
