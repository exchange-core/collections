package exchange.core2.collections.ledger;

import java.util.Arrays;
import java.util.Objects;

import static exchange.core2.collections.ledger.BalanceTable.INVALID_AMOUNT;
import static exchange.core2.collections.ledger.BalanceTable.NOT_ZERO;
import static exchange.core2.collections.ledger.BalanceTable.NO_BALANCE;
import static exchange.core2.collections.ledger.BalanceTable.OK;

/**
 * Available and reserved balances of one account, in caller-defined units. Every open currency
 * occupies three consecutive longs in a single array. Lookup by currency is linear in the number
 * of open currencies. A walk visits them in opening order.
 *
 * <p>Open zero balances stay in the collection until explicitly closed. Posting methods use the
 * same statuses and nonnegative amount checks as {@link BalanceTable}. The account can be used
 * directly as a value in a UUID directory. Single-threaded.
 */
public final class AccountBalances {

    private static final int CURRENCY = 0;
    private static final int AVAILABLE = 1;
    private static final int RESERVED = 2;
    private static final int STRIDE = 3;
    private static final int MAX_CURRENCIES = (Integer.MAX_VALUE - 8) / STRIDE;
    private static final int ABSENT = -1;

    private final boolean fixedCapacity;
    private long[] balances;
    /** Number of used longs, always a multiple of STRIDE. */
    private int end;
    private int activeWalks;

    /** Preallocates room for expectedCurrencies, growing when a new currency needs more space. */
    public AccountBalances(int expectedCurrencies) {
        this(expectedCurrencies, false);
    }

    /** Reserves space for exactly maxCurrencies. Zero is allowed. */
    public static AccountBalances fixedCapacity(int maxCurrencies) {
        return new AccountBalances(maxCurrencies, true);
    }

    private AccountBalances(int capacity, boolean fixedCapacity) {
        this.balances = new long[arrayLength(capacity)];
        this.fixedCapacity = fixedCapacity;
    }

    private static int arrayLength(int capacity) {
        if (capacity < 0 || capacity > MAX_CURRENCIES) {
            throw new IllegalArgumentException("capacity must be from 0 to " + MAX_CURRENCIES + ": " + capacity);
        }
        return capacity * STRIDE;
    }

    /**
     * Opens a zero balance. Returns false if the currency is already open, keeping its balance.
     *
     * @throws IllegalStateException if a new currency would exceed capacity, or during a balance walk
     */
    public boolean openCurrency(long currency) {
        checkStructureChange();
        if (find(currency) != ABSENT) {
            return false;
        }
        if (end == balances.length) {
            final int capacity = end / STRIDE;
            if (fixedCapacity || capacity == MAX_CURRENCIES) {
                throw new IllegalStateException("currency capacity reached: " + capacity);
            }
            final int next = (int) Math.min(MAX_CURRENCIES, Math.max(1L, 2L * capacity));
            balances = Arrays.copyOf(balances, next * STRIDE);
        }
        balances[end + CURRENCY] = currency;
        balances[end + AVAILABLE] = 0;
        balances[end + RESERVED] = 0;
        end += STRIDE;
        return true;
    }

    /**
     * Closes a zero balance and keeps the other currencies in order.
     *
     * @return {@link BalanceTable#OK}, {@link BalanceTable#NO_BALANCE} or {@link BalanceTable#NOT_ZERO}
     * @throws IllegalStateException during a balance walk
     */
    public int closeCurrency(long currency) {
        checkStructureChange();
        final int offset = find(currency);
        if (offset == ABSENT) {
            return NO_BALANCE;
        }
        if (balances[offset + AVAILABLE] != 0 || balances[offset + RESERVED] != 0) {
            return NOT_ZERO;
        }
        final int next = offset + STRIDE;
        System.arraycopy(balances, next, balances, offset, end - next);
        end -= STRIDE;
        return OK;
    }

    public boolean containsCurrency(long currency) {
        return find(currency) != ABSENT;
    }

    public int currencyCount() {
        return end / STRIDE;
    }

    @Override
    public String toString() {
        return "AccountBalances{currencies=" + currencyCount()
                + ", capacity=" + balances.length / STRIDE + ", fixed=" + fixedCapacity + '}';
    }

    /** Returns the available amount, or zero for an absent currency. */
    public long available(long currency) {
        final int offset = find(currency);
        return offset == ABSENT ? 0L : balances[offset + AVAILABLE];
    }

    /** Returns the reserved amount, or zero for an absent currency. */
    public long reserved(long currency) {
        final int offset = find(currency);
        return offset == ABSENT ? 0L : balances[offset + RESERVED];
    }

    /** Adds an amount to available. Negative amounts return {@link BalanceTable#INVALID_AMOUNT}. */
    public int deposit(long currency, long amount) {
        return amount < 0 ? INVALID_AMOUNT : post(currency, amount, 0L);
    }

    /** Takes an amount from available. Negative amounts return {@link BalanceTable#INVALID_AMOUNT}. */
    public int withdraw(long currency, long amount) {
        return amount < 0 ? INVALID_AMOUNT : post(currency, -amount, 0L);
    }

    /** Moves an amount from available to reserved. Negative amounts return {@link BalanceTable#INVALID_AMOUNT}. */
    public int reserve(long currency, long amount) {
        return amount < 0 ? INVALID_AMOUNT : post(currency, -amount, amount);
    }

    /** Moves an amount from reserved to available. Negative amounts return {@link BalanceTable#INVALID_AMOUNT}. */
    public int release(long currency, long amount) {
        return amount < 0 ? INVALID_AMOUNT : post(currency, amount, -amount);
    }

    /** Takes an amount from reserved. Negative amounts return {@link BalanceTable#INVALID_AMOUNT}. */
    public int settle(long currency, long amount) {
        return amount < 0 ? INVALID_AMOUNT : post(currency, 0L, -amount);
    }

    /**
     * Applies both deltas or leaves both amounts unchanged. An absent currency behaves as a zero
     * balance: a debit returns the corresponding insufficient balance status, a positive posting
     * returns {@link BalanceTable#NO_BALANCE}, and a zero posting succeeds without opening it.
     */
    public int post(long currency, long availableDelta, long reservedDelta) {
        return postAt(find(currency), availableDelta, reservedDelta);
    }

    private int postAt(int offset, long availableDelta, long reservedDelta) {
        if (offset == ABSENT) {
            return BalanceTable.postToNone(availableDelta, reservedDelta);
        }
        final long available = balances[offset + AVAILABLE];
        final long reserved = balances[offset + RESERVED];
        final int status = BalanceTable.checkPosting(available, availableDelta, reserved, reservedDelta);
        if (status == OK) {
            balances[offset + AVAILABLE] = available + availableDelta;
            balances[offset + RESERVED] = reserved + reservedDelta;
        }
        return status;
    }

    private int find(long currency) {
        for (int offset = 0; offset < end; offset += STRIDE) {
            if (balances[offset + CURRENCY] == currency) {
                return offset;
            }
        }
        return ABSENT;
    }

    @FunctionalInterface
    public interface BalanceConsumer {
        void accept(long currency, long available, long reserved);
    }

    /**
     * Visits every open currency, including zero balances. The consumer may read or post balances,
     * but opening and closing currencies during the walk throws {@link IllegalStateException}.
     */
    public void forEachBalance(BalanceConsumer consumer) {
        Objects.requireNonNull(consumer);
        activeWalks++;
        try {
            for (int offset = 0; offset < end; offset += STRIDE) {
                consumer.accept(balances[offset + CURRENCY], balances[offset + AVAILABLE], balances[offset + RESERVED]);
            }
        } finally {
            activeWalks--;
        }
    }

    private void checkStructureChange() {
        if (activeWalks != 0) {
            throw new IllegalStateException("open or close a currency outside the balance walk");
        }
    }

    /** Creates scratch space for a reusable batch with room for maxPostings. */
    public Batch newBatch(int maxPostings) {
        return new Batch(maxPostings);
    }

    /**
     * Applies the batch in order. The first refusal rolls back earlier postings and records its
     * index in {@link Batch#failedPosting()}. Multiple postings may target the same currency.
     * Uses the same missing-currency behavior as {@link #post}. No allocation during application.
     *
     * @return {@link BalanceTable#OK} or the status of the first refusal
     */
    public int apply(Batch batch) {
        batch.failed = -1;
        for (int i = 0; i < batch.size; i++) {
            final int posting = i * STRIDE;
            final int offset = find(batch.postings[posting + CURRENCY]);
            final int status = postAt(offset, batch.postings[posting + AVAILABLE], batch.postings[posting + RESERVED]);
            if (status != OK) {
                undo(batch, i);
                batch.failed = i;
                return status;
            }
            batch.offsets[i] = offset;
        }
        return OK;
    }

    private void undo(Batch batch, int applied) {
        for (int i = applied - 1; i >= 0; i--) {
            final int offset = batch.offsets[i];
            if (offset != ABSENT) {
                final int posting = i * STRIDE;
                // Restore in reverse order. Each result is the checked balance before that posting.
                balances[offset + AVAILABLE] -= batch.postings[posting + AVAILABLE];
                balances[offset + RESERVED] -= batch.postings[posting + RESERVED];
            }
        }
    }

    /** Postings for a single account. Clear and reuse after applying. Single-threaded. */
    public static final class Batch {
        private final long[] postings;
        private final int[] offsets;
        private int size;
        private int failed = -1;

        private Batch(int maxPostings) {
            if (maxPostings <= 0 || maxPostings > MAX_CURRENCIES) {
                throw new IllegalArgumentException("invalid batch capacity: " + maxPostings);
            }
            postings = new long[maxPostings * STRIDE];
            offsets = new int[maxPostings];
        }

        /** Appends a posting. Throws if the batch is full. */
        public Batch add(long currency, long availableDelta, long reservedDelta) {
            if (size == offsets.length) {
                throw new IllegalStateException("batch capacity reached: " + size);
            }
            final int offset = size++ * STRIDE;
            postings[offset + CURRENCY] = currency;
            postings[offset + AVAILABLE] = availableDelta;
            postings[offset + RESERVED] = reservedDelta;
            return this;
        }

        public int size() {
            return size;
        }

        /** Index of the first posting refused by the last application, or -1. */
        public int failedPosting() {
            return failed;
        }

        public void clear() {
            size = 0;
            failed = -1;
        }
    }
}
