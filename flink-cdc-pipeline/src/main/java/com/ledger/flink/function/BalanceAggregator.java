package com.ledger.flink.function;

import com.ledger.flink.model.AccountBalance;
import com.ledger.flink.model.LedgerEntry;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stateful function that aggregates ledger entries into account balances.
 *
 * Uses Flink's ValueState to maintain the current balance for each account.
 * This ensures exactly-once semantics and fault tolerance through checkpointing.
 */
public class BalanceAggregator extends KeyedProcessFunction<java.util.UUID, LedgerEntry, AccountBalance> {

    private static final Logger LOG = LoggerFactory.getLogger(BalanceAggregator.class);

    // Flink managed state - automatically checkpointed and restored
    private transient ValueState<AccountBalance> balanceState;

    @Override
    public void open(Configuration parameters) throws Exception {
        // Initialize Flink managed state
        ValueStateDescriptor<AccountBalance> descriptor = new ValueStateDescriptor<>(
            "account-balance",
            AccountBalance.class
        );
        balanceState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(
            LedgerEntry entry,
            Context ctx,
            Collector<AccountBalance> out) throws Exception {

        // Get current balance from state (or create initial)
        AccountBalance currentBalance = balanceState.value();
        if (currentBalance == null) {
            currentBalance = AccountBalance.initial(entry.getAccountId());
            LOG.info("Initializing balance for account: {}", entry.getAccountId());
        }

        // Apply the ledger entry to the balance
        currentBalance.applyEntry(entry);

        // Update state
        balanceState.update(currentBalance);

        // Emit updated balance
        out.collect(currentBalance);

        if (LOG.isDebugEnabled()) {
            LOG.debug("Updated balance for account {}: available={}, pending={}, reserved={}, version={}",
                currentBalance.getAccountId(),
                currentBalance.getAvailableBalance(),
                currentBalance.getPendingBalance(),
                currentBalance.getReservedBalance(),
                currentBalance.getVersion()
            );
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AccountBalance> out) throws Exception {
        // Can be used for periodic balance snapshots or cleanup
        // Not implemented for now
    }
}