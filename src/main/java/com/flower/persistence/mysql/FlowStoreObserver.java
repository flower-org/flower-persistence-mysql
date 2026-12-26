package com.flower.persistence.mysql;

/**
 * Told about each logical write of {@link MySqlFlowStore}, a {@code submit}, a {@code save} or a {@code fail}, once, with its final
 * outcome: after its retries, if any, and after its {@link FlowStoreHook}'s {@code committed} or {@code
 * notCommitted}, before the write's future completes. Each of its transaction attempts is reported apart, to the
 * store's {@link com.flower.mysql.transactions.TransactionObserver}; the two levels mustn't be added up. A {@code
 * submit} is a single statement, without a hook or a guarded transaction, so it's reported here only.
 *
 * <p>Called synchronously, on whatever thread completed the write, often a Vert.x event loop, which waits for it: it
 * must return quickly and never block, nor call back into the store. An exception it throws is caught and logged, at
 * most once a minute, and changes nothing: the write completes as if there were no observer.
 */
public interface FlowStoreObserver {
  /** One logical write, ended. */
  default void onWrite(FlowWriteEvent event) {}

  /** Observes nothing: the default. No event is built for it, and no clock read. */
  FlowStoreObserver NONE = new FlowStoreObserver() {};
}
