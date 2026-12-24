package com.flower.persistence.mysql;

import io.vertx.core.Future;
import io.vertx.sqlclient.SqlConnection;
import javax.annotation.Nullable;

/**
 * Runs in {@link MySqlFlowStore}'s write transactions, e.g. to check that the writing execution owns the Flow, in
 * the write's own transaction. The default, {@link #NONE}, does nothing: without it, only versions protect records,
 * which is enough for one process.
 *
 * <p>All writes go through {@code tx}. Must not block: it runs on the connection's Vert.x context. Must be
 * re-runnable and touch nothing outside {@code tx}: a transaction that rolls back because of a conflict (MySQL
 * error 1213, a deadlock or a Galera certification conflict) is retried from the start, hook included.
 *
 * <p><b>Failures must propagate.</b> When a statement fails, the server may have rolled back the whole transaction
 * (a deadlock does), and statements after it would run outside it, each committing on its own. So a hook must fail
 * its future as soon as one of its statements fails, never recover from it and carry on, and must not begin,
 * commit or roll back transactions, or use savepoints. The store runs the hook after a savepoint, and releases it
 * after the hook: if the transaction was rolled back meanwhile, the release fails, and so does the write, but
 * that guards only the store's own statements, not further ones a hook ran.
 *
 * @param <R> what a write acquires, if anything, e.g. an ownership token
 */
public interface FlowStoreHook<R> {
  /** Does nothing. */
  FlowStoreHook<Void> NONE = (tx, write) -> Future.succeededFuture();

  /**
   * In a write's transaction, before the store updates the record; after inserting it, for a first write. Fails the
   * write by failing the future: the transaction then rolls back.
   *
   * @return what the write acquired, if anything: tentative until the transaction commits
   */
  Future<R> inTransaction(SqlConnection tx, HookedWrite write);

  /**
   * The write committed, e.g. publish the acquired token to {@code write.write().execution()}. Called before the
   * store's future completes. Must not throw or block; an exception is ignored.
   *
   * @param acquired what {@link #inTransaction} returned
   */
  default void committed(HookedWrite write, @Nullable R acquired) {}

  /**
   * The write didn't commit, after {@link #inTransaction} ran in its last attempt: it rolled back ({@code
   * outcomeUnknown} false), or its commit wasn't acknowledged, so it may or may not have committed ({@code
   * outcomeUnknown} true). Not called for attempts that roll back and are retried, nor for writes refused before
   * the hook ran (e.g. a stale version). Called before the store's future fails. Must not throw or block; an
   * exception is ignored.
   *
   * @param acquired what {@link #inTransaction} returned in the last attempt, if it completed: real only if the
   *     transaction committed. Recovery may verify and release exactly that, never something read back.
   * @param error why the write failed; the store's future fails with it
   */
  default void notCommitted(HookedWrite write, @Nullable R acquired, Throwable error, boolean outcomeUnknown) {}

  /**
   * Whether {@code error}, the failure of this hook's {@link #inTransaction} in a write's last attempt, is the hook
   * refusing the write, e.g. because the writing execution no longer owns the Flow: reported to a {@link
   * FlowStoreObserver} as {@link FlowWriteEvent.Outcome#REFUSED_BY_HOOK} rather than {@code FAILED}. Asked only
   * about the hook's own failures, never about one from before it ran or after, e.g. a connection refused. Changes
   * nothing else. Must not throw or block; an exception (not a {@link VirtualMachineError}) counts as false.
   *
   * @param error how {@code inTransaction} failed, or what it threw, unwrapped from any {@link
   *     java.util.concurrent.CompletionException}
   */
  default boolean refused(Throwable error) {
    return false;
  }
}
