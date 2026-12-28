package com.flower.persistence.mysql;

import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowStore;
import com.flower.persistence.FlowSubmission;
import com.flower.persistence.FlowWrite;
import com.flower.persistence.PreparedStart;
import com.flower.persistence.StoredFlow;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLClient;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * A {@link FlowStore} in MySQL or MariaDB, including Galera, through the asynchronous Vert.x MySQL client. One row
 * per Flow, in the table named by {@link FlowStoreTables} ({@code flower_flow} by default), which {@link
 * FlowStoreTables#createStatements()} creates.
 *
 * <p>{@link #submit} stores a new Flow without starting it, with a single {@code INSERT}. Every other write runs in a
 * transaction of its own, conditional on the record's version and on it not being final.
 * A {@link FlowStoreHook} can add to the transaction, e.g. ownership checks; by default ({@link FlowStoreHook#NONE})
 * there are none, and only versions protect records, which is enough for one process. See
 * flower-persistence-mysql's docs/design.md.
 *
 * <h2>Writes</h2>
 *
 * <ul>
 *   <li>{@code submit} inserts the row at version 1, {@code SUBMITTED}, with the Flow's initial state in place of a
 *       checkpoint. It's one autocommitted statement: no transaction around it, no hook, nothing read. So the pool's
 *       connections must have {@code autocommit} on, as they do by default.
 *   <li>A first write ({@code expectedVersion} 0) inserts the row at version 1, then runs the hook. A Flow already
 *       stored fails it.
 *   <li>Other writes run the hook, then update the row where the key and the FlowId are the Flow's, the version is the
 *       expected one, the record isn't final, and the FlowType is the same. The key is the hook's, if it knows it
 *       ({@link FlowStoreHook#flowKey}); otherwise the row is read first (a plain read: the key never changes), and a
 *       write that's stale already refused without running the hook.
 *   <li>{@code fail} keeps the error text, without a checkpoint. Error texts longer than {@value
 *       #MAX_FAILURE_CHARS} characters are cut, to fit a {@code TEXT} column.
 * </ul>
 *
 * <p>A refused write fails with {@link FlowWriteConflictException}, writing nothing. A write whose commit wasn't
 * acknowledged fails with {@link CommitOutcomeUnknownException}: it may or may not have committed. A transaction
 * that rolls back because of a conflict (MySQL error 1213, a deadlock or a Galera certification conflict, or
 * MariaDB's 1020) is retried from the start, hook included, by the {@link RetryPolicy}; so is one rolled back
 * without the database reporting it, which {@link GuardedTransactions} detects ({@link HiddenRollbackException}).
 *
 * <p>FlowIds must be ASCII, at most {@value #MAX_FLOW_ID} characters, FlowType names at most {@value
 * #MAX_FLOW_TYPE_NAME} characters of valid Unicode, checkpoints at most {@value #MAX_CHECKPOINT_BYTES} bytes, and due
 * times within {@code DATETIME}'s range (years 1000 to 9999): other writes fail with {@link
 * IllegalArgumentException}, whatever the server's {@code sql_mode}.
 *
 * <h2>Connections</h2>
 *
 * <p><b>Configure a connection idle timeout</b> ({@code NetClientOptions.setIdleTimeout}). It's what bounds a
 * write whose commit acknowledgement is lost while the connection stays open: the connection is closed after the
 * timeout, and the write fails with {@link CommitOutcomeUnknownException}. Without it, the write, and the Flow
 * waiting for it, can hang until TCP gives up. The store adds no timer of its own: failing the future while the
 * transaction may still be alive would let recovery start under it. The timeout ends any statement that sends or
 * receives nothing for that long, so make it longer than the longest wait for a row lock (the server's {@code
 * innodb_lock_wait_timeout}, which bounds row-lock waits only, not statements in general). TCP keep-alive is a useful
 * extra safeguard, not a deadline. Also bound waiting for a connection: {@code PoolOptions.setConnectionTimeout}
 * and {@code setMaxWaitQueueSize}.
 *
 * <h2>Times</h2>
 *
 * <p>All times are UTC, independent of the server's and the session's time zone: due times are written as UTC
 * {@code DATETIME(3)} values (they're whole milliseconds already, see {@link FlowSave}), and {@code created_at} /
 * {@code updated_at} are the database's {@code UTC_TIMESTAMP(3)}.
 *
 * <h2>Observers</h2>
 *
 * <p>A {@link TransactionObserver} is told about each transaction attempt, labelled {@link #OP_SAVE}; a {@link
 * FlowStoreObserver} about each logical write, once, with its final outcome, its attempts and its retries by reason.
 *
 * <p>Thread-safe. Futures complete on the pool's Vert.x context: don't block in their callbacks.
 */
public final class MySqlFlowStore implements FlowStore {
  private static final Logger LOGGER = Logger.getLogger(MySqlFlowStore.class.getName());

  /** {@code ER_LOCK_DEADLOCK}: a deadlock, or on Galera a certification conflict. */
  public static final int ER_LOCK_DEADLOCK = 1213;
  /**
   * {@code ER_CHECKREAD}: with MariaDB's {@code innodb_snapshot_isolation}, a row changed since the transaction's
   * snapshot was written or locked.
   */
  public static final int ER_CHECKREAD = 1020;
  /** {@code ER_DUP_ENTRY}: a unique key's value exists already. */
  static final int ER_DUP_ENTRY = 1062;

  /** The longest FlowId: the {@code flow_id} column's length. */
  public static final int MAX_FLOW_ID = 1024;
  /** The longest FlowType name: the {@code flow_type_name} column's length. */
  public static final int MAX_FLOW_TYPE_NAME = 255;
  /** The longest error text kept: a {@code TEXT} column holds 65,535 bytes, and a utf8mb4 character takes 4. */
  public static final int MAX_FAILURE_CHARS = 16_383;
  /** The largest checkpoint: a {@code MEDIUMBLOB} holds 16 MiB less one byte. */
  public static final int MAX_CHECKPOINT_BYTES = (1 << 24) - 1;
  /** The earliest due time a {@code DATETIME} column holds. */
  static final Instant MIN_EXECUTE_AT = Instant.parse("1000-01-01T00:00:00Z");
  /** The latest due time a {@code DATETIME(3)} column holds. */
  static final Instant MAX_EXECUTE_AT = Instant.parse("9999-12-31T23:59:59.999Z");

  private static final String COLUMNS =
      "flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure";

  /**
   * The operation label of the store's write transactions, as reported to a {@link TransactionObserver}: one event
   * per attempt, a retried conflict included. Reads aren't reported.
   */
  public static final String OP_SAVE = "store.save";

  private static final long OBSERVER_LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
  private static final AtomicLong observerFailureLogged =
      new AtomicLong(System.nanoTime() - OBSERVER_LOG_INTERVAL_NANOS);

  /** Runs one attempt's transaction: {@link GuardedTransactions#run}, or a test's stand-in. */
  interface Transactions {
    Future<Long> run(Function<SqlConnection, Future<Long>> body);
  }

  private final Pool pool;
  private final TransactionObserver observer;
  private final FlowStoreObserver writeObserver;
  private final Transactions transactions;
  private final FlowStoreTables tables;
  private final FlowStoreHook<?> hook;
  private final RetryPolicy retry;

  private final String submit;
  private final String insert;
  private final String selectForWrite;
  private final String update;
  private final String selectOne;
  private final String selectRunning;
  private final String selectByKeyForUpdate;
  private final String firstCheckpoint;

  /** A standalone store: {@link FlowStoreTables#DEFAULT}, no hook. */
  public MySqlFlowStore(Pool pool) {
    this(pool, FlowStoreTables.DEFAULT);
  }

  /** A standalone store, in {@code tables}: no hook. */
  public MySqlFlowStore(Pool pool, FlowStoreTables tables) {
    this(pool, tables, FlowStoreHook.NONE, RetryPolicy.DEFAULT);
  }

  /**
   * A store running {@code hook} in its write transactions, and retrying conflicts by {@code retry}.
   *
   * @param pool connections to the database; not closed by the store. Configured by the caller, preferably with the
   *     driver's prepared statement cache on: see "Connections" in the README
   */
  public MySqlFlowStore(Pool pool, FlowStoreTables tables, FlowStoreHook<?> hook, RetryPolicy retry) {
    this(pool, tables, hook, retry, TransactionObserver.NONE);
  }

  /**
   * As {@link #MySqlFlowStore(Pool, FlowStoreTables, FlowStoreHook, RetryPolicy)}, reporting each write transaction's
   * attempt to {@code observer}, labelled {@link #OP_SAVE}.
   */
  public MySqlFlowStore(
      Pool pool, FlowStoreTables tables, FlowStoreHook<?> hook, RetryPolicy retry, TransactionObserver observer) {
    this(pool, tables, hook, retry, observer, FlowStoreObserver.NONE);
  }

  /**
   * As {@link #MySqlFlowStore(Pool, FlowStoreTables, FlowStoreHook, RetryPolicy, TransactionObserver)}, also
   * reporting each logical write to {@code writeObserver}, once, with its final outcome.
   */
  public MySqlFlowStore(
      Pool pool,
      FlowStoreTables tables,
      FlowStoreHook<?> hook,
      RetryPolicy retry,
      TransactionObserver observer,
      FlowStoreObserver writeObserver) {
    this(pool, tables, hook, retry, observer, writeObserver, null);
  }

  /** For tests: each attempt's transaction run by {@code transactions}, in place of the guard. */
  static MySqlFlowStore withTransactions(
      Pool pool, FlowStoreHook<?> hook, RetryPolicy retry, FlowStoreObserver writeObserver, Transactions transactions) {
    return new MySqlFlowStore(
        pool, FlowStoreTables.DEFAULT, hook, retry, TransactionObserver.NONE, writeObserver, transactions);
  }

  private MySqlFlowStore(
      Pool pool,
      FlowStoreTables tables,
      FlowStoreHook<?> hook,
      RetryPolicy retry,
      TransactionObserver observer,
      FlowStoreObserver writeObserver,
      @Nullable Transactions transactions) {
    this.pool = Objects.requireNonNull(pool, "pool");
    this.observer = Objects.requireNonNull(observer, "observer");
    this.writeObserver = Objects.requireNonNull(writeObserver, "writeObserver");
    this.transactions =
        transactions != null ? transactions : body -> GuardedTransactions.run(this.pool, OP_SAVE, this.observer, body);
    this.tables = Objects.requireNonNull(tables, "tables");
    this.hook = Objects.requireNonNull(hook, "hook");
    this.retry = Objects.requireNonNull(retry, "retry");
    submit =
        tables.render(
            "INSERT INTO {flow} (flow_id, flow_type_name, `status`, `version`, execute_at, `checkpoint`, created_at,"
                + " updated_at) VALUES (?, ?, 'SUBMITTED', 1, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))");
    insert =
        tables.render(
            "INSERT INTO {flow} (" + COLUMNS + ", created_at, updated_at) "
                + "VALUES (?, ?, ?, 1, ?, ?, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))");
    selectForWrite =
        tables.render("SELECT flow_key, flow_type_name, `status`, `version` FROM {flow} WHERE flow_id = ?");
    update =
        tables.render(
            "UPDATE {flow} SET `status` = ?, `version` = `version` + 1, `at` = ?, execute_at = ?, `checkpoint` = ?, "
                + "failure = ?, updated_at = UTC_TIMESTAMP(3) "
                + "WHERE flow_key = ? AND flow_id = ? AND `version` = ? AND `status` IN ('SUBMITTED', 'RUNNING') "
                + "AND flow_type_name = ?");
    selectOne = tables.render("SELECT " + COLUMNS + " FROM {flow} WHERE flow_id = ?");
    selectRunning = tables.render("SELECT " + COLUMNS + " FROM {flow} WHERE `status` IN ('SUBMITTED', 'RUNNING')");
    selectByKeyForUpdate = tables.render("SELECT " + COLUMNS + " FROM {flow} WHERE flow_key = ? FOR UPDATE");
    // What a save at BEFORE_FLOW writes over a SUBMITTED record
    firstCheckpoint =
        tables.render(
            "UPDATE {flow} SET `status` = 'RUNNING', `version` = `version` + 1, `at` = 'BEFORE_FLOW', execute_at = NULL,"
                + " `checkpoint` = ?, failure = NULL, updated_at = UTC_TIMESTAMP(3) "
                + "WHERE flow_key = ? AND flow_id = ? AND `version` = ? AND `status` = 'SUBMITTED' AND flow_type_name = ?");
  }

  public FlowStoreTables tables() {
    return tables;
  }

  // ---------------- Writes ----------------

  /**
   * {@inheritDoc}
   *
   * <p>One autocommitted {@code INSERT}: the {@link FlowStoreHook} isn't run, as nobody owns the Flow yet. A FlowId
   * stored already fails it with {@link FlowWriteConflictException}. A lost connection after it was sent fails it
   * with {@link CommitOutcomeUnknownException}: the Flow may be stored; submitting it again with the same FlowId
   * stores it at most once. Reported to the {@link FlowStoreObserver} as a {@link HookedWrite.Kind#SUBMIT}, and not
   * to the {@link TransactionObserver}, which is told of the guarded transactions.
   */
  @Override
  public CompletableFuture<Long> submit(FlowSubmission submission) {
    Tracking tracking = tracking();
    byte[] initialState = submission.initialState();
    Instant executeAt = submission.executeAt();
    try {
      validate(submission.flowId(), submission.flowTypeName());
      validateColumns(submission.flowId(), executeAt, initialState.length);
    } catch (IllegalArgumentException e) {
      if (tracking != null) {
        report(submission, tracking, FlowWriteEvent.Outcome.INVALID, e);
      }
      return CompletableFuture.failedFuture(e);
    }
    CompletableFuture<Long> result = new CompletableFuture<>();
    submit(
        submission,
        executeAt == null ? null : toDb(executeAt),
        Buffer.buffer(initialState),
        1,
        tracking,
        result);
    return result;
  }

  private void submit(
      FlowSubmission submission,
      @Nullable LocalDateTime executeAt,
      Buffer initialState,
      int attempt,
      @Nullable Tracking tracking,
      CompletableFuture<Long> result) {
    if (tracking != null) {
      tracking.attempts = attempt;
    }
    insertSubmitted(
            Tuple.tuple()
                .addString(submission.flowId())
                .addString(submission.flowTypeName())
                .addValue(executeAt)
                .addValue(initialState))
        .onComplete(
            done -> {
              if (done.succeeded()) {
                if (tracking != null) {
                  report(submission, tracking, FlowWriteEvent.Outcome.COMMITTED, null);
                }
                result.complete(1L);
                return;
              }
              Throwable error = done.cause();
              FlowWriteEvent.RetryReason reason = retryReason(error);
              if (reason != null && attempt < retry.maxAttempts()) {
                if (tracking != null) {
                  tracking.retries.merge(reason, 1, Integer::sum);
                }
                CompletableFuture.delayedExecutor(retry.backoffMillis(attempt), TimeUnit.MILLISECONDS)
                    .execute(
                        () -> submit(submission, executeAt, initialState, attempt + 1, tracking, result));
                return;
              }
              FlowWriteEvent.Outcome outcome;
              if (error instanceof CommitOutcomeUnknownException) {
                outcome = FlowWriteEvent.Outcome.OUTCOME_UNKNOWN;
              } else if (reason != null) {
                outcome = FlowWriteEvent.Outcome.RETRIES_EXHAUSTED;
              } else if (isDuplicate(error)) {
                outcome = FlowWriteEvent.Outcome.CONFLICT;
                error =
                    new FlowWriteConflictException(
                        "Flow " + submission.flowId() + " is stored already: it can't be submitted");
              } else {
                outcome = FlowWriteEvent.Outcome.FAILED;
              }
              if (tracking != null) {
                report(submission, tracking, outcome, error);
              }
              result.completeExceptionally(error);
            });
  }

  /**
   * The {@code INSERT}, committed with it. Without a connection it was never sent; answered with an error, it rolled
   * back; otherwise its outcome is unknown.
   */
  private Future<Void> insertSubmitted(Tuple values) {
    Future<SqlConnection> checkout;
    try {
      checkout = pool.getConnection();
    } catch (RuntimeException e) {
      checkout = Future.failedFuture(e);
    }
    return checkout.compose(
        connection -> {
          Future<Void> inserted;
          try {
            inserted =
                connection
                    .preparedQuery(submit)
                    .execute(values)
                    .<Void>mapEmpty()
                    .recover(
                        error ->
                            Future.failedFuture(
                                GuardedTransactions.isKnownRollback(error)
                                    ? error
                                    : new CommitOutcomeUnknownException(error)));
          } catch (RuntimeException e) {
            inserted = Future.failedFuture(e);
          }
          // Given back whatever happened; failing to changes nothing about the INSERT
          return inserted.eventually(() -> connection.close().recover(ignored -> Future.succeededFuture()));
        });
  }

  @Override
  public CompletableFuture<Long> save(FlowSave save) {
    // From the call: preparing a large checkpoint counts too
    Tracking tracking = tracking();
    Instant executeAt = save.executeAt();
    // FlowSave.checkpoint() copies: once is enough
    byte[] checkpoint = save.checkpoint();
    try {
      validateSave(save, checkpoint.length);
    } catch (IllegalArgumentException e) {
      return invalid(save, e, tracking);
    }
    return write(
        save,
        new Values(save.at().name(), executeAt == null ? null : toDb(executeAt), Buffer.buffer(checkpoint), null),
        tracking);
  }

  @Override
  public CompletableFuture<Long> fail(FlowFail fail) {
    Tracking tracking = tracking();
    return write(fail, new Values(null, null, null, truncate(fail.error())), tracking);
  }

  /** A new write's tracking, started now; null without an observer. */
  @Nullable
  private Tracking tracking() {
    return writeObserver == FlowStoreObserver.NONE ? null : new Tracking();
  }

  /** What a write puts in the row, besides its identity, status and version. */
  private static final class Values {
    @Nullable final String at;
    @Nullable final LocalDateTime executeAt;
    @Nullable final Buffer checkpoint;
    @Nullable final String failure;

    Values(
        @Nullable String at,
        @Nullable LocalDateTime executeAt,
        @Nullable Buffer checkpoint,
        @Nullable String failure) {
      this.at = at;
      this.executeAt = executeAt;
      this.checkpoint = checkpoint;
      this.failure = failure;
    }
  }

  private CompletableFuture<Long> write(FlowWrite write, Values values, @Nullable Tracking tracking) {
    try {
      validate(write);
    } catch (IllegalArgumentException e) {
      return invalid(write, e, tracking);
    }
    CompletableFuture<Long> result = new CompletableFuture<>();
    attempt(hook, write, values, 1, tracking, result);
    return result;
  }

  /** A write refused before any attempt. */
  private CompletableFuture<Long> invalid(
      FlowWrite write, IllegalArgumentException error, @Nullable Tracking tracking) {
    if (tracking != null) {
      report(write, tracking, FlowWriteEvent.Outcome.INVALID, error);
    }
    return CompletableFuture.failedFuture(error);
  }

  /** A logical write's attempts so far, for its {@link FlowWriteEvent}: kept only for an observer. */
  private static final class Tracking {
    final long started = System.nanoTime();
    int attempts;
    final Map<FlowWriteEvent.RetryReason, Integer> retries = new EnumMap<>(FlowWriteEvent.RetryReason.class);
  }

  /**
   * Runs attempt {@code attempt} of {@code write}'s transaction, completing {@code result} unless it retries.
   *
   * @param tracking the write's attempts so far; null without an observer
   */
  private <R> void attempt(
      FlowStoreHook<R> hook,
      FlowWrite write,
      Values values,
      int attempt,
      @Nullable Tracking tracking,
      CompletableFuture<Long> result) {
    if (tracking != null) {
      tracking.attempts = attempt;
    }
    // Set once the hook ran in this attempt
    AtomicReference<HookedWrite> hooked = new AtomicReference<>();
    AtomicReference<R> acquired = new AtomicReference<>();
    // Set if the hook's inTransaction failed in this attempt: only its own failures can be its refusals
    AtomicReference<Throwable> hookFailure = new AtomicReference<>();
    Future<Long> outcome;
    try {
      outcome = transactions.run(tx -> body(tx, hook, write, values, hooked, acquired, hookFailure));
    } catch (RuntimeException e) {
      outcome = Future.failedFuture(e);
    }
    outcome.onComplete(
        done -> {
          HookedWrite hookedWrite = hooked.get();
          if (done.succeeded()) {
            if (hookedWrite != null) {
              try {
                hook.committed(hookedWrite, acquired.get());
              } catch (VirtualMachineError e) {
                throw e;
              } catch (Throwable e) {
                log("FlowStoreHook.committed threw; ignored", e);
              }
            }
            if (tracking != null) {
              report(write, tracking, FlowWriteEvent.Outcome.COMMITTED, null);
            }
            result.complete(done.result());
            return;
          }
          Throwable error = done.cause();
          boolean outcomeUnknown = error instanceof CommitOutcomeUnknownException;
          @Nullable FlowWriteEvent.RetryReason reason = outcomeUnknown ? null : retryReason(error);
          if (reason != null && attempt < retry.maxAttempts()) {
            if (tracking != null) {
              tracking.retries.merge(reason, 1, Integer::sum);
            }
            long backoff = retry.backoffMillis(attempt);
            CompletableFuture.delayedExecutor(backoff, TimeUnit.MILLISECONDS)
                .execute(() -> attempt(hook, write, values, attempt + 1, tracking, result));
            return;
          }
          if (hookedWrite != null) {
            try {
              hook.notCommitted(hookedWrite, acquired.get(), error, outcomeUnknown);
            } catch (VirtualMachineError e) {
              throw e;
            } catch (Throwable e) {
              log("FlowStoreHook.notCommitted threw; ignored", e);
            }
          }
          if (tracking != null) {
            report(write, tracking, outcome(hook, error, hookFailure.get(), outcomeUnknown, reason != null), error);
          }
          result.completeExceptionally(error);
        });
  }

  /**
   * How a write that failed with {@code error} ended.
   *
   * @param hookFailure how the hook's {@code inTransaction} failed in the last attempt; null if it didn't, or didn't
   *     run. Only that failure can be the hook's refusal: not, e.g., a connection refused before it ran
   */
  private static FlowWriteEvent.Outcome outcome(
      FlowStoreHook<?> hook,
      Throwable error,
      @Nullable Throwable hookFailure,
      boolean outcomeUnknown,
      boolean retryable) {
    if (outcomeUnknown) {
      return FlowWriteEvent.Outcome.OUTCOME_UNKNOWN;
    }
    if (retryable) {
      // Only an attempt that ran out of retries ends on a retryable rollback
      return FlowWriteEvent.Outcome.RETRIES_EXHAUSTED;
    }
    Throwable cause = unwrap(error);
    if (cause instanceof FlowWriteConflictException) {
      return FlowWriteEvent.Outcome.CONFLICT;
    }
    if (hookFailure == null || unwrap(hookFailure) != cause) {
      return FlowWriteEvent.Outcome.FAILED;
    }
    boolean refused;
    try {
      refused = hook.refused(cause);
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      log("FlowStoreHook.refused threw; counted as false", e);
      refused = false;
    }
    return refused ? FlowWriteEvent.Outcome.REFUSED_BY_HOOK : FlowWriteEvent.Outcome.FAILED;
  }

  private void report(
      FlowWrite write, Tracking tracking, FlowWriteEvent.Outcome outcome, @Nullable Throwable failure) {
    report(
        write.flowTypeName(),
        write.flowId(),
        HookedWrite.Kind.of(write),
        write instanceof FlowSave ? ((FlowSave) write).at() : null,
        write instanceof FlowSave && ((FlowSave) write).mergedTransition(),
        write.status(),
        tracking,
        outcome,
        failure);
  }

  private void report(
      FlowSubmission submission, Tracking tracking, FlowWriteEvent.Outcome outcome, @Nullable Throwable failure) {
    report(
        submission.flowTypeName(),
        submission.flowId(),
        HookedWrite.Kind.SUBMIT,
        null,
        false,
        FlowStatus.SUBMITTED,
        tracking,
        outcome,
        failure);
  }

  /** Tells the write observer, contained: an exception it throws changes nothing. */
  private void report(
      String flowTypeName,
      String flowId,
      HookedWrite.Kind kind,
      @Nullable Checkpoint checkpoint,
      boolean mergedTransition,
      FlowStatus resultingStatus,
      Tracking tracking,
      FlowWriteEvent.Outcome outcome,
      @Nullable Throwable failure) {
    Duration latency = Duration.ofNanos(Math.max(0, System.nanoTime() - tracking.started));
    try {
      writeObserver.onWrite(
          new FlowWriteEvent(
              flowTypeName,
              flowId,
              kind,
              checkpoint,
              mergedTransition,
              resultingStatus,
              outcome,
              tracking.attempts,
              tracking.retries,
              latency,
              failure));
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      logObserverFailure(e);
    }
  }

  /** For tests: the next observer failure is logged, whenever the last was. */
  static void logNextObserverFailure() {
    observerFailureLogged.set(System.nanoTime() - OBSERVER_LOG_INTERVAL_NANOS);
  }

  /** Logs a write observer's failure, at most once a minute. */
  private static void logObserverFailure(Throwable error) {
    long now = System.nanoTime();
    long last = observerFailureLogged.get();
    if (now - last >= OBSERVER_LOG_INTERVAL_NANOS && observerFailureLogged.compareAndSet(last, now)) {
      log("A FlowStoreObserver failed; ignored, and not logged again for a minute", error);
    }
  }

  /** A warning; a logger that throws is ignored, so it can't change a write's outcome. */
  private static void log(String message, Throwable error) {
    try {
      LOGGER.log(Level.WARNING, message, error);
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      // Logging failed: nothing more to do
    }
  }

  private <R> Future<Long> body(
      SqlConnection tx,
      FlowStoreHook<R> hook,
      FlowWrite write,
      Values values,
      AtomicReference<HookedWrite> hooked,
      AtomicReference<R> acquired,
      AtomicReference<Throwable> hookFailure) {
    HookedWrite.Kind kind = HookedWrite.Kind.of(write);
    long expectedVersion = write.expectedVersion();
    if (expectedVersion == 0) {
      return tx.preparedQuery(insert)
          .execute(
              Tuple.tuple()
                  .addString(write.flowId())
                  .addString(write.flowTypeName())
                  .addString(write.status().name())
                  .addValue(values.at)
                  .addValue(values.executeAt)
                  .addValue(values.checkpoint)
                  .addValue(values.failure))
          .recover(
              error ->
                  Future.failedFuture(
                      isDuplicate(error)
                          ? new FlowWriteConflictException(
                              "Flow " + write.flowId() + " is stored already: a first write can't create it")
                          : error))
          .compose(
              rows -> {
                Long flowKey = rows.property(MySQLClient.LAST_INSERTED_ID);
                if (flowKey == null) {
                  return Future.failedFuture(new IllegalStateException("No key generated for " + write.flowId()));
                }
                return runHook(tx, hook, new HookedWrite(write, flowKey, kind), hooked, acquired, hookFailure).map(1L);
              });
    }
    Long knownKey = hook.flowKey(write);
    if (knownKey != null) {
      return hookThenUpdate(tx, hook, new HookedWrite(write, knownKey, kind), values, hooked, acquired, hookFailure);
    }
    return tx.preparedQuery(selectForWrite)
        .execute(Tuple.of(write.flowId()))
        .compose(
            rows -> {
              if (rows.size() == 0) {
                return Future.failedFuture(notStored(write));
              }
              Row row = rows.iterator().next();
              @Nullable String refusal = refusal(write, row);
              if (refusal != null) {
                return Future.failedFuture(new FlowWriteConflictException(refusal));
              }
              long flowKey = row.getLong("flow_key");
              return hookThenUpdate(
                  tx, hook, new HookedWrite(write, flowKey, kind), values, hooked, acquired, hookFailure);
            });
  }

  /** Runs the hook, then updates the Flow's row, which must match: returns its new version. */
  private <R> Future<Long> hookThenUpdate(
      SqlConnection tx,
      FlowStoreHook<R> hook,
      HookedWrite hookedWrite,
      Values values,
      AtomicReference<HookedWrite> hooked,
      AtomicReference<R> acquired,
      AtomicReference<Throwable> hookFailure) {
    FlowWrite write = hookedWrite.write();
    return runHook(tx, hook, hookedWrite, hooked, acquired, hookFailure)
        .compose(
            ignored ->
                tx.preparedQuery(update)
                    .execute(
                        Tuple.tuple()
                            .addString(write.status().name())
                            .addValue(values.at)
                            .addValue(values.executeAt)
                            .addValue(values.checkpoint)
                            .addValue(values.failure)
                            .addLong(hookedWrite.flowKey())
                            .addString(write.flowId())
                            .addLong(write.expectedVersion())
                            .addString(write.flowTypeName())))
        .compose(
            updated ->
                updated.rowCount() == 1
                    ? Future.succeededFuture(write.expectedVersion() + 1)
                    // The guard first checks that the transaction is still there, then undoes the hook's writes
                    : GuardedTransactions.failAfterCheck(checked -> whyNotUpdated(checked, hookedWrite)));
  }

  /**
   * Why {@code hookedWrite}'s update matched no row. The read is a plain one: a hook may have made the transaction read
   * an older snapshot, where the row would still match, so finding no reason means a concurrent change.
   */
  private Future<Throwable> whyNotUpdated(SqlConnection tx, HookedWrite hookedWrite) {
    FlowWrite write = hookedWrite.write();
    return tx.preparedQuery(selectForWrite)
        .execute(Tuple.of(write.flowId()))
        .map(
            rows -> {
              if (rows.size() == 0) {
                return notStored(write);
              }
              Row row = rows.iterator().next();
              long flowKey = row.getLong("flow_key");
              if (flowKey != hookedWrite.flowKey()) {
                // Not a stale write: the hook named another Flow
                return new IllegalStateException(
                    "Flow " + write.flowId() + " has key " + flowKey + ", not " + hookedWrite.flowKey()
                        + " as its FlowStoreHook says");
              }
              @Nullable String refusal = refusal(write, row);
              return new FlowWriteConflictException(
                  refusal != null
                      ? refusal
                      : "Flow " + write.flowId() + " changed concurrently: no longer at version "
                          + write.expectedVersion() + ", or final");
            });
  }

  private static FlowWriteConflictException notStored(FlowWrite write) {
    return new FlowWriteConflictException(
        "Flow " + write.flowId() + " isn't stored, expected at version " + write.expectedVersion());
  }

  /** Why the stored row refuses {@code write}, or null if it doesn't. The update checks the same, atomically. */
  @Nullable
  static String refusal(FlowWrite write, Row row) {
    return refusal(write, row.getString("flow_type_name"), row.getString("status"), row.getLong("version"));
  }

  @Nullable
  static String refusal(FlowWrite write, String storedType, String storedStatus, long storedVersion) {
    if (FlowStatus.valueOf(storedStatus).isFinal()) {
      return "Flow " + write.flowId() + " is " + storedStatus + ": final records aren't written again";
    }
    if (storedVersion != write.expectedVersion()) {
      return "Flow " + write.flowId() + " is at version " + storedVersion + ", not " + write.expectedVersion();
    }
    if (!storedType.equals(write.flowTypeName())) {
      return "Flow " + write.flowId() + " is a " + storedType + ", not a " + write.flowTypeName();
    }
    return null;
  }

  /**
   * Runs the hook. If the server rolled the transaction back while it ran (e.g. a deadlock it recovered from, against
   * its contract, or a rollback on Galera the database didn't report), the store's own statements still run, but can't
   * commit: autocommit is off, and the guard's savepoint is gone with the transaction, which {@link
   * GuardedTransactions} finds before it commits, or, if the store's update matches no row, before the reason is read.
   * The write then fails with {@link HiddenRollbackException}, retried like a conflict.
   */
  private static <R> Future<Void> runHook(
      SqlConnection tx,
      FlowStoreHook<R> hook,
      HookedWrite write,
      AtomicReference<HookedWrite> hooked,
      AtomicReference<R> acquired,
      AtomicReference<Throwable> hookFailure) {
    hooked.set(write);
    Future<R> ran;
    try {
      ran = Objects.requireNonNull(hook.inTransaction(tx, write), "FlowStoreHook.inTransaction returned null");
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      hookFailure.set(e);
      return Future.failedFuture(e);
    }
    return ran.<Void>map(
            value -> {
              acquired.set(value);
              return null;
            })
        .recover(
            error -> {
              hookFailure.set(error);
              return Future.failedFuture(error);
            });
  }

  // ---------------- Reads ----------------

  @Override
  public CompletableFuture<Optional<StoredFlow>> get(String flowId) {
    Objects.requireNonNull(flowId, "flowId");
    if (!isValidFlowId(flowId)) {
      // Never stored: writes refuse such ids
      return CompletableFuture.completedFuture(Optional.empty());
    }
    return toCompletable(
        pool.preparedQuery(selectOne)
            .execute(Tuple.of(flowId))
            .map(rows -> rows.size() == 0 ? Optional.empty() : Optional.of(toStored(rows.iterator().next()))));
  }

  /**
   * Reads a Flow's record by its key, in the caller's transaction {@code tx}, locking its row ({@code FOR UPDATE})
   * until {@code tx} ends: e.g. to pick the Flow up, after acquiring it in {@code tx}. Never begins, commits or rolls
   * back.
   *
   * @param flowKey the Flow's {@code flow_key}
   * @return its record, or empty if there's no such row
   */
  public Future<Optional<StoredFlow>> getForUpdate(SqlConnection tx, long flowKey) {
    if (!GuardedTransactions.inTransaction(tx)) {
      return Future.failedFuture(new IllegalStateException("The connection isn't in a transaction"));
    }
    return tx.preparedQuery(selectByKeyForUpdate)
        .execute(Tuple.of(flowKey))
        .map(rows -> rows.size() == 0 ? Optional.empty() : Optional.of(toStored(rows.iterator().next())));
  }

  /**
   * Whether {@link #saveFirstCheckpoint} would write {@code start}'s checkpoint: what a save of it would accept. One
   * it wouldn't is left to the Flow's own save at {@code BEFORE_FLOW}, which fails as usual.
   */
  public static boolean acceptsFirstCheckpoint(PreparedStart start) {
    return accepted(start, start.checkpoint()) == null;
  }

  /** Why a save wouldn't accept {@code checkpoint}, {@code start}'s; null if it would. */
  @Nullable
  private static IllegalArgumentException accepted(PreparedStart start, byte[] checkpoint) {
    try {
      validate(start.flowId(), start.flowTypeName());
      validateColumns(start.flowId(), null, checkpoint.length);
      return null;
    } catch (IllegalArgumentException e) {
      return e;
    }
  }

  /**
   * Writes a {@link PreparedStart}'s {@code BEFORE_FLOW} checkpoint over the SUBMITTED record it was prepared from,
   * in the caller's transaction {@code tx}, as the Flow's save at {@code BEFORE_FLOW} would: RUNNING, one version
   * later, without a due time. No hook: the caller fences the write, e.g. by acquiring the Flow in {@code tx}. Never
   * begins, commits or rolls back; a database error fails the returned future as it is, for the caller's
   * transaction to end with.
   *
   * @param flowKey the Flow's {@code flow_key}
   * @param start what to write, which {@link #acceptsFirstCheckpoint} accepts
   * @return the record's new version, once written; fails if the record isn't the one {@code start} was prepared
   *     from, SUBMITTED at its version
   */
  public Future<Long> saveFirstCheckpoint(SqlConnection tx, long flowKey, PreparedStart start) {
    if (!GuardedTransactions.inTransaction(tx)) {
      return Future.failedFuture(new IllegalStateException("The connection isn't in a transaction"));
    }
    byte[] checkpoint = start.checkpoint();
    IllegalArgumentException refused = accepted(start, checkpoint);
    if (refused != null) {
      return Future.failedFuture(refused);
    }
    return tx.preparedQuery(firstCheckpoint)
        .execute(
            Tuple.of(
                Buffer.buffer(checkpoint), flowKey, start.flowId(), start.expectedVersion(), start.flowTypeName()))
        .compose(
            rows ->
                rows.rowCount() == 1
                    ? Future.succeededFuture(start.savedVersion())
                    : Future.failedFuture(
                        new IllegalStateException(
                            "Flow " + start.flowId() + " isn't SUBMITTED at version " + start.expectedVersion()
                                + " with key " + flowKey + ": its BEFORE_FLOW checkpoint wasn't written")));
  }

  @Override
  public CompletableFuture<List<StoredFlow>> listRunning() {
    return toCompletable(pool.preparedQuery(selectRunning).execute().map(MySqlFlowStore::toStoredList));
  }

  private static List<StoredFlow> toStoredList(RowSet<Row> rows) {
    List<StoredFlow> stored = new ArrayList<>(rows.size());
    for (Row row : rows) {
      stored.add(toStored(row));
    }
    return stored;
  }

  /**
   * The record of a row read.
   *
   * @throws InvalidFlowRecordException if the row can't be used as it is: an unknown status or checkpoint name,
   *     columns that contradict each other, or values {@link StoredFlow} refuses
   */
  static StoredFlow toStored(Row row) {
    String flowId = row.getString("flow_id");
    String flowTypeName = row.getString("flow_type_name");
    long version = row.getLong("version");
    String statusName = row.getString("status");
    String at = row.getString("at");
    FlowStatus status;
    try {
      status = FlowStatus.valueOf(statusName);
    } catch (IllegalArgumentException e) {
      throw new InvalidFlowRecordException(flowId, at, "unknown status '" + statusName + "'", e);
    }
    if (status == FlowStatus.SUBMITTED) {
      LocalDateTime startAt = row.getLocalDateTime("execute_at");
      Buffer initialState = row.getBuffer("checkpoint");
      if (at != null || initialState == null) {
        throw new InvalidFlowRecordException(
            flowId, at, at != null ? "it's SUBMITTED, but saved at a checkpoint" : "it's SUBMITTED without its"
                + " initial state", null);
      }
      try {
        return StoredFlow.submitted(
            flowId, flowTypeName, version, startAt == null ? null : fromDb(startAt), initialState.getBytes());
      } catch (IllegalArgumentException e) {
        throw new InvalidFlowRecordException(flowId, null, String.valueOf(e.getMessage()), e);
      }
    }
    if (at == null) {
      String failure = row.getString("failure");
      if (status != FlowStatus.FAILED) {
        throw new InvalidFlowRecordException(flowId, null, "it's " + status + " without a checkpoint", null);
      }
      try {
        return StoredFlow.failed(flowId, flowTypeName, version, failure == null ? "" : failure);
      } catch (IllegalArgumentException e) {
        throw new InvalidFlowRecordException(flowId, null, String.valueOf(e.getMessage()), e);
      }
    }
    Checkpoint checkpointAt;
    try {
      checkpointAt = Checkpoint.valueOf(at);
    } catch (IllegalArgumentException e) {
      throw new InvalidFlowRecordException(flowId, at, "this version knows no such checkpoint", e);
    }
    LocalDateTime executeAt = row.getLocalDateTime("execute_at");
    Buffer checkpoint = row.getBuffer("checkpoint");
    if (checkpoint == null) {
      throw new InvalidFlowRecordException(flowId, at, "it's saved without its checkpoint", null);
    }
    StoredFlow stored;
    try {
      stored =
          StoredFlow.saved(
              flowId,
              flowTypeName,
              version,
              checkpointAt,
              executeAt == null ? null : fromDb(executeAt),
              checkpoint.getBytes());
    } catch (IllegalArgumentException e) {
      throw new InvalidFlowRecordException(flowId, at, String.valueOf(e.getMessage()), e);
    }
    if (stored.status() != status) {
      throw new InvalidFlowRecordException(
          flowId, at, "it's stored as " + status + ", but its checkpoint is " + stored.status() + "'s", null);
    }
    return stored;
  }

  // ---------------- Helpers ----------------

  static void validate(FlowWrite write) {
    validate(write.flowId(), write.flowTypeName());
  }

  static void validate(String flowId, String typeName) {
    if (!isValidFlowId(flowId)) {
      throw new IllegalArgumentException(
          "FlowIds must be nonempty ASCII, at most " + MAX_FLOW_ID + " characters, not ending in a space: '"
              + abbreviate(flowId) + "'");
    }
    requireValidFlowTypeName(typeName);
  }

  /**
   * Checks a FlowType's name as every write does: e.g. for a query by FlowType, where the database would take an
   * invalid name for another one.
   *
   * @throws IllegalArgumentException if no Flow of that type can be stored
   */
  public static void requireValidFlowTypeName(String typeName) {
    // utf8mb4_bin is PAD SPACE too: "T " would match the FlowType "T"
    if (typeName.isEmpty()
        || typeName.codePointCount(0, typeName.length()) > MAX_FLOW_TYPE_NAME
        || endsWithSpace(typeName)) {
      throw new IllegalArgumentException(
          "FlowType names must be nonempty, at most " + MAX_FLOW_TYPE_NAME + " characters, not ending in a space: '"
              + abbreviate(typeName) + "'");
    }
    // An unpaired surrogate is sent as '?': it would match the FlowType with a '?' there
    if (!StandardCharsets.UTF_8.newEncoder().canEncode(typeName)) {
      throw new IllegalArgumentException(
          "FlowType names must be valid Unicode, without unpaired surrogates: '" + abbreviate(typeName) + "'");
    }
  }

  /**
   * Refuses what the columns can't hold, rather than relying on the server's {@code sql_mode}: without strict mode,
   * MySQL would cut a checkpoint that's too large, and store a due time out of range as zero, with only a warning.
   */
  static void validateSave(FlowSave save, int checkpointBytes) {
    validateColumns(save.flowId(), save.executeAt(), checkpointBytes);
  }

  private static void validateColumns(String flowId, @Nullable Instant executeAt, int checkpointBytes) {
    if (checkpointBytes > MAX_CHECKPOINT_BYTES) {
      throw new IllegalArgumentException(
          "Checkpoints must be at most " + MAX_CHECKPOINT_BYTES + " bytes: " + checkpointBytes + " for Flow "
              + flowId);
    }
    if (executeAt != null && (executeAt.isBefore(MIN_EXECUTE_AT) || executeAt.isAfter(MAX_EXECUTE_AT))) {
      throw new IllegalArgumentException(
          "Due times must be between " + MIN_EXECUTE_AT + " and " + MAX_EXECUTE_AT + ": " + executeAt + " for Flow "
              + flowId);
    }
  }

  /**
   * Nonempty ASCII within the column's length, not ending in a space: {@code ascii_bin} is a PAD SPACE collation,
   * which ignores trailing spaces when comparing, so {@code "id "} would find, and write, the Flow {@code "id"}.
   */
  static boolean isValidFlowId(String flowId) {
    return !flowId.isEmpty()
        && flowId.length() <= MAX_FLOW_ID
        && !endsWithSpace(flowId)
        && StandardCharsets.US_ASCII.newEncoder().canEncode(flowId);
  }

  private static boolean endsWithSpace(String text) {
    return !text.isEmpty() && text.charAt(text.length() - 1) == ' ';
  }

  private static String abbreviate(String text) {
    return text.length() <= 100 ? text : text.substring(0, 100) + "...";
  }

  /** {@code failure}, cut to {@value #MAX_FAILURE_CHARS} characters, without splitting a surrogate pair. */
  static String truncate(String failure) {
    if (failure.length() <= MAX_FAILURE_CHARS) {
      return failure;
    }
    int end = MAX_FAILURE_CHARS;
    if (Character.isHighSurrogate(failure.charAt(end - 1))) {
      end--;
    }
    return failure.substring(0, end);
  }

  /** A transaction rolled back because a concurrent one won: retry it. */
  static boolean isConflict(Throwable error) {
    return retryReason(error) != null;
  }

  /** Why the transaction that failed with {@code error} rolled back, if it's retried; null if it isn't. */
  @Nullable
  static FlowWriteEvent.RetryReason retryReason(Throwable error) {
    Throwable cause = unwrap(error);
    if (cause instanceof HiddenRollbackException) {
      // Rolled back, as by a conflict, unreported: on Galera, a conflict swallowed by a statement's close
      return FlowWriteEvent.RetryReason.HIDDEN_ROLLBACK;
    }
    if (cause instanceof MySQLException) {
      int code = ((MySQLException) cause).getErrorCode();
      if (code == ER_LOCK_DEADLOCK) {
        return FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION;
      }
      if (code == ER_CHECKREAD) {
        return FlowWriteEvent.RetryReason.SNAPSHOT_CONFLICT;
      }
    }
    return null;
  }

  static boolean isDuplicate(Throwable error) {
    Throwable cause = unwrap(error);
    return cause instanceof MySQLException && ((MySQLException) cause).getErrorCode() == ER_DUP_ENTRY;
  }

  private static Throwable unwrap(Throwable error) {
    Throwable cause = error;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  static LocalDateTime toDb(Instant instant) {
    return LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
  }

  static Instant fromDb(LocalDateTime value) {
    return value.toInstant(ZoneOffset.UTC);
  }

  private static <T> CompletableFuture<T> toCompletable(Future<T> future) {
    CompletableFuture<T> result = new CompletableFuture<>();
    future.onComplete(
        done -> {
          if (done.succeeded()) {
            result.complete(done.result());
          } else {
            result.completeExceptionally(done.cause());
          }
        });
    return result;
  }
}
