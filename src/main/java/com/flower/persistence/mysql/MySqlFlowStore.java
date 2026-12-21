package com.flower.persistence.mysql;

import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowStore;
import com.flower.persistence.FlowWrite;
import com.flower.persistence.StoredFlow;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLClient;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.TransactionRollbackException;
import io.vertx.sqlclient.Tuple;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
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
 * <p>Every write runs in a transaction of its own, conditional on the record's version and on it not being final.
 * A {@link FlowStoreHook} can add to the transaction, e.g. ownership checks; by default ({@link FlowStoreHook#NONE})
 * there are none, and only versions protect records, which is enough for one process. See
 * flower-persistence-mysql's docs/design.md.
 *
 * <h2>Writes</h2>
 *
 * <ul>
 *   <li>A first write ({@code expectedVersion} 0) inserts the row at version 1, then runs the hook. A Flow already
 *       stored fails it.
 *   <li>Other writes read the row's key (a plain read: it never changes), run the hook, then update the row where
 *       the version is the expected one, the record isn't final, and the FlowType is the same.
 *   <li>{@code fail} keeps the error text, without a checkpoint. Error texts longer than {@value
 *       #MAX_FAILURE_CHARS} characters are cut, to fit a {@code TEXT} column.
 * </ul>
 *
 * <p>A refused write fails with {@link FlowWriteConflictException}, writing nothing. A write whose commit wasn't
 * acknowledged fails with {@link CommitOutcomeUnknownException}: it may or may not have committed. A transaction
 * that rolls back because of a conflict (MySQL error 1213, a deadlock or a Galera certification conflict, or
 * MariaDB's 1020) is retried from the start, hook included, by the {@link RetryPolicy}.
 *
 * <p>FlowIds must be ASCII, at most {@value #MAX_FLOW_ID} characters, FlowType names at most {@value
 * #MAX_FLOW_TYPE_NAME} characters, checkpoints at most {@value #MAX_CHECKPOINT_BYTES} bytes, and due times within
 * {@code DATETIME}'s range (years 1000 to 9999): other writes fail with {@link IllegalArgumentException}, whatever
 * the server's {@code sql_mode}.
 *
 * <h2>Connections</h2>
 *
 * <p><b>Configure a connection idle timeout</b> ({@code MySQLConnectOptions.setIdleTimeout}). It's what bounds a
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

  /** Around the hook: see {@link #runHook}. */
  private static final String SAVEPOINT = "SAVEPOINT flower_store_hook";
  private static final String RELEASE_SAVEPOINT = "RELEASE SAVEPOINT flower_store_hook";

  private static final String COLUMNS =
      "flow_id, flow_type_name, `status`, `version`, `at`, execute_at, `checkpoint`, failure";

  private final Pool pool;
  private final FlowStoreTables tables;
  private final FlowStoreHook<?> hook;
  private final RetryPolicy retry;

  private final String insert;
  private final String selectForWrite;
  private final String update;
  private final String selectOne;
  private final String selectRunning;
  private final String selectByKeyForUpdate;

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
   * @param pool connections to the database; not closed by the store
   */
  public MySqlFlowStore(Pool pool, FlowStoreTables tables, FlowStoreHook<?> hook, RetryPolicy retry) {
    this.pool = Objects.requireNonNull(pool, "pool");
    this.tables = Objects.requireNonNull(tables, "tables");
    this.hook = Objects.requireNonNull(hook, "hook");
    this.retry = Objects.requireNonNull(retry, "retry");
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
                + "WHERE flow_key = ? AND `version` = ? AND `status` = 'RUNNING' AND flow_type_name = ?");
    selectOne = tables.render("SELECT " + COLUMNS + " FROM {flow} WHERE flow_id = ?");
    selectRunning = tables.render("SELECT " + COLUMNS + " FROM {flow} WHERE `status` = 'RUNNING'");
    selectByKeyForUpdate = tables.render("SELECT " + COLUMNS + " FROM {flow} WHERE flow_key = ? FOR UPDATE");
  }

  public FlowStoreTables tables() {
    return tables;
  }

  // ---------------- Writes ----------------

  @Override
  public CompletableFuture<Long> save(FlowSave save) {
    Instant executeAt = save.executeAt();
    // FlowSave.checkpoint() copies: once is enough
    byte[] checkpoint = save.checkpoint();
    try {
      validateSave(save, checkpoint.length);
    } catch (IllegalArgumentException e) {
      return CompletableFuture.failedFuture(e);
    }
    return write(
        save,
        new Values(save.at().name(), executeAt == null ? null : toDb(executeAt), Buffer.buffer(checkpoint), null));
  }

  @Override
  public CompletableFuture<Long> fail(FlowFail fail) {
    return write(fail, new Values(null, null, null, truncate(fail.error())));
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

  private CompletableFuture<Long> write(FlowWrite write, Values values) {
    try {
      validate(write);
    } catch (IllegalArgumentException e) {
      return CompletableFuture.failedFuture(e);
    }
    CompletableFuture<Long> result = new CompletableFuture<>();
    attempt(hook, write, values, 1, result);
    return result;
  }

  /** Runs attempt {@code attempt} of {@code write}'s transaction, completing {@code result} unless it retries. */
  private <R> void attempt(
      FlowStoreHook<R> hook, FlowWrite write, Values values, int attempt, CompletableFuture<Long> result) {
    // Set once the hook ran in this attempt
    AtomicReference<HookedWrite> hooked = new AtomicReference<>();
    AtomicReference<R> acquired = new AtomicReference<>();
    Future<Long> outcome;
    try {
      outcome =
          pool.getConnection()
              .compose(
                  conn ->
                      inTransaction(conn, tx -> body(tx, hook, write, values, hooked, acquired))
                          .eventually(() -> conn.close()));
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
              } catch (RuntimeException e) {
                LOGGER.log(Level.WARNING, "FlowStoreHook.committed threw; ignored", e);
              }
            }
            result.complete(done.result());
            return;
          }
          Throwable error = done.cause();
          boolean outcomeUnknown = error instanceof CommitOutcomeUnknownException;
          if (!outcomeUnknown && isConflict(error) && attempt < retry.maxAttempts()) {
            long backoff = retry.backoffMillis(attempt);
            CompletableFuture.delayedExecutor(backoff, TimeUnit.MILLISECONDS)
                .execute(() -> attempt(hook, write, values, attempt + 1, result));
            return;
          }
          if (hookedWrite != null) {
            try {
              hook.notCommitted(hookedWrite, acquired.get(), error, outcomeUnknown);
            } catch (RuntimeException e) {
              LOGGER.log(Level.WARNING, "FlowStoreHook.notCommitted threw; ignored", e);
            }
          }
          result.completeExceptionally(error);
        });
  }

  /**
   * Runs {@code body} in a transaction on {@code conn}, and commits it. Fails with {@link
   * CommitOutcomeUnknownException} if the commit wasn't acknowledged; any other failure means nothing was
   * committed.
   */
  private static <T> Future<T> inTransaction(SqlConnection conn, Function<SqlConnection, Future<T>> body) {
    return conn.begin()
        .compose(
            tx -> {
              Future<T> run;
              try {
                run = body.apply(conn);
              } catch (RuntimeException e) {
                run = Future.failedFuture(e);
              }
              return run.transform(
                  ran ->
                      ran.succeeded()
                          ? commit(tx, ran.result())
                          : rollback(tx).transform(ignored -> Future.<T>failedFuture(ran.cause())));
            });
  }

  private static <T> Future<T> commit(Transaction tx, T value) {
    return tx.commit()
        .transform(
            committed -> {
              if (committed.succeeded()) {
                return Future.succeededFuture(value);
              }
              Throwable error = committed.cause();
              return Future.failedFuture(isKnownRollback(error) ? error : new CommitOutcomeUnknownException(error));
            });
  }

  /** Rolls back, ignoring failures: a statement's failure may have rolled the transaction back already. */
  private static Future<Void> rollback(Transaction tx) {
    try {
      return tx.rollback().recover(ignored -> Future.succeededFuture());
    } catch (RuntimeException e) {
      return Future.succeededFuture();
    }
  }

  /**
   * Whether a failed commit is known not to have committed: the server answered it with an error (e.g. a Galera
   * certification conflict), or Vert.x had rolled the transaction back already, because a statement in it failed
   * (e.g. one a hook recovered from), and didn't send the commit. Anything else, e.g. a lost connection, leaves the
   * outcome unknown.
   */
  static boolean isKnownRollback(Throwable commitError) {
    Throwable cause = unwrap(commitError);
    return cause instanceof MySQLException || cause instanceof TransactionRollbackException;
  }

  private <R> Future<Long> body(
      SqlConnection tx,
      FlowStoreHook<R> hook,
      FlowWrite write,
      Values values,
      AtomicReference<HookedWrite> hooked,
      AtomicReference<R> acquired) {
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
                return runHook(tx, hook, new HookedWrite(write, flowKey, kind), hooked, acquired).map(1L);
              });
    }
    return tx.preparedQuery(selectForWrite)
        .execute(Tuple.of(write.flowId()))
        .compose(
            rows -> {
              if (rows.size() == 0) {
                return Future.failedFuture(
                    new FlowWriteConflictException(
                        "Flow " + write.flowId() + " isn't stored, expected at version " + expectedVersion));
              }
              Row row = rows.iterator().next();
              @Nullable String refusal = refusal(write, row);
              if (refusal != null) {
                return Future.failedFuture(new FlowWriteConflictException(refusal));
              }
              long flowKey = row.getLong("flow_key");
              return runHook(tx, hook, new HookedWrite(write, flowKey, kind), hooked, acquired)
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
                                      .addLong(flowKey)
                                      .addLong(expectedVersion)
                                      .addString(write.flowTypeName())))
                  .compose(
                      updated ->
                          updated.rowCount() == 1
                              ? Future.succeededFuture(expectedVersion + 1)
                              : Future.failedFuture(
                                  new FlowWriteConflictException(
                                      "Flow " + write.flowId() + " changed concurrently: no longer at version "
                                          + expectedVersion + ", or final")));
            });
  }

  /** Why the stored row refuses {@code write}, or null if it doesn't. The update checks the same, atomically. */
  @Nullable
  static String refusal(FlowWrite write, Row row) {
    return refusal(write, row.getString("flow_type_name"), row.getString("status"), row.getLong("version"));
  }

  @Nullable
  static String refusal(FlowWrite write, String storedType, String storedStatus, long storedVersion) {
    if (!FlowStatus.RUNNING.name().equals(storedStatus)) {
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
   * Runs the hook between a savepoint and its release. If the server rolled the transaction back while the hook
   * ran (e.g. a deadlock it recovered from, against its contract), the savepoint is gone with it: the release fails
   * (error 1305), and so does the write, instead of the store's own statements committing on their own, in what
   * would be a new transaction.
   */
  private <R> Future<Void> runHook(
      SqlConnection tx,
      FlowStoreHook<R> hook,
      HookedWrite write,
      AtomicReference<HookedWrite> hooked,
      AtomicReference<R> acquired) {
    return tx.query(SAVEPOINT)
        .execute()
        .compose(
            saved -> {
              hooked.set(write);
              Future<R> ran;
              try {
                ran =
                    Objects.requireNonNull(hook.inTransaction(tx, write), "FlowStoreHook.inTransaction returned null");
              } catch (RuntimeException e) {
                return Future.failedFuture(e);
              }
              return ran.compose(
                  value -> {
                    acquired.set(value);
                    return tx.query(RELEASE_SAVEPOINT).execute().<Void>mapEmpty();
                  });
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
    if (tx.transaction() == null) {
      return Future.failedFuture(new IllegalStateException("The connection isn't in a transaction"));
    }
    return tx.preparedQuery(selectByKeyForUpdate)
        .execute(Tuple.of(flowKey))
        .map(rows -> rows.size() == 0 ? Optional.empty() : Optional.of(toStored(rows.iterator().next())));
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

  static StoredFlow toStored(Row row) {
    String flowId = row.getString("flow_id");
    String flowTypeName = row.getString("flow_type_name");
    long version = row.getLong("version");
    FlowStatus status = FlowStatus.valueOf(row.getString("status"));
    String at = row.getString("at");
    if (at == null) {
      String failure = row.getString("failure");
      if (status != FlowStatus.FAILED) {
        throw new IllegalStateException("Flow " + flowId + " is " + status + " without a checkpoint");
      }
      return StoredFlow.failed(flowId, flowTypeName, version, failure == null ? "" : failure);
    }
    LocalDateTime executeAt = row.getLocalDateTime("execute_at");
    Buffer checkpoint = row.getBuffer("checkpoint");
    if (checkpoint == null) {
      throw new IllegalStateException("Flow " + flowId + " is saved at " + at + " without its checkpoint");
    }
    StoredFlow stored =
        StoredFlow.saved(
            flowId,
            flowTypeName,
            version,
            Checkpoint.valueOf(at),
            executeAt == null ? null : fromDb(executeAt),
            checkpoint.getBytes());
    if (stored.status() != status) {
      throw new IllegalStateException(
          "Flow " + flowId + " is stored as " + status + ", but saved at " + at + " (" + stored.status() + ")");
    }
    return stored;
  }

  // ---------------- Helpers ----------------

  static void validate(FlowWrite write) {
    if (!isValidFlowId(write.flowId())) {
      throw new IllegalArgumentException(
          "FlowIds must be nonempty ASCII, at most " + MAX_FLOW_ID + " characters, not ending in a space: '"
              + abbreviate(write.flowId()) + "'");
    }
    String typeName = write.flowTypeName();
    // utf8mb4_bin is PAD SPACE too: "T " would match the FlowType "T"
    if (typeName.isEmpty()
        || typeName.codePointCount(0, typeName.length()) > MAX_FLOW_TYPE_NAME
        || endsWithSpace(typeName)) {
      throw new IllegalArgumentException(
          "FlowType names must be nonempty, at most " + MAX_FLOW_TYPE_NAME + " characters, not ending in a space: '"
              + abbreviate(typeName) + "'");
    }
  }

  /**
   * Refuses what the columns can't hold, rather than relying on the server's {@code sql_mode}: without strict mode,
   * MySQL would cut a checkpoint that's too large, and store a due time out of range as zero, with only a warning.
   */
  static void validateSave(FlowSave save, int checkpointBytes) {
    if (checkpointBytes > MAX_CHECKPOINT_BYTES) {
      throw new IllegalArgumentException(
          "Checkpoints must be at most " + MAX_CHECKPOINT_BYTES + " bytes: " + checkpointBytes + " for Flow "
              + save.flowId());
    }
    Instant executeAt = save.executeAt();
    if (executeAt != null && (executeAt.isBefore(MIN_EXECUTE_AT) || executeAt.isAfter(MAX_EXECUTE_AT))) {
      throw new IllegalArgumentException(
          "Due times must be between " + MIN_EXECUTE_AT + " and " + MAX_EXECUTE_AT + ": " + executeAt + " for Flow "
              + save.flowId());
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
    Throwable cause = unwrap(error);
    if (cause instanceof MySQLException) {
      int code = ((MySQLException) cause).getErrorCode();
      return code == ER_LOCK_DEADLOCK || code == ER_CHECKREAD;
    }
    return false;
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
