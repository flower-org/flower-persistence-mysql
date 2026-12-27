package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Each logical write reported once, with its final outcome, attempts and retries by reason: its transactions'
 * results scripted, without a database.
 */
class FlowStoreObserverTest {
  private static final RetryPolicy FIVE_NOW = new RetryPolicy(5, Duration.ZERO, Duration.ZERO);

  private Vertx vertx;
  /** Never connected: the scripted transactions stand in for the guard. */
  private Pool pool;
  private final RecordingWriteObserver observer = new RecordingWriteObserver();
  /** Each attempt, in order: its result, from its body or not. */
  private final Deque<Function<Function<SqlConnection, Future<Long>>, Future<Long>>> script = new ArrayDeque<>();
  private int attempts;

  @BeforeEach
  void setUp() {
    vertx = Vertx.vertx();
    pool =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(1))
            .connectingTo(new MySQLConnectOptions().setHost("127.0.0.1").setPort(1))
            .using(vertx)
            .build();
  }

  @AfterEach
  void tearDown() throws Exception {
    pool.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  private MySqlFlowStore store(FlowStoreHook<?> hook, RetryPolicy retry, FlowStoreObserver observer) {
    return MySqlFlowStore.withTransactions(pool, hook, retry, observer, this::attempt);
  }

  private MySqlFlowStore store(RetryPolicy retry) {
    return store(FlowStoreHook.NONE, retry, observer);
  }

  private synchronized Future<Long> attempt(Function<SqlConnection, Future<Long>> body) {
    attempts++;
    return script.removeFirst().apply(body);
  }

  /** Attempts ending with these results, their bodies never run: e.g. a connection refused. */
  @SafeVarargs
  private void script(Future<Long>... results) {
    for (Future<Long> result : results) {
      script.add(body -> result);
    }
  }

  /** An attempt whose body runs, hook included, its statements all succeeding; the body's result is the attempt's. */
  private void scriptBody() {
    script.add(body -> body.apply(FakeConnection.create()));
  }

  /** An attempt whose body runs, and succeeds, but which then fails with {@code error}, e.g. at commit. */
  private void scriptBodyThenFailure(Throwable error) {
    script.add(body -> body.apply(FakeConnection.create()).compose(ignored -> Future.failedFuture(error)));
  }

  private static FlowSave create() {
    return new FlowSave("f", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0]);
  }

  /** A hook failing with {@code failure} (if not null), counting its runs, that calls each failure a refusal. */
  private static final class RefusingHook implements FlowStoreHook<Void> {
    @Nullable final Throwable failure;
    final boolean throwIt;
    int runs;

    RefusingHook(@Nullable Throwable failure, boolean throwIt) {
      this.failure = failure;
      this.throwIt = throwIt;
    }

    @Override
    public Future<Void> inTransaction(SqlConnection tx, HookedWrite write) {
      runs++;
      if (failure == null) {
        return Future.succeededFuture();
      }
      if (throwIt) {
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw (RuntimeException) failure;
      }
      return Future.failedFuture(failure);
    }

    @Override
    public boolean refused(Throwable error) {
      return true;
    }
  }

  private static Future<Long> rolledBack(int code) {
    return Future.failedFuture(new MySQLException("simulated", code, "40001"));
  }

  private static FlowSave update() {
    return new FlowSave("f", "T", 6, Checkpoint.BEFORE_STEP, null, new byte[0]);
  }

  private static <T> Throwable failure(CompletableFuture<T> write) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(30, TimeUnit.SECONDS));
    return e.getCause();
  }

  private FlowWriteEvent single() {
    return observer.single();
  }

  @Test
  void aCommittedWriteSaysWhatItWroteAndItsRetriesByReason() throws Exception {
    script(
        rolledBack(MySqlFlowStore.ER_LOCK_DEADLOCK),
        rolledBack(MySqlFlowStore.ER_CHECKREAD),
        Future.failedFuture(new HiddenRollbackException(new IllegalStateException("savepoint gone"))),
        rolledBack(MySqlFlowStore.ER_LOCK_DEADLOCK),
        Future.succeededFuture(7L));

    assertEquals(7L, store(FIVE_NOW).save(update()).get(30, TimeUnit.SECONDS));

    FlowWriteEvent event = single();
    assertEquals("T", event.flowTypeName());
    assertEquals("f", event.flowId());
    assertEquals(HookedWrite.Kind.UPDATE, event.kind());
    assertEquals(Checkpoint.BEFORE_STEP, event.checkpoint());
    assertEquals(FlowStatus.RUNNING, event.resultingStatus());
    assertEquals(FlowWriteEvent.Outcome.COMMITTED, event.outcome());
    assertEquals(5, event.attempts());
    assertEquals(
        Map.of(
            FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION, 2,
            FlowWriteEvent.RetryReason.SNAPSHOT_CONFLICT, 1,
            FlowWriteEvent.RetryReason.HIDDEN_ROLLBACK, 1),
        event.retries());
    assertEquals(2, event.retriesFor(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION));
    assertNull(event.failure());
    assertTrue(!event.latency().isNegative());
  }

  /** By the checkpoint alone, the last step's Transition would be missed. */
  @Test
  void aFinalSaveInPlaceOfTheLastStepsHasItsTransition() throws Exception {
    for (boolean merged : new boolean[] {true, false}) {
      script(Future.succeededFuture(7L));
      FlowSave last =
          new FlowSave("f", "T", 6, Checkpoint.AFTER_FLOW, null, new byte[0], ExecutionContext.none(), merged);
      store(FIVE_NOW).save(last).get(30, TimeUnit.SECONDS);
    }
    script(Future.succeededFuture(7L));
    store(FIVE_NOW)
        .save(new FlowSave("f", "T", 6, Checkpoint.AFTER_STEP_ITERATION, null, new byte[0]))
        .get(30, TimeUnit.SECONDS);
    assertEquals(
        java.util.List.of(true, false, true),
        observer.events().stream().map(FlowWriteEvent::hasTransition).toList());
    // The constructor from before there were merged saves
    FlowWriteEvent unmerged =
        new FlowWriteEvent(
            "T", "f", HookedWrite.Kind.FINAL, Checkpoint.AFTER_FLOW, FlowStatus.FINISHED,
            FlowWriteEvent.Outcome.COMMITTED, 1, Map.of(), Duration.ZERO, null);
    assertEquals(false, unmerged.hasTransition());
  }

  @Test
  void aWriteCommittedAtOnceHasNoRetries() throws Exception {
    script(Future.succeededFuture(1L));
    store(FIVE_NOW).save(new FlowSave("f", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get();

    FlowWriteEvent event = single();
    assertEquals(HookedWrite.Kind.CREATE, event.kind());
    assertEquals(1, event.attempts());
    assertEquals(Map.of(), event.retries());
    assertEquals(0, event.retriesFor(FlowWriteEvent.RetryReason.HIDDEN_ROLLBACK));
  }

  /** Two attempts allowed: the second rollback ends the write, and isn't a retry. */
  @Test
  void aWriteWhoseAttemptsRunOutSaysSo() {
    script(rolledBack(MySqlFlowStore.ER_LOCK_DEADLOCK), rolledBack(MySqlFlowStore.ER_CHECKREAD));
    Throwable error =
        failure(store(new RetryPolicy(2, Duration.ZERO, Duration.ZERO)).save(update()));

    FlowWriteEvent event = single();
    assertEquals(FlowWriteEvent.Outcome.RETRIES_EXHAUSTED, event.outcome());
    assertEquals(2, event.attempts());
    assertEquals(Map.of(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION, 1), event.retries());
    assertSame(error, event.failure());
  }

  @Test
  void anUnacknowledgedCommitIsNeverRetried() {
    script(Future.failedFuture(new CommitOutcomeUnknownException(new IllegalStateException("closed"))));
    Throwable error = failure(store(FIVE_NOW).save(update()));

    FlowWriteEvent event = single();
    assertEquals(FlowWriteEvent.Outcome.OUTCOME_UNKNOWN, event.outcome());
    assertEquals(1, event.attempts());
    assertSame(error, event.failure());
    assertEquals(1, attempts);
  }

  @Test
  void aRefusalByTheRecordIsAConflict() {
    script(Future.failedFuture(new FlowWriteConflictException("not at version 6")));
    failure(store(FIVE_NOW).save(update()));
    assertEquals(FlowWriteEvent.Outcome.CONFLICT, single().outcome());
  }

  @Test
  void theHookSaysWhichOfItsFailuresAreRefusals() {
    FlowStoreHook<Void> owner =
        new FlowStoreHook<>() {
          @Override
          public Future<Void> inTransaction(SqlConnection tx, HookedWrite write) {
            return Future.failedFuture(new IllegalStateException(write.write().flowId()));
          }

          @Override
          public boolean refused(Throwable error) {
            return "not the owner".equals(error.getMessage());
          }
        };
    scriptBody();
    scriptBody();
    failure(store(owner, FIVE_NOW, observer).save(new FlowSave("not the owner", "T", 0, Checkpoint.BEFORE_FLOW,
        null, new byte[0])));
    failure(store(owner, FIVE_NOW, observer).save(create()));

    assertEquals(FlowWriteEvent.Outcome.REFUSED_BY_HOOK, observer.events().get(0).outcome());
    assertEquals(FlowWriteEvent.Outcome.FAILED, observer.events().get(1).outcome());
  }

  /** What a hook throws is its failure too. */
  @Test
  void aHookThrowingItsRefusalRefuses() {
    RefusingHook hook = new RefusingHook(new AssertionError("not the owner"), true);
    scriptBody();
    Throwable error = failure(store(hook, FIVE_NOW, observer).save(create()));
    assertEquals("not the owner", error.getMessage());
    assertEquals(FlowWriteEvent.Outcome.REFUSED_BY_HOOK, single().outcome());
  }

  /** The connection was refused before the hook ran: a database failure, whatever the hook would say of it. */
  @Test
  void aFailureBeforeTheHookRanIsNeverItsRefusal() {
    RefusingHook hook = new RefusingHook(null, false);
    script(Future.failedFuture(new IllegalStateException("Connection refused")));
    failure(store(hook, FIVE_NOW, observer).save(create()));
    assertEquals(0, hook.runs);
    assertEquals(FlowWriteEvent.Outcome.FAILED, single().outcome());
  }

  /** The hook ran and succeeded; the attempt failed after it, e.g. at commit: not the hook's refusal. */
  @Test
  void aFailureAfterTheHookIsNeverItsRefusal() {
    RefusingHook hook = new RefusingHook(null, false);
    scriptBodyThenFailure(new IllegalStateException("commit failed"));
    failure(store(hook, FIVE_NOW, observer).save(create()));
    assertEquals(1, hook.runs);
    assertEquals(FlowWriteEvent.Outcome.FAILED, single().outcome());
  }

  /** Only the last attempt's hook failure counts: an earlier attempt's doesn't make the last one's its refusal. */
  @Test
  void onlyTheLastAttemptsHookFailureCounts() {
    RefusingHook hook =
        new RefusingHook(new MySQLException("simulated", MySqlFlowStore.ER_LOCK_DEADLOCK, "40001"), false);
    scriptBody();
    script(Future.failedFuture(new IllegalStateException("Connection refused")));
    failure(store(hook, FIVE_NOW, observer).save(create()));
    FlowWriteEvent event = single();
    assertEquals(1, hook.runs);
    assertEquals(FlowWriteEvent.Outcome.FAILED, event.outcome());
    assertEquals(2, event.attempts());
    assertEquals(Map.of(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION, 1), event.retries());
  }

  @Test
  void aHookWhoseRefusedThrowsCountsAsNotRefused() {
    FlowStoreHook<Void> throwing =
        new FlowStoreHook<>() {
          @Override
          public Future<Void> inTransaction(SqlConnection tx, HookedWrite write) {
            return Future.failedFuture(new IllegalStateException("not the owner"));
          }

          @Override
          public boolean refused(Throwable error) {
            throw new IllegalStateException("hook bug");
          }
        };
    scriptBody();
    Throwable error = failure(store(throwing, FIVE_NOW, observer).save(create()));
    assertEquals("not the owner", error.getMessage());
    assertEquals(FlowWriteEvent.Outcome.FAILED, single().outcome());
  }

  /** Errors, not just exceptions, from the hook's callbacks are contained: the write still completes. */
  @Test
  void aHookThrowingErrorsFromItsCallbacksNeverLeavesAWritePending() throws Exception {
    FlowStoreHook<Void> throwing =
        new FlowStoreHook<>() {
          @Override
          public Future<Void> inTransaction(SqlConnection tx, HookedWrite write) {
            return write.write().flowId().equals("refused")
                ? Future.failedFuture(new IllegalStateException("not the owner"))
                : Future.succeededFuture();
          }

          @Override
          public void committed(HookedWrite write, @Nullable Void acquired) {
            throw new AssertionError("committed");
          }

          @Override
          public void notCommitted(
              HookedWrite write, @Nullable Void acquired, Throwable error, boolean outcomeUnknown) {
            throw new AssertionError("notCommitted");
          }

          @Override
          public boolean refused(Throwable error) {
            throw new AssertionError("refused");
          }
        };
    scriptBody();
    scriptBody();
    assertEquals(1L, store(throwing, FIVE_NOW, observer).save(create()).get(30, TimeUnit.SECONDS));
    Throwable error =
        failure(
            store(throwing, FIVE_NOW, observer)
                .save(new FlowSave("refused", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    assertEquals("not the owner", error.getMessage());
    assertEquals(FlowWriteEvent.Outcome.COMMITTED, observer.events().get(0).outcome());
    assertEquals(FlowWriteEvent.Outcome.FAILED, observer.events().get(1).outcome());
  }

  @Test
  void anInvalidWriteIsReportedWithNoAttempt() {
    failure(store(FIVE_NOW).save(new FlowSave("", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    failure(
        store(FIVE_NOW)
            .save(
                new FlowSave(
                    "f", "T", 1, Checkpoint.AFTER_TRANSIT, Instant.parse("0001-01-01T00:00:00Z"), new byte[0])));

    List<FlowWriteEvent> events = observer.events();
    assertEquals(2, events.size(), events.toString());
    for (FlowWriteEvent event : events) {
      assertEquals(FlowWriteEvent.Outcome.INVALID, event.outcome());
      assertEquals(0, event.attempts());
      assertFalse(event.latency().isNegative());
      assertTrue(event.failure() instanceof IllegalArgumentException, String.valueOf(event.failure()));
    }
    assertEquals(0, attempts);
  }

  @Test
  void aFailRecordKeepsNoCheckpoint() throws Exception {
    script(Future.succeededFuture(4L));
    store(FIVE_NOW).fail(new FlowFail("f", "T", 3, "boom", ExecutionContext.none())).get();

    FlowWriteEvent event = single();
    assertEquals(HookedWrite.Kind.FINAL, event.kind());
    assertNull(event.checkpoint());
    assertEquals(FlowStatus.FAILED, event.resultingStatus());
    assertEquals(FlowWriteEvent.Outcome.COMMITTED, event.outcome());
  }

  /** An observer that throws changes nothing: the write is retried and completes as without one. */
  @Test
  void anObserverThatThrowsChangesNothing() throws Exception {
    MySqlFlowStore.logNextObserverFailure();
    FlowStoreObserver throwing =
        new FlowStoreObserver() {
          @Override
          public void onWrite(FlowWriteEvent event) {
            throw new IllegalStateException("observer");
          }
        };
    script(rolledBack(MySqlFlowStore.ER_LOCK_DEADLOCK), Future.succeededFuture(7L));
    assertEquals(7L, store(FlowStoreHook.NONE, FIVE_NOW, throwing).save(update()).get(30, TimeUnit.SECONDS));

    script(Future.failedFuture(new FlowWriteConflictException("stale")));
    assertTrue(failure(store(FlowStoreHook.NONE, FIVE_NOW, throwing).save(update()))
        instanceof FlowWriteConflictException);
    assertEquals(3, attempts);
  }
}
