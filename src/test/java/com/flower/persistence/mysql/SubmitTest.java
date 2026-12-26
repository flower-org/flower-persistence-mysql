package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowSubmission;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** {@link MySqlFlowStore#submit}: what it sends, one statement and nothing else, and how each ending is told. */
class SubmitTest {
  private static final String INSERT =
      "INSERT INTO `flower_flow` (flow_id, flow_type_name, `status`, `version`, execute_at, `checkpoint`, created_at,"
          + " updated_at) VALUES (?, ?, 'SUBMITTED', 1, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))";
  private static final Instant DUE = Instant.parse("2026-12-20T10:15:30.123Z");

  /** Everything asked of the pool and its connections, in order. */
  private final List<String> calls = new ArrayList<>();
  private final List<Tuple> arguments = new ArrayList<>();
  /** How each statement ends, in order; the ones after them succeed. */
  private final Deque<Throwable> failures = new ArrayDeque<>();
  private Future<Void> checkout = Future.succeededFuture();
  private final RecordingWriteObserver observer = new RecordingWriteObserver();
  private final List<Object> transactions = new ArrayList<>();
  private int hookRuns;

  private MySqlFlowStore store() {
    FlowStoreHook<Void> hook =
        (tx, write) -> {
          hookRuns++;
          return Future.succeededFuture();
        };
    TransactionObserver transactionObserver =
        new TransactionObserver() {
          @Override
          public void onTransaction(TransactionEvent event) {
            transactions.add(event);
          }
        };
    return new MySqlFlowStore(
        pool(),
        FlowStoreTables.DEFAULT,
        hook,
        new RetryPolicy(3, Duration.ZERO, Duration.ZERO),
        transactionObserver,
        observer);
  }

  private static FlowSubmission submission() {
    return new FlowSubmission("f", "T", DUE, new byte[] {1, 2});
  }

  private static Throwable failure(CompletableFuture<Long> submitted) {
    return assertThrows(ExecutionException.class, () -> submitted.get(30, TimeUnit.SECONDS)).getCause();
  }

  @Test
  void itsOneInsertAndNothingElse() throws Exception {
    assertEquals(1L, store().submit(submission()).get(30, TimeUnit.SECONDS));

    assertEquals(List.of("getConnection", INSERT, "close"), calls);
    Tuple values = arguments.get(0);
    assertEquals("f", values.getString(0));
    assertEquals("T", values.getString(1));
    assertEquals(LocalDateTime.parse("2026-12-20T10:15:30.123"), values.getValue(2));
    assertEquals(Buffer.buffer(new byte[] {1, 2}), values.getValue(3));
    assertEquals(0, hookRuns);
    assertEquals(List.of(), transactions);

    FlowWriteEvent event = observer.single();
    assertEquals(HookedWrite.Kind.SUBMIT, event.kind());
    assertNull(event.checkpoint());
    assertEquals(FlowStatus.SUBMITTED, event.resultingStatus());
    assertEquals(FlowWriteEvent.Outcome.COMMITTED, event.outcome());
    assertEquals(1, event.attempts());
  }

  @Test
  void dueAtOnceItHasNoDueTime() throws Exception {
    store().submit(new FlowSubmission("f", "T", null, new byte[0])).get(30, TimeUnit.SECONDS);
    assertNull(arguments.get(0).getValue(2));
  }

  @Test
  void aStoredFlowIdIsAConflict() {
    failures.add(new MySQLException("duplicate", MySqlFlowStore.ER_DUP_ENTRY, "23000"));
    Throwable error = failure(store().submit(submission()));
    assertInstanceOf(FlowWriteConflictException.class, error);
    assertTrue(error.getMessage().contains("stored already"), error.getMessage());
    assertEquals(FlowWriteEvent.Outcome.CONFLICT, observer.single().outcome());
    assertEquals(List.of("getConnection", INSERT, "close"), calls);
  }

  @Test
  void aConflictRolledBackIsTriedAgain() throws Exception {
    failures.add(new MySQLException("deadlock", MySqlFlowStore.ER_LOCK_DEADLOCK, "40001"));
    assertEquals(1L, store().submit(submission()).get(30, TimeUnit.SECONDS));
    assertEquals(2, observer.single().attempts());
    assertEquals(Map.of(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION, 1), observer.single().retries());
  }

  @Test
  void itsAttemptsRunOut() {
    for (int i = 0; i < 3; i++) {
      failures.add(new MySQLException("deadlock", MySqlFlowStore.ER_LOCK_DEADLOCK, "40001"));
    }
    assertInstanceOf(MySQLException.class, failure(store().submit(submission())));
    assertEquals(FlowWriteEvent.Outcome.RETRIES_EXHAUSTED, observer.single().outcome());
  }

  /** Not tried again: another INSERT could only say the FlowId is stored, which it may be by this one. */
  @Test
  void aLostConnectionLeavesItsOutcomeUnknown() {
    failures.add(new IOException("connection lost"));
    Throwable error = failure(store().submit(submission()));
    assertInstanceOf(CommitOutcomeUnknownException.class, error);
    assertEquals(FlowWriteEvent.Outcome.OUTCOME_UNKNOWN, observer.single().outcome());
    assertEquals(List.of("getConnection", INSERT, "close"), calls);
  }

  @Test
  void withoutAConnectionNothingWasSent() {
    IOException refused = new IOException("refused");
    checkout = Future.failedFuture(refused);
    assertSame(refused, failure(store().submit(submission())));
    assertEquals(FlowWriteEvent.Outcome.FAILED, observer.single().outcome());
    assertEquals(List.of("getConnection"), calls);
  }

  @Test
  void whatDoesntFitTheColumnsIsntSent() {
    MySqlFlowStore store = store();
    for (FlowSubmission invalid :
        List.of(
            new FlowSubmission("f ", "T", null, new byte[0]),
            new FlowSubmission("f", "", null, new byte[0]),
            new FlowSubmission("f", "T", Instant.parse("+10000-01-01T00:00:00Z"), new byte[0]))) {
      assertInstanceOf(IllegalArgumentException.class, failure(store.submit(invalid)));
    }
    assertEquals(List.of(), calls);
    assertEquals(3, observer.events().size());
    assertEquals(FlowWriteEvent.Outcome.INVALID, observer.events().get(0).outcome());
  }

  /** The first save of a submitted Flow is an ordinary conditional update, and a stale one is refused as ever. */
  @Test
  void aSubmittedRecordIsntFinal() {
    com.flower.persistence.FlowSave first =
        new com.flower.persistence.FlowSave(
            "f", "T", 1, com.flower.persistence.Checkpoint.BEFORE_FLOW, null, new byte[0]);
    assertNull(MySqlFlowStore.refusal(first, "T", "SUBMITTED", 1));
    assertTrue(MySqlFlowStore.refusal(first, "T", "SUBMITTED", 2).contains("version 2"));
  }

  private Pool pool() {
    return fake(
        Pool.class,
        (self, method, args) -> {
          assertEquals("getConnection", method.getName());
          calls.add("getConnection");
          return checkout.map(ignored -> connection());
        });
  }

  private SqlConnection connection() {
    return fake(
        SqlConnection.class,
        (self, method, args) -> {
          if (method.getName().equals("close")) {
            calls.add("close");
            return Future.succeededFuture();
          }
          assertEquals("preparedQuery", method.getName());
          calls.add((String) args[0]);
          return fake(
              PreparedQuery.class,
              (query, execute, values) -> {
                arguments.add((Tuple) values[0]);
                return failures.isEmpty()
                    ? Future.succeededFuture()
                    : Future.failedFuture(failures.removeFirst());
              });
        });
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
