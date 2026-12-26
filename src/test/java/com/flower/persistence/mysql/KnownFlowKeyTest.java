package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowWrite;
import com.flower.persistence.mysql.ScriptedDatabase.Answer;
import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/**
 * A write whose hook knows its Flow's key ({@link FlowStoreHook#flowKey}), and one whose hook doesn't: the statements
 * each sends, through the real transaction guard, and what a refused one fails with. {@link MySqlFlowStoreIT} has the
 * same on real databases.
 */
class KnownFlowKeyTest {
  private static final long KEY = 5;
  private static final String CHECK = "ROLLBACK TO SAVEPOINT flower_tx_guard";
  private static final String READ = "SELECT flow_key";
  private static final String UPDATE = "UPDATE `flower_flow`";
  private static final String HOOK = "HOOK";

  /** The answers to statements starting so; an update matches its row, and all else succeeds. */
  private Map<String, Answer> answers = Map.of();
  private final ScriptedDatabase database =
      new ScriptedDatabase(
          sql -> {
            for (Map.Entry<String, Answer> answer : answers.entrySet()) {
              if (sql.startsWith(answer.getKey())) {
                return answer.getValue();
              }
            }
            return Answer.updated(1);
          });
  private final RecordingWriteObserver observer = new RecordingWriteObserver();
  private final List<String> told = new ArrayList<>();
  /** What the hook says the key is; null if it doesn't know. */
  @Nullable private Long knownKey = KEY;
  @Nullable private RuntimeException keyFailure;
  private int keyAsked;

  private final FlowStoreHook<String> hook =
      new FlowStoreHook<>() {
        @Override
        @Nullable
        public Long flowKey(FlowWrite write) {
          keyAsked++;
          if (keyFailure != null) {
            throw keyFailure;
          }
          return knownKey;
        }

        @Override
        public Future<String> inTransaction(SqlConnection tx, HookedWrite write) {
          return tx.preparedQuery(HOOK).execute(Tuple.of(write.flowKey())).map(ignored -> "token");
        }

        @Override
        public void committed(HookedWrite write, @Nullable String acquired) {
          told.add("committed " + write.kind() + " key=" + write.flowKey());
        }

        @Override
        public void notCommitted(
            HookedWrite write, @Nullable String acquired, Throwable error, boolean outcomeUnknown) {
          told.add("notCommitted " + write.kind() + " " + acquired + " unknown=" + outcomeUnknown);
        }

        @Override
        public boolean refused(Throwable error) {
          return true;
        }
      };

  private final MySqlFlowStore store =
      new MySqlFlowStore(
          database.pool(),
          FlowStoreTables.DEFAULT,
          hook,
          new RetryPolicy(2, Duration.ZERO, Duration.ZERO),
          TransactionObserver.NONE,
          observer);

  private static FlowSave save(long version) {
    return new FlowSave("f", "T", version, Checkpoint.BEFORE_STEP, null, new byte[] {1});
  }

  /** The Flow's row as read: only what the store reads of it. */
  private static Answer stored(long key, String status, long version) {
    return Answer.row("flow_key", key, "flow_type_name", "T", "status", status, "version", version);
  }

  // ---------------- Statements ----------------

  @Test
  void aKnownKeySavesTheRead() throws Exception {
    assertEquals(7L, get(store.save(save(6))));
    assertEquals(
        List.of(
            "SET autocommit = 0",
            "BEGIN",
            "SAVEPOINT flower_tx_guard",
            HOOK,
            UPDATE,
            "RELEASE SAVEPOINT flower_tx_guard",
            "COMMIT",
            "SET autocommit = 1"),
        statements());
    assertEquals(List.of("committed UPDATE key=5"), told);
    assertUpdatesTheKeyAndFlowId();
  }

  @Test
  void aFinalWriteWithAKnownKeyDoesTheSame() throws Exception {
    assertEquals(7L, get(store.fail(new FlowFail("f", "T", 6, "broke", ExecutionContext.none()))));
    assertEquals(List.of(HOOK, UPDATE), body());
    assertEquals(List.of("committed FINAL key=5"), told);
    assertUpdatesTheKeyAndFlowId();
  }

  /** The key, the FlowId, the version and the FlowType: all must match. */
  private void assertUpdatesTheKeyAndFlowId() {
    String update = database.statements.stream().filter(sql -> sql.startsWith(UPDATE)).findFirst().orElseThrow();
    assertTrue(
        update.endsWith(
            "WHERE flow_key = ? AND flow_id = ? AND `version` = ? AND `status` IN ('SUBMITTED', 'RUNNING') AND"
                + " flow_type_name = ?"),
        update);
    Tuple values = database.parameters.get(database.parameters.size() - 1);
    assertEquals(9, values.size());
    assertEquals(
        List.of(KEY, "f", 6L, "T"),
        List.of(values.getLong(5), values.getString(6), values.getLong(7), values.getString(8)));
  }

  @Test
  void anUnknownKeyIsReadAsBefore() throws Exception {
    knownKey = null;
    answers = Map.of(READ, stored(KEY, "RUNNING", 6));
    assertEquals(7L, get(store.save(save(6))));
    assertEquals(List.of(READ, HOOK, UPDATE), body());
    assertUpdatesTheKeyAndFlowId();
  }

  @Test
  void aStaleWriteWithAnUnknownKeyStillStopsBeforeTheHook() {
    knownKey = null;
    answers = Map.of(READ, stored(KEY, "RUNNING", 9));
    assertConflict("Flow f is at version 9, not 6", failure(store.save(save(6))));
    assertEquals(List.of(READ), body());
    assertEquals(List.of(), told);
  }

  @Test
  void aFirstWriteIsntAskedForItsKey() {
    // Its insert's generated key isn't scripted: it fails there
    failure(store.save(new FlowSave("f", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    assertEquals(0, keyAsked);
  }

  // ---------------- An update that matches no row ----------------

  @Test
  void aStaleWriteWithAKnownKeyIsRefusedAfterTheHook() {
    answers = Map.of(UPDATE, Answer.updated(0), READ, stored(KEY, "RUNNING", 9));
    assertConflict("Flow f is at version 9, not 6", failure(store.save(save(6))));
    // The check undoes the hook's writes, then the reason is read; no COMMIT
    assertEquals(List.of(HOOK, UPDATE, CHECK, READ), body());
    assertEquals(List.of("notCommitted UPDATE token unknown=false"), told);
    // Not the hook's refusal, though it calls every failure of its own one
    assertEquals(FlowWriteEvent.Outcome.CONFLICT, observer.single().outcome());
    assertEquals(1, observer.single().attempts());
  }

  @Test
  void aFinalRecordAndAMissingOneAreConflicts() {
    answers = Map.of(UPDATE, Answer.updated(0), READ, stored(KEY, "FINISHED", 6));
    assertConflict("Flow f is FINISHED: final records aren't written again", failure(store.save(save(6))));
    answers = Map.of(UPDATE, Answer.updated(0), READ, Answer.none());
    assertConflict("Flow f isn't stored, expected at version 6", failure(store.save(save(6))));
  }

  /** The read may see an older snapshot than the update did: never taken for a success. */
  @Test
  void aRowThatSeemsToMatchIsAConcurrentChange() {
    answers = Map.of(UPDATE, Answer.updated(0), READ, stored(KEY, "RUNNING", 6));
    assertConflict(
        "Flow f changed concurrently: no longer at version 6, or final", failure(store.save(save(6))));
  }

  /** The hook named another Flow's key: a mistake, not a conflict. */
  @Test
  void aKeyThatIsntTheFlowsFailsTheWrite() {
    answers = Map.of(UPDATE, Answer.updated(0), READ, stored(8, "RUNNING", 6));
    Throwable failure = failure(store.save(save(6)));
    assertInstanceOf(IllegalStateException.class, failure);
    assertTrue(failure.getMessage().startsWith("Flow f has key 8, not 5"), failure.getMessage());
    assertEquals(FlowWriteEvent.Outcome.FAILED, observer.single().outcome());
  }

  /** No row matched as the transaction was rolled back unseen: retried from the start, and no reason read. */
  @Test
  void aHiddenRollbackBeforeTheUpdateIsRetried() {
    answers =
        Map.of(
            UPDATE, Answer.updated(0),
            CHECK, Answer.failed(new MySQLException("SAVEPOINT flower_tx_guard does not exist", 1305, "42000")));
    assertInstanceOf(HiddenRollbackException.class, failure(store.save(save(6))));
    assertEquals(2, database.statements.stream().filter(CHECK::equals).count(), "both attempts");
    assertEquals(0, database.statements.stream().filter(sql -> sql.startsWith(READ)).count());
    assertEquals(2, keyAsked, "asked in each attempt");
    assertEquals(FlowWriteEvent.Outcome.RETRIES_EXHAUSTED, observer.single().outcome());
    assertEquals(Map.of(FlowWriteEvent.RetryReason.HIDDEN_ROLLBACK, 1), observer.single().retries());
    assertEquals(List.of("notCommitted UPDATE token unknown=false"), told, "once, after the last attempt");
  }

  /** The same, the update matching its row in what's a new transaction: found as the guard's savepoint is released. */
  @Test
  void aHiddenRollbackIsFoundThoughTheUpdateMatched() {
    answers =
        Map.of(
            "RELEASE SAVEPOINT flower_tx_guard",
            Answer.failed(new MySQLException("SAVEPOINT flower_tx_guard does not exist", 1305, "42000")));
    assertInstanceOf(HiddenRollbackException.class, failure(store.save(save(6))));
    assertEquals(2, database.statements.stream().filter(HOOK::equals).count(), "both attempts");
    assertTrue(!database.statements.contains("COMMIT"), database.statements.toString());
    assertEquals(FlowWriteEvent.Outcome.RETRIES_EXHAUSTED, observer.single().outcome());
    assertEquals(List.of("notCommitted UPDATE token unknown=false"), told);
  }

  @Test
  void aReasonThatCantBeReadFailsTheWrite() {
    MySQLException failed = new MySQLException("no", 1064, "42000");
    answers = Map.of(UPDATE, Answer.updated(0), READ, Answer.failed(failed));
    assertSame(failed, failure(store.save(save(6))));
    assertTrue(!database.statements.contains("COMMIT"), database.statements.toString());
    assertEquals(FlowWriteEvent.Outcome.FAILED, observer.single().outcome());
  }

  @Test
  void aHookThatThrowsWhenAskedForTheKeyFailsTheWrite() {
    keyFailure = new IllegalStateException("no key");
    assertSame(keyFailure, failure(store.save(save(6))));
    assertEquals(List.of(), body());
    assertEquals(List.of(), told, "it never ran in the transaction");
    assertEquals(FlowWriteEvent.Outcome.FAILED, observer.single().outcome());
  }

  // ---------------- Helpers ----------------

  /** What's sent, the store's statements cut to their beginnings. */
  private List<String> statements() {
    return database.statements.stream()
        .map(sql -> sql.startsWith(READ) ? READ : sql.startsWith(UPDATE) ? UPDATE : sql)
        .toList();
  }

  /** The statements between the guard's savepoint and its release or the ROLLBACK. */
  private List<String> body() {
    List<String> all = statements();
    int release = all.indexOf("RELEASE SAVEPOINT flower_tx_guard");
    return all.subList(all.indexOf("SAVEPOINT flower_tx_guard") + 1, release < 0 ? all.indexOf("ROLLBACK") : release);
  }

  private static void assertConflict(String message, Throwable failure) {
    assertInstanceOf(FlowWriteConflictException.class, failure, String.valueOf(failure));
    assertEquals(message, failure.getMessage());
  }

  private static <T> T get(CompletableFuture<T> write) throws Exception {
    return write.get(30, TimeUnit.SECONDS);
  }

  private static Throwable failure(CompletableFuture<?> write) {
    return assertThrows(ExecutionException.class, () -> get(write)).getCause();
  }
}
