package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.InOut;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowFuture;
import com.flower.conf.InOutPrm;
import com.flower.conf.Transition;
import com.flower.engine.Flower;
import com.flower.mysql.transactions.FaultProxy;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.FlowWrite;
import com.flower.persistence.FlowStore;
import com.flower.persistence.FlowSubmission;
import com.flower.persistence.FlowerPersistence;
import com.flower.persistence.StoredFlow;
import com.flower.persistence.anno.Persist;
import com.flower.persistence.anno.Persistent;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.ClosedConnectionException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link MySqlFlowStore} against a real MySQL or MariaDB database.
 *
 * <p>Runs only when {@code FLOWER_MYSQL_HOST} is set; also reads {@code FLOWER_MYSQL_PORT} (3306), {@code
 * FLOWER_MYSQL_DATABASE}, {@code FLOWER_MYSQL_USER} and {@code FLOWER_MYSQL_PASSWORD} (all {@code flower} by
 * default). It drops and recreates its tables, {@code flower_it_flow} and {@code flower_it_marker}, so use a scratch
 * database.
 */
public class MySqlFlowStoreIT {
  private static final FlowStoreTables TABLES = FlowStoreTables.withPrefix("flower_it_");
  private static final String FLOW = "`" + TABLES.flow() + "`";
  private static final String MARKER = "flower_it_marker";

  @Nullable private static Vertx vertx;
  private static Pool pool;
  private static MySQLConnectOptions options;
  private static MySqlFlowStore store;

  @BeforeAll
  static void setUp() throws Exception {
    String host = System.getenv("FLOWER_MYSQL_HOST");
    assumeTrue(host != null, "FLOWER_MYSQL_HOST not set");
    vertx = Vertx.vertx();
    options =
        TestDatabases.cachingStatements(
            new MySQLConnectOptions()
                .setHost(host)
                .setPort(Integer.parseInt(env("FLOWER_MYSQL_PORT", "3306")))
                .setDatabase(env("FLOWER_MYSQL_DATABASE", "flower"))
                .setUser(env("FLOWER_MYSQL_USER", "flower"))
                .setPassword(env("FLOWER_MYSQL_PASSWORD", "flower")));
    pool = TestDatabases.pool().with(new PoolOptions().setMaxSize(4)).connectingTo(options).using(vertx).build();
    store = new MySqlFlowStore(pool, TABLES);
    sql("DROP TABLE IF EXISTS " + FLOW);
    sql("DROP TABLE IF EXISTS " + MARKER);
    for (String statement : TABLES.createStatements()) {
      sql(statement);
    }
    sql("CREATE TABLE " + MARKER + " (id VARCHAR(64) NOT NULL PRIMARY KEY) ENGINE = InnoDB");
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (pool != null) {
      await(pool.close());
    }
    if (vertx != null) {
      await(vertx.close());
    }
  }

  @BeforeEach
  void clear() throws Exception {
    sql("DELETE FROM " + FLOW);
    sql("DELETE FROM " + MARKER);
  }

  // ---------------- Records ----------------

  @Test
  void aFlowIsCreatedSavedAndFinished() throws Exception {
    String flowId = newFlowId();
    FlowSave first = new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[] {1, 2, 3});
    assertEquals(1L, store.save(first).get());
    assertEquals(Optional.of(StoredFlow.saved(first)), store.get(flowId).get());

    Instant due = Instant.parse("2026-12-20T10:15:30.123Z");
    byte[] large = new byte[1 << 20];
    for (int i = 0; i < large.length; i++) {
      large[i] = (byte) i;
    }
    FlowSave delayed = new FlowSave(flowId, "T", 1, Checkpoint.AFTER_STEP_ITERATION, due, large);
    assertEquals(2L, store.save(delayed).get());
    StoredFlow stored = store.get(flowId).get().orElseThrow();
    assertEquals(StoredFlow.saved(delayed), stored);
    assertEquals(due, stored.executeAt());
    assertArrayEquals(large, stored.checkpoint());
    assertEquals(List.of(stored), store.listRunning().get());

    FlowSave finished = new FlowSave(flowId, "T", 2, Checkpoint.AFTER_FLOW, null, new byte[] {9});
    assertEquals(3L, store.save(finished).get());
    assertEquals(FlowStatus.FINISHED, store.get(flowId).get().orElseThrow().status());
    assertEquals(List.of(), store.listRunning().get());
  }

  @Test
  void writesAreConditionalOnTheVersion() throws Exception {
    String flowId = created();
    assertConflict(store.save(new FlowSave(flowId, "T", 2, Checkpoint.BEFORE_STEP, null, new byte[0])));
    assertConflict(store.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    assertConflict(store.fail(new FlowFail(flowId, "T", 2, "e", ExecutionContext.none())));
    assertConflict(store.save(new FlowSave(flowId, "U", 1, Checkpoint.BEFORE_STEP, null, new byte[0])));
    assertEquals(1, store.get(flowId).get().orElseThrow().version());
    assertConflict(store.save(new FlowSave(newFlowId(), "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0])));
  }

  @Test
  void finalRecordsAreFinal() throws Exception {
    String finished = created();
    store.save(new FlowSave(finished, "T", 1, Checkpoint.AFTER_FLOW, null, new byte[0])).get();
    assertConflict(store.save(new FlowSave(finished, "T", 2, Checkpoint.BEFORE_STEP, null, new byte[0])));
    assertConflict(store.fail(new FlowFail(finished, "T", 2, "e", ExecutionContext.none())));
    String failed = created();
    store.fail(new FlowFail(failed, "T", 1, "e", ExecutionContext.none())).get();
    assertConflict(store.save(new FlowSave(failed, "T", 2, Checkpoint.BEFORE_STEP, null, new byte[0])));
    assertEquals(FlowStatus.FINISHED, store.get(finished).get().orElseThrow().status());
    assertEquals(2, store.get(failed).get().orElseThrow().version());
  }

  @Test
  void failKeepsTheErrorWithoutACheckpoint() throws Exception {
    String flowId = created();
    Instant due = Instant.parse("2026-01-01T00:00:00Z");
    store.save(new FlowSave(flowId, "T", 1, Checkpoint.AFTER_TRANSIT, due, new byte[] {5})).get();
    assertEquals(3L, store.fail(new FlowFail(flowId, "T", 2, "it broke \u2603", ExecutionContext.none())).get());
    assertEquals(StoredFlow.failed(flowId, "T", 3, "it broke \u2603"), store.get(flowId).get().orElseThrow());

    // A Flow that fails before its first save: a final first write
    String never = newFlowId();
    assertEquals(1L, store.fail(new FlowFail(never, "T", 0, "no state", ExecutionContext.none())).get());
    assertEquals(StoredFlow.failed(never, "T", 1, "no state"), store.get(never).get().orElseThrow());

    // Too long for TEXT: cut
    String longFailure = newFlowId();
    store.fail(new FlowFail(longFailure, "T", 0, "\u00e9".repeat(100_000), ExecutionContext.none())).get();
    assertEquals(MySqlFlowStore.MAX_FAILURE_CHARS, store.get(longFailure).get().orElseThrow().failure().length());
  }

  @Test
  void invalidIdsAreRefusedAndNeverFound() throws Exception {
    ExecutionException e =
        assertThrows(
            ExecutionException.class,
            () -> store.save(new FlowSave("fl\u00f6w", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get());
    assertInstanceOf(IllegalArgumentException.class, e.getCause());
    assertEquals(Optional.empty(), store.get("fl\u00f6w").get());
    assertEquals(Optional.empty(), store.get(newFlowId()).get());
  }

  /**
   * {@code ascii_bin} ignores trailing spaces when comparing, so {@code id + " "} would find and write the Flow
   * {@code id}: refused, and never found.
   */
  @Test
  void aTrailingSpaceNeverReachesAnotherFlow() throws Exception {
    String flowId = created();
    String padded = flowId + " ";
    assertEquals(Optional.empty(), store.get(padded).get());
    assertInvalid(store.save(new FlowSave(padded, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0])));
    assertInvalid(store.save(new FlowSave(padded, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    assertInvalid(store.fail(new FlowFail(padded, "T", 1, "e", ExecutionContext.none())));
    assertInvalid(store.fail(new FlowFail(padded, "T", 0, "e", ExecutionContext.none())));
    // Nor does a FlowType name with one: "T " would match "T"
    assertInvalid(store.save(new FlowSave(flowId, "T ", 1, Checkpoint.BEFORE_STEP, null, new byte[0])));
    StoredFlow stored = store.get(flowId).get().orElseThrow();
    assertEquals(1, stored.version());
    assertEquals(FlowStatus.RUNNING, stored.status());
    assertEquals(List.of(flowId), runningIds());
  }

  /**
   * Sent to the database, an unpaired surrogate becomes '?': refused, or it would match the FlowType "T?", whether the
   * store or the database compares them. A valid character outside the Basic Multilingual Plane is a name like any.
   */
  @Test
  void aMalformedFlowTypeNeverMatchesAnother() throws Exception {
    RecordingHook hook = new RecordingHook();
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT);
    String flowId = newFlowId();
    store.save(new FlowSave(flowId, "T?", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get();
    String valid = newFlowId();
    String emoji = "T\uD83D\uDE00";
    store.save(new FlowSave(valid, emoji, 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get();
    for (boolean known : new boolean[] {false, true}) {
      hook.knownKey = known ? flowKey(flowId) : null;
      assertInvalid(hooked.save(new FlowSave(flowId, "T\uD800", 1, Checkpoint.BEFORE_STEP, null, new byte[0])));
      hook.knownKey = known ? flowKey(valid) : null;
      long version = known ? 2 : 1;
      assertEquals(
          version + 1,
          hooked.save(new FlowSave(valid, emoji, version, Checkpoint.BEFORE_STEP, null, new byte[0])).get());
    }
    assertEquals(1, store.get(flowId).get().orElseThrow().version());
    assertEquals(emoji, store.get(valid).get().orElseThrow().flowTypeName());
  }

  // ---------------- Submissions ----------------

  /** Stored at version 1 with its initial state, no checkpoint; its first save continues from there. */
  @Test
  void aSubmittedFlowIsSavedAndFinished() throws Exception {
    String flowId = newFlowId();
    Instant due = Instant.parse("2026-12-20T10:15:30.123Z");
    FlowSubmission submission = new FlowSubmission(flowId, "T", due, new byte[] {1, 2, 3});
    assertEquals(1L, store.submit(submission).get());
    StoredFlow stored = store.get(flowId).get().orElseThrow();
    assertEquals(StoredFlow.submitted(submission), stored);
    assertEquals(FlowStatus.SUBMITTED, stored.status());
    assertEquals(List.of(stored), store.listRunning().get());

    // Stored already, submitted again or created: refused, and unchanged
    assertConflict(store.submit(new FlowSubmission(flowId, "T", null, new byte[] {9})));
    assertConflict(store.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    assertEquals(stored, store.get(flowId).get().orElseThrow());

    FlowSave first = new FlowSave(flowId, "T", 1, Checkpoint.BEFORE_FLOW, null, new byte[] {4});
    assertEquals(2L, store.save(first).get());
    assertEquals(StoredFlow.saved(first), store.get(flowId).get().orElseThrow());
    assertConflict(store.submit(submission));
    assertEquals(3L, store.save(new FlowSave(flowId, "T", 2, Checkpoint.AFTER_FLOW, null, new byte[0])).get());
    assertConflict(store.submit(submission));
  }

  @Test
  void aSubmittedFlowCanFailBeforeItsFirstSave() throws Exception {
    String flowId = newFlowId();
    store.submit(new FlowSubmission(flowId, "T", null, new byte[0])).get();
    assertEquals(2L, store.fail(new FlowFail(flowId, "T", 1, "broke", ExecutionContext.none())).get());
    assertEquals(StoredFlow.failed(flowId, "T", 2, "broke"), store.get(flowId).get().orElseThrow());
  }

  /** Of many submitting the same FlowId at once, one does; none deadlocks its way past the retries. */
  @Test
  void aFlowIdIsSubmittedOnce() throws Exception {
    for (int round = 0; round < 20; round++) {
      String flowId = newFlowId();
      List<CompletableFuture<Long>> submissions = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        submissions.add(store.submit(new FlowSubmission(flowId, "T", null, new byte[] {(byte) i})));
      }
      int stored = 0;
      for (CompletableFuture<Long> submission : submissions) {
        try {
          submission.get(30, TimeUnit.SECONDS);
          stored++;
        } catch (ExecutionException e) {
          assertInstanceOf(FlowWriteConflictException.class, e.getCause());
        }
      }
      assertEquals(1, stored);
    }
  }

  /** No hook runs, and the row is there, for other connections, once the submission completes. */
  @Test
  void aSubmissionRunsNoHook() throws Exception {
    RecordingHook hook = new RecordingHook();
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT);
    String flowId = newFlowId();
    hooked.submit(new FlowSubmission(flowId, "T", null, new byte[0])).get();
    assertEquals(0, hook.runs.get());
    assertEquals(List.of(flowId), runningIds());
  }

  // ---------------- Hooks ----------------

  /** Records what it's told; can write a marker row, and fail. */
  static final class RecordingHook implements FlowStoreHook<String> {
    final List<String> events = new CopyOnWriteArrayList<>();
    final AtomicInteger runs = new AtomicInteger();
    final AtomicInteger conflictsToThrow = new AtomicInteger();
    volatile boolean fail;
    /** Whether its failures are refusals, as an ownership check's would be. */
    volatile boolean refuseWhenFailing;
    /** The Flow's key, as an ownership token would give it; null for a hook that doesn't know it. */
    @Nullable volatile Long knownKey;

    @Override
    @Nullable
    public Long flowKey(FlowWrite write) {
      return knownKey;
    }

    @Override
    public Future<String> inTransaction(SqlConnection tx, HookedWrite write) {
      int run = runs.incrementAndGet();
      String token = write.kind() + "#" + run;
      events.add("in " + write.kind() + " key=" + write.flowKey());
      return tx.preparedQuery("INSERT INTO " + MARKER + " (id) VALUES (?)")
          .execute(Tuple.of(write.write().flowId() + "/" + write.write().expectedVersion()))
          .compose(
              ignored -> {
                if (conflictsToThrow.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                  return Future.failedFuture(
                      new MySQLException("simulated", MySqlFlowStore.ER_LOCK_DEADLOCK, "40001"));
                }
                return fail
                    ? Future.failedFuture(new IllegalStateException("not the owner"))
                    : Future.succeededFuture(token);
              });
    }

    @Override
    public void committed(HookedWrite write, @Nullable String acquired) {
      events.add("committed " + write.kind() + " " + acquired);
    }

    @Override
    public void notCommitted(HookedWrite write, @Nullable String acquired, Throwable error, boolean outcomeUnknown) {
      events.add("notCommitted " + write.kind() + " " + acquired + " unknown=" + outcomeUnknown);
    }

    @Override
    public boolean refused(Throwable error) {
      return refuseWhenFailing && "not the owner".equals(error.getMessage());
    }
  }

  @Test
  void hooksSeeEachWriteInItsTransaction() throws Exception {
    RecordingHook hook = new RecordingHook();
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT);
    String flowId = newFlowId();
    hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get();
    long key = flowKey(flowId);
    hooked.save(new FlowSave(flowId, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0])).get();
    hooked.fail(new FlowFail(flowId, "T", 2, "e", ExecutionContext.none())).get();
    assertEquals(
        List.of(
            "in CREATE key=" + key, "committed CREATE CREATE#1",
            "in UPDATE key=" + key, "committed UPDATE UPDATE#2",
            "in FINAL key=" + key, "committed FINAL FINAL#3"),
        hook.events);
    assertEquals(List.of(flowId + "/0", flowId + "/1", flowId + "/2"), markers());
  }

  @Test
  void aFailingHookRollsTheWriteBack() throws Exception {
    RecordingHook hook = new RecordingHook();
    hook.refuseWhenFailing = true;
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore hooked =
        new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT, TransactionObserver.NONE, writes);
    hook.fail = true;
    String flowId = newFlowId();
    ExecutionException e =
        assertThrows(
            ExecutionException.class,
            () -> hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get());
    assertInstanceOf(IllegalStateException.class, e.getCause());
    // Neither the row nor the hook's own write committed
    assertEquals(Optional.empty(), store.get(flowId).get());
    assertEquals(List.of(), markers());
    assertEquals("notCommitted CREATE null unknown=false", hook.events.get(hook.events.size() - 1));
    FlowWriteEvent refused = writes.single();
    assertEquals(FlowWriteEvent.Outcome.REFUSED_BY_HOOK, refused.outcome());
    assertEquals(1, refused.attempts());
    assertSame(e.getCause(), refused.failure());

    hook.fail = false;
    hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get();
    hook.fail = true;
    assertThrows(
        ExecutionException.class,
        () -> hooked.save(new FlowSave(flowId, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0])).get());
    assertEquals(1, store.get(flowId).get().orElseThrow().version());
    assertEquals(List.of(flowId + "/0"), markers());
  }

  @Test
  void aStaleWriteIsRefusedBeforeTheHook() throws Exception {
    RecordingHook hook = new RecordingHook();
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore hooked =
        new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT, TransactionObserver.NONE, writes);
    String flowId = created();
    assertConflict(hooked.save(new FlowSave(flowId, "T", 5, Checkpoint.BEFORE_STEP, null, new byte[0])));
    assertConflict(hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])));
    // The duplicate create ran no hook: its insert failed first
    assertEquals(List.of(), hook.events);
    assertEquals(
        List.of(HookedWrite.Kind.UPDATE, HookedWrite.Kind.CREATE),
        writes.events().stream().map(FlowWriteEvent::kind).toList());
    for (FlowWriteEvent event : writes.events()) {
      assertEquals(FlowWriteEvent.Outcome.CONFLICT, event.outcome(), event.toString());
      assertEquals(1, event.attempts());
    }
  }

  // ---------------- A hook that knows the Flow's key ----------------

  private static FlowSave step(String flowId, long version) {
    return new FlowSave(flowId, "T", version, Checkpoint.BEFORE_STEP, null, new byte[] {7});
  }

  @Test
  void aHookThatKnowsTheKeySeesTheSameWrites() throws Exception {
    RecordingHook hook = new RecordingHook();
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT);
    String flowId = created();
    long key = flowKey(flowId);
    hook.knownKey = key;
    assertEquals(2L, hooked.save(step(flowId, 1)).get());
    assertArrayEquals(new byte[] {7}, store.get(flowId).get().orElseThrow().checkpoint());
    assertEquals(3L, hooked.fail(new FlowFail(flowId, "T", 2, "e", ExecutionContext.none())).get());
    assertEquals(
        List.of(
            "in UPDATE key=" + key, "committed UPDATE UPDATE#1",
            "in FINAL key=" + key, "committed FINAL FINAL#2"),
        hook.events);
    assertEquals(FlowStatus.FAILED, store.get(flowId).get().orElseThrow().status());
    assertEquals(List.of(flowId + "/1", flowId + "/2"), markers());
  }

  /** Found stale after the hook ran: its writes are undone, and the reason is as clear as before it. */
  @Test
  void aStaleWriteWithAKnownKeyUndoesTheHook() throws Exception {
    RecordingHook hook = new RecordingHook();
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore hooked =
        new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT, TransactionObserver.NONE, writes);
    String flowId = created();
    hook.knownKey = flowKey(flowId);
    assertConflict("Flow " + flowId + " is at version 1, not 5", hooked.save(step(flowId, 5)));
    assertEquals("notCommitted UPDATE UPDATE#1 unknown=false", hook.events.get(1));
    store.fail(new FlowFail(flowId, "T", 1, "e", ExecutionContext.none())).get();
    assertConflict(
        "Flow " + flowId + " is FAILED: final records aren't written again", hooked.save(step(flowId, 2)));
    assertEquals(List.of(), markers());
    assertEquals(2, store.get(flowId).get().orElseThrow().version());
    for (FlowWriteEvent event : writes.events()) {
      assertEquals(FlowWriteEvent.Outcome.CONFLICT, event.outcome(), event.toString());
      assertEquals(1, event.attempts());
    }
  }

  /** The key of one Flow with the id of another, both at the version written: neither is. */
  @Test
  void aKeyOfAnotherFlowWritesNeither() throws Exception {
    RecordingHook hook = new RecordingHook();
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT);
    String flowId = created();
    String other = created();
    StoredFlow before = store.get(flowId).get().orElseThrow();
    StoredFlow otherBefore = store.get(other).get().orElseThrow();
    hook.knownKey = flowKey(other);
    ExecutionException e =
        assertThrows(ExecutionException.class, () -> hooked.save(step(flowId, 1)).get(30, TimeUnit.SECONDS));
    assertInstanceOf(IllegalStateException.class, e.getCause(), String.valueOf(e.getCause()));
    assertEquals(before, store.get(flowId).get().orElseThrow());
    assertEquals(otherBefore, store.get(other).get().orElseThrow());
    assertEquals(List.of(), markers());
  }

  /**
   * Rolled back unseen before the hook, after its statement, or after the update: only the guard can tell. Whether the
   * update matches its row or not, the write is retried, and the retry's result is the write's.
   */
  @Test
  void aRollbackUnseenAroundTheHookIsRetried() throws Exception {
    for (String after : List.of("SAVEPOINT flower_tx_guard", "INSERT INTO " + MARKER, "UPDATE " + FLOW + " SET")) {
      for (boolean stale : new boolean[] {false, true}) {
        String which = after + ", stale: " + stale;
        RecordingHook hook = new RecordingHook();
        RecordingObserver transactions = new RecordingObserver();
        RecordingWriteObserver writes = new RecordingWriteObserver();
        String flowId = created();
        hook.knownKey = flowKey(flowId);
        try (FaultProxy proxy = new FaultProxy(options.getHost(), options.getPort())) {
          CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, after);
          Pool proxied = proxiedPool(proxy);
          try {
            MySqlFlowStore hooked =
                new MySqlFlowStore(proxied, TABLES, hook, RetryPolicy.DEFAULT, transactions, writes);
            if (stale) {
              assertConflict("Flow " + flowId + " is at version 1, not 5", hooked.save(step(flowId, 5)));
            } else {
              assertEquals(2L, hooked.save(step(flowId, 1)).get(30, TimeUnit.SECONDS), which);
            }
            applied.get(30, TimeUnit.SECONDS);
            Row autocommit = await(proxied.query("SELECT @@autocommit").execute()).iterator().next();
            assertEquals(1, autocommit.getInteger(0), which);
          } finally {
            await(proxied.close());
          }
        }
        assertOutcomes(
            transactions,
            TransactionEvent.Outcome.HIDDEN_ROLLBACK,
            stale ? TransactionEvent.Outcome.ROLLED_BACK : TransactionEvent.Outcome.COMMITTED);
        assertEquals(2, hook.runs.get(), "the hook ran again, in the retry: " + which);
        assertEquals(Map.of(FlowWriteEvent.RetryReason.HIDDEN_ROLLBACK, 1), writes.single().retries(), which);
        assertEquals(stale ? 1 : 2, store.get(flowId).get().orElseThrow().version(), which);
        assertEquals(stale ? 0 : 1, markers().stream().filter(id -> id.startsWith(flowId)).count(), which);
      }
    }
  }

  /**
   * The connection lost after the update matched no row, before the reason is read: the write fails as that, neither a
   * conflict nor retried, with nothing committed, and the store goes on with another connection.
   */
  @Test
  void aConnectionLostBeforeTheReasonIsReadFailsTheWrite() throws Exception {
    RecordingHook hook = new RecordingHook();
    hook.refuseWhenFailing = true;
    RecordingObserver transactions = new RecordingObserver();
    RecordingWriteObserver writes = new RecordingWriteObserver();
    String flowId = created();
    hook.knownKey = flowKey(flowId);
    try (FaultProxy proxy = new FaultProxy(options.getHost(), options.getPort())) {
      Pool proxied = proxiedPool(proxy);
      try {
        MySqlFlowStore hooked =
            new MySqlFlowStore(proxied, TABLES, hook, RetryPolicy.DEFAULT, transactions, writes);
        // Held at the guard's check: once released it's answered, and the connection cut at the next command, the read
        FaultProxy.Hold check = proxy.hold("ROLLBACK TO SAVEPOINT flower_tx_guard");
        CompletableFuture<Long> stale = hooked.save(step(flowId, 5));
        check.reached.get(30, TimeUnit.SECONDS);
        proxy.down();
        check.release();
        ExecutionException e = assertThrows(ExecutionException.class, () -> stale.get(30, TimeUnit.SECONDS));
        assertInstanceOf(ClosedConnectionException.class, e.getCause(), String.valueOf(e.getCause()));
        FlowWriteEvent failed = writes.single();
        assertEquals(FlowWriteEvent.Outcome.FAILED, failed.outcome());
        assertEquals(1, failed.attempts());
        assertEquals("notCommitted UPDATE UPDATE#1 unknown=false", hook.events.get(hook.events.size() - 1));
        assertEquals(2, hook.events.size(), hook.events.toString());
        assertEquals(
            TransactionEvent.ConnectionDisposition.DISCARDED, transactions.events().get(0).connection());
        assertEquals(1, store.get(flowId).get().orElseThrow().version());
        assertEquals(List.of(), markers());

        proxy.up();
        assertEquals(2L, hooked.save(step(flowId, 1)).get(30, TimeUnit.SECONDS));
        assertEquals(List.of(flowId + "/1"), markers());
        Row autocommit = await(proxied.query("SELECT @@autocommit").execute()).iterator().next();
        assertEquals(1, autocommit.getInteger(0));
      } finally {
        proxy.releaseHolds();
        await(proxied.close());
      }
    }
  }

  @Test
  void conflictsAreRetriedFromTheStart() throws Exception {
    RecordingHook hook = new RecordingHook();
    RecordingObserver observer = new RecordingObserver();
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, hook, RetryPolicy.DEFAULT, observer, writes);
    hook.conflictsToThrow.set(2);
    String flowId = newFlowId();
    assertEquals(1L, hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get());
    // Three attempts, each inserting the row again; one committed
    assertEquals(3, hook.runs.get());
    assertEquals(List.of(flowId + "/0"), markers());
    assertEquals(1, store.get(flowId).get().orElseThrow().version());
    assertEquals("committed CREATE CREATE#3", hook.events.get(hook.events.size() - 1));
    assertEquals(1, hook.events.stream().filter(event -> event.startsWith("committed")).count());
    assertEquals(0, hook.events.stream().filter(event -> event.startsWith("notCommitted")).count());
    // One event per attempt, the retried ones included
    assertOutcomes(
        observer,
        TransactionEvent.Outcome.ROLLED_BACK,
        TransactionEvent.Outcome.ROLLED_BACK,
        TransactionEvent.Outcome.COMMITTED);
    // One event for the logical write, with its final outcome
    FlowWriteEvent write = writes.single();
    assertEquals(FlowWriteEvent.Outcome.COMMITTED, write.outcome());
    assertEquals(3, write.attempts());
    assertEquals(Map.of(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION, 2), write.retries());
    assertEquals(HookedWrite.Kind.CREATE, write.kind());
    assertEquals(Checkpoint.BEFORE_FLOW, write.checkpoint());
  }

  /** Each of {@code observer}'s events: a {@code store.save}, its connection given back, with these outcomes. */
  private static void assertOutcomes(RecordingObserver observer, TransactionEvent.Outcome... outcomes) {
    List<TransactionEvent> events = observer.events();
    assertEquals(List.of(outcomes), events.stream().map(TransactionEvent::outcome).toList(), events.toString());
    for (TransactionEvent event : events) {
      assertEquals(MySqlFlowStore.OP_SAVE, event.operation(), event.toString());
      assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection(), event.toString());
    }
  }

  @Test
  void conflictsFailTheWriteOnceAttemptsRunOut() throws Exception {
    RecordingHook hook = new RecordingHook();
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore hooked =
        new MySqlFlowStore(
            pool,
            TABLES,
            hook,
            new RetryPolicy(2, Duration.ofMillis(1), Duration.ofMillis(5)),
            TransactionObserver.NONE,
            writes);
    hook.conflictsToThrow.set(5);
    String flowId = newFlowId();
    ExecutionException e =
        assertThrows(
            ExecutionException.class,
            () -> hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get());
    assertTrue(MySqlFlowStore.isConflict(e.getCause()), String.valueOf(e.getCause()));
    assertEquals(2, hook.runs.get());
    assertEquals(Optional.empty(), store.get(flowId).get());
    assertEquals("notCommitted CREATE null unknown=false", hook.events.get(hook.events.size() - 1));
    FlowWriteEvent write = writes.single();
    assertEquals(FlowWriteEvent.Outcome.RETRIES_EXHAUSTED, write.outcome());
    assertEquals(2, write.attempts());
    assertEquals(Map.of(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION, 1), write.retries());
  }

  // ---------------- Rollbacks the database doesn't report ----------------

  /**
   * A write's transaction rolled back unseen right after the hook's insert, as on Galera when a conflict goes to a
   * statement's close: the guard fails it, with nothing of it committed, and it's retried like a conflict.
   */
  @Test
  void aWriteRolledBackUnseenIsRetried() throws Exception {
    RecordingHook hook = new RecordingHook();
    String flowId = newFlowId();
    try (FaultProxy proxy = new FaultProxy(options.getHost(), options.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "INSERT INTO " + MARKER);
      Pool proxied = proxiedPool(proxy);
      try {
        RecordingObserver observer = new RecordingObserver();
        RecordingWriteObserver writes = new RecordingWriteObserver();
        MySqlFlowStore hooked = new MySqlFlowStore(proxied, TABLES, hook, RetryPolicy.DEFAULT, observer, writes);
        assertEquals(1L, hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get());
        applied.get(30, TimeUnit.SECONDS);
        assertOutcomes(observer, TransactionEvent.Outcome.HIDDEN_ROLLBACK, TransactionEvent.Outcome.COMMITTED);
        FlowWriteEvent write = writes.single();
        assertEquals(FlowWriteEvent.Outcome.COMMITTED, write.outcome());
        assertEquals(2, write.attempts());
        assertEquals(Map.of(FlowWriteEvent.RetryReason.HIDDEN_ROLLBACK, 1), write.retries());
      } finally {
        await(proxied.close());
      }
    }
    assertEquals(2, hook.runs.get(), "the hook ran again, in the retry");
    assertEquals(List.of(flowId + "/0"), markers(), "one marker: the retry's");
    assertEquals(1, store.get(flowId).get().orElseThrow().version());
    assertEquals("committed CREATE CREATE#2", hook.events.get(hook.events.size() - 1));
    assertEquals(0, hook.events.stream().filter(event -> event.startsWith("notCommitted")).count());
  }

  /** Without retries, the write fails with {@link HiddenRollbackException}: a known rollback, nothing committed. */
  @Test
  void aWriteRolledBackUnseenFailsWithNothingCommitted() throws Exception {
    RecordingHook hook = new RecordingHook();
    String flowId = newFlowId();
    try (FaultProxy proxy = new FaultProxy(options.getHost(), options.getPort())) {
      CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "INSERT INTO " + MARKER);
      Pool proxied = proxiedPool(proxy);
      try {
        MySqlFlowStore hooked = new MySqlFlowStore(proxied, TABLES, hook, RetryPolicy.NONE);
        ExecutionException e =
            assertThrows(
                ExecutionException.class,
                () -> hooked.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get());
        assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
        applied.get(30, TimeUnit.SECONDS);
      } finally {
        await(proxied.close());
      }
    }
    assertEquals(Optional.empty(), store.get(flowId).get(), "neither the Flow's insert, nor the hook's, committed");
    assertEquals(List.of(), markers());
    assertEquals("notCommitted CREATE CREATE#1 unknown=false", hook.events.get(hook.events.size() - 1));
  }

  private static Pool proxiedPool(FaultProxy proxy) {
    return TestDatabases.pool()
        .with(new PoolOptions().setMaxSize(2))
        .connectingTo(TestDatabases.proxied(options, proxy))
        .using(Objects.requireNonNull(vertx))
        .build();
  }

  /** A real deadlock between two writes: one is rolled back by the server, retried, and both succeed. */
  @Test
  void aRealDeadlockIsRetried() throws Exception {
    String a = created();
    String b = created();
    CompletableFuture<Void> bothLocked = new CompletableFuture<>();
    AtomicInteger locked = new AtomicInteger();
    // Each write locks the other Flow's row in its hook, after its own row: opposite orders, so they deadlock
    FlowStoreHook<Void> crossing =
        (tx, write) ->
            tx.preparedQuery("SELECT 1 FROM " + FLOW + " WHERE flow_id = ? FOR UPDATE")
                .execute(Tuple.of(write.write().flowId()))
                .compose(
                    ignored -> {
                      if (locked.incrementAndGet() == 2) {
                        bothLocked.complete(null);
                      }
                      return Future.fromCompletionStage(bothLocked);
                    })
                .compose(
                    ignored ->
                        tx.preparedQuery("SELECT 1 FROM " + FLOW + " WHERE flow_id = ? FOR UPDATE")
                            .execute(Tuple.of(write.write().flowId().equals(a) ? b : a)))
                .mapEmpty();
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore hooked =
        new MySqlFlowStore(pool, TABLES, crossing, RetryPolicy.DEFAULT, TransactionObserver.NONE, writes);
    CompletableFuture<Long> first = hooked.save(new FlowSave(a, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0]));
    CompletableFuture<Long> second = hooked.save(new FlowSave(b, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0]));
    assertEquals(2L, first.get(30, TimeUnit.SECONDS));
    assertEquals(2L, second.get(30, TimeUnit.SECONDS));
    assertTrue(locked.get() >= 3, "one write ran again: " + locked.get());
    // Both committed; the server's deadlock is a retry, by its reason, and each write's attempts add up
    List<FlowWriteEvent> events = writes.events();
    assertEquals(2, events.size(), events.toString());
    int deadlocks = 0;
    for (FlowWriteEvent event : events) {
      assertEquals(FlowWriteEvent.Outcome.COMMITTED, event.outcome(), event.toString());
      int retried = event.retries().values().stream().mapToInt(Integer::intValue).sum();
      assertEquals(1 + retried, event.attempts(), event.toString());
      deadlocks += event.retriesFor(FlowWriteEvent.RetryReason.DEADLOCK_OR_CERTIFICATION);
    }
    assertTrue(deadlocks >= 1, events.toString());
  }

  /**
   * A hook that recovers from a deadlock, against its contract: the server rolled its transaction back, hook
   * writes included, so the store's own update must not commit on its own. The guard's savepoint is gone with the
   * transaction: releasing it fails, and so does the write; the winner commits as usual.
   */
  @Test
  void aHookSwallowingADeadlockFailsItsWrite() throws Exception {
    String a = created();
    String b = created();
    CompletableFuture<Void> bothLocked = new CompletableFuture<>();
    AtomicInteger locked = new AtomicInteger();
    FlowStoreHook<Void> swallowing =
        (tx, write) ->
            tx.preparedQuery("INSERT INTO " + MARKER + " (id) VALUES (?)")
                .execute(Tuple.of(write.write().flowId()))
                .compose(
                    ignored ->
                        tx.preparedQuery("SELECT 1 FROM " + FLOW + " WHERE flow_id = ? FOR UPDATE")
                            .execute(Tuple.of(write.write().flowId())))
                .compose(
                    ignored -> {
                      if (locked.incrementAndGet() == 2) {
                        bothLocked.complete(null);
                      }
                      return Future.fromCompletionStage(bothLocked);
                    })
                .compose(
                    ignored ->
                        tx.preparedQuery("SELECT 1 FROM " + FLOW + " WHERE flow_id = ? FOR UPDATE")
                            .execute(Tuple.of(write.write().flowId().equals(a) ? b : a)))
                .<Void>mapEmpty()
                .recover(
                    error -> MySqlFlowStore.isConflict(error) ? Future.succeededFuture() : Future.failedFuture(error));
    // No retries: the losing write's own attempt is the one to see fail
    MySqlFlowStore hooked = new MySqlFlowStore(pool, TABLES, swallowing, RetryPolicy.NONE);
    CompletableFuture<Long> first = hooked.save(new FlowSave(a, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0]));
    CompletableFuture<Long> second = hooked.save(new FlowSave(b, "T", 1, Checkpoint.BEFORE_STEP, null, new byte[0]));
    List<String> won = new ArrayList<>();
    List<String> lost = new ArrayList<>();
    for (String flowId : List.of(a, b)) {
      CompletableFuture<Long> write = flowId.equals(a) ? first : second;
      try {
        assertEquals(2L, write.get(30, TimeUnit.SECONDS));
        won.add(flowId);
      } catch (ExecutionException e) {
        assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
        lost.add(flowId);
      }
    }
    assertEquals(1, won.size(), "one write won the deadlock, one lost it: " + won + " / " + lost);
    assertEquals(2, store.get(won.get(0)).get().orElseThrow().version());
    // The loser's update didn't commit on its own, nor did its hook's marker
    assertEquals(1, store.get(lost.get(0)).get().orElseThrow().version());
    assertEquals(won, markers());
  }

  // ---------------- With FlowerPersistence ----------------

  /**
   * A Flow runs, saving to MySQL, and its engine stops during the Flow's delay; a second engine resumes it from its
   * RUNNING record, and finishes it.
   */
  @Test
  void aFlowIsSavedAndResumedFromMySql() throws Exception {
    Flower first = new Flower();
    TrackingStore tracking = new TrackingStore(store);
    String flowId;
    try {
      FlowerPersistence.install(first, tracking);
      first.registerFlow(ItTwoStepFlow.class);
      first.initialize();
      FlowFuture<ItTwoStepFlow> running = first.getFlowExec(ItTwoStepFlow.class).runFlow(new ItTwoStepFlow(3_000));
      flowId = running.getFlowId().toString();
      StoredFlow waiting = awaitDelayedRecord(flowId);
      assertTrue(waiting.executeAt().isAfter(Instant.now()), waiting.toString());
    } finally {
      first.shutdownScheduler();
    }

    // A save still in flight when the engine stopped may commit after it did: resume once the first engine's
    // writes have all completed. Its scheduler is stopped, so it starts no more.
    tracking.awaitNoWritesInFlight();
    // Still waiting for its delay: listed as running, and resumed elsewhere
    StoredFlow stored = store.get(flowId).get().orElseThrow();
    assertEquals(FlowStatus.RUNNING, stored.status());
    assertTrue(store.listRunning().get().contains(stored));
    Flower second = new Flower();
    try {
      FlowerPersistence persistence = FlowerPersistence.install(second, store);
      second.registerFlow(ItTwoStepFlow.class);
      second.initialize();
      Object result = persistence.resume(stored).getFuture().get(30, TimeUnit.SECONDS);
      assertEquals("ab", ((ItTwoStepFlow) result).trail);
    } finally {
      second.shutdownScheduler();
    }
    StoredFlow finished = store.get(flowId).get().orElseThrow();
    assertEquals(FlowStatus.FINISHED, finished.status());
    assertTrue(finished.version() > stored.version());
  }

  /** The Flow's record once it's RUNNING with a due time: waiting for its Transition's delay. */
  private static StoredFlow awaitDelayedRecord(String flowId) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      Optional<StoredFlow> stored = store.get(flowId).get();
      if (stored.isPresent() && stored.get().status() == FlowStatus.RUNNING && stored.get().executeAt() != null) {
        return stored.get();
      }
      Thread.sleep(20);
    }
    throw new AssertionError("Flow " + flowId + " not saved with a due time: " + store.get(flowId).get());
  }

  /** A store counting its writes in flight: started, and not yet completed. */
  static final class TrackingStore implements FlowStore {
    final FlowStore delegate;
    final AtomicInteger inFlight = new AtomicInteger();

    TrackingStore(FlowStore delegate) {
      this.delegate = delegate;
    }

    @Override
    public CompletableFuture<Long> submit(FlowSubmission submission) {
      return tracked(() -> delegate.submit(submission));
    }

    @Override
    public CompletableFuture<Long> save(FlowSave save) {
      return tracked(() -> delegate.save(save));
    }

    @Override
    public CompletableFuture<Long> fail(FlowFail fail) {
      return tracked(() -> delegate.fail(fail));
    }

    private CompletableFuture<Long> tracked(Supplier<CompletableFuture<Long>> write) {
      inFlight.incrementAndGet();
      CompletableFuture<Long> result;
      try {
        result = write.get();
      } catch (RuntimeException e) {
        inFlight.decrementAndGet();
        throw e;
      }
      return result.whenComplete((version, error) -> inFlight.decrementAndGet());
    }

    @Override
    public CompletableFuture<Optional<StoredFlow>> get(String flowId) {
      return delegate.get(flowId);
    }

    @Override
    public CompletableFuture<List<StoredFlow>> listRunning() {
      return delegate.listRunning();
    }

    void awaitNoWritesInFlight() throws InterruptedException {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (inFlight.get() > 0) {
        if (System.nanoTime() > deadline) {
          throw new AssertionError(inFlight.get() + " writes still in flight");
        }
        Thread.sleep(10);
      }
    }
  }

  // ---------------- Helpers ----------------

  private static String created() throws Exception {
    String flowId = newFlowId();
    store.save(new FlowSave(flowId, "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0])).get();
    return flowId;
  }

  private static String newFlowId() {
    return "it-" + UUID.randomUUID();
  }

  private static void assertInvalid(CompletableFuture<Long> write) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(30, TimeUnit.SECONDS));
    assertInstanceOf(IllegalArgumentException.class, e.getCause());
  }

  private static List<String> runningIds() throws Exception {
    List<String> ids = new ArrayList<>();
    for (StoredFlow stored : store.listRunning().get()) {
      ids.add(stored.flowId());
    }
    return ids;
  }

  private static void assertConflict(String message, CompletableFuture<Long> write) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(30, TimeUnit.SECONDS));
    assertInstanceOf(FlowWriteConflictException.class, e.getCause(), String.valueOf(e.getCause()));
    assertEquals(message, e.getCause().getMessage());
  }

  private static void assertConflict(CompletableFuture<Long> write) {
    ExecutionException e = assertThrows(ExecutionException.class, () -> write.get(30, TimeUnit.SECONDS));
    assertInstanceOf(FlowWriteConflictException.class, e.getCause());
  }

  private static long flowKey(String flowId) throws Exception {
    List<Row> rows = query("SELECT flow_key FROM " + FLOW + " WHERE flow_id = ?", Tuple.of(flowId));
    return rows.get(0).getLong(0);
  }

  private static List<String> markers() throws Exception {
    List<String> ids = new ArrayList<>();
    for (Row row : query("SELECT id FROM " + MARKER, Tuple.tuple())) {
      ids.add(row.getString(0));
    }
    ids.sort(null);
    return ids;
  }

  private static List<Row> query(String sql, Tuple args) throws Exception {
    List<Row> rows = new ArrayList<>();
    await(pool.preparedQuery(sql).execute(args)).forEach(rows::add);
    return rows;
  }

  private static void sql(String sql) throws Exception {
    await(pool.query(sql).execute());
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  private static String env(String name, String defaultValue) {
    String value = System.getenv(name);
    return value == null ? defaultValue : value;
  }
}

/** a, then b after a delay. */
@FlowType(name = "MySqlIT_TwoStep", firstStep = "a")
@Persistent
class ItTwoStepFlow {
  @State @Persist String trail = "";
  @State @Persist long delayMillis = 1;

  ItTwoStepFlow() {}

  ItTwoStepFlow(long delayMillis) {
    this.delayMillis = delayMillis;
  }

  @SimpleStepFunction
  static Transition a(
      @InOut(throwIfNull = true) InOutPrm<String> trail, @In long delayMillis, @StepRef Transition b) {
    trail.setOutValue(trail.getInValue() + "a");
    return b.setDelay(Duration.ofMillis(delayMillis));
  }

  @SimpleStepFunction
  static Transition b(@InOut(throwIfNull = true) InOutPrm<String> trail, @Terminal Transition end) {
    trail.setOutValue(trail.getInValue() + "b");
    return end;
  }
}
