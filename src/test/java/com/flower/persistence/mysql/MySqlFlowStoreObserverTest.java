package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowSave;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnection;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A write's transaction reported with its label, without a database: a pool whose connections are refused, so the
 * attempt fails at checkout, and is still reported, once. A failed checkout isn't a conflict: it isn't retried.
 */
class MySqlFlowStoreObserverTest {
  private Vertx vertx;
  private Pool refused;

  @BeforeEach
  void setUp() {
    vertx = Vertx.vertx();
    // Port 1 on the loopback: nothing listens there, so connecting is refused at once
    refused =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(1))
            .connectingTo(new MySQLConnectOptions().setHost("127.0.0.1").setPort(1))
            .using(vertx)
            .build();
  }

  @AfterEach
  void tearDown() throws Exception {
    refused.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  @Test
  void aWritesAttemptIsReportedAsStoreSave() {
    RecordingObserver observer = new RecordingObserver();
    MySqlFlowStore store =
        new MySqlFlowStore(refused, FlowStoreTables.DEFAULT, FlowStoreHook.NONE, RetryPolicy.DEFAULT, observer);
    assertThrows(
        ExecutionException.class,
        () ->
            store
                .save(new FlowSave("f", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0]))
                .get(30, TimeUnit.SECONDS));
    TransactionEvent event = observer.single();
    assertEquals(MySqlFlowStore.OP_SAVE, event.operation());
    assertEquals(TransactionEvent.Outcome.NOT_STARTED, event.outcome());
    assertEquals(TransactionEvent.ConnectionDisposition.NOT_ACQUIRED, event.connection());
  }

  /**
   * The connection is refused, so the hook never runs: the write is FAILED, never the hook's refusal, even for a
   * hook calling everything a refusal.
   */
  @Test
  void aRefusedConnectionIsNeverTheHooksRefusal() {
    AtomicInteger runs = new AtomicInteger();
    FlowStoreHook<Void> refusingAll =
        new FlowStoreHook<>() {
          @Override
          public Future<Void> inTransaction(SqlConnection tx, HookedWrite write) {
            runs.incrementAndGet();
            return Future.succeededFuture();
          }

          @Override
          public boolean refused(Throwable error) {
            return true;
          }
        };
    RecordingWriteObserver writes = new RecordingWriteObserver();
    MySqlFlowStore store =
        new MySqlFlowStore(
            refused, FlowStoreTables.DEFAULT, refusingAll, RetryPolicy.DEFAULT, TransactionObserver.NONE, writes);
    assertThrows(
        ExecutionException.class,
        () ->
            store
                .save(new FlowSave("f", "T", 0, Checkpoint.BEFORE_FLOW, null, new byte[0]))
                .get(30, TimeUnit.SECONDS));
    assertEquals(0, runs.get());
    FlowWriteEvent write = writes.single();
    assertEquals(FlowWriteEvent.Outcome.FAILED, write.outcome());
    assertEquals(1, write.attempts());
  }
}
