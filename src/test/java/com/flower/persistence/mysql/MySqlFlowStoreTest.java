package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.mysql.transactions.CommitOutcomeUnknownException;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.persistence.Checkpoint;
import com.flower.persistence.ExecutionContext;
import com.flower.persistence.FlowFail;
import com.flower.persistence.FlowSave;
import com.flower.persistence.FlowWrite;
import io.vertx.mysqlclient.MySQLException;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

/** {@link MySqlFlowStore}'s logic that needs no database. */
public class MySqlFlowStoreTest {
  static FlowSave save(String flowId, long expectedVersion, Checkpoint at) {
    return new FlowSave(flowId, "T", expectedVersion, at, null, new byte[] {1});
  }

  static FlowFail fail(long expectedVersion) {
    return new FlowFail("f", "T", expectedVersion, "e", ExecutionContext.none());
  }

  @Test
  void kinds() {
    assertEquals(HookedWrite.Kind.CREATE, HookedWrite.Kind.of(save("f", 0, Checkpoint.BEFORE_FLOW)));
    assertEquals(HookedWrite.Kind.UPDATE, HookedWrite.Kind.of(save("f", 3, Checkpoint.BEFORE_STEP)));
    assertEquals(HookedWrite.Kind.FINAL, HookedWrite.Kind.of(save("f", 3, Checkpoint.AFTER_FLOW)));
    assertEquals(HookedWrite.Kind.FINAL, HookedWrite.Kind.of(save("f", 3, Checkpoint.FLOW_EXCEPTION)));
    assertEquals(HookedWrite.Kind.FINAL, HookedWrite.Kind.of(fail(0)));
    assertEquals(HookedWrite.Kind.FINAL, HookedWrite.Kind.of(fail(4)));
  }

  @Test
  void flowIdsAndTypeNamesAreValidated() {
    MySqlFlowStore.validate(save("x".repeat(MySqlFlowStore.MAX_FLOW_ID), 0, Checkpoint.BEFORE_FLOW));
    // Trailing spaces: ascii_bin ignores them, so "id " would be the Flow "id"
    for (String bad : new String[] {"", "x".repeat(MySqlFlowStore.MAX_FLOW_ID + 1), "fl\u00f6w", "id ", " "}) {
      FlowSave write = save(bad, 0, Checkpoint.BEFORE_FLOW);
      assertThrows(IllegalArgumentException.class, () -> MySqlFlowStore.validate(write));
    }
    FlowWrite longType = new FlowSave("f", "\u00e9".repeat(MySqlFlowStore.MAX_FLOW_TYPE_NAME + 1), 0,
        Checkpoint.BEFORE_FLOW, null, new byte[0]);
    assertThrows(IllegalArgumentException.class, () -> MySqlFlowStore.validate(longType));
    for (String badType : new String[] {"", "T ", "T  "}) {
      FlowWrite write = new FlowSave("f", badType, 0, Checkpoint.BEFORE_FLOW, null, new byte[0]);
      assertThrows(IllegalArgumentException.class, () -> MySqlFlowStore.validate(write), "'" + badType + "'");
    }
    // Leading and inner spaces are compared as they are
    MySqlFlowStore.validate(new FlowSave(" i d", " T y", 0, Checkpoint.BEFORE_FLOW, null, new byte[0]));
    assertFalse(MySqlFlowStore.isValidFlowId("id "));
    // Counted in characters, as the column is
    // Unpaired surrogates, which would be stored and compared as '?'; the pairs below are valid
    for (String malformed : new String[] {"T\uD800", "\uDC00T", "T\uDE00\uD83D"}) {
      FlowSave write = new FlowSave("f", malformed, 1, Checkpoint.BEFORE_STEP, null, new byte[0]);
      assertThrows(IllegalArgumentException.class, () -> MySqlFlowStore.validate(write));
    }
    MySqlFlowStore.validate(new FlowSave("f", "\uD83D\uDE00".repeat(MySqlFlowStore.MAX_FLOW_TYPE_NAME), 0,
        Checkpoint.BEFORE_FLOW, null, new byte[0]));
  }

  @Test
  void checkpointsAndDueTimesMustFitTheColumns() {
    FlowSave first = save("f", 0, Checkpoint.BEFORE_FLOW);
    MySqlFlowStore.validateSave(first, MySqlFlowStore.MAX_CHECKPOINT_BYTES);
    assertThrows(
        IllegalArgumentException.class,
        () -> MySqlFlowStore.validateSave(first, MySqlFlowStore.MAX_CHECKPOINT_BYTES + 1));
    for (Instant fits : new Instant[] {MySqlFlowStore.MIN_EXECUTE_AT, MySqlFlowStore.MAX_EXECUTE_AT}) {
      MySqlFlowStore.validateSave(new FlowSave("f", "T", 3, Checkpoint.AFTER_TRANSIT, fits, new byte[0]), 0);
    }
    for (String outOfRange : new String[] {"0999-12-31T23:59:59.999Z", "+10000-01-01T00:00:00Z"}) {
      FlowSave save = new FlowSave("f", "T", 3, Checkpoint.AFTER_TRANSIT, Instant.parse(outOfRange), new byte[0]);
      assertThrows(IllegalArgumentException.class, () -> MySqlFlowStore.validateSave(save, 0));
    }
  }

  @Test
  void failuresAreCutWithoutSplittingSurrogatePairs() {
    assertEquals("short", MySqlFlowStore.truncate("short"));
    int max = MySqlFlowStore.MAX_FAILURE_CHARS;
    assertEquals(max, MySqlFlowStore.truncate("a".repeat(max + 10)).length());
    String pairAtTheCut = "a".repeat(max - 1) + "\uD83D\uDE00" + "tail";
    String cut = MySqlFlowStore.truncate(pairAtTheCut);
    assertEquals(max - 1, cut.length());
    assertFalse(Character.isHighSurrogate(cut.charAt(cut.length() - 1)));
  }

  @Test
  void refusals() {
    FlowSave write = save("f", 3, Checkpoint.BEFORE_STEP);
    assertNull(MySqlFlowStore.refusal(write, "T", "RUNNING", 3));
    assertTrue(MySqlFlowStore.refusal(write, "T", "RUNNING", 4).contains("version 4"));
    assertTrue(MySqlFlowStore.refusal(write, "T", "FINISHED", 3).contains("final"));
    assertTrue(MySqlFlowStore.refusal(write, "T", "FAILED", 3).contains("final"));
    assertTrue(MySqlFlowStore.refusal(write, "U", "RUNNING", 3).contains("not a T"));
  }

  @Test
  void conflictsAndCommitOutcomes() {
    MySQLException deadlock = new MySQLException("deadlock", MySqlFlowStore.ER_LOCK_DEADLOCK, "40001");
    MySQLException checkRead = new MySQLException("changed", MySqlFlowStore.ER_CHECKREAD, "HY000");
    MySQLException duplicate = new MySQLException("dup", MySqlFlowStore.ER_DUP_ENTRY, "23000");
    assertTrue(MySqlFlowStore.isConflict(deadlock));
    assertTrue(MySqlFlowStore.isConflict(new CompletionException(deadlock)));
    assertTrue(MySqlFlowStore.isConflict(checkRead));
    assertFalse(MySqlFlowStore.isConflict(duplicate));
    assertFalse(MySqlFlowStore.isConflict(new IOException("closed")));
    assertTrue(MySqlFlowStore.isDuplicate(duplicate));
    assertFalse(MySqlFlowStore.isDuplicate(deadlock));
    // Rolled back unreported: retried like a conflict
    assertTrue(MySqlFlowStore.isConflict(new CompletionException(new HiddenRollbackException(deadlock))));
    // An unknown outcome is never a conflict to retry
    assertFalse(MySqlFlowStore.isConflict(new CommitOutcomeUnknownException(deadlock)));
  }

  @Test
  void dueTimesAreUtc() {
    Instant due = Instant.parse("2026-03-29T01:30:00.123Z");
    assertEquals("2026-03-29T01:30:00.123", MySqlFlowStore.toDb(due).toString());
    assertEquals(due, MySqlFlowStore.fromDb(MySqlFlowStore.toDb(due)));
  }

  @Test
  void retryBackoff() {
    RetryPolicy policy = RetryPolicy.DEFAULT;
    assertEquals(10, policy.maxBackoffMillis(1));
    assertEquals(20, policy.maxBackoffMillis(2));
    assertEquals(80, policy.maxBackoffMillis(4));
    assertEquals(200, policy.maxBackoffMillis(10));
    assertEquals(200, policy.maxBackoffMillis(100));
    for (int i = 0; i < 100; i++) {
      long backoff = policy.backoffMillis(3);
      assertTrue(backoff >= 0 && backoff <= 40, String.valueOf(backoff));
    }
    assertEquals(0, RetryPolicy.NONE.backoffMillis(1));
    assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, Duration.ZERO, Duration.ZERO));
    assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(1, Duration.ofMillis(-1), Duration.ZERO));
  }
}
