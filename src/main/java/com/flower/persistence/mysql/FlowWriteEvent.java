package com.flower.persistence.mysql;

import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowStatus;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * One logical write of {@link MySqlFlowStore}, reported once, with its final outcome. See {@link FlowStoreObserver}.
 *
 * <ul>
 *   <li>{@code flowTypeName}: the Flow's FlowType: a label, as FlowTypes are few
 *   <li>{@code flowId}: for logs only, never a metric label
 *   <li>{@code kind}: what the write does to the record
 *   <li>{@code checkpoint}: the checkpoint saved; null for a {@code submit} or a {@code fail}, which have none
 *   <li>{@code mergedTransition}: whether it's a final save made in place of the last step's, so it has that step's
 *       Transition too; see {@link #hasTransition()}
 *   <li>{@code resultingStatus}: the record's status if the write committed
 *   <li>{@code attempts}: its attempts, each a transaction, or a {@code submit}'s statement; zero if it was invalid, and never tried
 *   <li>{@code retries}: the attempts that rolled back and were retried, by reason; empty if none were. An attempt
 *       whose rollback ended the write, when its attempts ran out, isn't a retry: its reason is the outcome's
 *       {@code failure}
 *   <li>{@code latency}: from the call to {@code submit}, {@code save} or {@code fail} to the outcome, on a monotonic clock: preparing
 *       the checkpoint, all attempts and all backoffs included
 *   <li>{@code failure}: why it failed, as the write's future fails; null if it committed
 * </ul>
 */
public record FlowWriteEvent(
    String flowTypeName,
    String flowId,
    HookedWrite.Kind kind,
    @Nullable Checkpoint checkpoint,
    boolean mergedTransition,
    FlowStatus resultingStatus,
    Outcome outcome,
    int attempts,
    Map<RetryReason, Integer> retries,
    Duration latency,
    @Nullable Throwable failure) {
  public FlowWriteEvent {
    Objects.requireNonNull(flowTypeName, "flowTypeName");
    Objects.requireNonNull(flowId, "flowId");
    Objects.requireNonNull(kind, "kind");
    Objects.requireNonNull(resultingStatus, "resultingStatus");
    Objects.requireNonNull(outcome, "outcome");
    Objects.requireNonNull(latency, "latency");
    retries = retries.isEmpty() ? Map.of() : Collections.unmodifiableMap(new EnumMap<>(retries));
  }

  /** An event of a write that isn't a final save made in place of the last step's. */
  public FlowWriteEvent(
      String flowTypeName,
      String flowId,
      HookedWrite.Kind kind,
      @Nullable Checkpoint checkpoint,
      FlowStatus resultingStatus,
      Outcome outcome,
      int attempts,
      Map<RetryReason, Integer> retries,
      Duration latency,
      @Nullable Throwable failure) {
    this(
        flowTypeName, flowId, kind, checkpoint, false, resultingStatus, outcome, attempts, retries, latency, failure);
  }

  /**
   * Whether the write has a Transition: its checkpoint's, or the last step's merged into the final save. Count
   * committed Transitions with this: {@code checkpoint().hasTransition()} misses the merged ones.
   */
  public boolean hasTransition() {
    return mergedTransition || (checkpoint != null && checkpoint.hasTransition());
  }

  /** The retries for {@code reason}: zero if none. */
  public int retriesFor(RetryReason reason) {
    return retries.getOrDefault(reason, 0);
  }

  /** How a logical write ended. */
  public enum Outcome {
    /** Committed. */
    COMMITTED,
    /**
     * Refused by the record, nothing written: it isn't at the expected version, it's final, a first write found it
     * stored, or a write found it not stored ({@link FlowWriteConflictException}).
     */
    CONFLICT,
    /**
     * Refused by the store's {@link FlowStoreHook}: its {@code inTransaction} failed, and its {@link
     * FlowStoreHook#refused} says that's a refusal, e.g. the writing execution no longer owns the Flow. Rolled back.
     */
    REFUSED_BY_HOOK,
    /** Its last attempt rolled back for a reason that's retried, and its {@link RetryPolicy}'s attempts ran out. */
    RETRIES_EXHAUSTED,
    /**
     * Its commit wasn't acknowledged: it may or may not have committed
     * ({@link com.flower.mysql.transactions.CommitOutcomeUnknownException}). Never retried.
     */
    OUTCOME_UNKNOWN,
    /** Refused before any attempt: an id, FlowType name, checkpoint or due time the store can't hold. */
    INVALID,
    /** Failed otherwise, e.g. no connection, or the hook failed. Rolled back, or never started. */
    FAILED
  }

  /**
   * Why an attempt rolled back and was retried. Only what the client can establish: MySQL error 1213 alone doesn't
   * tell an InnoDB deadlock from a Galera certification conflict.
   */
  public enum RetryReason {
    /** MySQL error 1213, {@code ER_LOCK_DEADLOCK}: an InnoDB deadlock, or on Galera a certification conflict. */
    DEADLOCK_OR_CERTIFICATION,
    /**
     * MariaDB error 1020, {@code ER_CHECKREAD}: with {@code innodb_snapshot_isolation}, a row changed since the
     * transaction's snapshot.
     */
    SNAPSHOT_CONFLICT,
    /**
     * Rolled back without the database reporting it, found by a savepoint gone
     * ({@link com.flower.mysql.transactions.HiddenRollbackException}).
     */
    HIDDEN_ROLLBACK
  }
}
