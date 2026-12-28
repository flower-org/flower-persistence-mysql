package com.flower.persistence.mysql;

import javax.annotation.Nullable;

/**
 * A Flow's stored record can't be used as it is, e.g. it's saved at a checkpoint this version doesn't know, or its
 * columns contradict each other. Reading it again fails the same way until the record is repaired, or a version that
 * understands it reads it. Never a database or connection failure: those fail as they are.
 *
 * <p>An {@link IllegalStateException}, as these reads failed before it existed.
 */
public class InvalidFlowRecordException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  private final String flowId;
  @Nullable private final String checkpointName;

  /**
   * @param flowId the Flow whose record it is
   * @param checkpointName the checkpoint name stored with it, if any, as stored
   * @param reason what's wrong with it
   * @param cause what found it so, if anything did
   */
  public InvalidFlowRecordException(
      String flowId, @Nullable String checkpointName, String reason, @Nullable Throwable cause) {
    super(
        "Flow " + flowId + "'s record can't be used"
            + (checkpointName == null ? "" : " (saved at '" + checkpointName + "')") + ": " + reason,
        cause);
    this.flowId = flowId;
    this.checkpointName = checkpointName;
  }

  public String flowId() {
    return flowId;
  }

  /** The checkpoint name stored with the record, as stored; null if it has none. */
  @Nullable
  public String checkpointName() {
    return checkpointName;
  }
}
