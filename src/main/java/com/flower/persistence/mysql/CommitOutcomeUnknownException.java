package com.flower.persistence.mysql;

/**
 * A write's commit wasn't acknowledged, e.g. the connection was lost: it may or may not have committed. Read the
 * record to find out; in the cluster, recovery releases what the write tentatively acquired (see {@link
 * FlowStoreHook#notCommitted}).
 */
public class CommitOutcomeUnknownException extends RuntimeException {
  private static final long serialVersionUID = 1L;

  public CommitOutcomeUnknownException(Throwable cause) {
    super("The commit's outcome is unknown: " + cause, cause);
  }
}
