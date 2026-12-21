package com.flower.persistence.mysql;

/**
 * A write was refused, nothing written: the stored version isn't the expected one, the stored record is final, a
 * first write found the Flow already stored, or a write found it not stored.
 */
public class FlowWriteConflictException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  public FlowWriteConflictException(String message) {
    super(message);
  }
}
