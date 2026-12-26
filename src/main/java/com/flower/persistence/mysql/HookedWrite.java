package com.flower.persistence.mysql;

import com.flower.persistence.FlowWrite;
import java.util.Objects;

/**
 * A {@link FlowWrite}, with what {@link MySqlFlowStore} knows about it, as its {@link FlowStoreHook} sees it.
 *
 * <ul>
 *   <li>{@code write}: the write, a {@code FlowSave} or {@code FlowFail}, with its {@code ExecutionContext};
 *   <li>{@code flowKey}: the Flow's row key ({@code flow_key}); in the cluster also its F-Locker resource id;
 *   <li>{@code kind}: what the write does to the record.
 * </ul>
 */
public record HookedWrite(FlowWrite write, long flowKey, Kind kind) {
  public HookedWrite {
    Objects.requireNonNull(write, "write");
    Objects.requireNonNull(kind, "kind");
  }

  /** What a write does to the record. */
  public enum Kind {
    /**
     * A new Flow stored without starting it, by {@code submit}: the row was inserted, SUBMITTED. No hook sees it, only
     * a {@link FlowStoreObserver}.
     */
    SUBMIT,
    /** The first write ({@code expectedVersion} 0), not final: the row was just inserted, RUNNING. */
    CREATE,
    /** A RUNNING record written over a RUNNING one, or over a SUBMITTED one: a submitted Flow's first save. */
    UPDATE,
    /**
     * The write makes the record FINISHED or FAILED, by {@code save} or {@code fail}. Can be the first write too
     * ({@code expectedVersion} 0, e.g. a Flow whose {@code BEFORE_FLOW} state can't be serialized fails): then the
     * row was just inserted, final.
     */
    FINAL;

    /** The kind of {@code write}. */
    public static Kind of(FlowWrite write) {
      if (write.status().isFinal()) {
        return FINAL;
      }
      return write.expectedVersion() == 0 ? CREATE : UPDATE;
    }
  }
}
