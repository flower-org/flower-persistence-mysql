package com.flower.persistence.mysql;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** Records each logical write's event, in order, for tests. */
final class RecordingWriteObserver implements FlowStoreObserver {
  private final List<FlowWriteEvent> events = new CopyOnWriteArrayList<>();

  @Override
  public void onWrite(FlowWriteEvent event) {
    events.add(event);
  }

  List<FlowWriteEvent> events() {
    return List.copyOf(events);
  }

  /** The only event; fails if there isn't exactly one. */
  FlowWriteEvent single() {
    if (events.size() != 1) {
      throw new AssertionError("expected one write event: " + events);
    }
    return events.get(0);
  }
}
