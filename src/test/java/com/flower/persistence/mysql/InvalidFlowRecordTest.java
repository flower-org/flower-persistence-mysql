package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.persistence.Checkpoint;
import com.flower.persistence.FlowStatus;
import com.flower.persistence.StoredFlow;
import io.vertx.core.buffer.Buffer;
import io.vertx.sqlclient.Row;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/** {@link MySqlFlowStore#toStored}: records it can use, and those it refuses as invalid (REL-01). */
class InvalidFlowRecordTest {
  private static Row row(String status, @Nullable String at, @Nullable byte[] checkpoint, @Nullable String failure) {
    Map<String, Object> columns = new HashMap<>();
    columns.put("flow_id", "f1");
    columns.put("flow_type_name", "T");
    columns.put("version", 3L);
    columns.put("status", status);
    columns.put("at", at);
    columns.put("execute_at", null);
    columns.put("checkpoint", checkpoint == null ? null : Buffer.buffer(checkpoint));
    columns.put("failure", failure);
    return (Row)
        Proxy.newProxyInstance(
            Row.class.getClassLoader(),
            new Class<?>[] {Row.class},
            (proxy, method, args) -> {
              if (args != null && args.length == 1 && args[0] instanceof String name && columns.containsKey(name)) {
                return columns.get(name);
              }
              throw new UnsupportedOperationException(method.toString());
            });
  }

  private static InvalidFlowRecordException invalid(Row row) {
    return assertThrows(InvalidFlowRecordException.class, () -> MySqlFlowStore.toStored(row));
  }

  @Test
  void validRecordsAreRead() {
    StoredFlow submitted = MySqlFlowStore.toStored(row("SUBMITTED", null, new byte[] {1}, null));
    assertEquals(FlowStatus.SUBMITTED, submitted.status());
    assertEquals("f1", submitted.flowId());
    assertEquals(3, submitted.version());

    StoredFlow saved = MySqlFlowStore.toStored(row("RUNNING", "BEFORE_STEP", new byte[] {2}, null));
    assertEquals(FlowStatus.RUNNING, saved.status());
    assertEquals(Checkpoint.BEFORE_STEP, saved.at());

    StoredFlow failed = MySqlFlowStore.toStored(row("FAILED", null, null, "boom"));
    assertEquals(FlowStatus.FAILED, failed.status());
  }

  /** E.g. saved by a newer version, or edited by hand: the FlowId and the name stored are in the diagnostic. */
  @Test
  void anUnknownCheckpointNameIsAnInvalidRecord() {
    InvalidFlowRecordException e = invalid(row("RUNNING", "BEFORE_SOMETHING_NEW", new byte[] {2}, null));
    assertEquals("f1", e.flowId());
    assertEquals("BEFORE_SOMETHING_NEW", e.checkpointName());
    assertTrue(e.getMessage().contains("f1"), e.getMessage());
    assertTrue(e.getMessage().contains("BEFORE_SOMETHING_NEW"), e.getMessage());
    assertInstanceOf(IllegalArgumentException.class, e.getCause());
    // As these reads failed before
    assertInstanceOf(IllegalStateException.class, e);
  }

  @Test
  void contradictoryColumnsAreAnInvalidRecord() {
    assertEquals("BEFORE_STEP", invalid(row("SUBMITTED", "BEFORE_STEP", new byte[] {1}, null)).checkpointName());
    assertNull(invalid(row("SUBMITTED", null, null, null)).checkpointName());
    invalid(row("RUNNING", null, new byte[] {1}, null));
    invalid(row("RUNNING", "BEFORE_STEP", null, null));
    // A final checkpoint on a row that says RUNNING
    assertEquals("AFTER_FLOW", invalid(row("RUNNING", "AFTER_FLOW", new byte[] {1}, null)).checkpointName());
    InvalidFlowRecordException status = invalid(row("PAUSED_FOREVER", null, new byte[] {1}, null));
    assertInstanceOf(IllegalArgumentException.class, status.getCause());
    assertTrue(status.getMessage().contains("PAUSED_FOREVER"), status.getMessage());
  }
}
