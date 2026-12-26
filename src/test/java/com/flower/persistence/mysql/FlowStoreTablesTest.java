package com.flower.persistence.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

public class FlowStoreTablesTest {
  @Test
  void defaultsAndPrefixes() {
    assertEquals("flower_flow", FlowStoreTables.DEFAULT.flow());
    assertEquals("orders_flow", FlowStoreTables.withPrefix("orders_").flow());
    assertEquals("db.flows", FlowStoreTables.of("db.flows").flow());
    assertEquals(FlowStoreTables.of("x"), FlowStoreTables.of("x"));
  }

  @Test
  void invalidNamesAreRefused() {
    String tooLong = "x".repeat(FlowStoreTables.MAX_TABLE + 1);
    for (String name : List.of("", "a b", "a`b", "a;b", "a.b.c", ".a", "a.", tooLong, "y".repeat(65) + ".t")) {
      assertThrows(IllegalArgumentException.class, () -> FlowStoreTables.of(name), name);
    }
    FlowStoreTables.of("x".repeat(FlowStoreTables.MAX_TABLE));
    FlowStoreTables.of("y".repeat(64) + ".t");
  }

  @Test
  void renderQuotesEachPart() {
    assertEquals(
        "SELECT * FROM `db`.`t` JOIN `db`.`t`", FlowStoreTables.of("db.t").render("SELECT * FROM {flow} JOIN {flow}"));
  }

  @Test
  void createStatementsUseTheConfiguredName() {
    List<String> statements = FlowStoreTables.withPrefix("it_").createStatements();
    assertEquals(1, statements.size());
    String create = statements.get(0);
    assertTrue(create.startsWith("CREATE TABLE IF NOT EXISTS `it_flow` ("), create);
    assertTrue(create.contains("REFERENCES `it_flow` (flow_key)"), create);
    assertTrue(
        create.contains("KEY " + FlowStoreTables.DUE_INDEX + " (`status`, flow_type_name, execute_at)"), create);
    assertFalse(create.contains("{flow}"), create);
    assertFalse(create.contains("--"), create);
    assertFalse(create.contains("flower_flow"), create);
  }
}
