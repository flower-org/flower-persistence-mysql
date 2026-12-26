package com.flower.persistence.mysql;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * The name of {@link MySqlFlowStore}'s table, {@code flower_flow} by default, e.g. {@code
 * FlowStoreTables.withPrefix("orders_")} for {@code orders_flow}, to run independent stores in one database.
 *
 * <p>Names are validated, since they're put into SQL, the same way as Ephemra's {@code MySqlTables} and F-Locker's
 * {@code FLockerTables}: a table name, optionally qualified with a database ({@code db.table}), with every part
 * made of letters, digits, {@code _} and {@code $}, at most 64 characters. The table name is limited to {@value
 * #MAX_TABLE} characters, as its foreign key gets a name generated from it, such as {@code flower_flow_ibfk_1}, which
 * must fit in 64 characters as well.
 */
public final class FlowStoreTables {
  public static final String DEFAULT_PREFIX = "flower_";

  /** The longest table name: 64 characters, less the {@code _ibfk_N} of a foreign key. */
  public static final int MAX_TABLE = 56;

  /**
   * The table's index on status, FlowType and due time, in that order, and then {@code flow_key}, as InnoDB adds the
   * primary key: for a query that names it.
   */
  public static final String DUE_INDEX = "idx_status_type_due";

  private static final Pattern PART = Pattern.compile("[A-Za-z0-9_$]{1,64}");
  private static final String SCHEMA_RESOURCE = "flower-schema.sql";

  // After PART: of() validates with it during class initialization
  /** {@code flower_flow}. */
  public static final FlowStoreTables DEFAULT = withPrefix(DEFAULT_PREFIX);

  private final String flow;

  private FlowStoreTables(String flow) {
    this.flow = flow;
  }

  /**
   * The table named {@code flow}.
   *
   * @throws IllegalArgumentException if the name is invalid
   */
  public static FlowStoreTables of(String flow) {
    validate(flow);
    return new FlowStoreTables(flow);
  }

  /** {@code prefix + "flow"}, e.g. {@code flower_flow}. */
  public static FlowStoreTables withPrefix(String prefix) {
    return of(prefix + "flow");
  }

  public String flow() {
    return flow;
  }

  /**
   * The {@code CREATE TABLE IF NOT EXISTS} statements for this table, from {@code
   * com/flower/persistence/mysql/flower-schema.sql}. The store doesn't run them itself.
   */
  public List<String> createStatements() {
    String schema;
    try (InputStream in = FlowStoreTables.class.getResourceAsStream(SCHEMA_RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException(SCHEMA_RESOURCE + " not found");
      }
      schema = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    StringBuilder noComments = new StringBuilder();
    for (String line : schema.split("\n", -1)) {
      int comment = line.indexOf("--");
      noComments.append(comment >= 0 ? line.substring(0, comment) : line).append('\n');
    }
    List<String> statements = new ArrayList<>();
    for (String statement : noComments.toString().split(";", -1)) {
      if (!statement.isBlank()) {
        statements.add(render(statement).strip());
      }
    }
    return statements;
  }

  /** Replaces {@code {flow}} in {@code template} with the quoted name. */
  String render(String template) {
    return template.replace("{flow}", quote(flow));
  }

  private static String quote(String name) {
    StringBuilder quoted = new StringBuilder();
    for (String part : name.split("\\.", -1)) {
      if (quoted.length() > 0) {
        quoted.append('.');
      }
      quoted.append('`').append(part).append('`');
    }
    return quoted.toString();
  }

  private static void validate(String name) {
    Objects.requireNonNull(name, "flow");
    String[] parts = name.split("\\.", -1);
    boolean valid = parts.length <= 2 && parts[parts.length - 1].length() <= MAX_TABLE;
    for (String part : parts) {
      valid &= PART.matcher(part).matches();
    }
    if (!valid) {
      throw new IllegalArgumentException(
          "invalid flow table name '" + name + "': expected [db.]table, letters, digits, _ and $, with a table"
              + " name of at most " + MAX_TABLE + " characters");
    }
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof FlowStoreTables && flow.equals(((FlowStoreTables) o).flow);
  }

  @Override
  public int hashCode() {
    return flow.hashCode();
  }

  @Override
  public String toString() {
    return "FlowStoreTables[flow=" + flow + "]";
  }
}
