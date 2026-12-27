package com.flower.persistence.mysql;

import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowIterator;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * A pool of one connection to no database: it records what's sent, and answers each statement as told, so a test can
 * check exactly which statements a write costs, and what it makes of the answers.
 */
final class ScriptedDatabase {
  /** An answer to a statement: its rows, each by column, and its update count; or its failure. */
  record Answer(List<Map<String, Object>> rows, int updated, Throwable failure) {
    static Answer updated(int count) {
      return new Answer(List.of(), count, null);
    }

    /** One row, its columns in the order given: name, value, and so on. */
    static Answer row(Object... namesAndValues) {
      Map<String, Object> columns = new LinkedHashMap<>();
      for (int i = 0; i < namesAndValues.length; i += 2) {
        columns.put((String) namesAndValues[i], namesAndValues[i + 1]);
      }
      return new Answer(List.of(columns), 0, null);
    }

    static Answer none() {
      return new Answer(List.of(), 0, null);
    }

    static Answer failed(Throwable failure) {
      return new Answer(List.of(), 0, failure);
    }
  }

  /** The statements, prepared or not, in order. */
  final List<String> statements = new ArrayList<>();
  /** The prepared ones' parameters, in order. */
  final List<Tuple> parameters = new ArrayList<>();
  private final Function<String, Answer> script;
  private boolean inTransaction;

  ScriptedDatabase(Function<String, Answer> script) {
    this.script = script;
  }

  Pool pool() {
    return fake(
        Pool.class,
        (proxy, method, args) ->
            method.getName().equals("getConnection")
                ? Future.succeededFuture(connection())
                : unexpected(method));
  }

  private SqlConnection connection() {
    Transaction transaction =
        fake(
            Transaction.class,
            (proxy, method, args) -> {
              statements.add(method.getName().equals("rollback") ? "ROLLBACK" : "COMMIT");
              inTransaction = false;
              return Future.succeededFuture();
            });
    return fake(
        SqlConnection.class,
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "query":
              return query(Query.class, (String) args[0]);
            case "preparedQuery":
              return query(PreparedQuery.class, (String) args[0]);
            case "begin":
              statements.add("BEGIN");
              inTransaction = true;
              return Future.succeededFuture(transaction);
            case "transaction":
              return inTransaction ? transaction : null;
            case "close":
              return Future.succeededFuture();
            default:
              return unexpected(method);
          }
        });
  }

  private <T> T query(Class<T> type, String sql) {
    return fake(
        type,
        (proxy, method, args) -> {
          if (!method.getName().equals("execute")) {
            return unexpected(method);
          }
          if (type == Query.class && sql.contains(";")) {
            return several(sql);
          }
          statements.add(sql);
          if (args != null) {
            parameters.add((Tuple) args[0]);
          }
          Answer answer = script.apply(sql);
          return answer.failure() != null
              ? Future.failedFuture(answer.failure())
              : Future.succeededFuture(rowSet(answer));
        });
  }

  /**
   * A query of several statements, as the guard packs its own (FIX-11): each recorded and answered in turn, until one
   * fails, which ends it. BEGIN, COMMIT and ROLLBACK are answered OK, as when Vert.x's transaction sent them.
   */
  private Future<RowSet<?>> several(String sql) {
    Answer last = Answer.none();
    for (String part : sql.split(";")) {
      String statement = part.strip();
      if (statement.isEmpty()) {
        continue;
      }
      statements.add(statement);
      switch (statement) {
        case "BEGIN":
          inTransaction = true;
          last = Answer.none();
          break;
        case "COMMIT":
        case "ROLLBACK":
          inTransaction = false;
          last = Answer.none();
          break;
        default:
          last = script.apply(statement);
          if (last.failure() != null) {
            return Future.failedFuture(last.failure());
          }
      }
    }
    return Future.succeededFuture(rowSet(last));
  }

  private static RowSet<?> rowSet(Answer answer) {
    return fake(
        RowSet.class,
        (proxy, method, args) -> {
          switch (method.getName()) {
            case "size":
              return answer.rows().size();
            case "rowCount":
              return answer.updated();
            case "iterator":
              Iterator<Map<String, Object>> rows = answer.rows().iterator();
              return fake(
                  RowIterator.class,
                  (p, m, a) -> m.getName().equals("hasNext") ? (Object) rows.hasNext() : row(rows.next()));
            default:
              return unexpected(method);
          }
        });
  }

  private static Row row(Map<String, Object> columns) {
    return fake(
        Row.class,
        (proxy, method, args) ->
            args[0] instanceof Integer
                ? new ArrayList<>(columns.values()).get((Integer) args[0])
                : columns.get((String) args[0]));
  }

  private static Object unexpected(Method method) {
    throw new UnsupportedOperationException(method.toString());
  }

  private static <T> T fake(Class<T> type, InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
