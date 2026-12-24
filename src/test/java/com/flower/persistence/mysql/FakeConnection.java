package com.flower.persistence.mysql;

import io.vertx.core.Future;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/**
 * A connection whose every statement succeeds, for tests without a database: each returns a row set whose
 * properties, e.g. the generated key, are {@value #KEY}. Enough for a write's body to run its hook.
 */
final class FakeConnection {
  static final long KEY = 5;

  private FakeConnection() {}

  static SqlConnection create() {
    Object rows = proxy(RowSet.class, (method, args) -> "property".equals(method.getName()) ? KEY : null);
    Object query =
        proxy(
            PreparedQuery.class,
            (method, args) -> "execute".equals(method.getName()) ? Future.succeededFuture(rows) : null);
    return (SqlConnection)
        proxy(
            SqlConnection.class,
            (method, args) ->
                "query".equals(method.getName()) || "preparedQuery".equals(method.getName()) ? query : null);
  }

  private interface Answer {
    Object answer(Method method, Object[] args);
  }

  private static Object proxy(Class<?> type, Answer answer) {
    InvocationHandler handler =
        (self, method, args) -> {
          switch (method.getName()) {
            case "equals":
              return self == args[0];
            case "hashCode":
              return System.identityHashCode(self);
            case "toString":
              return "fake " + type.getSimpleName();
            default:
              Object answered = answer.answer(method, args);
              if (answered == null && method.getReturnType() == boolean.class) {
                return false;
              }
              if (answered == null && method.getReturnType() == int.class) {
                return 0;
              }
              return answered;
          }
        };
    return Proxy.newProxyInstance(FakeConnection.class.getClassLoader(), new Class<?>[] {type}, handler);
  }
}
