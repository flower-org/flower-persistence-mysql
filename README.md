# flower-persistence-mysql

A [flower-persistence](../flower-persistence) `FlowStore` in MySQL or MariaDB, including Galera, through the
asynchronous Vert.x MySQL client: `MySqlFlowStore`, one row per Flow.

```java
Pool pool = MySQLBuilder.pool().connectingTo(options).using(vertx).build();  // options: see Connections
// Create the table once, e.g. in a migration
for (String statement : FlowStoreTables.DEFAULT.createStatements()) {
  pool.query(statement).execute().toCompletionStage().toCompletableFuture().join();
}
FlowerPersistence.install(flower, new MySqlFlowStore(pool));
```

- **Submissions** (`submit`) store a Flow before it runs, `SUBMITTED`: one autocommit `INSERT`, without a transaction,
  hook or guard. A FlowId stored already fails with `FlowWriteConflictException`.
- **Writes** are conditional on the record's version, and final records (FINISHED, FAILED) are never written again.
  A refused write fails with `FlowWriteConflictException`; one whose commit wasn't acknowledged with
  `CommitOutcomeUnknownException`.
- **Conflicts** (MySQL error 1213: deadlocks, Galera certification conflicts) are retried by a `RetryPolicy`.
- **Transactions** are flower-mysql-transactions' `GuardedTransactions`, guarded against a rollback the database
  doesn't report: on PXC, a conflict reported to a prepared statement's close is lost, and the COMMIT would
  succeed with nothing committed. MariaDB Galera reports it to the next command instead. The write then fails with `HiddenRollbackException`, retried like a conflict.
  `CommitOutcomeUnknownException` is flower-mysql-transactions' too.
- **Hooks** (`FlowStoreHook`) run in the transaction of each write but a submission. The default does nothing, which is enough for one
  process; flower-cluster uses a hook for ownership, with Ephemra and F-Locker.
  A hook that knows the Flow's key (`flowKey`) saves the store a read before each write.
- **Table names** are configurable with `FlowStoreTables`, e.g. `FlowStoreTables.withPrefix("orders_")`.
- **Times** are UTC, whatever the server's or session's time zone.

## Connections

Configure the pool's connections with an idle timeout, `NetClientOptions.setIdleTimeout(...)`. It bounds a write
whose commit acknowledgement is lost while the connection stays open: the connection closes, and the write fails
with `CommitOutcomeUnknownException`. Without it, the write and its Flow can hang until TCP gives up. Make it longer
than the server's `innodb_lock_wait_timeout`, which bounds waiting for row locks: the idle timeout also ends a
statement that receives nothing for that long. Bound waiting for a connection too, with `PoolOptions`'
`setConnectionTimeout` and `setMaxWaitQueueSize`. TCP keep-alive is a useful extra safeguard, not a deadline.

```java
MySQLConnectOptions options = new MySQLConnectOptions()
    .setHost(host).setDatabase(database).setUser(user).setPassword(password)
    .setCachePreparedStatements(true);
Pool pool = MySQLBuilder.pool()
    .connectingTo(options)
    .with(new NetClientOptions()
        .setIdleTimeout(60)  // seconds, by default; longer than innodb_lock_wait_timeout (50 s by default)
        .setTcpKeepAlive(true))
    .with(new PoolOptions().setMaxSize(16).setConnectionTimeout(10).setMaxWaitQueueSize(1000))
    .using(vertx)
    .build();
```

**Prepared statement cache.** Turn it on, `MySQLConnectOptions.setCachePreparedStatements(true)`: the driver's default
is off. The caller builds the pool, so nothing here can do it. Without it, the driver prepares each statement anew for
every execution, a round trip more each time. With it, each connection keeps the statements it prepared and reuses
them. In five paired runs of flower-cluster's benchmark on MariaDB 11.4.5, it raised the median from 178.0 to 230.6
finished Flows/s, and lowered the statements prepared from 49,878 to 915 (see
[flower-cluster/docs/benchmark.md](../flower-cluster/docs/benchmark.md#prepared-statement-cache)).

- It needs no warm-up: a connection prepares each statement when it first runs it. The statements live as long as the
  connection. One that replaces it, e.g. after the idle timeout, prepares its own.
- The server limits the statements prepared at once, over all its clients: `max_prepared_stmt_count`, 16,382 by
  default. At the limit, preparing fails with error 1461. Plan for the connections of all processes times the
  statements each keeps. The benchmark's connections kept about 11 each. `Prepared_stmt_count` shows the current total.
- The driver keeps at most 256 statements a connection (`setPreparedStatementCacheMaxSize`), closing the least
  recently used to make room, and only those shorter than 2,048 characters. Statements with an `IN` list count once
  for each length of the list. Lower the maximum if the server's limit is near.
- A proxy between the application and the database must keep a connection's prepared statements valid for as long as
  the connection. Test with yours.
- **On Galera, it needs a driver with our fix.** Vert.x's releases up to 5.2.5 leave out a cached statement's parameter
  types after a conflict rejected the execute that carried them: executing it again on that connection fails with error
  1210, or stores a wrong value. Poplavok builds the fixed driver from its `vertx-sql-client` submodule. With a released
  one, keep the cache off on Galera. Standalone MySQL and MariaDB aren't affected.
- It doesn't replace the transactions' guard: closing a statement to make room has no reply either, so it can still
  lose a Galera conflict.

Design: [docs/design.md](docs/design.md).

## Tests

`gradle :flower-persistence-mysql:test` runs the unit tests. The database tests, `MySqlFlowStoreIT`, run when
`FLOWER_MYSQL_HOST` is set; they also read `FLOWER_MYSQL_PORT` (3306), `FLOWER_MYSQL_DATABASE`, `FLOWER_MYSQL_USER`
and `FLOWER_MYSQL_PASSWORD` (all `flower` by default), and drop and recreate the tables `flower_it_flow` and
`flower_it_marker`: use a scratch database. They run with the prepared statement cache on;
`FLOWER_IT_CACHE_STATEMENTS=0` turns it off, for every module's database tests.
