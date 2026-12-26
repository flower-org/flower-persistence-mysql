# flower-persistence-mysql

A [flower-persistence](../flower-persistence) `FlowStore` in MySQL or MariaDB, including Galera, through the
asynchronous Vert.x MySQL client: `MySqlFlowStore`, one row per Flow.

```java
Pool pool = MySQLBuilder.pool().connectingTo(options).using(vertx).build();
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
  doesn't report: on Galera, a conflict reported to a prepared statement's close is lost, and the COMMIT would
  succeed with nothing committed. The write then fails with `HiddenRollbackException`, retried like a conflict.
  `CommitOutcomeUnknownException` is flower-mysql-transactions' too.
- **Hooks** (`FlowStoreHook`) run in the transaction of each write but a submission. The default does nothing, which is enough for one
  process; flower-cluster uses a hook for ownership, with Ephemra and F-Locker.
- **Table names** are configurable with `FlowStoreTables`, e.g. `FlowStoreTables.withPrefix("orders_")`.
- **Times** are UTC, whatever the server's or session's time zone.

## Connections

Configure the pool's connections with an idle timeout, `MySQLConnectOptions.setIdleTimeout(...)`. It bounds a write
whose commit acknowledgement is lost while the connection stays open: the connection closes, and the write fails
with `CommitOutcomeUnknownException`. Without it, the write and its Flow can hang until TCP gives up. Make it longer
than the server's `innodb_lock_wait_timeout`, which bounds waiting for row locks: the idle timeout also ends a
statement that receives nothing for that long. Bound waiting for a connection too, with `PoolOptions`'
`setConnectionTimeout` and `setMaxWaitQueueSize`. TCP keep-alive is a useful extra safeguard, not a deadline.

```java
MySQLConnectOptions options = new MySQLConnectOptions()
    .setHost(host).setDatabase(database).setUser(user).setPassword(password)
    .setIdleTimeout(60)  // seconds, by default; longer than innodb_lock_wait_timeout (50 s by default)
    .setTcpKeepAlive(true);
PoolOptions poolOptions = new PoolOptions().setMaxSize(16).setConnectionTimeout(10).setMaxWaitQueueSize(1000);
```

Design: [docs/design.md](docs/design.md).

## Tests

`gradle :flower-persistence-mysql:test` runs the unit tests. The database tests, `MySqlFlowStoreIT`, run when
`FLOWER_MYSQL_HOST` is set; they also read `FLOWER_MYSQL_PORT` (3306), `FLOWER_MYSQL_DATABASE`, `FLOWER_MYSQL_USER`
and `FLOWER_MYSQL_PASSWORD` (all `flower` by default), and drop and recreate the tables `flower_it_flow` and
`flower_it_marker`: use a scratch database.
