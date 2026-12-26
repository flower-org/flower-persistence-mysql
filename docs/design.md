# flower-persistence-mysql and flower-cluster: data model and transactions - Design

Status: approved. flower-persistence and flower-persistence-mysql are implemented; flower-cluster is next.

Three modules own tables in one MySQL / MariaDB / Galera database, and flower-cluster joins them:

| Module | Owns | Knows about |
|---|---|---|
| [Ephemra](../../Ephemra/docs/design.md) | `ephemeral_entity`, `ephemeral_node`, `ephemeral_node_mark` | nothing else |
| [F-Locker](../../F-Locker/README.md) | `flocker_lock`, `flocker_resource`, `flocker_parenthood` | nothing else |
| flower-persistence-mysql | `flower_flow` | flower-persistence |
| flower-cluster | `cluster_executor_node` | all three |

flower-persistence-mysql is a complete `FlowStore` on its own: without flower-cluster it runs with no-op hooks,
for a single process. flower-cluster adds ownership through hooks that write in the store's transactions. Nothing
below changes Ephemra or F-Locker.

Terms: a FlowType is a `@FlowType` class, a Flow one instance of it. An *execution* is one run of a Flow in one
process, from its start or resume until it ends or stops; a Flow has many executions over its life, at most one
of them owning it at a time.

## Goals

1. Every write of a Flow's record, `save` and `fail`, is conditional on its version, and in the cluster also on
   the writing execution's ownership, checked in the write's own transaction.
2. Ownership belongs to an execution, never to a FlowId: a stale execution can't obtain a newer execution's
   ownership, even in the same process.
3. Losing an executor process releases all its Flows atomically, in Ephemra's delete hook.
4. flower-persistence stays ownership-agnostic; flower-persistence-mysql stays cluster-agnostic.

## Data model

All table names are configurable, the same way in every module: Ephemra's `MySqlTables`, F-Locker's
`FLockerTables`, and `FlowStoreTables` here, with `ClusterTables` in flower-cluster. Each renders its schema
file with the configured names. The defaults above use `flocker_` names for F-Locker, instead of its bare
defaults `lock` / `resource` / `parenthood`, which are too generic for a shared database.

### `flower_flow` (flower-persistence-mysql)

```sql
CREATE TABLE IF NOT EXISTS flower_flow (
  -- The Flow's key in the database; in the cluster also its F-Locker resource id. Never reused, see below.
  flow_key        BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  -- The canonical FlowerId string. ASCII: a 1024-character key stays within InnoDB's 3072-byte index limit, and a
  -- FlowerId chain takes 38 characters per level, so 26 levels of child Flows fit.
  flow_id         VARCHAR(1024) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  -- Reserved for child Flows (Flower H6); NULL until then
  parent_flow_key BIGINT       NULL,
  flow_type_name  VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  -- FlowStatus: SUBMITTED, RUNNING, FINISHED, FAILED. Not an ENUM, so adding a value needs no table rebuild.
  status          VARCHAR(16)  CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  version         BIGINT       NOT NULL,
  -- Checkpoint name; NULL for submissions, and records written by fail()
  at              VARCHAR(32)  CHARACTER SET ascii COLLATE ascii_bin NULL,
  -- When the submission, or the checkpoint's Transition, is due; NULL: at once
  execute_at      DATETIME(3)  NULL,
  -- A submission's initial state, then the checkpoint
  checkpoint      MEDIUMBLOB   NULL,
  failure         TEXT CHARACTER SET utf8mb4 NULL,
  created_at      DATETIME(3)  NOT NULL,
  updated_at      DATETIME(3)  NOT NULL,
  UNIQUE KEY uk_flow_id (flow_id),
  KEY idx_status_type_due (status, flow_type_name, execute_at),
  FOREIGN KEY (parent_flow_key) REFERENCES flower_flow (flow_key)
) ENGINE = InnoDB;
```

- **`flow_key` is the F-Locker resource id.** That's the whole mapping between string FlowIds and F-Locker's
  BIGINT ids: one row, two keys. There's no foreign key between `flower_flow` and `flocker_resource`: the
  resource is created after the row, from the row's generated key, by the Flow's first acquisition (see
  [Pick-up](#pick-up)), and deleted before it, by the final write. Integrity is the transactions' job, and
  a check query finds violations: RUNNING rows without a resource, resources without a row, or with a final one. A
  SUBMITTED row has a resource only once it was acquired.
- **Keys are never reused.** F-Locker's ownership tokens are (resource id, lock id, generation); a reused
  `flow_key` would let a token of a purged Flow match a new one. AUTO_INCREMENT counters persist across
  restarts on MySQL 8 and MariaDB 10.2.4+, so deleting the newest rows doesn't make their keys come back. On
  Galera, `wsrep_auto_increment_control` gives nodes disjoint keys: unique, not ordered. Purging final rows is
  allowed for that reason; resetting the counter (`TRUNCATE`, `ALTER TABLE ... AUTO_INCREMENT`) isn't.
- `flow_id` holds canonical ids only: `FlowerPersistence.resume` refuses others.
- `execute_at` comes from the writing executor's clock (`FlowSave.executeAt`), already whole milliseconds, in
  UTC (see [Due times](#due-times)); pick-up compares it with the database's `UTC_TIMESTAMP(3)`. Clock skew
  between them only shifts when a Flow is picked up, never correctness.

### `cluster_executor_node` (flower-cluster)

```sql
-- One row per executor process (Ephemra node) that's alive, with the F-Locker lock its executions own Flows with.
CREATE TABLE IF NOT EXISTS cluster_executor_node (
  ephemeral_node_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
  lock_id           BIGINT      NOT NULL,
  UNIQUE KEY uk_lock (lock_id),
  FOREIGN KEY (ephemeral_node_id) REFERENCES ephemeral_node (ephemeral_node_id),
  FOREIGN KEY (lock_id) REFERENCES flocker_lock (lock_id)
) ENGINE = InnoDB;
```

- An executor is an Ephemra entity (a stable name); each process run of it is an Ephemra node with its own F-Locker
  lock. A restarted executor gets a new node and a new lock, so nothing from its previous run is still owned by it.
- All executions in one process share the process's lock. What tells them apart is F-Locker's
  `ownership_generation`: each acquisition of a Flow's resource increments it, so a token is (flow_key, lock_id,
  generation), and an older execution's token stops matching as soon as the Flow is acquired again, by any process
  including this one.

## Execution context (change to flower-persistence)

The ownership token has to reach every write of the execution that holds it, and only that execution's writes.
`FlowStore.save` currently gets a `FlowSave` with the FlowId, and `fail` gets the FlowId: looking the token up by
FlowId is exactly what must not happen. So the execution carries it.

```java
/** One execution of a Flow, as the store sees it. Supplied and read by the store's user (flower-cluster); to
 *  flower-persistence it's opaque apart from the bookkeeping below. Never serialized. */
public abstract class ExecutionContext {
  /** A new context without ownership, for standalone stores. A new one per execution, never a shared constant: a
   *  context's bookkeeping (below) is mutable, and two executions sharing it would read each other's, e.g. one's
   *  final write making the other skip its fallback failure write. */
  public static ExecutionContext none() {
    return new ExecutionContext() {};
  }

  private final AtomicBoolean ended = new AtomicBoolean();
  // Kept by flower-persistence. storeVersion: the record's version as this execution knows it; set from
  // StoredFlow.version() on resume, 0 on start (no record yet), and advanced after each acknowledged write
  private final AtomicLong storeVersion = new AtomicLong();
  private final AtomicBoolean finalRecordWritten = new AtomicBoolean();

  /** The record's version as this execution knows it: the resumed record's, or its last acknowledged write's;
   *  0 if there's no record yet. */
  public final long storeVersion() { ... }
  /** Whether an acknowledged write of this execution made the record FINISHED or FAILED. */
  public final boolean finalRecordWritten() { ... }

  /** Ends the execution. flower-persistence may call it from several paths (below); only the first call reaches
   *  onEnded. */
  final void end() {
    if (ended.compareAndSet(false, true)) {
      onEnded();
    }
  }

  /** Called exactly once, after the execution's last write. Must not block, and must not throw. */
  protected void onEnded() {}
}

/** Creates the context of an execution started without one (plain runFlow). Must not block. May throw, to refuse
 *  the execution: a clustered store does. */
@FunctionalInterface
public interface ExecutionContextFactory {
  ExecutionContext newExecution(String flowId, String flowTypeName);
}
```

An abstract class rather than an interface, so that exactly-once and the bookkeeping are enforced in one place
instead of by every implementation.

### Starting and resuming

Every execution with ownership needs a reliable end, and only its `FlowFuture` gives one: Flower doesn't
guarantee that `PersistenceProfile` sees the execution end. A failing `AFTER_FLOW` finalizer makes
`FLOW_EXCEPTION` run too; a failure while the Flow is being created fails its future with neither Event; and a
failing finalizer skips the finalizers after it (`EventRunUtil`), so another EventProfile's throwing
`FLOW_EXCEPTION` finalizer skips `PersistenceProfile`'s, which runs last. So flower-persistence starts and resumes
executions that have a context itself, holding their futures:

```java
public <T> FlowFuture<T> start(T flow, ExecutionContext execution);   // new
public FlowFuture<?> resume(StoredFlow stored, ExecutionContext execution);
// Existing, unchanged: resume(StoredFlow) passes ExecutionContext.none(); plain runFlow() asks the factory
```

- `start` registers `execution` for the `flow` object (by identity), then calls the engine's `runFlow(flow)`.
  `PersistenceProfile` takes it on the execution's first write, whichever that is: normally `BEFORE_FLOW`'s
  save, but it can be a `FLOW_EXCEPTION` `fail` if a failure came before that save ran. The registration is
  removed when it's taken, or when the future completes.
- `resume` puts `execution` in the `PersistenceProfile` state it creates, and sets its `storeVersion` to
  `StoredFlow.version()`, as it already does for the profile's own `storeVersion`.
- **Plain `runFlow`** (the application calls the engine directly): on its first write, `PersistenceProfile` asks
  `PersistenceDependencies`' `ExecutionContextFactory`. The default returns `none()`, a new context each time, so
  standalone persistence keeps supporting ordinary `runFlow`. flower-cluster installs a factory that throws: an
  unmanaged start of a Flow of a clustered FlowType is refused at its first write, before anything is created or
  owned (its `FLOW_EXCEPTION` `fail` is refused the same way, so it leaves no record). Clustered Flows are
  [submitted](#submission), and started by the executor that acquires them, through `resume`.

`PersistenceProfile` keeps the context in a `@State` field that's not `@Persist` (and the profile isn't
`@Persistent`), so it's never in a checkpoint, and every execution has its own. Every write carries it:

```java
public sealed interface FlowWrite permits FlowSave, FlowFail {
  String flowId(); String flowTypeName(); long expectedVersion(); ExecutionContext execution();
  FlowStatus status();
}
public record FlowFail(String flowId, String flowTypeName, long expectedVersion, String error,
    ExecutionContext execution) implements FlowWrite { ... }   // replaces fail(flowId, ..., error)
```

`FlowSave` gains `execution`; it's excluded from `equals` (identity of a write, not of the record).
`FlowStore.fail(FlowFail)` replaces the current four-argument `fail`. After each acknowledged write,
`PersistenceProfile` records it in the context (`storeVersion`, `finalRecordWritten`); flower-cluster's hook
publishes what the write acquired, e.g. the token of the first write (`committed`, below).

### Ending

`start` and `resume` end the context when the execution's completion future completes, however it completes;
and `resume` also when it refuses with `FlowResumeException`. All of an execution's writes are done by then: the
engine awaits `AFTER_FLOW` and `FLOW_EXCEPTION` finalizers before completing it.

That requires the completion future to complete only when the execution has ended, which Flower doesn't
guarantee yet: `FlowFuture.getFuture()` returns the engine's own `CompletableFuture`, so a caller (or a
`@FlowRepo` lookup, which returns the same one) can cancel or complete it while the Flow keeps running. Cancelling
it also ends the engine's own record of the active Flow, so a second resume of the same FlowId would be accepted
while the first still runs. Fixed in Flower (see [Changes](#changes-by-module)): the engine keeps the completion
future private and gives out defensive copies (each call a new one, completed with the same value or the same
exception, never wrapped); cancelling or completing a copy affects only that copy. flower-persistence observes
its own copy, which completes only when the execution has.

On completion:

1. If the execution failed, no final record was written (`finalRecordWritten` is false), a record exists
   (`storeVersion` > 0: resumed, or a write was acknowledged), and the failure isn't a persistence failure
   (`FlowPersistenceException.isCause(error)` is false; one means "continue elsewhere"), nor a scheduling failure
   (`FlowSchedulingException`, the engine's scheduler refused it, e.g. shutting down; see [Shutdown](#shutdown)),
   then the Flow failed but its failure wasn't recorded: `PersistenceProfile`'s `FLOW_EXCEPTION` finalizer was
   skipped, or never reached.
   flower-persistence writes it then: `fail(FlowFail(expectedVersion = storeVersion, ...))`, through the store,
   fenced like any write. Without it, a resumed execution that fails before its first save would only be
   released, and picked up to fail the same way again, forever. If this write fails, the record stays RUNNING,
   and the Flow is resumed elsewhere: at least once.
2. `end()`. flower-cluster's `onEnded` releases the Flow if it holds a token and no final record was written
   ([Release](#release)).

Regression tests: cancelling a started and a resumed execution's future while it waits on a delayed Transition
neither ends its context nor writes or releases anything, and the Flow still finishes normally; a resumed
execution whose first Step fails, with another EventProfile's `FLOW_EXCEPTION` finalizer throwing, is recorded
as FAILED.

A context ends exactly once, and only after its execution's last write. Two executions never share a context: a
context is created per execution, and only ever reaches writes through that execution's `PersistenceProfile`
state. A context is claimed (atomically) by the first execution it's given to: `start` or `resume` refuses one
claimed before, with `IllegalArgumentException`, before anything runs and without ending it, since it belongs
to the execution that claimed it. A context a factory returns twice is refused the same way, at the second
execution's first write. A `start` refused after claiming its context (the Flow object is being started already)
ends that context, since nothing else would. Tests: resuming a Flow again with the context of its running
execution is refused, and the context still ends only when that execution does; a refused `start` ends its own
context and leaves the first one alone. Executions started with plain `runFlow` (standalone only) are never
ended: their `none()` contexts have nothing to release. Their bookkeeping is still per execution, since every
context is. Standalone executions started or resumed through `FlowerPersistence` (e.g. `resume(StoredFlow)`, with
`none()`) do get the backstop and the fallback failure write. Test: two concurrent standalone resumes, one
finishing normally while the other's `PersistenceProfile` `FLOW_EXCEPTION` finalizer is skipped; the second still
gets its fallback failure write.

### Due times

`executeAt` is stored as `DATETIME(3)`, but `Clock.instant()` has up to nanosecond precision, and the checkpoint
serializer keeps all of it; resume requires the record's and the checkpoint's `executeAt` to be equal, so a
truncated column would make ordinary delayed Flows unresumable. `PersistenceProfile.executeAt` therefore
normalizes once, before both the checkpoint bytes and the `FlowSave` are built: rounded **up** to the next
millisecond, so losing precision can't make a Transition run early (clock skew between executors can,
and is a separate matter). `FlowSave` and `StoredFlow` reject an `executeAt` with
sub-millisecond precision, so a store can rely on it. A regression test uses a clock with nanoseconds.

All times are UTC, independent of the server's and the session's `time_zone`: the store writes `Instant`s as UTC
`DATETIME(3)` values (no `TIMESTAMP` columns, which the session's zone would convert), stamps `created_at` /
`updated_at` with `UTC_TIMESTAMP(3)`, and pick-up compares with `UTC_TIMESTAMP(3)`, never `NOW()`.

## Store hooks (flower-persistence-mysql)

```java
/** Ownership checks in the store's transactions. All writes go through tx. Must not block. Must be re-runnable:
 *  a transaction that rolls back is retried from the start, hooks included. */
public interface FlowStoreHook<R> {
  /** The Flow's key, if the hook knows it without asking the database, e.g. from an ownership token: the store then
   *  needn't read the row first. null if it doesn't. Not asked for a first write. */
  @Nullable default Long flowKey(FlowWrite write) { return null; }

  /** In a write's transaction, before the store writes flower_flow (after inserting it, for a create). Fails the
   *  write by failing the future; the transaction then rolls back. Returns what the write acquired, if anything. */
  Future<R> inTransaction(SqlConnection tx, HookedWrite write);

  /** The write committed. E.g. publish the acquired token to write.write().execution(). */
  default void committed(HookedWrite write, @Nullable R acquired) {}

  /** The write didn't commit: rolled back (outcomeUnknown false), or its commit wasn't acknowledged
   *  (outcomeUnknown true). acquired: what inTransaction returned, if it completed: tentative, since it's real only
   *  if the transaction committed. Recovery may verify and release exactly that, never something read back.
   *  Called only if inTransaction ran in the write's last attempt: not for attempts that roll back on a conflict
   *  and are retried (nothing they acquired is real), nor for writes refused before the hook (a duplicate create,
   *  or a stale version if flowKey gave no key). */
  default void notCommitted(HookedWrite write, @Nullable R acquired, Throwable error, boolean outcomeUnknown) {}

  /** Whether error, a write's failure, is this hook refusing it, e.g. ownership lost: a FlowStoreObserver then
   *  reports REFUSED_BY_HOOK rather than FAILED. Changes nothing else. */
  default boolean refused(Throwable error) { return false; }
}

/** A FlowWrite, with what the store knows about it. */
public record HookedWrite(FlowWrite write, long flowKey, Kind kind) {
  public enum Kind { SUBMIT, CREATE, UPDATE, FINAL }
}
```

- `SUBMIT`: a [submission](#submission). It has no transaction, so no hook sees it: only a `FlowStoreObserver`.
- `CREATE`: the first write (`expectedVersion` 0) of a Flow that wasn't submitted: the row was just inserted.
- `UPDATE`: a RUNNING record written over a SUBMITTED or RUNNING one.
- `FINAL`: the write makes the record FINISHED or FAILED, whether by `save` or `fail`. A first write can be final
  too: a Flow whose `BEFORE_FLOW` state can't be serialized fails, and its `FLOW_EXCEPTION` write is `fail` at
  version 0. Then the kind is `FINAL` with `expectedVersion` 0, and no resource exists.

The default hook does nothing. Without flower-cluster, only versions protect records, which is enough for one
process.

A hook's failures must propagate: as soon as one of its statements fails, its future fails. When a statement
fails, the server may have rolled back the whole transaction (a deadlock does), and later statements would run
outside it, seeing none of its writes. So a hook never recovers from a failed statement and carries on, and never
begins, commits or rolls back transactions, or uses savepoints. If the transaction was rolled back
meanwhile, the guard's savepoint is gone with it: `GuardedTransactions` finds that (error 1305) before it commits, and
the write fails, rather than the store's update committing on its own, as autocommit is off. One case isn't reported as a
hidden rollback, nor retried: the store's update then timing out on a lock (error 1205), which fails the write as any
lock timeout does. Regression test: two saves whose hooks deadlock, the loser's hook recovering
from 1213; the loser fails, its record and its hook's writes stay as they were, and the winner commits.

FlowIds that differ only in trailing spaces compare equal under `ascii_bin` (a PAD SPACE collation), so the store
refuses FlowIds ending in a space, and FlowType names too (`utf8mb4_bin` is PAD SPACE as well): `"id "` would
otherwise read, and write, the Flow `"id"`. It refuses FlowType names that aren't valid Unicode as well: an unpaired
surrogate is sent as `?`, and would match another FlowType.

## Transactions

Row locks are taken in this order. It's F-Locker's actual order (`tryLockLeaf` and `createLockedLeaf` write the
resource row, whose foreign key then locks the lock's row in share mode), with the other modules' tables placed
around it:

| Transaction | Order |
|---|---|
| Submission | `flower_flow` (new row) |
| Pick-up | `flocker_resource` (a new row, if the Flow was never acquired) → `flocker_lock` (share, by the foreign key) → `flower_flow` |
| Save, final write | `flocker_resource` → `flower_flow` |
| Release | `flocker_resource` |
| Ephemra delete hook | `ephemeral_node` (Ephemra's) → `cluster_executor_node` → `flocker_resource` (`unlockAll`) → `flocker_lock` (`deleteLock`) |
| Ephemra loss hook | `cluster_executor_node` → `flocker_resource` (`unlockAll`) → `flocker_lock` (`deleteLock`); Ephemra doesn't lock the node row first |

The delete and loss hooks take `flocker_lock` after `flocker_resource`, as a pick-up does, but not the same resource
rows, and nothing serializes them before that: acquisitions don't lock the `ephemeral_node` row. So a hook can still
deadlock with an acquisition of the same process in flight, which holds `flocker_lock` in share mode and waits for a
gap of `idx_resource_lock` that the hook holds, while the hook waits for `flocker_lock` exclusively.
InnoDB rolls one of them back, whole: the acquisition, which then owns nothing, or the hook, with the node's
deletion if it's the voters', which a later sweep attempts again. The process stops starting acquisitions when it
learns of the loss, before its loss hook runs, which leaves only ones already in flight. The loss hook isn't retried
by Ephemra: it's best effort, and the delete hook is what guarantees the cleanup. Two first acquisitions of one Flow
insert the same key: the second waits for the first's transaction. Deadlocks the
analysis misses are a rolled-back transaction like a Galera conflict, and handled the same way (see
[Failures](#failures)).

In every case below, "fails" means the hook's future fails, the transaction rolls back, and the store's future
fails; `PersistenceProfile` then marks the execution not savable, and the Flow fails with
`FlowPersistenceException`, as now.

### Submission

`MySqlFlowStore.submit`, called by flower-cluster's `ClusterFlowCreator`, which is no part of the cluster: no Ephemra
node, no lock, no executor. One statement, committing by itself:

```sql
INSERT INTO flower_flow (flow_id, flow_type_name, status, version, execute_at, checkpoint, created_at, updated_at)
VALUES (?, ?, 'SUBMITTED', 1, ?, ?, UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))
```

The row says what's true: the Flow exists and hasn't started. `checkpoint` holds its initial state's bytes, and `at`
is NULL. It has no F-Locker resource either, so there's nothing to own yet, and no generation that a token could match.

Autocommit is enough. The guard detects a rollback between a transaction's statements, one that nobody reports; with
one statement there's no between. Its OK follows its commit, on Galera after certification, and a certification
failure is that statement's own error. Outcomes: OK is stored; 1062, the FlowId is stored already, by whatever
submission (`FlowWriteConflictException`); 1213 and 1020 wrote nothing, and are retried; a connection lost after the
statement was sent leaves the outcome unknown (`CommitOutcomeUnknownException`): the submitter may submit again with
the same FlowId, and a conflict then tells it that the FlowId is stored.

The first save of a submitted Flow, `BEFORE_FLOW`'s, is an ordinary [save](#save-update), from version 1.

A Flow that isn't submitted (`FlowerPersistence.start`, or the engine's `runFlow`) is still created by its first save,
in a guarded transaction, with the hook's `CREATE`: that's how standalone persistence works, and unchanged.
flower-cluster's hook refuses it, as it would run without having been acquired.

### Save (UPDATE)

The key comes from the hook: flower-cluster's takes it from the ownership token (`FlowStoreHook.flowKey`). For a hook
that doesn't know it, the store first reads `flow_key` by `flow_id` (immutable, so a plain read is enough), with the
version and status, and refuses a write that's stale already, before running the hook. Then:
1. `hook.inTransaction(tx, UPDATE)`: F-Locker `fence(tx, flowKey, lockId, generation)` with the context's token.
   It fails with `OwnershipLostException` if the Flow was released or acquired again since, by anyone.
2. `UPDATE flower_flow SET ... WHERE flow_key = ? AND flow_id = ? AND version = ? AND status IN ('SUBMITTED',
   'RUNNING') AND flow_type_name = ?`; 0 rows fails: `GuardedTransactions.failAfterCheck` first makes sure the
   transaction is still there, undoing the hook's writes, then the store reads why, for the error.
3. Commit.

With the hook's key, ownership is checked before the version: a save both stale and without ownership is
`REFUSED_BY_HOOK`, and one only stale is a `CONFLICT` whose hook ran, so its `notCommitted` is called. The hook's key
and the write's FlowId must be the same Flow's; otherwise nothing is written.

No Ephemra fence: if this process's node was deleted, its delete hook already ran `unlockAll`, which changed the
generation, and F-Locker's fence catches that. Fencing only F-Locker keeps saves off the `ephemeral_node` row, which
heartbeats write constantly; on Galera, every shared row is a certification conflict waiting to happen.

What this guarantees is database ownership, not local liveness. The process's Ephemra instance can expire
locally (no heartbeat within its lease) some time before voters delete its node and release its Flows; in
between, its executions can still commit fenced saves. That's safe: until the release commits, the database
still says they own the Flows, and ownership only moves in a transaction that changes the generation. What the
executor must do is stop initiating work when it learns of the loss: no new pick-ups (F-Locker
would refuse them anyway once the node's lock is deleted), and its running executions stop at their next save or when
the release reaches them.

### Final write

As Save, with `kind = FINAL`; the hook calls F-Locker's `deleteStandalone(tx, flowKey, lockId, generation)`
instead of `fence`: one `DELETE` that checks the same token. A resource
already gone is ownership lost too. The record stays, FINISHED or FAILED, for
`FlowStore.get`; the ownership is gone with the resource. Purging final records is a separate retention task.
With child Flows (H6), a parent's resource can't be deleted while children exist (the foreign keys refuse it):
that's for the H6 design.

### Pick-up

flower-cluster, outside the store; it's the one query across modules.
1. Candidates, without locking (a stale read is fine, step 2 rechecks): SUBMITTED and RUNNING Flows of the FlowTypes
   this executor runs, due (`execute_at IS NULL OR execute_at <= UTC_TIMESTAMP(3)`), that nobody owns:
   ```sql
   SELECT f.flow_key, f.flow_id, r.resource_id
   FROM flower_flow f LEFT JOIN flocker_resource r ON r.resource_id = f.flow_key
   WHERE f.status IN ('SUBMITTED', 'RUNNING') AND f.flow_type_name IN (...)
     AND (f.execute_at IS NULL OR f.execute_at <= UTC_TIMESTAMP(3)) AND r.lock_id IS NULL
     AND (r.resource_id IS NOT NULL OR f.status = 'SUBMITTED')
   ORDER BY f.execute_at LIMIT ?
   ```
   A RUNNING Flow without a resource isn't a candidate: see [First acquisition](#first-acquisition).
2. Per candidate: reserve the Flow ([Reservations](#reservations)), skipping it if it's reserved already; then one
   transaction, without an Ephemra fence, as F-Locker's lock stands for the node: every cleanup of the node deletes it
   (see "Acquiring" in [flower-cluster's README](../../flower-cluster/README.md)):
   1. Take the resource. If the candidate has one: F-Locker `tryLockLeaf(tx, flowKey, lockId)`, which locks the
      resource with one conditional `UPDATE` (empty if someone else locked it since, or finished it). If it has none:
      `createLockedLeaf(tx, flowKey, lockId)`, which inserts the resource already locked, at generation 1 (empty if
      someone else inserted it since). Empty is a lost claim, an ordinary outcome. If the lock is gone, the foreign
      key refuses either write. The generation is the tentative token's.
   2. Read the `flower_flow` row (`FOR UPDATE`), and check that it has the FlowId and isn't final; after
      `createLockedLeaf`, also that it's still SUBMITTED.

   Commit. An unknown outcome is recovered as below, with the tentative token.
3. Build `StoredFlow` from the row, and `FlowerPersistence.resume(stored, context)` with a context holding the
   token. If resume throws `FlowResumeException`, release the Flow ([Release](#release)) and report it: a Flow
   that can't be resumed here shouldn't be retried in a loop (a later design decides whether it's quarantined).

Executor loss during pick-up: a cleanup of this process's node releases what its lock holds and deletes the lock, in
one transaction. If it commits before step 2 does, step 2 finds the lock gone, or on Galera fails certification
against the lock's deletion, through the foreign key from `flocker_resource.lock_id`. If step 2 commits first, the
cleanup's `unlockAll` releases what it acquired. Either way nothing stays owned by a dead process.

### First acquisition

The resource's life: inserted by the first acquisition that commits, then locked and unlocked by later ones, and
deleted by the final write, in its transaction. Inserting is safe only if there never was one: a second resource of
the same Flow would start its generations over, and an old token could match again. What makes it so:

- **Two executors, one server.** Both read the Flow without a resource. The second `INSERT` waits for the first's
  transaction. If that commits, it fails as a duplicate, 1062: a lost claim. If it rolls back, the second goes on, as
  the first would have. InnoDB may end the wait with a deadlock instead, 1213: that attempt wrote nothing.
- **Two Galera members.** Neither `INSERT` waits for the other, and both reach COMMIT. They wrote the same primary key,
  so certification lets one commit; the other fails with 1213, or is rolled back unreported, which the guard detects.
- **A stale candidate.** An executor read the Flow without a resource, then another acquired, ran and finished it,
  which deleted the resource. The `INSERT` now succeeds. But the final write deleted the resource and made the row
  final in one transaction, so step 2.2, a locking read, sees the final row, and the new resource is rolled back. On
  Galera, a member that hasn't applied the final write yet reads the row as SUBMITTED, with the resource not yet
  inserted there, or not yet deleted. The replicated transactions wrote that key, so an `INSERT` of it that didn't see
  them fails certification.
- **A checkpointed Flow without a resource** is a broken database: nothing does that. The candidate query leaves it out,
  and step 2.2 refuses it with an `IllegalStateException` if it gets there. The Flow stays as it is, for someone to look
  at. The status is what tells: a Flow is SUBMITTED until its first save, which needs its resource, fenced.
- **An executor lost during the acquisition.** The inserted `lock_id` references the lock by the same foreign key as an
  updated one, and its check locks the lock's row the same way, so the cleanup and the acquisition exclude each other
  as above.
- **An acquisition rolled back** takes its resource with it, and the next one inserts it, again at generation 1. The
  rolled-back token was never published. If the first's outcome is unknown, its reservation keeps this process from
  trying again until recovery is done with that exact token, and other processes' tokens have other locks.
- **An executor lost, or a Flow released, before the first save.** The Flow is still SUBMITTED, and its resource is
  unlocked, not deleted. The next acquisition finds it and uses `tryLockLeaf`: the generation has risen twice, so the
  former owner's first save, were it to come late, fails its fence. The Flow is started from the beginning.

### Release

A release always names one exact token, (flowKey, lockId, generation), the one an execution held or a
transaction tentatively acquired; never a generation read back from the database. One transaction: F-Locker
`fence(tx, flowKey, lockId, generation)`, then `unlockResource(tx, flowKey, lockId)`. The fence makes the unlock
conditional on that generation: `unlockResource` alone checks only the lock, which every execution of this
process shares, so it could release a newer execution's ownership. If the fence fails (`OwnershipLostException`),
the token is no longer current: someone else, possibly a newer execution of this process, owns the Flow, or
nobody does; either way there's nothing to release, and the release succeeds as a no-op.

Releases happen when an execution's context ends without a final record (it failed to save, couldn't be resumed,
or the executor is shutting down), and in recovery from unknown outcomes.

### Shutdown

Stopping the engine's scheduler doesn't end every execution. A delayed Transition waits on a task in the
scheduler, and `shutdownNow()` drops such tasks without running them. The execution's completion future then
never completes, so its context never ends, and its reservation stays LIVE, which the sweep never releases.
(Flows that are still running when the scheduler refuses their next task fail with Flower's
`FlowSchedulingException`. As with `FlowPersistenceException`, that failure isn't recorded, and the record stays
RUNNING.)

Stopping the scheduler doesn't stop the store, either. A store write runs as a database transaction, and the
transaction, its commit and its completion callback all outlive the scheduler. So when the scheduler has
terminated, writes by LIVE executions can still be in flight. A pick-up, or its recovery, can be PENDING or
UNCERTAIN as well.

So flower-cluster doesn't rely on completion during shutdown. Its reservation registry ([Reservations](#reservations))
already tracks every acquisition and every live execution of the process. On shutdown it **closes** the
registry, and then **drains** it, with the database still available:

1. **Close.** Under the registry's lock, it marks the registry closing. From then on:
   - no new reservation is taken, so pick-up is refused;
   - a PENDING acquisition that commits doesn't become LIVE. Under the same lock, its token is published to the
     reservation, which is marked for release, and no work starts from it: the Flow isn't started or resumed.
2. **Stop the engine's scheduler** and wait for it to terminate. After that, no execution starts a new write, but
   writes already submitted to the store may still complete.
3. **Drain**, until the registry is empty or a deadline passes:
   - **PENDING:** wait until the acquisition settles. If it committed, release it (step 1). If it rolled back,
     drop the reservation. If the outcome is unknown, it becomes UNCERTAIN.
   - **UNCERTAIN:** let recovery finish ([Unknown commit outcomes](#unknown-commit-outcomes)), so it releases a
     committed acquisition or finds that it didn't commit.
   - **LIVE, with a context that hasn't ended:** release the context's exact token ([Release](#release)) and drop
     the reservation, as if the context had ended without a final record. A write still in flight either commits
     before the release, or is fenced out by it. Either way the Flow is resumed elsewhere from its last committed
     record. If the context ends later, its own release finds the token gone, and does nothing.
4. **Close the Ephemra node** (`EphemeralNode.close()`) and wait for its future, which completes after the
   listener's wrap-up and the loss hook. flower-cluster uses Ephemra's default wrap-up policy, `KEEP_WAITING`:
   with `CONTINUE`, `close()` can complete while the loss hook is still running, and step 5 would close the
   database under it. On the closing node, the loss hook runs F-Locker's `unlockAll` on the
   process's lock (see [Executor process loss](#executor-process-loss)), which releases anything the drain
   couldn't settle before its deadline, e.g. because the database was unavailable: committed acquisitions whose
   outcome is still unknown, and LIVE tokens whose release failed. Recovery's guarantee for an UNCERTAIN
   acquisition passes to `unlockAll`. That's safe: the lock is gone, so this process can't acquire anything
   again, and the repeated generation that reservations guard against ([Reservations](#reservations)) can't
   happen.
5. **Close the shared database resources**: the store's connection pool and executor, and Ephemra's, if it
   shares them. Steps 3 and 4 both need the database, so nothing is closed before the node's close has
   completed.

The loss hook is best effort: it's bounded by Ephemra's `wrapUpTimeout`, and fails if the database is
unreachable, which is often why an instance is lost. `close()` doesn't delete the node's row: it's left for the
voting nodes, whose delete hook runs the same cleanup and is what guarantees it. So if the drain and the loss
hook both fail, the process's remaining ownership stays in place, and its Flows can't be picked up by other
executors, until the voters notice the node has expired and delete it. That takes a working voter quorum; without
one, the Flows wait for it. No Flow is lost: its record stays RUNNING, and it's resumed once released.

Step 4's cleanup alone would free the Flows, if the database is reachable. Steps 1 to 3 free them right away,
clear the reservations without the sweep, and make sure that no token published late starts any work.

Regression tests (flower-cluster):
- Resume a Flow with a delayed Transition, then shut down during the delay. The reservation is released, the
  record stays RUNNING, and another executor picks the Flow up.
- Shut down while a submitted Flow's first acquisition is held back at its COMMIT. Then let it commit. The token is
  released, the Flow doesn't start, and the drain waits for it. The Flow, still SUBMITTED, runs elsewhere.
- Shut down while a pick-up's commit outcome is unknown. Recovery settles it before the node is closed.
- Shut down with the database unavailable, so the drain hits its deadline and the loss hook fails. The Flows
  stay owned until the voters delete the node; then another executor picks them up.
- The database resources are closed only after the node's close has completed (its loss hook ran with them).

### Executor process loss

- **Insert hook** (Ephemra `StoreInsertHook`, in the node's insert transaction): F-Locker `createLock(tx)`, insert
  `cluster_executor_node (nodeId, lockId)`.
- **Delete hook** (Ephemra `StoreDeleteHook`; Ephemra runs it before deleting the node's marks and row, in one
  transaction, see `MySqlEphemraStore.delete`):
  1. Read the node's `lock_id` from `cluster_executor_node` (`FOR UPDATE`). No row: the loss hook already did
     the cleanup, and the delete hook succeeds doing nothing.
  2. F-Locker `unlockAll(tx, lockId)`: every Flow the process owned becomes available, with new generations, so
     the process's executions, if it's still running somewhere (a zombie), can't write them again.
  3. Delete the `cluster_executor_node` row.
  4. F-Locker `deleteLock(tx, lockId)`.
  5. Return; Ephemra deletes the node.
- **Loss hook** (Ephemra `StoreLossHook`, on the process that lost its node): the same steps, best effort. It's
  what makes a graceful shutdown release Flows right away; the delete hook is what guarantees it. Both can run for
  the same node, in either order or concurrently: whichever reads the mapping row first (`FOR UPDATE`) does the
  cleanup, and the other finds no row and succeeds. Each step tolerates the work being done already.

## Failures

### Galera certification conflicts and deadlocks

Both surface as error 1213 on a statement or at commit, and mean a known rollback: nothing was written. The
store retries the whole transaction, hooks included, with a bounded number of attempts and jittered backoff;
that's why hooks must be re-runnable and touch nothing outside `tx`. Nothing else here retries that way. A pick-up
isn't retried: the Flow is left to the next polling round, of this executor or another. The voters' delete of a
node, with its hook, is attempted again by a later sweep. The loss hook isn't retried, which is fine since it's best
effort. A release has retries of its own ([Release](#release)). The expected conflicts are:

- a save and a pick-up or release of the same Flow: they both write its `flocker_resource` row;
- two first acquisitions of the same Flow: they both insert its `flocker_resource` row;
- a pick-up and a cleanup of the same process's node: the one locks with the lock the other deletes.

No write of a Flow touches `ephemeral_node`: heartbeats would wait behind it.

### Observing writes

Two levels, never added up. A `TransactionObserver` is told about each transaction attempt, labelled `store.save`.
A `FlowStoreObserver` is told about each logical write, a `save` or a `fail`, once, with its final outcome, after
the hook's `committed` or `notCommitted` and before the write's future completes:

| Outcome | When |
|---|---|
| `COMMITTED` | committed |
| `CONFLICT` | refused by the record: `FlowWriteConflictException` |
| `REFUSED_BY_HOOK` | the hook's `inTransaction` failed, and its `refused` calls that a refusal, e.g. ownership lost; never a failure from before or after the hook |
| `RETRIES_EXHAUSTED` | the last attempt rolled back for a retried reason, and the attempts ran out |
| `OUTCOME_UNKNOWN` | `CommitOutcomeUnknownException`; never retried |
| `INVALID` | refused before any attempt, e.g. an id the store can't hold; zero attempts |
| `FAILED` | anything else, e.g. no connection, or a hook failing otherwise |

The event carries its attempts and its retries by reason: `DEADLOCK_OR_CERTIFICATION` (1213, which alone doesn't
tell the two apart), `SNAPSHOT_CONFLICT` (MariaDB's 1020) and `HIDDEN_ROLLBACK`. A rollback that ends the write,
because the attempts ran out, isn't a retry. Latency counts from the call, preparing the checkpoint included. Without
an observer, the store keeps no count and reads no clock.

### Reservations

F-Locker's generations can repeat: a rolled-back acquisition's generation is the one the next acquisition gets
(F-Locker README, "Ownership and fencing"). So a token alone doesn't identify one acquisition: an acquisition with
an unknown outcome that actually rolled back has the same token as a later acquisition by the same lock, and a
recovery that released "its" token would release that later acquisition:

| Event | Generation |
|---|---:|
| The Flow's resource is unlocked | 10 |
| Execution A's pick-up tentatively acquires it; the commit's outcome is unknown | (11) |
| It actually rolled back | 10 |
| Execution B, same process, same lock, acquires it | 11 |
| A's recovery releases (flowKey, lock, 11) | B's ownership is gone |

Other processes can't produce this: they have other locks, so their tokens never match. Within a process, each
process keeps a **reservation** per Flow, keyed by `flow_id`, which pick-up reads with the
candidate:

- **Exclusive.** At most one reservation per Flow. Every acquisition takes it before its
  transaction starts; if it's taken, the acquisition doesn't start.
- **Held until settled.** States: `PENDING` (acquisition in flight), `UNCERTAIN` (outcome unknown, recovery in
  progress, through its retries), `LIVE` (held by an execution, with its token). It's removed only when the
  acquisition is settled: rolled back known, recovered (released, or found not committed), or the execution's
  context ended and its release, if any, completed.
- **Atomic transitions**, under the registry's lock: `PENDING` → `LIVE` together with publishing the token to the
  context, so there's no moment when the Flow is owned but neither pending nor live.

With reservations, while A's outcome is uncertain, no other execution of the process can acquire the Flow, so a
matching fence in A's recovery can only mean A's acquisition committed. Tests (flower-cluster): an unknown outcome
that committed, and one that rolled back followed by an attempted reacquisition by the same lock, which must wait
until A's recovery settles, and must not lose its ownership to it.

### Unknown commit outcomes

A commit whose acknowledgement is lost may or may not have committed. The store calls
`notCommitted(write, acquired, error, outcomeUnknown = true)` and fails the write; the execution stops, as for any
failed save. Its reservation becomes `UNCERTAIN`.

Recovery uses only tokens the execution itself held or tentatively acquired:

- **Pick-up:** the tentative token has the generation `tryLockLeaf` or `createLockedLeaf` returned
  inside the transaction. Recovery releases exactly it ([Release](#release)). Since the reservation kept the
  process's other executions away, the fence matches only if this acquisition committed; other processes' locks
  never match. It never reads the current generation back: that would be the FlowId lookup this design exists to
  avoid.
- **Save or final write:** the execution's token is known, and unchanged by the write. Release it. If the final
  write committed, the resource is gone and the release is a no-op; otherwise the Flow becomes available, and
  whoever picks it up resumes from whatever committed. That's flower-persistence's at-least-once model: work
  since the last committed checkpoint is repeated.

Release itself can have an unknown outcome; it's retried, with the same token, until its outcome is known (a
release that committed makes the retry's fence fail, a no-op). Only then is the reservation removed.

What bounds a commit whose acknowledgement is lost while the connection stays open is the connection's idle timeout
(`NetClientOptions.setIdleTimeout`), which deployments must configure: the connection closes, and the write fails
with `CommitOutcomeUnknownException`. The store deliberately has no timer of its own: failing the future while the
transaction may still be alive would let recovery start under it. The idle timeout must be longer than the
server's `innodb_lock_wait_timeout`, since it also ends a statement waiting for a row lock. Pool acquisition is
bounded with `PoolOptions`' `setConnectionTimeout` and `setMaxWaitQueueSize`.

### Sweep

A periodic task in each process releases Flows that its lock holds but that have no reservation: releases that
failed for good (e.g. the database was unreachable until the retries gave up), and process-local bookkeeping lost
to bugs. A missed end of an execution isn't one of them: its reservation stays `LIVE`, which is why every
execution with ownership is started or resumed through `FlowerPersistence`, whose `FlowFuture` backstop ends it
([Ending](#ending)).

The sweep reads the resources held by its lock, with their `flow_id` (joined from `flower_flow`) and generation,
and only **then** checks the registry. Any acquisition that could have produced a row it read took its
reservation before that row existed, so the check sees it, pending, uncertain or live. For a row without a
reservation, the sweep takes the reservation itself (`PENDING`, so no acquisition starts meanwhile), releases with
exactly the generation it read, and removes the reservation once the release's outcome is known. If anything
changed since the read, the fence fails and the release is a no-op. That's not the borrowing recovery must avoid:
no execution of this process holds or is acquiring that Flow, so the generation read can only be an orphan's.

## Changes, by module

| Module | Change |
|---|---|
| flower-persistence | `ExecutionContext` (exactly-once `end`), `ExecutionContextFactory` (in `PersistenceDependencies`, default `none()`); `FlowWrite` / `FlowFail`, `FlowSave.execution`; `FlowStore.fail(FlowFail)`; `start(flow, ExecutionContext)` and `resume(StoredFlow, ExecutionContext)`, ending the context on refusal and on `FlowFuture` completion, recording a failure whose `FLOW_EXCEPTION` save was skipped (not persistence or scheduling failures); contexts claimed once, a reused one refused without ending it; `PersistenceProfile` takes the context on the first write (or asks the factory), carries it, records acknowledged writes in it; `executeAt` rounded up to milliseconds |
| flower-persistence-mysql | `MySqlFlowStore` (save, fail, get, listRunning, `getForUpdate` in a caller's transaction), `FlowStoreTables`, schema, `FlowStoreHook`, transaction retry on 1213, unknown-outcome reporting |
| flower-cluster | `ClusterTables`, `cluster_executor_node`, Ephemra insert / delete / loss hooks, the store hook, pick-up, release, recovery of unknown outcomes, per-Flow reservations and the sweep, a creator submitting Flows, a factory refusing unmanaged starts, shutdown closing and draining the reservations, then closing the Ephemra node before the database resources ([Shutdown](#shutdown)) |
| Flower | `FlowAlreadyRunningException` (an `IllegalArgumentException`) for resuming a FlowId that's running. `FlowFuture.getFuture()` and `@FlowRepo` lookups return defensive copies of the completion future; the engine's registry of active Flows keeps the original. `FlowSchedulingException`: the engine's scheduler refusing a task fails the Flow with it (never left hanging), so it's told apart from the Flow's own `RejectedExecutionException` |
| Ephemra, F-Locker | none |

Implementation order: Flower's defensive copies (a fix in its own right); flower-persistence's context change
(with in-memory tests); then flower-persistence-mysql
with the no-op hook (database tests like F-Locker's, on MySQL, MariaDB and Galera); then flower-cluster.

## Implementation notes (flower-cluster)

How flower-cluster implements the above, where the design left it open:

- **Engines.** `ClusterExecutor` owns the application's Flower engine, on a scheduler it creates, so shutdown can
  stop it and wait for it to terminate (`awaitTermination`) without a change to Flower. Ephemra runs on a second
  engine of its own, stopped last: shutdown stops the Flows' scheduler before it closes the Ephemra node.
- **Ephemra config.** The executor sets `deleteHookVersion` to `flower-cluster-v1` and the wrap-up policy to
  `KEEP_WAITING`, whatever the given config says.
- **Node row and lock.** The insert hook creates the lock and the `cluster_executor_node` row in the node's insert
  transaction. The delete and loss hooks read the row `FOR UPDATE`; whichever runs first unlocks everything the lock
  holds (`unlockAll`), deletes the row, then the lock. The other finds no row and does nothing.
- **Creation.** `ClusterFlowCreator` needs only a pool, the tables and the FlowTypes: it submits
  ([Submission](#submission)), completes its caller's future, then calls its `FlowSubmissionNotifier`. A notifier that
  throws, or takes long, changes nothing of the submission. It's a hint only: it carries no FlowId, may be lost or
  repeated, and polling finds the Flow without it.
- **The store hook** only fences (`UPDATE`) and deletes (`FINAL`), under the token of an acquisition: a first write
  (version 0), i.e. of a Flow that wasn't submitted and acquired, is refused before it writes anything.
- **Requested pick-ups.** `requestPickUp()` sets a flag, and has the executor's timer start a round unless one runs. A
  round takes the flag before it reads anything, and looks at it again once it has ended, after it let the next one
  start. So a request is always followed by a round that began after it, at most one more however many there were, and
  no round follows without a request. One that comes to a full executor, or one without a node, is dropped: a later
  poll does it.
- **Pick-up** reads candidates in a total order, by due time (none first), then `flow_key`. It reads them a page at
  a time (`pickUpPageSize`), each page continuing from where the last one ended (keyset pagination). It goes on
  until its capacity is filled or a page comes back short. Within a page it tries them in random order by default, so that
  executors polling together don't race for the same Flows one by one. Due order then holds between pages, not within
  one: with less capacity than a page, a later Flow of the page may go first. `shufflePickUpPage(false)` tries them
  in due order throughout. Which one contends less depends on the workload: in the one measured, 2,000 Flows due at
  once, due order did. Paging, capacity, acquisition and fencing are the same in both. Candidates it skips don't use
  capacity, so a Flow deferred here can't hide the ones after it. It skips a Flow that is reserved, that couldn't be
  resumed here recently, or that an execution of this process still runs. The acquisition reads the row with
  `MySqlFlowStore.getForUpdate(tx, flowKey)` (added to flower-persistence-mysql), in the pick-up's transaction,
  after `tryLockLeaf` or `createLockedLeaf`, and checks its status and that it has the reserved FlowId. `tryLockLeaf` doesn't look for children: a
  Flow's resource has none until child Flows (H6), whose parents pick-up must then lock with `lockResource`.
- **Acquisition concurrency.** By default pick-up starts an acquisition for every candidate it reserves, without
  waiting for any, up to its capacity. `maxConcurrentAcquisitions(n)` keeps at most `n` outstanding, over all of a
  round's pages, as a sliding window (`AcquisitionWindow`): when one ends, whatever its outcome, the next candidate is
  tried. It never blocks a thread, and doesn't wait for an acquired Flow to run. A candidate is reserved only when
  its turn comes, and the next page is read only once the last is used up. An acquisition that didn't get its Flow
  gives its capacity back within the round; one whose outcome is unknown doesn't, as it may hold it. Without a
  limit, each one tried uses capacity until the next round. A round with a limit stops early if the executor shuts down, or
  its node is lost or replaced, and always ends only after its outstanding acquisitions, so rounds never overlap. The transactions,
  fencing and SQL are the same with and without a limit. With a low limit and a large page, candidates get stale
  before their turn.
- **Refreshing candidates.** `refreshCandidatesAfter(k)`, off by default and only with a limit, ends a page once `k` of
  its candidates were tried, and reads it again from where it started. Those left are in it again, but for the Flows
  taken since. The round remembers the `flow_key`s it tried, and skips them: a Flow whose winner hasn't committed yet
  still looks free. So each Flow is tried at most once a round. A page with none left to try is used up, and the
  cursor moves on after its last row, so Flows skipped here can't hide the ones after them. The SQL is the same.
- **Recovery and release.** One path for every release: `settle(reservation)` releases the reservation's token, if
  any, once, then removes the reservation. A release is retried with the same token, up to `releaseAttempts`, on
  any failure but `OwnershipLostException` or `NoSuchElementException` (nothing to release). After that, the
  reservation is removed, and the sweep picks up what's left.
- **Unresumable Flows** (open question 2): released, reported to `onUnresumable`, and not picked up by this process
  again for `unresumableBackoff` (5 minutes by default). Nothing is quarantined in the database yet. An engine
  refusal because the FlowId is already running here (`FlowAlreadyRunningException`, typed in Flower for this) is
  temporary, not unresumable. An earlier execution, whose ownership is gone (e.g. the sweep released its Flow),
  still runs it, and ends at its next write. The Flow is released without a report or a backoff. Pick-up then
  skips it while this process has an execution of it that hasn't ended, as it counts its live executions per
  FlowId.
- **Capacity** (open question 1): pick-up stops at `maxRunning` reservations. Candidates are
  read ordered by `execute_at`, and tried in random order within a page unless `shufflePickUpPage(false)`.
- **Clustered FlowTypes** must be `@Persistent`: `build()` refuses one without a persistence mapping, as its Flows
  would run without being saved, owned or fenced. A creator refuses one too, and Flows of types it wasn't given.
- **Readiness.** `start()` completes once the node's listener has installed the node and its lock, not on Ephemra's
  `established()`, which completes before the listener is called. It fails if the node fails.
- **Unmanaged starts.** The executor installs `FlowerPersistence` with a factory that throws
  `UnmanagedStartException`: a clustered Flow started with the engine's own `runFlow` fails at its first write,
  before anything is saved.
- **Shutdown drain.** `LIVE` and `UNCERTAIN` reservations are released. `PENDING` ones are left to settle through
  their acquisition's outcome, unless they already hold a token committed after the close. Anything still unsettled
  after `drainTimeout` is left to the node's loss hook. If the node doesn't close within twice `drainTimeout`, or
  its close fails, `shutdown()` fails with `IncompleteShutdownException`. After a timeout the loss hook may still
  be running, so the pool must stay open. The close goes on regardless. Once it completes, Ephemra's engine is
  stopped, and a later `shutdown()` call completes successfully: each call applies its own timeout to the actual
  completion. A shutdown before the node is established fails the pending `start()`, and the executor can't be
  started afterwards.

## Open questions

1. **Routing and capacity:** which FlowTypes an executor picks up (the `IN (...)` above is its registered
   FlowTypes for now), how many Flows it runs at once, and in what order.
2. **Flows that can't be resumed anywhere** (`FlowResumeException`): quarantine them (a status, or a column), so
   pick-up doesn't retry them forever?
3. **Child Flows (H6):** `parent_flow_key` and F-Locker parenthood are reserved for it; final writes of parents
   with live children need a rule. Pick-up creates a Flow's resource without parents (`createLockedLeaf`), and
   locks it with `tryLockLeaf`, which assumes it has no children and doesn't check: a Flow that can have them must be
   locked with `lockResource` instead, before any resource is created with parents.
