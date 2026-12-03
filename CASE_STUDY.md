# Case study: five problems in a DAG engine on PostgreSQL

A DAG engine runs tasks in dependency order on many workers. This engine keeps all state in PostgreSQL.
It has five problems that appear only when many workers race, crash, or pause. Each problem has a fix and a switch.
The runner measures each fix with the fix off and on, on the same DAGs and the same machine.

The numbers in this document come from [RESULTS.md](RESULTS.md). They change a little from run to run. The large effects do not.

## Contract

The engine gives **at-least-once execution of idempotent tasks**. A task can run again after a crash or after a lost lease.
Each task computes its value from its inputs only: the weight of the task plus the sum of the values of its parents.
So a second run writes the same value, and the audit checks every value against the known correct value.
The engine does not give exactly-once execution, and this document does not claim it.

## The model

- `tasks` has the key `(run_id, task_id)` and the columns `state` (`pending`, `ready`, `running`, `done`), `remaining_parents`, `fence`, `owner`, `lease_until`, `ready_at`.
- `edges` holds `(run_id, parent, child)`.
- `executions` is an audit log. A worker writes one row for each claim on a separate connection.
- Every timestamp comes from `clock_timestamp()` in the database. So the audit compares times from one clock.

A worker loops: claim one ready task, read the parent values, do the work, complete the task, and make the children ready.

## How the measurement works

The runner starts each worker as a separate process (`python -m minidag`). A `SIGKILL` is a real crash. A `SIGSTOP` is a real pause.
The audit reads the tables after the run:

| Measure | Definition |
|---|---|
| Overlapping executions | Pairs of `executions` rows for one task, both with an end time, whose time ranges overlap |
| Stuck tasks | Tasks that are not `done` at the end of the run |
| Stale completions accepted | `accepted` executions whose fence is lower than the final fence of the task |
| Wrong-order starts | Tasks whose first start is earlier than the first accepted completion of a parent |
| Wrong values | `done` tasks whose value is not the expected value |

A result of "0 duplicates" is worth nothing if workers never race for the same row. A result of "0 stuck tasks" is worth nothing if no worker dies.
So the scenarios inject the faults, and the "fix off" rows must show the failure. The runner prints how many faults fired for each run.

## Problem 1: two workers run the same task

**Symptom.** The same task runs on two workers at the same time.

**Cause.** The unsafe claim reads the oldest ready task with a `SELECT`, then claims it with an `UPDATE` that does not check the state. Two workers that read the same row both claim it.

**Detect.** Look for overlapping rows in the execution log:

```sql
SELECT a.task_id, a.worker, b.worker
FROM executions a JOIN executions b
  ON b.run_id = a.run_id AND b.task_id = a.task_id AND b.id > a.id
WHERE a.ended_at IS NOT NULL AND b.ended_at IS NOT NULL
  AND a.started_at < b.ended_at AND b.started_at < a.ended_at;
```

An execution count above 1 is not enough. After a crash, a task runs twice by design. Overlap is the sign of a race.

**Fix.** Claim in one statement. A locked row is skipped, so workers do not wait for each other:

```sql
UPDATE tasks SET state = 'running', owner = $1, fence = fence + 1, ...
WHERE (run_id, task_id) = (
    SELECT run_id, task_id FROM tasks WHERE state = 'ready'
    ORDER BY ready_at, task_id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING run_id, task_id, fence
```

I rejected `SELECT ... FOR UPDATE` without `SKIP LOCKED`, because all workers then queue on the oldest ready row.
I rejected advisory locks, because the lock is not tied to the row and a leaked lock blocks the task.

**Result** (scenario 1: 16 workers, 2,002 tasks). Overlapping executions: **3,583 with the fix off, 0 with the fix on**. Executions for each task: 2.15 off, 1.00 on.

**Test.** Sixteen workers meet at an `asyncio.Barrier` between the `SELECT` and the `UPDATE` and claim one task. With the fix off, 16 workers win. With the fix on, one wins.

## Problem 2: a crashed worker leaves a task running forever

**Symptom.** The run never ends. One task is `running`, and every descendant waits for it.

**Cause.** A claim has no expiry. After `SIGKILL`, nobody finishes the task and nobody gives it back.

**Detect.** Look for `running` tasks with no lease, or with a lease in the past:

```sql
SELECT run_id, task_id, owner, lease_until
FROM tasks
WHERE state = 'running' AND (lease_until IS NULL OR lease_until < clock_timestamp());
```

**Fix.** A claim sets `lease_until`. The worker extends it with a heartbeat every `lease_ms / 4`. Each worker sweeps expired leases back to `ready`, at most every `lease_ms / 2`:

```sql
UPDATE tasks SET state = 'ready', owner = NULL, lease_until = NULL, ready_at = clock_timestamp()
WHERE state = 'running' AND lease_until < clock_timestamp()
```

There is no separate scheduler process. An idle worker also wakes at least every `lease_ms / 2`, so an expired lease does not wait for the longer fallback poll.

**Result** (scenario 2: 8 workers, 500 tasks, one `SIGKILL` every 0.5 s for 4 s). With the fix off, the run ends `stalled` with **272 tasks stuck**. With the fix on, **0 tasks are stuck** and the run ends `done`.
Executions for each task are 1.01 in the "on" row. This is at-least-once execution: the tasks of the dead workers ran again.
The table has no DAG latency for this scenario. The fix off run stalls, so its latency measures nothing.

**Test.** A worker crashes after the claim (`crash_at`). Another worker runs after the lease expires. The task is `running` with the fix off and `done` with the fix on.

## Problem 3: a paused worker writes a stale result

**Symptom.** A worker that was paused (a long garbage collection, a stopped process, a network partition) wakes up and writes a result for a task that another worker already finished.

**Cause.** The lease of the paused worker expired, so another worker ran the task. The paused worker wakes and its completion overwrites the row (last writer wins). It then decrements the children again. A child can start before its other parents are done.

**Detect.** Look for accepted completions with an old fence:

```sql
SELECT e.task_id, e.fence, t.fence AS final_fence
FROM executions e JOIN tasks t USING (run_id, task_id)
WHERE e.outcome = 'accepted' AND e.fence < t.fence;
```

**Fix.** Each claim increments `fence`. The heartbeat and the completion add `AND state = 'running' AND fence = $fence`. An old fence changes no row, and the worker decrements no child:

```sql
UPDATE tasks SET state = 'done', value = $3, finished_at = clock_timestamp()
WHERE run_id = $1 AND task_id = $2 AND state = 'running' AND fence = $4
RETURNING finished_at
```

The lease and the fence are two switches, so the runner can show that a lease alone is not safe.
The fence does nothing without the lease, because no other worker can take the task.

**Result** (scenario 3: 8 workers, 500 tasks, five `SIGSTOP` pauses of 2.5 s). Stale completions accepted: **3 with the fix off, 0 with the fix on**.
Overlapping executions are **3 off and 2 on**. This is the limit of the fix, and the next section says it again.
Wrong values are 0 in both rows. The tasks are idempotent, so a stale completion writes the same value. The harm of a stale completion is the extra side effect inside the task, and a possible early start of a child (the second decrement).

**What the fence does not do.** The fence stops a stale write to the tables. It does not stop the paused worker from running the task again. The overlap is still there, and the stale side effect inside the task still happens.
If the task calls another system, that call must be idempotent, or it must carry the fence and let the other system reject the old value.

**Test.** A "zombie" worker claims a task. The test expires the lease. A live worker runs the task. The zombie then completes. The completion is accepted with the fix off (and the child counter goes to -1). It is rejected with the fix on (and the counter stays 0).
The test runs with and without the fan-in switch. With the fence on, the row of the task and the child counter stay as the live worker left them in both variants.
A second test checks that a heartbeat with an old fence changes no row and makes the worker write `lost_lease`.

## Problem 4: a fan-in task never starts

**Symptom.** A join task has all parents `done`, but it stays `pending`.

**Cause.** The unsafe completion commits `done`, then decrements each child in a separate read-modify-write: it reads `remaining_parents`, then writes the new number. Two parents that finish together read the same number and write the same number. The counter never reaches 0.

**Detect.** Look for a `pending` task whose parents are all `done`:

```sql
SELECT c.task_id
FROM tasks c
WHERE c.state = 'pending'
  AND NOT EXISTS (
    SELECT 1 FROM edges e JOIN tasks p ON p.run_id = e.run_id AND p.task_id = e.parent
    WHERE e.run_id = c.run_id AND e.child = c.task_id AND p.state <> 'done');
```

**Fix.** The done transition and the decrement of all children run in one transaction. The decrement is one statement that does the arithmetic in the database:

```sql
UPDATE tasks c SET remaining_parents = c.remaining_parents - 1,
       state = CASE WHEN c.remaining_parents = 1 THEN 'ready' ELSE c.state END,
       ready_at = CASE WHEN c.remaining_parents = 1 THEN clock_timestamp() ELSE c.ready_at END
FROM edges e
WHERE e.run_id = $1 AND e.parent = $2 AND c.run_id = e.run_id AND c.task_id = e.child
RETURNING c.state
```

I rejected "count the done parents in a query at completion". Under `READ COMMITTED`, two parents that finish together can each miss the other, so the child never starts.
A crash between the two statements rolls both back. The task stays `running`, the counters stay as they were, and the lease gives the task to another worker.

**Result** (scenario 4: 60 joins with 16 parents each, 16 workers). With the fix off, the run ends `stalled` with **60 tasks stuck**: every join. With the fix on, **0 tasks are stuck**.
Executions for each task are 0.94 with the fix off (the joins never ran) and 1.00 with the fix on.

**Test.** Two parents of one join meet at a barrier between the read and the write. With the fix off, the join stays `pending` with `remaining_parents = 1`. With the fix on, it is `ready` with 0.
A second test raises an error between the done transition and the decrement, and checks that nothing changed.
The completion locks the child rows in a fixed order (`ORDER BY task_id FOR UPDATE`) before the decrement, so two completions that share children cannot wait on each other in a cycle.

## Problem 5: the claim scans the whole table

**Symptom.** The claim gets slower as old runs pile up in `tasks`. A ready task waits for the next poll.

**Cause.** The claim filters on `state = 'ready'`, and nothing indexes the state. Each claim reads every row, old runs included. The lease sweep filters on `state = 'running'` and has the same problem.

**Detect.** Read the table statistics and the plan:

```sql
SELECT seq_scan, seq_tup_read, idx_scan, idx_tup_fetch
FROM pg_stat_user_tables WHERE relname = 'tasks';

EXPLAIN SELECT run_id, task_id FROM tasks
WHERE state = 'ready' ORDER BY ready_at, task_id LIMIT 1;
```

A high `seq_tup_read` that grows with each claim, and a `Seq Scan` in the plan, are the signs. A backend flushes its statistics when it goes idle (after a short delay) and when it exits. The runner reads them after all workers exit, and it forces a flush in its own session first.

**Fix.** A partial index holds only the ready rows, so its size follows the number of ready tasks, not the table size. A second partial index covers the lease sweep.

```sql
CREATE INDEX tasks_ready_idx ON tasks (ready_at) WHERE state = 'ready';
CREATE INDEX tasks_lease_idx ON tasks (lease_until) WHERE state = 'running';
```

The same switch adds a wake-up. The transaction that makes a task ready runs `pg_notify('task_ready', '')`. Idle workers `LISTEN` and wake at once. They keep a fallback poll every `fallback_poll_ms`.
PostgreSQL delivers a notification only when the sending transaction commits. So a woken worker always sees the ready row.

**Result** (scenario 5: a chain of 100 tasks, 4 workers, 2,000,000 old `done` rows).

| Measure | Fix off | Fix on |
|---|---|---|
| DAG latency | 14.1 s | 0.7 s |
| Hop latency p50 (ready to claim) | 105.9 ms | 0.5 ms |
| Rows read for each task | 4,760,558 | 53 |

The DAG is about 20 times faster. Each task reads about 90,000 times fewer rows.

This scenario credits the gain to the **partial indexes**, not to the wake-up. In a chain, the worker that finishes a task claims the next task at once, so no worker waits for a notification. The scenario cannot measure `LISTEN`/`NOTIFY`. The test below proves the wake-up.
The rows-read measure counts the rows that the claim and the lease sweep scan; both scan the whole table without the indexes.

**What the notification does not do.** NOTIFY is a wake-up hint, not a durable queue. It wakes every listening worker, so all idle workers race for the row. `SKIP LOCKED` makes that race cheap: the losers skip the locked row and find nothing.
A worker that misses a notification (for example, during a reconnect) finds the task at the next fallback poll. The table stays the source of truth.

**Test.** The planner uses `tasks_ready_idx` for the claim on a table with 20,000 old rows. An idle worker with the fix on claims a new task within 0.2 s, with a poll interval of 2 s. With the fix off, the same worker waits at least 1.5 s. A worker that gets no notification claims the task at the fallback poll.

## What I measured and what I did not

- The audit proves overlap, stale accepted writes, stuck tasks, and wrong values on the runs listed above. It does not prove that no race exists in other runs.
- The scenarios use fixed fault times and a fixed random seed, so a run repeats. The exact counts still change a little, because the worker and the database run on real clocks.
- At-least-once execution is the contract. The audit counts a second run of a task as an overlap only when the two runs overlap in time.
- Scenario 5 uses 2,000,000 old rows. The chain workers claim the next task right after they finish a task, so the hop is one table scan and not a wait for a poll. A smaller table gives a smaller hop.
- The query counter counts the work and heartbeat connections of workers that stop with `SIGTERM`. A killed worker writes no count.

## Next steps (not part of this repository)

- Retry with backoff and task failure states. The tasks here never fail.
- Batch claims. A worker that claims many tasks needs a lease and a fence for each task, and the demo gains nothing from it.
- A separate history table, so `tasks` holds only active runs and the table scan of problem 5 does not grow.
