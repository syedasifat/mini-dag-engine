# mini-dag-engine

A small DAG engine on PostgreSQL. It has five multi-worker problems, one switch for each fix, and a runner that measures each fix under worker crashes and pauses.

PostgreSQL is the only state store. The code is plain SQL through asyncpg, so each statement in this README is the statement that runs.
The engine gives at-least-once execution of idempotent tasks. It does not give exactly-once execution, and the repository does not claim it.
Each task computes its value from its inputs only: the weight of the task plus the sum of the values of its parents. So a task that runs again writes the same value, and the audit knows the correct value of every task.

The full write-up is in [CASE_STUDY.md](CASE_STUDY.md). The raw numbers are in [RESULTS.md](RESULTS.md).

## Results

The runner writes this table. Nobody types the numbers by hand. Each scenario runs once with its fix off and once with its fix on. The other four fixes have the values in the scenario table below.
The numbers change a little from run to run. The large effects do not.
`(stalled)` means no task finished for 5 s after the last fault. The run stops there, and the stuck tasks never finish.

- Scenario 3 keeps the wrong-values row at 0 in both columns on purpose. The tasks are idempotent, so a stale completion writes the same value. The harm of a stale completion is the extra side effect inside the task, and a possible early start of a child.
- Scenario 5 credits the gain to the partial indexes. In a chain, the worker that finishes a task claims the next task at once, so no worker waits for a wake-up. The `LISTEN`/`NOTIFY` wake-up is proven by `test_idle_worker_wakes_on_new_task`, not by this scenario.
- The rows-read measure of scenario 5 counts the rows the claim and the lease sweep scan. Both scan the whole table without the indexes.

<!-- results:start -->
| # | Problem | Switch | Measure | Fix off | Fix on |
|---|---|---|---|---|---|
| 1 | Two workers run the same task | `FIX_ATOMIC_CLAIM` | Overlapping executions | 3583 | 0 |
| 1 | Two workers run the same task | `FIX_ATOMIC_CLAIM` | Executions per task | 2.15 | 1.00 |
| 1 | Two workers run the same task | `FIX_ATOMIC_CLAIM` | DAG latency | 3.2 s | 1.6 s |
| 2 | A crashed worker leaves a task running forever | `FIX_LEASE` | Stuck tasks | 272 (stalled) | 0 |
| 2 | A crashed worker leaves a task running forever | `FIX_LEASE` | Executions per task | 0.46 (stalled) | 1.01 |
| 3 | A paused worker writes a stale result | `FIX_FENCING` | Stale completions accepted | 3 | 0 |
| 3 | A paused worker writes a stale result | `FIX_FENCING` | Overlapping executions | 3 | 2 |
| 3 | A paused worker writes a stale result | `FIX_FENCING` | Wrong values | 0 | 0 |
| 4 | A fan-in task never starts | `FIX_FANIN_COUNTER` | Stuck tasks | 60 (stalled) | 0 |
| 4 | A fan-in task never starts | `FIX_FANIN_COUNTER` | Executions per task | 0.94 (stalled) | 1.00 |
| 5 | The claim and the lease sweep scan the whole table | `FIX_READY_INDEX` | DAG latency | 14.1 s | 0.7 s |
| 5 | The claim and the lease sweep scan the whole table | `FIX_READY_INDEX` | Hop latency p50 | 105.9 ms | 0.5 ms |
| 5 | The claim and the lease sweep scan the whole table | `FIX_READY_INDEX` | Rows read per task | 4,760,558 | 53 |
| 5 | The claim and the lease sweep scan the whole table | `FIX_READY_INDEX` | Queries per task | 10.0 | 11.3 |
<!-- results:end -->

## Quick start

You need Docker (Compose), `make`, and [uv](https://docs.astral.sh/uv/).

```
make up       # start PostgreSQL 16 on host port 60432
make bench    # run all scenarios, rewrite RESULTS.md and the table above (about 90 s)
make test     # run the tests against the same PostgreSQL
make lint     # ruff check and ruff format --check
```

`make bench` runs the runner and the worker processes in a Compose service (`bench`). They reach PostgreSQL by its service name. Heavy load through a port forward from the host can break the forward, and this setup avoids it.
Tests run from the host against port 60432.

## The switches

Each fix has an environment variable. The value `1` turns on the fix. The default is `0` (unsafe).

| Switch | Fix |
|---|---|
| `FIX_ATOMIC_CLAIM` | Claim a task with one `UPDATE ... SKIP LOCKED` statement |
| `FIX_LEASE` | A claim sets a lease; a heartbeat extends it; every worker sweeps expired leases |
| `FIX_FENCING` | A claim increments a fence; the heartbeat and the completion check the fence |
| `FIX_FANIN_COUNTER` | The done transition and the child counter decrements commit in one transaction |
| `FIX_READY_INDEX` | Partial indexes on the ready and running tasks, and `LISTEN`/`NOTIFY` to wake idle workers |

The lease needs the fence to be safe. The fence does nothing without the lease, because no other worker can take the task.
Scenario 3 measures a lease without fencing.

## The scenarios

Settings for all runs: `lease_ms=1000`, `heartbeat_ms=250`, `poll_ms=500`, `fallback_poll_ms=2000`, random seed 42 for the DAG weights and the parent choice.
An idle worker with `FIX_LEASE` on wakes at least every `lease_ms / 2`, so the real fallback in the bench is `min(fallback_poll_ms, lease_ms / 2)` = 0.5 s.
Each scenario turns its own switch off and then on. It always turns the other four switches on.

| # | DAG | Tasks | Workers | `task_ms` | Old-run rows | Faults |
|---|---|---|---|---|---|---|
| 1 | Wide: 1 root, 2,000 parallel tasks, 1 sink | 2,002 | 16 | 5 | 0 | None |
| 2 | Layered: 10 layers of 50, each task has 3 parents in the layer above | 500 | 8 | 30 | 0 | `SIGKILL` of a worker with a running task every 0.5 s from 0.5 s to 4 s |
| 3 | Layered, as scenario 2 | 500 | 8 | 30 | 0 | `SIGSTOP` for 2.5 s at 0.3, 0.7, 1.1, 1.5 and 1.9 s |
| 4 | Fan-in: 60 joins, each with 16 root parents | 1,020 | 16 | 10 | 0 | None |
| 5 | Chain of 100 tasks | 100 | 4 | 5 | 2,000,000 `done` rows | None |

A killed worker is replaced at once. The runner picks the victim at random (seed 7) from the workers that own a running task. When no live worker owns one, it picks any live worker that is not paused.
A run ends when every task is `done`, when no task finishes for 5 s after the last fault (`stalled`), or at 60 s (`timed out`).
Then the runner stops the workers with `SIGTERM` and audits the tables.

## The five statements

Claim (problem 1, with the lease of problem 2 added):

```sql
UPDATE tasks SET state = 'running', owner = $1, fence = fence + 1,
       attempts = attempts + 1, started_at = clock_timestamp(),
       lease_until = clock_timestamp() + $2 * interval '1 millisecond'
WHERE (run_id, task_id) = (
    SELECT run_id, task_id FROM tasks WHERE state = 'ready'
    ORDER BY ready_at, task_id LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING run_id, task_id, fence
```

Heartbeat (problems 2 and 3). The `fence` check stops a stale worker from keeping a lease:

```sql
UPDATE tasks SET lease_until = clock_timestamp() + $3 * interval '1 millisecond'
WHERE run_id = $1 AND task_id = $2 AND state = 'running' AND fence = $4
```

Fenced completion (problem 3). An old fence changes no row, so the worker decrements no child:

```sql
UPDATE tasks SET state = 'done', value = $3, finished_at = clock_timestamp()
WHERE run_id = $1 AND task_id = $2 AND state = 'running' AND fence = $4
RETURNING finished_at
```

Counter decrement (problem 4). It runs in the same transaction as the statement above:

```sql
UPDATE tasks c SET remaining_parents = c.remaining_parents - 1,
       state = CASE WHEN c.remaining_parents = 1 THEN 'ready' ELSE c.state END,
       ready_at = CASE WHEN c.remaining_parents = 1 THEN clock_timestamp() ELSE c.ready_at END
FROM edges e
WHERE e.run_id = $1 AND e.parent = $2 AND c.run_id = e.run_id AND c.task_id = e.child
RETURNING c.state
```

Wake-up (problem 5), in the transaction that makes a task ready. Idle workers run `LISTEN task_ready`:

```sql
SELECT pg_notify('task_ready', '')
```

The index for problem 5:

```sql
CREATE INDEX tasks_ready_idx ON tasks (ready_at) WHERE state = 'ready';
CREATE INDEX tasks_lease_idx ON tasks (lease_until) WHERE state = 'running';
```

## What each fix does not do

- **The lease** stops stuck tasks. It does not stop a paused worker from running the task again. After the lease expires, a second worker runs the task while the paused worker still runs it. Scenario 3 shows overlapping executions in both rows.
- **The fence** stops a stale write to the tables. It does not stop the stale side effect inside the task, such as a call to another system. A task must be idempotent.
- **LISTEN/NOTIFY** is a wake-up hint. It is not a durable queue. A worker that misses a notification finds the task at the next fallback poll. The table stays the source of truth.
- **The atomic claim** does not stop a second execution after a crash or a lost lease. It stops two workers from claiming the same ready row at the same time.
- **The counter** does not make a task run once. It makes the child start once all parents are `done`.

Retry with backoff, task failure states, batch claims, and PostgreSQL failover are not part of this repository.

## Layout

- `minidag/`: settings, schema, DAG shapes, scheduler (submit, sweep, completion), worker, audit.
- `bench/`: scenarios, runner, report writer.
- `tests/`: tests against a real PostgreSQL. Races use an `asyncio.Barrier` in a hook. Crashes use a `crash_at` hook.

MIT license.
