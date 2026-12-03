# Results

Measured by `make bench` on 2026-12-03 12:25 UTC.
Machine: 8 CPUs, 16 GiB memory, Linux aarch64 (Docker Compose), Python 3.12.16, PostgreSQL 16.16.

Each scenario runs once with its fix off and once with its fix on. The other switches have the values in the scenario table of the README. A run ends `done`, `stalled` (no task finished for 5 s after the last fault) or `timed out` (60 s).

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

## All measures

### Scenario 1: Two workers run the same task

Switch `FIX_ATOMIC_CLAIM`; 16 workers; `task_ms` 5; 0 old rows; 0 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | done | done |
| Run time | 3.2 s | 1.6 s |
| Overlapping executions | 3583 | 0 |
| Stuck tasks | 0 | 0 |
| Stale completions accepted | 0 | 0 |
| Wrong-order starts | 0 | 0 |
| Wrong values | 0 | 0 |
| Executions per task | 2.15 | 1.00 |
| DAG latency | 3.2 s | 1.6 s |
| Hop latency p50 | 1676.9 ms | 856.0 ms |
| Queries per task | 15.1 | 7.1 |
| Rows read per task | 4,399 | 69 |

### Scenario 2: A crashed worker leaves a task running forever

Switch `FIX_LEASE`; 8 workers; `task_ms` 30; 0 old rows; 8 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | stalled | done |
| Run time | 9.1 s | 5.9 s |
| Overlapping executions | 0 (stalled) | 0 |
| Stuck tasks | 272 (stalled) | 0 |
| Stale completions accepted | 0 (stalled) | 0 |
| Wrong-order starts | 0 (stalled) | 0 |
| Wrong values | 0 (stalled) | 0 |
| Executions per task | 0.46 (stalled) | 1.01 |
| DAG latency | 1.0 s (stalled) | 5.8 s |
| Hop latency p50 | 110.8 ms (stalled) | 108.9 ms |
| Queries per task | 1.4 (stalled) | 6.4 |
| Rows read per task | 261 (stalled) | 1,006 |

### Scenario 3: A paused worker writes a stale result

Switch `FIX_FENCING`; 8 workers; `task_ms` 30; 0 old rows; 5 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | done | done |
| Run time | 4.6 s | 4.2 s |
| Overlapping executions | 3 | 2 |
| Stuck tasks | 0 | 0 |
| Stale completions accepted | 3 | 0 |
| Wrong-order starts | 0 | 0 |
| Wrong values | 0 | 0 |
| Executions per task | 1.01 | 1.00 |
| DAG latency | 4.6 s | 4.1 s |
| Hop latency p50 | 143.6 ms | 170.9 ms |
| Queries per task | 7.9 | 7.8 |
| Rows read per task | 1,329 | 100 |

### Scenario 4: A fan-in task never starts

Switch `FIX_FANIN_COUNTER`; 16 workers; `task_ms` 10; 0 old rows; 0 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | stalled | done |
| Run time | 6.2 s | 1.2 s |
| Overlapping executions | 0 (stalled) | 0 |
| Stuck tasks | 60 (stalled) | 0 |
| Stale completions accepted | 0 (stalled) | 0 |
| Wrong-order starts | 0 (stalled) | 0 |
| Wrong values | 0 (stalled) | 0 |
| Executions per task | 0.94 (stalled) | 1.00 |
| DAG latency | 1.1 s (stalled) | 1.0 s |
| Hop latency p50 | 609.4 ms (stalled) | 540.7 ms |
| Queries per task | 6.4 (stalled) | 7.2 |
| Rows read per task | 67 (stalled) | 45 |

### Scenario 5: The claim and the lease sweep scan the whole table

Switch `FIX_READY_INDEX`; 4 workers; `task_ms` 5; 2,000,000 old rows; 0 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | done | done |
| Run time | 14.1 s | 0.8 s |
| Overlapping executions | 0 | 0 |
| Stuck tasks | 0 | 0 |
| Stale completions accepted | 0 | 0 |
| Wrong-order starts | 0 | 0 |
| Wrong values | 0 | 0 |
| Executions per task | 1.00 | 1.00 |
| DAG latency | 14.1 s | 0.7 s |
| Hop latency p50 | 105.9 ms | 0.5 ms |
| Queries per task | 10.0 | 11.3 |
| Rows read per task | 4,760,558 | 53 |
