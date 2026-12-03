# Results

Measured by `make bench` on 2026-12-03 12:08 UTC.
Machine: 8 CPUs, 16 GiB memory, Linux aarch64 (Docker Compose), Python 3.12.16, PostgreSQL 16.16.

Each scenario runs once with its fix off and once with its fix on. The other switches have the values in the scenario table of the README. A run ends `done`, `stalled` (no task finished for 5 s after the last fault) or `timed out` (60 s).

| # | Problem | Switch | Measure | Fix off | Fix on |
|---|---|---|---|---|---|
| 1 | Two workers run the same task | `FIX_ATOMIC_CLAIM` | Overlapping executions | 3307 | 0 |
| 1 | Two workers run the same task | `FIX_ATOMIC_CLAIM` | Executions per task | 2.05 | 1.00 |
| 1 | Two workers run the same task | `FIX_ATOMIC_CLAIM` | DAG latency | 2.6 s | 1.8 s |
| 2 | A crashed worker leaves a task running forever | `FIX_LEASE` | Stuck tasks | 235 (stalled) | 0 |
| 2 | A crashed worker leaves a task running forever | `FIX_LEASE` | Executions per task | 0.53 (stalled) | 1.01 |
| 2 | A crashed worker leaves a task running forever | `FIX_LEASE` | DAG latency | 1.2 s (stalled) | 5.3 s |
| 3 | A paused worker writes a stale result | `FIX_FENCING` | Stale completions accepted | 3 | 0 |
| 3 | A paused worker writes a stale result | `FIX_FENCING` | Overlapping executions | 4 | 3 |
| 3 | A paused worker writes a stale result | `FIX_FENCING` | Wrong values | 0 | 0 |
| 4 | A fan-in task never starts | `FIX_FANIN_COUNTER` | Stuck tasks | 60 (stalled) | 0 |
| 4 | A fan-in task never starts | `FIX_FANIN_COUNTER` | Wrong-order starts | 0 (stalled) | 0 |
| 5 | The claim scans the whole table | `FIX_READY_INDEX` | DAG latency | 13.9 s | 0.8 s |
| 5 | The claim scans the whole table | `FIX_READY_INDEX` | Hop latency p50 | 109.4 ms | 0.7 ms |
| 5 | The claim scans the whole table | `FIX_READY_INDEX` | Rows read per task | 4,760,408 | 32 |
| 5 | The claim scans the whole table | `FIX_READY_INDEX` | Queries per task | 9.0 | 10.3 |

## All measures

### Scenario 1: Two workers run the same task

Switch `FIX_ATOMIC_CLAIM`; 16 workers; `task_ms` 5; 0 old rows; 0 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | done | done |
| Run time | 2.8 s | 1.8 s |
| Overlapping executions | 3307 | 0 |
| Stuck tasks | 0 | 0 |
| Stale completions accepted | 0 | 0 |
| Wrong-order starts | 0 | 0 |
| Wrong values | 0 | 0 |
| Executions per task | 2.05 | 1.00 |
| DAG latency | 2.6 s | 1.8 s |
| Hop latency p50 | 1640.3 ms | 692.8 ms |
| Queries per task | 13.5 | 6.1 |
| Rows read per task | 2,680 | 49 |

### Scenario 2: A crashed worker leaves a task running forever

Switch `FIX_LEASE`; 8 workers; `task_ms` 30; 0 old rows; 8 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | stalled | done |
| Run time | 9.1 s | 5.4 s |
| Overlapping executions | 0 (stalled) | 0 |
| Stuck tasks | 235 (stalled) | 0 |
| Stale completions accepted | 0 (stalled) | 0 |
| Wrong-order starts | 0 (stalled) | 0 |
| Wrong values | 0 (stalled) | 0 |
| Executions per task | 0.53 (stalled) | 1.01 |
| DAG latency | 1.2 s (stalled) | 5.3 s |
| Hop latency p50 | 115.7 ms (stalled) | 111.0 ms |
| Queries per task | 1.4 (stalled) | 4.6 |
| Rows read per task | 63 (stalled) | 57 |

### Scenario 3: A paused worker writes a stale result

Switch `FIX_FENCING`; 8 workers; `task_ms` 30; 0 old rows; 5 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | done | done |
| Run time | 4.6 s | 4.4 s |
| Overlapping executions | 4 | 3 |
| Stuck tasks | 0 | 0 |
| Stale completions accepted | 3 | 0 |
| Wrong-order starts | 0 | 0 |
| Wrong values | 0 | 0 |
| Executions per task | 1.01 | 1.01 |
| DAG latency | 4.6 s | 4.3 s |
| Hop latency p50 | 156.7 ms | 134.6 ms |
| Queries per task | 6.9 | 6.8 |
| Rows read per task | 58 | 53 |

### Scenario 4: A fan-in task never starts

Switch `FIX_FANIN_COUNTER`; 16 workers; `task_ms` 10; 0 old rows; 0 faults.

| Measure | Fix off | Fix on |
|---|---|---|
| Run end | stalled | done |
| Run time | 6.0 s | 1.2 s |
| Overlapping executions | 0 (stalled) | 0 |
| Stuck tasks | 60 (stalled) | 0 |
| Stale completions accepted | 0 (stalled) | 0 |
| Wrong-order starts | 0 (stalled) | 0 |
| Wrong values | 0 (stalled) | 0 |
| Executions per task | 0.94 (stalled) | 1.00 |
| DAG latency | 0.9 s (stalled) | 1.0 s |
| Hop latency p50 | 430.0 ms (stalled) | 562.3 ms |
| Queries per task | 6.4 (stalled) | 6.2 |
| Rows read per task | 66 (stalled) | 44 |

### Scenario 5: The claim scans the whole table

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
| DAG latency | 13.9 s | 0.8 s |
| Hop latency p50 | 109.4 ms | 0.7 ms |
| Queries per task | 9.0 | 10.3 |
| Rows read per task | 4,760,408 | 32 |
