# mini-dag-engine

<!-- results:start -->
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
<!-- results:end -->
