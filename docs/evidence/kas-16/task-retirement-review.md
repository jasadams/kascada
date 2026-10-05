# KAS-16 independent bounded task retirement review

Read-only review, 2026-10-04. No blocker found in this prerequisite scope. Final
constrained whole-tree qualification remains the coordinator's gate.

| File | SHA-256 |
| --- | --- |
| `src/runtime.rs` | `52d155133bc85b0b459c8f93afedaf938d08b7f06c3dc234629d0c481e55e7a1` |
| `src/runtime/reap_tests.rs` | `8d2eca160e70de52dccabf8b3aa34a53101796f02cbfb5afa2797b62fc65a1aa` |
| `src/storage/append/driver.rs` | `234f5e0c725c4195cc8cbad0f9c72c05749c7e3c93371ef607f317f107a7755e` |

The assignment-validated owner-local maintenance visits at most eight tracked
entries using a persistent cursor. Only finished handles are polled, in place.
A Pending result retains the exact handle and credits; a caught join-poll panic
also retains them and records supervisor failure. Only actual Ready joins permit
swap_remove and credit retirement. Successful joins and supervised errors share
the authoritative awaited drain decoder; joined failures still retire their own
credits and close the supervisor. No task/control identity is inferred from a
cursor index or exposed externally, so slot movement/reuse supplies no ABA proof.
The fixed tracked array remains allocated/funded and no successful maintenance
allocation or ordinary admission is introduced.

The canonical actor performs a separate yield, at most eight retirement visits,
and another yield before Core/event work. This preserves the Core work quantum
and permits accepted Closing work without acquiring new task credit. Idle actors
remain parked in existing event waits; maintenance adds no timer or idle wake.
Unfinished actor/helper work stays supervised until actual completion/joins.
The bootstrap qualification prelude similarly uses bounded turns, resolving the
multi-partition fixture's accumulated completed-task pressure without increasing
resource limits or inventing early refunds.

Independent GNU polling and native runs each passed all three real Foundation
retirement tests: finished-credit retention/exact post-join refund, running-prefix
fair progress/eight-visit limit, actual Closing maintenance, and supervised task
failure. Full runtime_contract passed 12/12. Full append passed 19/19 on each GNU
backend, including the two-owner same-root/same-adapter FIFO integration and
actual actor cancellation/failure/Closing regressions. The opt-in ENOSPC entry
in these ordinary runs was NOT EXECUTED; these counts do not establish actual
filesystem exhaustion. Actual process crash qualification remains separately
scoped; none of this grants Kafka Serving/recovery or power-loss guarantees.
