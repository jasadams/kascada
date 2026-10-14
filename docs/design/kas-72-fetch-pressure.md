# KAS-72 — owner control admission and Fetch pressure

Base and instructions: [plan](../evidence/kas-72/plan.md). Completed KAS-57/58 own canonical committed reads and Fetch11. KAS-71 separately owns Metadata9.

## Diagnosed boundary

The real four-session Java fixture reproduces Fetch89 at offset6/partition1 on both backends. Test-only diagnostics identify concurrent single-cell owner control calls, including an active execution and a completed response not yet consumed. No canonical read busy/source retirement diagnostic occurred in this inventory. Current discovery also collapses the same control-cell contention into unavailable leader, accounting for observed reconnect listener assertions. Correlation-scoped Fetch diagnostics directly identify control_slot_busy at partition1/offset6 and partition0/offset6; no canonical read pressure was reported.

## Correction, approved by independent bounded architecture analysis

Keep exactly one admitted command and terminal in the existing owner control cell. Park preadmission callers eventfully within already-funded request/task custody, with a prepaid finite FIFO waiter metadata table sized to the existing configured request-count limit minus the one admitted cell. No parked command enters owner state or storage until the cell is free. This changes admission sequencing, not capacities, errors, HW or source retirement. No timer retry, alternate read path or new spawned task.

The Slot owns the waiter table representation and allocation lease before use; caller task owns its request and cancellation guard. At most configured requests minus one can park, and table exhaustion refuses explicitly before admission. One waiter record holds only ordering identity and waker. The owner remains sole partition authority; the queue is cross-shard control metadata, never partition state. Future remote dispatch retains the same one-command admission/terminal boundary.

FIFO entry is acquired once. A released cell wakes the earliest live waiter. Guard Drop before admission removes its own waiter and wakes the next eligible caller; Drop after admission retains the existing abandoned tombstone until actual owner completion. A response stays charged/active until its original caller consumes it. Closing wakes all parked callers and refuses new admission; no waiter can overwrite an outstanding cell. Actual physical read/source/transport obligations keep their original canonical owners.

Rejected alternatives: translating89 into another Kafka error would lie about the cause; empty success would conceal refusal; larger mailbox/configured capacities merely mask races; retry sleeps have no causal wake and weaken overload behavior; shared partition state or direct storage bypass violates ownership.

## Required evidence

A deterministic unit fixture must hold an actual admitted cell, park FIFO competitors without any owner command, cancel a middle waiter, complete and consume the first response, admit only the head, hold an abandoned accepted command to actual completion, refuse exact table exhaustion and stop all parked callers on close. Final Foundation drain verifies every memory/count pool exactly zero. Existing real wire errors, late-batch failure budget refund, captured HW, delayed commit, min-byte waits, reconnect, nonreading/slow readers and exact joined retirement remain required on Native/Polling. Real pinned Java must record all four exact read sessions and acknowledge known missing Metadata9/OFL independently.

Implementation scans only the fixed configured waiter table; it never grows. Each guard stores index plus monotonically assigned ordering identity, checked before registration; sequence overflow refuses without insertion. The head stays registered until same-lock claim, preventing barging. Head wake and waker installation share the same lock, and wakes happen after lock release. Existing owner serve alternation between data/control is unchanged. Deterministic tests cover these races and exact allocation-refund failure. Real eight-connection/four-request large Fetch bursts compete with a same-owner write and independently exercise a cold owner write/read, retaining complete wire success/HW/native payload checks and exact final zero retirement.
