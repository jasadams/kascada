# Matrix05 native real-Java response89: read-only checkpoint

No cause, clean-main exception, production repair or retry is claimed. Both
inventories are closed. Polling29 targets842 passed/4 ignored; native29 targets
841 passed/1 failed/4 ignored. Both exact natural-roll cases passed first. No
natural-roll56 or root-bound witness output occurred; historical56 stays UNKNOWN.

## Initiating failure and fixture phase

The sole native failure is
`producer_retry_real_java_defaults_lost_replies_checkpoint_roll_sigkill_recovery`.
The FIRST panic is relay::observe at producer_retry_relay.rs224: actual Kafka
Produce response code89, expected0. Its stack identifies connection at320,
which is the initial `lose` loop calling observe(...,true), before fault_ready.
The subsequent producer_retry_tests.rs307 PoisonError occurs while waiting for
fault_ready and is secondary to observe panicking under the relay State mutex;
relay task join's 'relay connection failed' panic is secondary too. No planned
checkpoint/kill/recovery boundary was reached in this failing scenario.

The Recovery scenario creates a real broker CHILD through QualificationBroker
(current executable's exact ignored producer_lifecycle_child_entrypoint), using
the same native driver, two shards/default broker limits and segment_ms1000.
It starts the pinned Kafka3.4 Java producer with unmodified defaults via
RetryProducer.java and the relay's advertised listener. The relay reads five
actual in-flight Java Produce requests before allowing replies. Important:
Recovery then forwards those five backend requests ONE AT A TIME, waiting for
each durable response before forwarding the next. This is not proof that five
requests simultaneously overloaded the broker. Individual requests may contain
both partitions; child background lifecycle/roll/retirement work still runs.

observe validates request API0/version7, actual acks=-1 and request/response
correlation, before asserting each partition error0 (or the explicit epoch47
negative later). In this initial lost-reply phase no response is forwarded to
Java: observe must first prove each successful committed lost range. Thus this
failure does not demonstrate how Java would handle a delivered error89. It also
cannot be counted as five successfully committed lost replies. The failing
partition/correlation, typed error, refusing axis and child authority/root inode
were not printed at the assertion, so remain unknown. The fixture broker and
relay sources are unchanged by this ticket.

## Exact code89 paths and charges

- bootstrap/network.rs540 maps routed NoAdmission::Busy OR Pressure to89. In
  routing.rs486–500, Sender::send returns Busy on queue try_lock contention OR
  full bounded queue, incrementing its mailbox refusal counter. Therefore89
  does not by itself prove byte/count exhaustion.
- routing.rs800–847 also rejects Pressure if partition-authority control alias,
  reserve_partition_task, or retained request-frame alias acquisition fails.
  reserve_partition_task -> runtime.rs451 reserve_work first charges the
  partition budget for exact future/work/terminal bytes, then runtime quota,
  Pool::Native bytes/item and Count::Operations. Invalid runtime admission can
  also return Exhausted at its initial/final gate. Its existing diagnostic
  'Produce source=routing-task' is absent from the complete native output;
  that observes only one subpath, not every routing refusal.
- bootstrap/owner.rs930/935 maps StorageError::Pressure and Cpu(Pressure) to89
  during validation/handle work. CpuAdapter::prepare_core at1669–1701 checks
  local execution quota, Pool::Validation execution/output bytes/items and
  Count::ValidationJobs, then reserves them (and relevant output/control
  backing). Cooperative validation at1847 reserves an actual task; runtime
  task admission can fail Native/Operations/local/partition bounds too.
- bootstrap/owner.rs945–947 maps AppendError::Pressure, Cpu(Pressure), and
  Reducer(Pressure|Busy) to89, both immediate submit and ticket terminal.
  append driver enqueue requires another paid mailbox alias and one of32
  request slots. Canonical reducer/group/native admission has independent
  bounded producer/custody/turn plans; code89 alone selects none of them.

Native malformed-input/size/attributes errors map2/10/43; expiry7 and ordinary
closed/stale routing5 are distinct mappings. None of this establishes which89
path actually ran. A code89 is an actual refusal, not a success or durability
acknowledgment. Counters from unrelated test roots cannot identify its cause.

## Evidence required to distinguish the possibilities

The current natural-roll witness is intentionally bound to the separate
Namespace fixture's actual root/topic55/partition0/1. Recovery's child does not
install that fixture. No record from this child was captured, and no existing
witness scope was broadened. No failure-time matched pool/count/high-water/
refusal/queue snapshot or physical frontier capture exists here.

Legitimate bounded admission backpressure would require identifying the exact
pre-acceptance Busy/Pressure path and its real occupancy/charge/refusal, showing
no speculative acknowledgment or durable mutation for that refusal and eventual
bounded retirement/progress. A leak/stale-admission/regression needs actual owner
phase/authority, accepted-versus-rejected boundary, outstanding/ready-join custody
and recovery/frontier evidence;89 does not disprove it. A fixture assumption is
visible in its unconditional code0 assertion, but this alone is not permission to
relax it: the existing scenario must still prove five successful committed lost
ranges, unchanged real-client behavior, checkpoint/actual SIGKILL/reopen and exact
retry ranges. It is not enough to swallow errors, grow budgets or rerun until
pass. Any further diagnostic or correction needs coordinator/affected review.
