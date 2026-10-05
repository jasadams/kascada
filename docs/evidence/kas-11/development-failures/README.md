# Retained developing-fixture failures

These GNU debug runs used intermediate, unqualified example source. They are
not acceptance measurements. Every run used polling, the 768MiB resource profile,
`--diagnostic --idle-seconds 1 --load-seconds 3 --cycles 3`; the scratch directories
and matching JSONL/stderr files were named `/tmp/kas11-smoke-poll-N`.
Intermediate source/binary hashes were not recorded, so these are diagnostic
records rather than a reproducible pinned qualification pair.

- **1–2:** four-frame ordering fixture ended before a complete reply was read.
  Run 2 records the actual owner error `connection ledger: Reservation(Exhausted)`.
  The original build incorrectly promoted a ledger admission refusal to a node
  error. Original logs do not identify which backing budget or ordinal-slot
  check refused; it would be guessing to label this specifically byte, global
  request, or per-connection item pressure. The current fixture captures bounded
  budget snapshots and ledger inflight on any typed Exhausted refusal, closes
  only that session, and preserves already accepted routing leaves through
  terminal completion. Impossible/schema/state errors still fail the node.
  Ordering now exercises two frames; the existing independent replies contract
  separately tests all four configured request slots. Pressure still exercises
  four frames with the unchanged four-slot connection limit.
- **3:** the fixture producer sent two ordering frames while its server still
  expected four after an incomplete source edit. The owner records an actual
  framing Deadline; the producer could not fill its response buffer. Both sides
  now agree on the two-frame ordering case. This was a fixture mismatch.
- **4:** all owners/helpers joined and every named pool/count reconciled to zero,
  but the required cancellation case completed only one of its two physical
  scratch writes. The result records 377 CPU admission refusals and reports
  `pass:false`; it was not relabelled a passing run. The fixture needed to reap
  finished local tracked tasks before CPU admission and separate diagnostics
  by bounded physical-job/request quiescence, rather than starting the next
  pressure case after an arbitrary wall-clock sleep. The current case still
  requires two successful cancelled-leaf scratch completions and all accepted
  leaves terminal; no counter gate was weakened.

Later diagnostics and qualified fixtures are separate. The fixture's fixed-slot
oracle observes successfully **written** bytes even if their subsequent sync
fails; these arrays are not a durable-commit or acknowledged-log frontier.

## First full-duration cancellation diagnostic

The first 603-second polling/768MiB fixture (original evidence location
`docs/evidence/kas-11/polling-768`) joined every owner and refunded all credits,
but reported `cancelled_completed:1`, so its fixture checks failed. Its result
reports 591 CPU refusals and 607 failed logical operations. Those aggregate
counts do **not** identify the error of the particular cancelled leaf: this
version did not preserve per-target leaf failure codes. An exact cause cannot
be recovered from that evidence.

The diagnostic allowed both cancellation leaves to start their CPU submission
at the same time. The production adapter deliberately refuses rather than
waiting on contention of its shared submission mutex, even when its job quotas
have room. External quiescence alone cannot guarantee that two concurrent
submissions both succeed. The revised fixture keeps both routing leaves
accepted and cancels their request interest, then lets owner one start its
CPU/file stages only after owner zero reaches terminal. This is fixed diagnostic
sequencing, without resubmitting an accepted or refused operation. The usual
load and pressure cases remain concurrent. The ordinary cancellation target
now records both owner error codes in a bounded `cancellation_probe` event and
requires both codes zero as well as the unchanged two-success gate. Final
shutdown is a separate logical-work drain case; admission can close before its
later CPU stage, and it does not promise successful scratch writes.

The first four full-duration trials also hit an independent collector output
bug in cgroup-limit serialization. These trials are retained as failed or
diagnostic evidence, not repaired into acceptance measurements.
