# Matrix04 recurring response56: read-only checkpoint

No root cause or clean-main exception is established. No retry, production fix,
expectation change or further runtime diagnostic was launched after both driver
inventories closed. Executable5ad4994b/artifactcf4213ec,480 inputs are pinned by
matrix04-results.json. Polling aborts before a complete library inventory; its28
other targets/192 tests pass. Native completes29 targets/842 tests,4 ignored.

## Observed boundary

`bootstrap/produce_tests.rs:678–760` first commits the pinned Java large batch to
partition0, waits until that partition's namespace barrier is entered, submits
its next small batch and verifies no early reply for100ms. While that barrier
remains held, another connection submits the same pinned small Java batch to
partition1 (correlation102,acks1,timeout5000ms). The initiating assertion at744
observes `(partition1,error56,offset-1)` instead of `(1,0,0)`. Stderr now captures
the initiating assertion directly. The subsequent core is cleanup's compio
remote-wake AbortOnPanic during ProduceBroker Drop shutdown, as in matrix01;
that secondary abort does not explain the earlier response56.

The hold fixture matches exact root device/inode, topic55 and partition0
(produce_namespace_fixture at296); it does not intentionally hold partition1.
The serial fixture mutex serializes only these injection fixtures; unrelated
library tests execute concurrently. There is no captured exact resource-refusal
counter, underlying errno or original typed failure for the failing request.
Other tests' resource observations cannot be attributed to this broker.

## Exact production response paths

`bootstrap/owner.rs:135–188` prepares the routed data operation:

- Immediate native validation admission errors pass through storage_error.
  Pressure/Cpu(Pressure) map89; Closed5; Config10; InvalidInput2;
  UnknownProducer59. Identity/Owner/Scope and other Cpu failures map56.
- Validation completion `into_value(&ctx)` failure maps directly56; current
  CpuCompletion::validate checks assignment identity (StaleOwner). A completion
  whose value is not CpuValue::Native also maps56. Native payload errors instead
  map2,10 or43 via native_error, not56.
- Both immediate `handle.submit` error and later ticket rejection pass through
  append_error. Reducer Sequence45/Epoch47/Pressure-or-Busy89, Cpu Pressure89,
  Expired7, Pressure89, NotReady-or-Closed5 are distinct. Ownership delegates to
  storage_error. Io/Offline/Damage/Invalid, other Cpu/Reducer errors map56.
- ProduceTerminal at926 also maps an impossible negative committed base-offset
  conversion to56. Protocol Produce::encode at101 writes the supplied code and
  offset directly; it does not originate or distinguish these failures.

The request's native producer ID is negative, so catalog producer-allocation
checking is skipped on the normal path. This is not evidence that validation,
append admission, CPU execution or native I/O succeeded.

Append admission returns Offline if the mailbox gate is Offline
(append/driver.rs:1158); that error maps56. At3749 the actor breaks on a typed
terminal `result.is_err()` without retaining/logging its error, fences its owner,
sets Gate::Offline and fails accepted replies. Thus an earlier actor failure can
be collapsed to Offline before this request observes it. Immediate normal
Pressure maps89, but a nested IoError::Admission or CPU terminal failure might
still reach a56 branch; the observed code does not prove any particular pool or
syscall failed. No pool growth, retry or mapping change is justified yet.

## Physical and retained artifacts

matrix04-core-provenance.json pins the current binary and a verified streaming
compressed archive on tmpfs, plus original system compressed corePID3874280 and
an exact owned compressed copy. The system original is untouched; no full ELF
was decompressed and no GDB reader remains. Filtered core metadata confirms the
cleanup abort stack; the initiating error is already in raw stderr.

matrix04-candidate-physical.json captures14 exact files and validated state/
segment headers from surviving `/tmp/kascada-bootstrap-3874280-42`. This is the
unique surviving process root with the large1048928-byte partition0 log and a
Preparing successor. It is explicitly a candidate: dev/inode has not been bound
to the failing fixture from core memory. Its partition0 state names sealed old
C1/end1048928 and pending successor generation3/base1; partition1 remains genesis
checkpoint C0 with a320-byte segment. The independent complete-stream oracle
validates its epoch-start-only group at C0/sequence1/end320; no native user batch
is present. These independently parsed
bytes fit the observed held namespace phase but do not identify the failure,
prove syscall ordering, or establish partition1's accepted frontier. The exact
14-file archive is retained on tmpfs and originals were not modified/reopened.

## Smallest next diagnostic proposal, not implemented

Ask affected review to approve one bounded test-only error witness scoped to the
existing fixture's exact root and topic55. Capture phase (validation admission,
completion/value-kind, submit admission, ticket terminal) with original typed
error before owner.rs collapses it to a wire code; capture the actor's original
terminal result before its existing fence/fanout. Include exact partition,
owner/boot/source identity and current pool/count used/limits/refusal counters;
retain underlying errno if present. One terminal record per failing operation
and one actor terminal record suffice. Do not create another log/authority path,
change return codes, quotas, deadlines, scheduling or expected outcomes. Existing
bootstrap/owner.rs is outside current owned paths and requires explicit narrow
approval before any edit. A subsequent bounded campaign must preserve both
inventories and actual head/source pins; it must not retry the unchanged artifact
hoping for a pass. Current evidence is insufficient to propose a runtime fix.
