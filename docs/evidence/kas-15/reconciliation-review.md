# KAS-15 serial reconciliation review

Independent source review of `src/io/reconciliation.rs` at SHA256
`a57d16f4c594f35fd4b45e7e3647b20beddacdb0b8b6afb55a7f58ce760feea0`,
the opaque FileNeverAttemptedWitness boundary, and the canonical preparer's
combined-plan integration. This is a scoped prerequisite review, not KAS-15
completion, production catalog authority or producer durability evidence.

The fixed serial program admits every name, file identity, descriptor pin,
ancestor slot, root pin, helper representation, output control, capacity waiter
and synchronization allowance before execution. There are at most eight no-CREATE
ancestor opens, three existing-file actions and three exact orphan actions. Its
single Job/SyncJob coexists with the publication bundle's single allowance. No
per-action admission or helper allocation follows the first namespace mutation.

Ancestor traversal synchronizes both child and parent even for existing paths,
and compares the actual final traversed directory's device/inode with the
supplied destination before processing files. Each existing file verifies the
held descriptor against the exact NOFOLLOW name, regular kind and single-link
condition, then synchronizes file and directory before producing a bound
publication witness. Each orphan verifies the same physical facts, attempts
unlink, and synchronizes the directory before producing a namespace retirement.
These primitives require canonical filesystem ownership/exclusion; they do not
make the preceding name check and unlink an atomic defense against external
namespace writers.

Helper-local ancestor descriptors close before helper completion. The accepted
owner task retains parent/destination handles and independent file descriptor
references through completion, including dropped reply interest and Closing.
Failures preserve the completed witness prefix and report the first failed action.
The cumulative uncertainty flag becomes true before the first unlink attempt and
remains true for later failures. An unlink followed by failed directory fsync
cannot issue a retirement witness. Exceptional helper failure reports an unknown
mutation outcome, without manufacturing a completed prefix.

FileNeverAttemptedWitness has private fields, cannot be cloned, and is minted only
when a terminal bundle stops before executing that exact unopened file plan.
It binds the original preclaimed FileIdentity. A wrong ledger retains both ledger
and witness unchanged; a match retires unused claims once. It is not removal
proof for an existing physical file.

Canonical integration now preclaims inventory/content classification, publication
bundle, serial reconciliation, exact disk bindings and orphan close observers
before mutation. Existing physical objects retain their accounting before
reconciliation. Missing-file BoundPending reservations remain reversible until
the bundle can execute; terminal unstarted bundle witnesses refund exact unused
objects. Existing/orphan witness processing does not introduce fresh admission.
The partition fences on failure; success verifies authority again before
returning the nonserving prepared result.

Four targeted GNU tests were independently rerun and passed: saturated descriptor
and two-sync-plan success, cancelled reconciliation interest with actual close,
exact unused-plan refund with mismatched-witness refusal, and wrong physical
destination plus a real partially completed orphan prefix. The last regression
preserves the first exact witness, reports Orphan(1)/ENOENT with cumulative
uncertainty, and independently reads unchanged later and foreign files. No source
blocker was found in these primitive boundaries.

Whole-project qualification remains outstanding. The IO agent reported two
failures in a larger unit run caused by Compio's transient never-dispatched helper
ResourceBusy response; isolated successful tests do not resolve that driver/admission
problem. Typed handling and the coordinator's final constrained matrices must
qualify any correction. Unresolved orphan accounting/handles on engine failure
must either remain available to canonical same-process reconciliation or have an
explicit restart-only contract; conservative stranded credits do not prove
same-process recovery. Final engine readback/fault/restart evidence remains a
separate gate. This review proves no Kafka acknowledgement, Arcstream replacement,
distributed fencing or physical power-loss durability.

## Typed pre-dispatch retry follow-up

Independently inspected the IO agent's frozen retry implementation:

- io.rs: `9a6bbe56efb39eb843e1b797792d31344f69a7523956acc0f3a79c385e73f949`
- publication.rs: `4ee37eafb49c20e0b4b0a9738e53c62714142cd6a61ccc77c053d0c20a89370f`

Only the direct error source's exact opaque HelperAdmissionRefused type authorizes
retry. Ordinary positioned transfer and sync preclaim their fixed waiter before
launch; publication reuses its already accepted serial waiter. Each opcode resets
the waiter before submitting. A definite refusal returns the original opcode and
buffer slice, leaves the successful prefix/offset unchanged, waits for helper
capacity, and retries that exact remaining range. Closing wakes the waiter with
an error and retains the usual failed-prefix/artifact semantics. Real syscall
errors, ResourceBusy strings/kinds and EINTR remain terminal. Successful short
transfers still advance the prefix through the same authoritative loop.

No new admission, parallel append path, buffer copy or acknowledgement boundary is
introduced. Accepted cancellation and physical handle/root retention remain the
existing IO task contracts. GNU's forced polling helper-refusal test and all eight
IO contract tests were independently rerun and passed after the corrected wake
handoff, including held-helper close/drain regressions. No IO retry source blocker
remains. The vendor marker implementation was authored by this reviewer and thus
requires the coordinator's separate independent review; its six new plus five
existing unit tests pass for mandatory real Poll and IoUring driver completions.
The final memory-order refinement and whole-project matrices remain covered by
the coordinator's freeze/qualification gate.
