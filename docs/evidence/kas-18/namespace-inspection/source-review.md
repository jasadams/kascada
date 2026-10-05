# Independent namespace scanner source review

Verdict: no remaining source blocker found for the read-only namespace primitive
at the frozen source below. This is a prerequisite slice review, not completion
of KAS18, exact Preparing resume, recovery, full engine resource fit or L2
Arcstream compatibility.

Reviewed production sources:

- `src/io/inventory.rs`: `6cd8dc29da6dd9bfdb7ac3aa82c84b363acab7f22167678ca813f7b74e89529f`.
- `src/io.rs`: `0e7b46d39a59e16644604e624d90d5e6504507373fe4992fd98bcbfebbc2922a`.
- `docs/design/manifest-namespace-inspection.md`: `712bf2fef66b067d25b6c5a94a2a2b6b2ebc637be32151afeaff9783639a8619`.
- `docs/evidence/kas-18/namespace-inspection/io.md`: `589b86404a0ced320078f908f6331073e5ba732807753a56babe662e67308cc0`.

The review read the implementation, design, actual test fixtures and adjacent
qualification logs. It did not independently rerun the full suites. The retained
logs report 87 IO tests and 15 preparation tests passing on each GNU backend,
including the 16 namespace tests; Clippy completed successfully and the formatting
log is empty. These results agree with the scope in [IO evidence](io.md).

## Custody and bounded retirement

The independent custodian is accepted before the manifest initializer can yield
with any guard references. `Preparing` marks terminal and wakes that custodian on
abandonment, completion admission refusal or the fallible inner-worker alias
claim. Remaining guards and slots retire in groups of at most eight. `PaidGuards`
keeps the reference-vector capacity and its credit together; `Names` and
`Physical` likewise dispose their backing before its credit. No credit is refunded
merely because a retained vector's length reaches zero.

Every successful nonterminal helper consumes exactly eight entries. The saved
getdents offset carries unread bytes into the next helper. The bounded name count,
two distinct dot entries and monotonic per-name mask make the preclaimed
`ceil((N+2)/8)+1` slots sufficient; unknown, repeated and overbound entries fail.
The last EOF probe is included. Binary lookup and fixed scratch preserve the
declared per-turn bound without building a second namespace parser.

Only one helper is active for this scan. Guard retirement updates an O(1) count
and wakes outside the mutex. The helper's Box is deallocated at the unbox call
boundary before body execution; caught body unwind disposes owned fields before
guard retirement and resumes the original helper panic afterward. A panic after
publishing a result marks the slot failed before retirement, so a retained Open
result cannot become successful public output. The custodian installs that actual
descriptor into the precharged core before dropping the cursor handle.

The cursor and the transient root-verification descriptor have separate FD
reservations. Original directory, root/name backing, helper-box credit and Job/lane
custody remain live through actual scanner-helper retirement. The cursor's actual
close then uses the existing sole FileCore/CloseJob path, whose preaccepted task,
root pin, descriptor/shared-allocation/box credits and private terminal waiter
remain independently owned until close finishes. Error or abandoned scan custody
may retire its Job/lane before that delegated close finishes; this does not refund
the close obligation. It does not need a second custodian close observer.
Successful mask completion does await the separately preclaimed exact close
observer, so it cannot report success before actual cursor close.

## Evidence and limits

Actual tests exercise initializer cancellation and Native refusal after exactly
64 guard references, held helper interest drop, worker panic retaining an Open
result, first/later helper body panic, and accepted Foundation Closing under full
Native pressure. Exact baselines are checked after actual tracked joins. The
synthetic duplicate-dirent fixture is correctly labelled as saved-byte input to
the actual shared helper and rooted fstatat, not a kernel emission claim.

The measured 6/645-name admissions (30/110 Native items, 282148/498438 Native bytes,
two FD reservations) include the preclaimed inner-worker alias and compiled task
layouts. They measure scanner admission above the separately funded runtime
baseline; they do not prove that a maximum plan fits beside complete live engine
custody. No quota increase or fit claim follows from this review.

Presence remains a namespace hint. Concurrent namespace/inode mutation is not
excluded, and the mask supplies no content, canonical-state provenance, physical
import, retained checkpoint authority, lifecycle handoff or resume grant. Those
obligations remain explicit in the reconciliation design and KAS18 work.
