# Independent remaining-publication program design review

Reviewed `docs/design/remaining-publication-program.md` against the current sole
publication session preparer, worker, helper slots and retirement control.
Conditional design clearance for the inactive IO prerequisite; actual source and
failure/funding qualification must follow before canonical storage activation.

Closed Complete3/MissingHeader2/ExistingHeader1 programs are the smallest extension
of the existing executor. Dense local stage indices must map exactly to helper
slots2*i/2*i+1, preserving the custodian's slot/2 binding lookup. Policies must be
closed by role: Complete State/Header/State, MissingHeader Header/State,
ExistingHeader State. Request/poll/candidate/fixture bounds, worker iteration and
preflight recovery must use the private validated stage count. Unused fixed slots
stay empty; their unused never-dispatched guards retire monotonically once before
launch. No guard/receipt reset or fabricated physical completion is needed.

The original actual StatePredecessor belongs to local stage0 for Complete and
ExistingHeader, and local stage1 for MissingHeader. Only Complete preclaims the
real prospective intent-file predecessor for its final local stage2. Recovery
must return the exact original predecessor per program, rather than retaining
the current hardcoded stage0 extraction. The existing three-file facade must
retain its exact refusal type and original buffer ownership through delegation.

All program buffers, descriptors, observers, ancestor/resync and disk obligations
must be funded before mutation. Exact actual worker/custodian frames and maximum
fixed control backing remain charged. Preclaiming all six guards and then
dropping unused ones creates a real transient peak: eventual two/four alias
savings do not prove admission fits the configured profile. No quota increase or
post-intent ordinary admission can hide that peak.

Reuse the same sole execute_file_work, rooted helper/syscall bodies, native loan,
FIFO lane reentry and independently tracked custodian. Error, requester drop,
Closing, worker/helper unwind and actual native/helper retirement obligations
remain identical. One/two-stage requests must not accidentally request an empty
binding or convert a completed shortened worker into a false missing-stage
success. Preserve unknown/fatal mutation outcomes and exact close witnesses.

Required evidence includes real absent-header and already-present-header programs,
exact original-state displacement/close, guarded predecessor conflict, refusal
return ownership, out-of-range calls, drop/worker/helper retirement, accepted
Closing under pressure, both GNU backends and unchanged Complete3 regressions.
These IO tests cannot issue ResumePreparing. Full source/snapshot/origin,
named-current-state/assignment and actual namespace/ancestor resynchronization
must precede a separate linear storage resume issuer. Durable intent/H is not
rewritten or advanced again; no stage0 fact is fabricated. KAS-18 and L2 remain
incomplete until canonical resume integration and its required crash evidence.

## Initial implementation review

Read actual session source
`96dfdb53ac7cd11271f71e1d675eb43ab4e75b9c5e5345c25148fae3fdba27ad`
and publication reexport
`da7a96b540e2d6ac636e2ad295778d3199eb9bab68d5c693660b0e6ae1bcbd78`.
No additional production source blocker was found at this snapshot. Closed Shape
supplies dense count, policy and original-predecessor index; Complete alone
preclaims prospective intent custody. All owner allocation/alias refusal paths
recover the actual original predecessor at its correct index and reconstruct the
same original names/policies/buffers. The public Complete facade preserves its
exact previous refusal type. Candidate and checked fixture APIs refuse absent
slots; request/poll/worker/preflight loops use the closed count. Fixed backing,
actual Owner/worker/custodian sizes and sole executor are preserved. Unused
helpers retire monotonically before launch and cannot produce an Open result;
custodian still waits all six slots plus actual native retirement.

At this initial snapshot, unused2/4 helper references remained charged through
candidate FileCore preclaim. The subsequent correction retires them immediately
after guard preparation, before candidate controls are acquired. Their initial
six-guard peak remains funded and still requires separate peak accounting.

## Shortened-program source and test addendum

Reviewed session source
`71b907fa5071f4269fcd920f889f715960f16fb8788ef05cd07aa5c5e99b63e6`
and independently authored remaining tests
`1be0a86941fc25ac89965f6bb74f08b41a8498e30c73a3c1ba9152a9bd15294a`.
No source or test blocker was found. Early disposal touches only never-dispatched
guards at indices outside the closed active stage count, before semantic or
custodian wakers are installed. Actual active helper retirement is unchanged.

The nine test entries exercise both programs, exact original-state displacement
and close, out-of-range refusal, original buffer pointer/predecessor return under
pressure, role refusal, real mutation prefixes with injected directory-sync
failure, no-replace header conflict, lost interest with an actual held helper,
actual Open helper-body panic, worker panic while the Open helper is held, and
preaccepted Closing at full Native capacity. The panic cases independently
preaccept following IO and check FIFO exclusion, unchanged original state,
actual helper release, supervisor failure and final zero memory/counts.

The reported retained Native preclaim deltas are 272436 bytes/26 items for one
stage and 404748 bytes/41 items for two stages. These measurements explicitly
exclude already-owned original buffers/predecessor and the transient six-guard
preparation peak; they do not establish whole recovery fit.

Independent reruns passed all nine entries on both GNU backends; logs:
`/tmp/kas18-remaining-independent-polling.log` and
`/tmp/kas18-remaining-independent-native.log`. Source clearance is limited to
the IO program prerequisite. Full unchanged Complete regressions and canonical
resume proof issuance/qualification remain coordinating-agent responsibilities.
