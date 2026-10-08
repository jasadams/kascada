# Read-only retained checkpoint discovery — KAS-18/KAS-19

Status: proposed prerequisite, not implemented or namespace authority.

Fresh reconciliation cannot derive every retained checkpoint name from current
PartitionState. The exact-name namespace scanner therefore cannot alone classify
a directory containing earlier successful checkpoints. Enumerating names from
1 through H is prohibited: H is a durable allocator floor, not a resource bound
or proof of which files exist.

Extend the sole bounded namespace scanner with a typed read-only candidate mode.
Its exact table still identifies inventory segments, current checkpoint, state
and exact permitted operation temporaries. Additional names are candidates only
when they match the canonical checkpoint plus sixteen lowercase hexadecimal
generation format, have a nonzero generation at/below the captured H, and refer
to a regular singly linked file. Candidate generations must be unique and
bounded by the accepted retained-artifact ceiling (at most128). The
candidate mode requires known table length plus candidate allowance at most645,
so its maximum helper program remains82 serial dispatches. The allowance is for
additional retained candidates; the current exact checkpoint belongs to the
known table and does not consume it. Every other
unexplained name fails closed. A candidate name or H never authorizes import,
deletion, mutation or selection as a checkpoint anchor.

Keep the same independent cursor, fixed scratch, private custodian and canonical
actual-close path. Preclaim candidate backing and all helper/control layouts.
KAS-41's scanner-specific cell uses bounded monotonic generation tokens and one
terminal, with three precharged Arc-reference slots under its enforced one-worker
pool; see [namespace inspection](manifest-namespace-inspection.md). Each helper
processes at most eight directory entries and appends each candidate in O(1) work
to its fixed paid backing. Preserve unread dirent bytes and the maximum known
plus candidate names, dots and terminal EOF probe bound. After EOF, sort and check duplicate
generations with an owner-local persistent insertion cursor, moving at most16
u64 source/destination pairs per owner turn, also charging completed comparisons
and outer advances when no shift is needed. No unbounded sort is hidden in the
helper or owner path. There is no reused guard state or unbounded retry.
Maximum candidate admission may legitimately refuse
beside other live custody; do not raise quotas or imply whole-engine fit from
a scanner ledger.

The output is an immutable presence mask plus funded canonical candidate
generations, delivered only after actual cursor close. It remains a namespace
hint under the root's exclusive reconciliation ownership. Subsequent bounded
read-only inspection must verify every candidate's identity, whole hash, shape,
source position and complete projection against the independently replayed
source chain. Only qualified artifacts can enter the sole physical import and
retained-artifact ledger. Classification finishes before any cleanup or resume
publication; unexplained or damaged files fence the owner and remain retained.

Qualify old checkpoints outside the current state reference, canonical-name/H
boundaries, duplicates and overbound candidate sets, regular/nlink checks, mixed
known/candidate names and bounded sorting, independent repeated cursors, cancellation/Closing
and actual helper failure with exact funding/refunds. These checks establish
discovery hints, not fresh recovery or Preparing resume. Independent design and
source review precede activation.
