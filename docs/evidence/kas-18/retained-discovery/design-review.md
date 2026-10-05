# Independent retained checkpoint discovery design review

Verdict: the proposed read-only candidate mode is a sound minimal extension of
the sole namespace scanner, subject to the concrete implementation gates below.
It is necessary because current partition.state does not name every retained
checkpoint. This is a KAS18 prerequisite review, not the later whole-architecture
audit, implementation clearance or a recovery/resume claim.

Reviewed `docs/design/retained-checkpoint-discovery.md` and its composition with
the qualified `src/io/inventory.rs` scanner. Keep the exact-name APIs and candidate
mode on that same parsing, independent cursor, physical guard/custodian and
canonical close path. H bounds candidate generation values; it supplies neither
directory cardinality nor provenance. Enumerating 1 through H would be unsound.

## Required source invariants

The refined typed candidate API requires `known.len() + candidate_limit <= 645`
and `candidate_limit <= 128`. Typically 512 segment names plus current checkpoint,
state and three exact temporaries leave 128 retained candidate slots. The current
exact checkpoint is separate from that additional retained-candidate allowance.
Known-name lookup takes precedence; its duplicate presence bit cannot be bypassed
by candidate recognition. Derive helper slots from the accepted combined bound:
`ceil((known.len()+candidate_limit+2)/8)+1`, at most 82. Do not accept independent
645 known plus128 candidate limits (that would require 98 helpers and exceed the
chosen total namespace envelope). The existing exact API can still accept 645
prequalified known names. Retain the successful-nonterminal eight-entry invariant
and unread scratch offsets.

Candidate recognition checks exactly the canonical 27-byte ASCII component
`checkpoint-` followed by sixteen lowercase hex digits, nonzero generation and
generation at or below the captured H. Reject uppercase, extra suffixes, zero,
foreign or overbound entries. The fstatat operand must remain the exact guaranteed
NUL-terminated scratch name or a fixed checked NUL-terminated copy, with no new
per-name allocation. Require no-follow regular nlink1 for candidates as for known
rows. All names remain hints under possible concurrent mutation.

Use one movable paid candidate buffer with fixed accepted capacity. Its vector
and backing credit must stay co-owned through helper/result/worker cancellation
and final immutable output disposal. A credit owned only by Physical or Custody
would expire too early after output escapes. O(1) helper push must never reallocate.
Do not clone the vector or allocate a replacement after EOF. Public output exposes
immutable values, not paths, descriptors, authority or an unfunded Clone.

Preclaim output/completion, expanded Cursor/Turn/Slot/helper Box, worker/custodian
and sort cursor layouts before dispatch, including simultaneous representations.
The existing extra root-probe FD, precharged managed cursor and exact actual-close
observer remain required. Partial initializer abandonment still goes through the
accepted bounded custodian. Error/drop delegates actual cursor close to the funded
canonical CloseJob; successful output awaits its exact observer. Held-helper and
post-result-panic paths must retain the candidate backing as well as descriptor
custody. No post-EOF ordinary reservation or reused guard receipt is needed.

Sorting uses a persistent insertion index, held value and shift index. Count
both no-shift comparisons/outer advancement and u64 shift pairs against its fixed
16-unit owner quantum, so already sorted input cannot cause128 iterations in one
poll. Equality fails
duplicate generations. No built-in unbounded sort or complete-table duplicate
scan belongs on an owner turn. Sorting before or while waiting for cursor close
cannot allow success before close; abandonment drops only plain candidate values
and transfers physical obligations through the existing custodian.

## Qualification and authority limits

Required source tests include maximum mixed known/candidate cardinality, actual
short getdents buffers, canonical-name and H edge cases, retained count128 versus
129, duplicate saved-dirent input, regular/symlink/nlink rejection, repeated
independent cursors, interrupted sorting and partially initialized pressure.
Actual held helper interest-drop/worker/helper panic/Closing cases must check paid
candidate lifetime and exact resource baselines after physical joins. Measured
expanded ledger is required; no whole-engine fit follows from standalone success.

Every candidate still needs exact identity, complete snapshot hash/shape and
complete source-prefix projection qualification before physical import. Shared
allocator generation/role conflicts, exact current state/operation membership,
namespace exclusion and actual fresh-process versus live-custody handoff remain
upstream reconciliation gates. A semantically valid unreferenced candidate is
an inspected physical artifact, not proof it was published, synchronized or chosen
as an authoritative checkpoint. Discovery cannot select it as an anchor, delete
it, manufacture retained-history authority or mint ResumePreparing.

No IO source changes or tests were performed for this proposed extension during
this design review. Independent implemented-source review remains required.
