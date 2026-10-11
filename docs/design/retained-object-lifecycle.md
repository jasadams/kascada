# Reusable retained-object lifecycle — KAS-68

Issue: [KAS-68](https://trakkt.app/issues/KAS-68).

Base: 1e1e46808ce21369491db2f5b2676241326f8df1. Instructions: AGENTS.md,
CLAUDE.md, implementation role, .claude/team.md, .claude/build-test.md,
docs/backlog-fast.md, coding standards, goals/architecture/MVP, planning and the
current remaining-work ledger. Prerequisites: KAS-39/38/67/34.

Owned paths: src/storage/retained_object.rs (direct reuse tests in the qualified caller),
src/storage/reconciliation_custody.rs and its tests, src/storage/mod.rs,
this note and retained-sealed-reopen.md. Completion: one authoritative reusable
lifecycle preserves the existing KAS-39 real-file behavior on both backends and
passes formatting, locked package check, canonical Clippy and independent review.

The object owns only its descriptor state, candidate and original sole physical
ledger. The qualified caller owns immutable-source proof, owner, pinned directory
and namespace exclusion. A sealed internal qualification interface borrows those
facts; the primitive cannot manufacture proof or grant new storage authority.
Adoption records the original nonrecycled caller key and rooted source binding;
each subsequent use checks that same binding and current owner authority.
The borrowed binding hides its owner/adapter/directory fields. No raw handle or
mutable ledger accessor is available to callers; test-only introspection remains
inside the isolated real-file fixtures. Semantic pins
borrow the object; accepted IO owns canonical descriptor references until actual
retirement. Close excludes both, stores the accepted close observer before
releasing the descriptor and never refunds retained disk charges. Reopen verifies
exact rooted name/metadata/header/terminal bytes before consuming the successful
old close witness to rebind the original ledger.

Pre-entry pressure leaves the original state unchanged. Entered reopening failure
or cancellation quarantines the object with its original ledger and tracked
candidate disposal; close observation remains resumable after cancellation.
Fencing never resets. The existing caller's preaccepted retirement array receives
the object on caller drop; no new parked task, shadow ledger or unbounded waiter
is introduced. Local descriptor incarnations remain distinct from logical
storage identity and future leadership.

Rejected: duplicating lifecycle code in inventory; consuming an owner/root/import
bundle in the primitive; public byte-based proof constructors; disk refund and
readmission; raw write access; a cache or actor scheduler. KAS-40 separately owns
inventory/source scheduling. Fresh recovery qualification remains generation-1
Nonserving and is not broadened here. Evidence requires unchanged real KAS-39
assertions, direct primitive reuse under the same private real qualification,
actual pin/close/open/cancellation/pressure/refusal and exact final retirement.
The existing sizeof-based Entry backing and
SealedQualification/SealedCustody admission include the new inline representation;
no extra allocation or retirement task is needed.
No Kafka compatibility, restart, Serving or physical power-loss claim is made.

## Acceptance evidence (2026-10-11)

Logs and exact commands/exits: `/tmp/kas68-checks-20261011/results.json`.
All final commands ran in the foreground through the project runner with a
worktree-local target directory. Formatting check, locked all-target package
check and canonical package Clippy exited 0. The affected reconciliation suite
passed 30 tests on native and polling; canonical close passed 6 on each;
source replay passed 8 on each. No tests were ignored or failed in these suites.

The direct primitive test adopts a real privately qualified source without the
SealedCustody wrapper, verifies refusal before qualification/while aliased/under
pressure/with a mismatched original key, and checks three close/reopen/read
incarnations against the original bytes, logical identity and physical charges.
Existing KAS-39 real refusal, cancellation, fencing and close tests retain their
behavioral assertions. The retirement fixture checks exact zero for every pool
and count after the canonical final drain.

The qualified caller retains its original read_at entry; it delegates to the
primitive's read preparation without exposing a handle or namespace capability.
A buffer slot preserves the exact input on refusal without adding allocations
or another large-error lint allowance. The original allowance stays on read_at;
the primitive module adds no lint suppression.

An initial package check caught an adapter borrow type mismatch (exit 101),
corrected to borrow the caller's existing Rc without cloning. A subsequent check
exposed unused read preparation; the caller integration above resolved it.
The final check and Clippy are warning-free. Initial diagnostics summary is
`/tmp/kas68-checks-20261011/initial-check-failure.txt`.
Independent final architecture/failure review is a coordinator handoff gate;
its written verdict will accompany the final staged change. KAS-40 inventory
migration and live async scheduling remain separately owned work.
