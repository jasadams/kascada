# Bounded namespace inspection IO qualification

This is a read-only name-table primitive. Presence does not establish file contents,
publication authority, a physical-ledger import, deletion permission, Preparing
resume or engine recovery. No caller may derive an active grant from this result.

Frozen sources:

- `src/io/inventory.rs`: `6cd8dc29da6dd9bfdb7ac3aa82c84b363acab7f22167678ca813f7b74e89529f`.
- `src/io.rs`: `0e7b46d39a59e16644604e624d90d5e6504507373fe4992fd98bcbfebbc2922a`.
  Its only delta from the qualified close-terminal source is the new immutable
  `ManifestInventoryMask` reexport.

Exact commands, both using the same frozen source:

```sh
KASCADA_TEST_DRIVER=polling cargo test --lib io:: -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib io:: -- --test-threads=1 --nocapture
cargo clippy --all-targets -- -D warnings
cargo fmt --check
KASCADA_TEST_DRIVER=polling cargo test --lib storage::preparation:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib storage::preparation:: -- --test-threads=1
```

Both GNU backends passed all **87 IO tests**, including 16 namespace tests; strict
all-target Clippy and formatting passed. Adjacent logs retain the complete results.
The existing preparation suite also passed all 15 entries on each backend against
the shared six-name scanner. These are GNU host qualification, not a new
constrained-MUSL/fault matrix claim.

The original five six-name tests remain intact. New tests cover two independent
645-name scans with mixed short/long names and unread getdents-buffer tails; sorted,
duplicate, oversized and pressure preflight; actual foreign names and original
six-bit caller-order mapping; and partial preflight abandoned or refused under
full Native pressure after exactly 64 guard references. Partial preflight never
opens a cursor and returns to the exact resource baseline after bounded actual
supervisor joins.

Actual held-helper fixtures cover lost interest, worker panic with an unconsumed
successful first-open result, actual first and later helper-body panic, and actual
Foundation Closing with all remaining Native capacity held. Success waits for the
private cursor's actual close before exposing the mask. Panic tests require the
expected real task/helper supervisor failure and zero pools/counts after joins.
Host files remain unchanged. A separate duplicate-dirent fixture passes synthetic
saved Linux dirent bytes through the actual shared helper and real rooted fstatat;
it checks duplicate rejection without claiming that a kernel emitted duplicates.

## Concrete preflight ledger

The exact charged test-build ledger includes packed names, offset table, all
monotonic helper guards/slots, independent cursor/root-probe descriptors, unopened
cursor FileCore/close task/observer, worker and custodian task representations,
helper waiter/box, canonical Job resources and public completion. The worker's
inner owner reference is explicitly preclaimed in the ledger test. It does not
open a file or issue a namespace mutation; all reservations return after actual
bounded custodian joins.

| Named rows | Helper slots | Native items | Native bytes | Descriptor reservations |
| --- | --- | --- | --- | --- |
| 6 | 2 | 30 | 282148 | 2 |
| 645 | 82 | 110 | 498438 | 2 |

Those measurements use six bytes of packed name storage per row. Larger accepted
names charge their actual total bytes; 645 maximum-length components require
165120 packed bytes. Actual layouts in this test build: Name24, Slot2384,
Option<Guard>48, InventoryJob2424, Physical256, Owner496 and immutable mask96 bytes.
The worker's simultaneous outer/inner frames total9960 bytes; the custodian frame
is152 bytes. Production compilation uses its own inferred sizes, including any
cfg-dependent layout difference; these values are not hardcoded allowances.

The cursor FileCore's shared allocation, root pins, actual-close task and observer
remain funded through the accepted close path. Helper-box backing is released
before helper body execution; its reservation remains until physical retirement.
Names and slots are owned with their paid allocations through the last actual
strong disposal. Shared runtime helper dispatch/completion tails remain the
separate startup-funded obligation; this ledger measures scanner admissions above
that live runtime baseline. No total engine-custody fit follows from these IO-only
measurements, particularly for a maximum table held alongside all segment/checkpoint
custody. No quota was increased.

## Remaining scope

Independent review is pending. Canonical manifest provenance, exact persisted-state
and full source/checkpoint validation, bounded ledger import, explicit lifecycle
and authority handoff, and exact Preparing resume are separate unfinished KAS18
work. Fresh-process recovery and Serving are not established by directory hints.
