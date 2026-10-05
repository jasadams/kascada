# KAS-17 independent checkpoint oracle prerequisite

Established before canonical checkpoint writer activation, 2026-10-04. This is
independent Python codec/publication/replay evidence, not a production issuer,
engine completion, syscall-order proof, restart recovery or power-loss claim.
KAS-16's real ENOSPC execution note was separately updated from unchanged frozen
qualification records; those artifacts were not modified.

The new `tools/checkpoint_oracle.py` imports existing independent Python byte
validators, never the Rust encoder/reducer. `committed_snapshot` requires exact
complete identities/revision/source/L/C/time/epochs/producer arrays from labelled
expectation-only JSON. All five modular retry ranges and activity metadata must
match; last-batch-only snapshots and speculative C/time fail. The expectation
cannot claim durable authority. `checkpoint_publication` checks the old/burn/final
state images: exactly one shared burned generation, checked revision progression,
unchanged old CP/inventory/L/active/config during burn, distinct immutable candidate,
and exact complete-file SHA-256 in the final reference. H alone is not pending
roll or recoverable checkpoint intent. Current C may be later than captured C;
the oracle never instructs a live owner to restore captured producer state.

`verify_source` independently decodes precisely the captured seal prefix using
finite exact-source pinned native decoder evidence. It binds full identity,
source generation/position/group/C, every committed producer retry/activity/expiry,
epoch projection and durable broker clock. Later journal bytes do not change the
captured snapshot. PID-1 admission clock sampling supplies no persisted activity
watermark. A disappeared expired row must still preserve the expiry clock.
This prefix replay is an oracle check, not a new broker recovery path.

The new declarative Python packer `tools/generate_checkpoint_fixtures.py` produces
static hex literals in `tests/fixtures/kas-17/`, without Rust serialization:

- A 444-byte checkpoint with five retries including modulo 2^31 wrap, two epoch
  boundaries, exact source/seal/time and complete producer metadata.
- An expired-row snapshot retaining epochs and the later durable time.
- Empty-log initial/same-time epoch snapshots with latest boundary retained.
- Old CP2/state, burned H3 preserving CP2, and final state referencing CP3's
  exact whole-file digest. The current-C expectation 17 exceeds captured 14.

The higher-epoch literals are explicitly codec-only expectations; no epoch 9
leadership grant or directly injected committed producer history is issued.
Real source tests independently replay the existing qualified native log and an
exact sealed ProducerExpire command, plus the epoch-only sealed source. An empty
log after EpochStart retains its real epoch boundary; it is not zero history.

The core literal byte digests are:

| Image | SHA-256 |
| --- | --- |
| checkpoint five modular | `0953152bb9a85cff0c36b44d7d6da0e29098f338ce417503fbe13267b7827b9c` |
| burned state | `fb98acf77bb33151625e3da7576cf3c3d3b3f9dc347a9b5a40d4205d60d52608` |
| referencing state | `1d7ee11cf59a8eb7890e8671cfac9194bfa25205ac1f69960088be2e0dafe3e7` |

The separate literal-sha256.json hashes decoded bytes, not hex text. Seventeen new
unit tests pass, including every truncation of checkpoint/state, trailing bytes,
CRC-valid foreign identities/revisions, missing required flags, wrong whole hash,
source/seal/frontier/clock, generation collision/skipped burn, stale inventory,
roll confusion, altered operation/config, modular retry omission, exact expiry,
same-time epochs and a CLI reopening all stage files. Existing Python oracle
regressions are also rerun; optional actual authority subprocess remains explicitly
skipped unless its executable environment is supplied.

```text
PYTHONPATH=tools python3 -m unittest tools/test_checkpoint_oracle.py -v
PYTHONPATH=tools python3 -m unittest discover -s tools -p 'test*oracle.py'
```

CLI uses actual binary stage paths (`--old-state`, `--burn-state`,
`--old-checkpoint`, `--checkpoint`, `--state`) and `--expected`. Optional `--journal`
requires `--native-evidence` and `--native-source-dir` for the independent exact
source replay. Files/JSON are bounded before read. Observed stage bytes alone do
not prove they were written in this order or that old files remain canonically
linked; engine rooted namespace/witness/crash qualification must prove those.

Independent design review of `docs/design/committed-checkpoints.md` found no
blocker in the stated three-stage/capture/resource boundary. Critical integration
gates remain real predecessor namespace+last-FD retirement, source-bound worker
validation, committed-only clock, one structural-version maintenance exclusion,
final metadata install preserving later C/state, accepted cancellation/Closing,
and actual failures at every publication boundary. Certainly pre-rename unchanged
canonical authority may remain usable while bounded temp obligations are retained;
any uncertain rename/barrier/owner-publication outcome fences mutation. Neither
retained temporary credit nor broad mutation_attempted proves canonical certainty.

Frozen prerequisite source SHA-256:

| File | SHA-256 |
| --- | --- |
| `tools/checkpoint_oracle.py` | `09e9dbc42c9b2e29ebe4aad86f1f457dccf1b6066e8fc0924bcff4b74ac858f6` |
| `tools/test_checkpoint_oracle.py` | `1008b5ad4d275b0eac7baab81f835f930d36ffe923dc24eca4fa5f0fdd2c4175` |
| `tools/generate_checkpoint_fixtures.py` | `d3d92f31fd160a2ba599eeae5fa9688effe9b7d5c554b180905b3b7b177ebd30` |

Final prerequisite execution: all 17 new tests passed; combined existing/new oracle
suite 62 passed with one explicit optional actual-authority executable skip.

A single fully preaccepted tracked owner-local task may execute all three metadata
stages while the actor polls its owned terminal alongside append/Closing/timer
work. The task must retain actual shared serial helper/sync resources and complete
measured task/terminal/close/physical plans before the burn, not obtain ordinary
admission between stages. Exclusive manifest maintenance makes it safe to retain
Core's old manifest view until final application; any accepted failure then fences
and retains the actual stage outcomes/physical obligations. Private burn authority
still requires completed file+namespace barriers before immutable generation
creation. This is an approved implementation direction, not execution evidence.

Normative lifecycle clarification before writer activation: partition.state field 6
is the original catalog/creation lifecycle operation 05, preserved in both burn
and final images. Maintenance request 06 only differentiates request/temporary
identity; it does not grant a new catalog lifecycle operation. The earlier
preliminary vectors used 06 and were corrected before activation; the hashes
above identify the corrected literals. The oracle requires old, burn and final
lifecycle operation equality and refuses changing all later images to request 06,
even when expectation JSON is also changed. No new catalog transition is issued.
