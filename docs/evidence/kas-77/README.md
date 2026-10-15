# KAS-77 pure coordinator foundation evidence

Base: `7802035565559f6535a9e3a169211741a99b3bb5`, fetched `origin/main`.
Scope/instructions, invariants, owned files and pre-edit plan:
[coordinator command application](../../design/coordinator-command-application.md).
Recovery provenance: explicitly stopped KAS-62 worktree at
`/home/jason/repos/kascada-wt-kas-62-coordinator-commands-20261015`, base
`f02f9a200011d3fc81f377af336f96eb633a9a19`; inspected files copied, original
files/index preserved. Prior checks are not current acceptance evidence.

## Acceptance map

| Contract | Evidence | Limit |
| --- | --- | --- |
| Six typed v1 transitions retain frozen assigned state | `all_six_commands_match_frozen_normalized_state_and_stale_expiry_refuses` uses eleven independently frozen KAS-12 commands and final snapshot; separate group/offset/fence scenarios | Borrowed effects, no live authority |
| Atomic eligible vector candidates | `invalid_later_vector_entry_discards_all_candidate_effects`; existing independent Python `test_atomic_vector_failure_after_valid_first_entry` | Test-only collector stages all effects; actual atomic publication belongs to KAS-78 |
| Expected versions, floors, operation/time linkage, fences | Focused reducer tests and existing `state_codec`/independent oracle scenarios | Structural validation and exact pre-state are caller prerequisites |
| Malformed, required-version and identity refusal | Existing `state_codec` tests; envelope truncated/mutated framing tests | Native parser does not validate CRC or grant source authority |
| Independent exact Kafka envelope | `tools/coordinator_envelope_fixture.py` constructs header/zigzag fields directly in Python; Rust output equals frozen `coordinator-native-envelope.hex` byte for byte, including independent Castagnoli CRC | This is a codec fixture, not a real-client run |
| Parsing and copy work | Complete native length includes overhead; input <= one MiB; every truncated fixture refuses; `copy_step` advances <=65536 bytes | No aggregate owner/queue/retirement bound is claimed |

The independent envelope fixture uses existing KAS-12 standalone-vector key/value
literals and broker time 110. Regenerate with
`python3 tools/coordinator_envelope_fixture.py --write`; check with the same
command without `--write`. Neither path invokes the Rust encoder. The expected
batch is 574 bytes and contains one uncompressed magic 2 record, timestamp/offset
zero deltas, no headers, and producer triple `(-1,-1,-1)`.

## Current gates

Gate logs: `/tmp/kascada-kas77-gates/`; all commands run in the foreground through
this worktree's helpers and are polled to actual exit. Initial seven selected gates exited 0. After retaining operation/time directly in
pure fence effects and correcting the cleanup-regression witness to the frozen
delete revision42, formatting, check, Clippy and coordinator units are rerun.

| Command | Exit | Result/log |
| --- | --- | --- |
| `scripts/dev-build cargo fmt --all -- --check` | 0 | `1.log`; final `12.log` |
| `scripts/dev-build cargo check --locked --all-targets -p kascada` | 0 | `2.log`; final `13.log` |
| `scripts/preflight-clippy.sh -p kascada` | 0 | `3.log`; final `14.log` |
| `scripts/dev-build cargo test --locked -p kascada --lib --no-fail-fast coordinator::tests` | 0 | 8 passed, 0 failed/ignored; `4.log`; final `15.log` |
| `scripts/dev-build cargo test --locked -p kascada --no-fail-fast --test state_codec --test semantic_group_replay` | 0 | 12 + 5 passed, 0 failed/ignored; `5.log` |
| Selected independent oracle command below | 0 | 4 passed; `6.log` |
| `python3 tools/coordinator_envelope_fixture.py` | 0 | Exact 574-byte match; `7.log` |

```sh
python3 -m unittest -v tools.storage_oracle.OracleTests.test_exact_coordinator_command_snapshot_equivalence tools.storage_oracle.OracleTests.test_coordinator_atomic_refusal_and_stale_expiry tools.storage_oracle.OracleTests.test_atomic_vector_failure_after_valid_first_entry tools.storage_oracle.OracleTests.test_coordinator_required_partners_and_protocol_preference
```

Hooks configured with `scripts/setup-hooks.sh` (exit 0). No failures were
observed in the selected initial batch. No unrelated source fixes, weakened
expectations, ignored tests or new deferrals. Final independent review remains
the coordinator's delivery gate.

## Explicit limits and approved remaining work

The module is experimental and has no supported broker/append/recovery callers.
No live state owner, charged admission/projected pending state, typed canonical
append capability, source/catalog/owner authority, receipt retention or atomic
publication exists here. KAS-78 owns those requirements. KAS-79 owns genesis
recovery before Serving and actual restart/sync/failure/reply evidence. KAS-62
retains integrated acceptance; KAS-63 snapshots and KAS-64 routing remain
subsequent work. These are approved slices, not newly deferred scope.

No real Kafka client, production source binding, actual committed-state restart,
physical power-loss, ENOSPC, delayed/failed sync, dropped/reordered/duplicate reply,
aggregate-state budget, queue/cancellation or retirement qualification is claimed.
The pure reducer cannot acknowledge, commit, publish or assert an unknown append
outcome. No unrelated engine/history capacity behavior is changed.
