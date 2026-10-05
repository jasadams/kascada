# Sole close-control IO retirement qualification

This corrects one duplicate CloseControl reference per FileCore. It does not
consolidate the separate close Completion, change quotas or create a close path.
Design: docs/design/close-control-custody.md. Historical session primitive source
hashes and pre-correction measurements remain in their original evidence note.

The live FileCore now owns one Option<LeasedArc<CloseControl>>. Only true last
FileCore Drop takes it into the existing tracked close future/CloseJob. Identity,
observer, append-binding and publication preflight use a private borrowed getter.
Independent disk identities and observers retain their original funded aliases;
actual close success remains the only successful physical-close witness.

Frozen sources:

| File | SHA-256 |
| --- | --- |
| src/io.rs | 6872b481bbca4dd6a46c3a8d907f6d4c6d298b4e19f4cc47733d960888414703 |
| src/io/append_parts.rs | 5939473a24ab78dad49d4fc90192d6e28aa98c954413e0c77a2b4fd5b57eda69 |
| src/io/publication.rs | 852d4c5d94801c2c719d5ebed55d6abdd4a17e226af994bd59de699a5f7ef46f |
| src/io/publication/session.rs | 16ffc236365cd07201e49257ec0f2134812b11e4cffcd2f5ecb3a3d43517d0a5 |
| src/io/publication/session/physical.rs | 0e26c09a3a248353ee24345274d12921b5af80308bbc39adc0e584d41902fe84 |
| src/io/publication/session/tests.rs | 59450d2120b4b6c7a587b427993118c1400e66a100f6a3ddbfb216d720ded89e |

Commands in /home/jason/repos/kascada:

```
KASCADA_TEST_DRIVER=polling cargo test --lib io:: -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib io:: -- --test-threads=1 --nocapture
```

Both pass68 tests, including exact identity/mismatched retirement, outstanding
aliases delaying true close, actual Closing, full post-admission Native pressure,
held Open/Finish helper Worker panic, submitted Source-opcode disposal, and zero
memory/count usage after actual joins. Logs:
`/tmp/kascada-session-sole-close-control-all-io-polling.log` and
`/tmp/kascada-session-sole-close-control-all-io-native.log`.

A subsequent test-only addition asserts the measured item totals89/73 and exact
16-item session comparison saving. Focused ledger1 passes each backend:
`/tmp/kascada-session-sole-close-control-ledger-polling.log` and
`/tmp/kascada-session-sole-close-control-ledger-native.log`. Measured bytes are
794552 standalone versus538120 session. Both sides include the same predecessor
and candidate-observer obligations; three candidate controls lost one duplicate
reference each. Current IO subtotals are78/62, excluding caller/runtime baselines.

All-target strict Clippy and whole-tree format check pass:
`/tmp/kascada-session-sole-close-control-final-clippy.log` and
`/tmp/kascada-session-sole-close-control-final-fmt.log`.

Parent integration now passes all three actual rolls on each GNU backend, but
the unchanged complete scenario still refuses the final checkpoint preflight at
Native256+1. That failure remains archived in parent evidence; it is not counted
as passing. Existing CP9 and automatic trigger4 pass both as separately recorded
by the parent. Removing or consolidating any further Completion is design-only.
