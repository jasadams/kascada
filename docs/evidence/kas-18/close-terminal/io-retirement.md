# Close terminal consolidation: scoped IO qualification

The canonical FileCore now funds one sticky CloseControl terminal with separate
private task and external observer wakers. It removes the redundant private
Completion backing and two aliases, adds one accepted control alias, and saves
two Native items per FileCore. Quotas and actual close semantics are unchanged.
CloseJob unboxes before its owned body; descriptor and allocation credits retire
before terminal publication. Its before-transfer panic drops the owned File;
its after-syscall panic cannot close the descriptor again. No failed path yields
a PhysicalCloseWitness.

Actual helper-body panic exposed a causal failure: remote executor wake during
active unwind aborts the process. Preserve the initial SIGABRT/GDB evidence in
`/tmp/kascada-close-terminal-panic-backtrace.log`. Close/Open/Finish bodies now
catch unwind at the existing unboxed owned boundary, retire output/terminal
outside active unwind, and resume the original panic to helper-pool supervision.
This preserves unknown publication outcomes and physical custodian obligations.
The failed intermediate helper test expected the wrong outer result shape;
actual helper failure is a PublicationCompletion failure at ExclusiveCreation
or Rename with mutation uncertainty, whereas worker panic is receipt TaskFailed.
The final test asserts that actual qualified shape and exact error string.

Frozen source SHA256:

| File | SHA256 |
|---|---|
| src/io.rs | 5d89a7e17671cf944e50db3f91f2c401cdc2aee230ac6b5b54c3b711a58a31ef |
| src/io/close_tests.rs | 5ffe464e1f4eb637e4cf6309f8b6ef9e1e5808265f52b31d384e537060588d94 |
| src/io/publication.rs | a59f65d4200919bc31d8350c0d409f470ba8294405ed04b5a319d9fc001c4288 |
| src/io/publication/tests.rs | 4060773a11d91a70c598803d1017ed2e8f5d8bedcb805c4147dd92e5369388b2 |
| src/io/publication/session/tests.rs | 3566a46a6797d42db107bd501e75c56f815549d4d53772f728b66a35065a043c |

Commands, run from `/home/jason/repos/kascada`:

```
KASCADA_TEST_DRIVER=polling cargo test --lib io:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib io:: -- --test-threads=1
KASCADA_TEST_DRIVER=polling cargo test --lib concrete_preflight_ledger -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib concrete_preflight_ledger -- --test-threads=1 --nocapture
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
```

All 76 IO tests pass on each GNU backend, including the 68 original IO tests,
six new close-terminal tests and two actual publication helper-body panic tests.
Logs: `/tmp/kascada-close-terminal-final-io-{polling,native}.log`.
The six tests cover actual rooted held close, dropped external waiter with a
private waiter still registered, full Native pressure, actual host Closing,
pre/post descriptor-transfer helper panic, sticky injected post-syscall errno,
and a measured panicking external wake that cannot strand the private waiter.
Injected errno executes the real close first; it proves error transport, not a
filesystem-produced errno. All actual Foundation joins end at zero memory/count
usage, including expected helper/supervisor failures. Open/Finish panic fixtures
keep semantic Session alive and permit the preaccepted following publication to
complete only after retirement; all files/FD/path/control custody then joins zero.

Same-fixture exact Native preclaim ledger on both backends: standalone 83 items /
794096 bytes; session 67 items / 537664 bytes. Worker outer48, inner3080,
custodian88, PositionedSource48, WriteRawOp216, SyncRawOp144 bytes.
Logs: `/tmp/kascada-close-terminal-final-ledger-{polling,native}.log`.
Both refundable preflight paths restore the exact initial counters.

Fmt check and final strict all-target Clippy pass. Initial final Clippy found
only the concurrently authored root roll_crash_tests manual modulo lint; no IO
finding. The owning agent corrected it and the unchanged frozen IO source passes
the rerun. Logs: `/tmp/kascada-close-terminal-final-{clippy,fmt}.log`.

Root independently reports the unchanged actual three-roll plus final-checkpoint
scenario now passes on both GNU backends with None/LZ4 host full-source oracles,
without quotas changing. That engine evidence is owned by root, rather than
inferred from IO subtotal savings. KAS18 exact Preparing resume/crash/full matrix
remain separate work; these tests claim neither power-loss durability nor Serving.
