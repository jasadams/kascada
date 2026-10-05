# Borrowed checkpoint comparison qualification

This private cursor compares decoded checkpoint facts with a Ready private replay
workspace. It does not qualify source custody/origin, a snapshot envelope, a
checkpoint installation, recovery or ResumePreparing. SourcePosition is supplied
independently by the reader, never extracted to seed the workspace.

Five focused tests passed each GNU polling/native. Commands:

```
KASCADA_TEST_DRIVER=polling cargo test --lib storage::replay_checkpoint:: -- --test-threads=1
KASCADA_TEST_DRIVER=native cargo test --lib storage::replay_checkpoint:: -- --test-threads=1
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Logs are adjacent. Final Clippy/fmt are green with the parent-owned source_replay module hook;
qualification of that new reader remains separate.
Independent comparator source review is clear in [source-review.md](source-review.md),
SHA869ffa7d450c6c44c3809aedcac68e736d9ff05cbb48bcaf88f7c076d2a31d85.

Frozen comparison SHA256: c93d31efe033e671ad32c35ef1777203167714a3f221f26f593bcaef83a35cf2.
Tests: 243159ca44ca543edd667b66e5c59ccf0b827a696e67b97014f1b7e429bdbeb1.
Workspace: 25eab20e5b5eb482af680f85f22bc109b24afba9aabb7a199099a8f168d795df
(only Ready-only indexed producer getter added after its separately reviewed
b11d5b85 freeze). Module hook: c1ffab41b42d2512b88f7483c034a9f8fc8c48847ec6c5b801ad10737e5f779f.

The first positive test replays existing recorded actual None/LZ4 multiroll
journals with framing/rolling CRC and Stored Native validation through the shared
workspace. It compares exact CP7 recorded issuer payloads, with checkpoint source
Sealed generation5 while successor generation6 is header-only. The small test
fixture copies came unchanged from
`docs/evidence/kas-18/current-integrated/multiroll-polling`:

- none-checkpoint-7: 1438b080dde5cd0a717a546538a6e9476aebc56718d5dd76e91afcc40a739049.
- lz4-checkpoint-7: 6e42ab73afacf39c549335c079768fb8cfb4401edecbbde3a555e2a54882f9a3.

Payload/header CRCs are checked by existing envelope codecs in that fixture;
full independent whole-source/Java qualification remains the recorded provenance,
not a fresh durability claim from this comparison test.

Negatives change each scalar/source/epoch/producer field, mutate each of five
retry slots while preserving canonical range validity, swap individually legal
producer rows, change declared counts, add array bytes after declared rows,
remove the required final field, and add malformed/required/duplicate TLV tails.
Unknown optional TLVs remain compatible and consume the same shared turn budget.
Refusal is sticky. Producer cursor advances at most4 rows per128-cell step;
ordered indexed access avoids binary lookup. Nonzero origin time42 and the empty
projection compare without new admission under full Checkpoint memory pressure.
Collecting workspace access and sub32-cell profiles refuse.

The borrowed cursor performs no allocation or resource claim. The future reader
must fund its representation/conversion operands, CPU/task execution and borrowed
payload separately before acceptance. It obtains only a private equality fact.

Independent review requested a conservative representation correction: the final
operand_bytes sum includes actual simultaneous typed/conversion locals and both
state copies plus getter Option, rather than cursor plus one State. Final tests
and strict checks reran on that correction. Caller execution funding is still
separate; there is no optimizer-elision assumption.
