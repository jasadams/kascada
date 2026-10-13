# KAS-53 catalog acceptance map

Base a82b923c0915bfa12e265ae7ef60c19e7420bdf2, branch jason/kas-53-catalog-20261013.
Owned implementation paths: src/catalog/{mod,sql,tests}.rs, src/lib.rs,
Cargo.toml/Cargo.lock, src/storage/creation.rs (opaque committed grant issuer),
src/storage/root.rs (canonical lifetime claim), docs/design/catalog-authority.md.
No broker startup, Serving, protocol compatibility or physical power-loss claim.
Independent final staged-source review is required separately.

| Contract | Executable evidence |
|---|---|
| Actual schema/build/PRAGMA/identity/internal layout, transaction/reopen | compiled_sqlite_settings_schema_identity_and_exact_intents_reopen |
| Exact issued creation feeds canonical storage preparation; stale owner/boot/root refusal | creation_grant_requires_exact_current_owner_and_feeds_canonical_preparer |
| Wrong identity, stale revision, conflicting op, PID no reuse | stale_wrong_identity_conflicting_intent_and_pid_no_reuse |
| Lost response recovers same exact committed operation; pinned views bounded | lost_reply_recovers_same_committed_identity_and_bounds_live_views |
| Real transaction rollback fences without guessed authority | actual_transaction_rollback_fences_and_reopen_observes_no_guessed_commit |
| Command pressure, abandoned owner retains root through join | pending_commands_are_bounded_and_abandoned_owner_keeps_root_until_join |
| Rows/bytes, receipt boot/revision/close fences | row_and_byte_limits_refuse_before_mutation_and_receipts_fence_on_boot_or_close |
| Schema/foreign identity/missing DB/nonempty format refusal | schema_foreign_identity_missing_catalog_and_nonempty_format_fail_closed |
| Main-file symlink/hardlink, renamed root, deleted main-file refusal | pathname_symlink_hardlink_renamed_and_deleted_roots_refuse_authority |
| Explicit operation/partition exhaustion | operation_history_and_partition_rows_have_explicit_no_wrap_exhaustion |
| Actual SQLITE_NOMEM, unknown/fence, durable reopen unchanged | sqlite_allocator_failure_fences_without_mutating_authority_and_reopens |
| Real SIGKILL hot rollback journal and committed lost response | process_kill_before_commit_hot_journal_and_after_commit_lost_response |

The ordinary crash parent explicitly starts the ignored crash_child entry twice
with --exact/--ignored/--nocapture, waits for stage marker, checks root exclusivity,
kills the process with SIGKILL and waits for exit before fresh runtime reopen.
Before commit has a real cache_flush rollback journal; after commit kills before
reply/publication. It proves process recovery, not power failure.

Qualification log records SQLite 3.53.2, source-id and all compile options, DELETE,
EXTRA (3), foreign_keys=1, mmap=0, cache=-4096, pages=4080 x4096 and allocator
hard cap4194304 with positive current/high-water accounting. The fixed cap is
process-wide across connections. Actual allocator refusal is asserted as OutOfMemory.
The full shared catalog disk reservation is acquired before SQL open and held
through worker join; main/journal lengths are checked against funded allowances.
Namespace checks assume a stable supported local root topology; stock pathname VFS
is not fd-relative race immunity. Same root lease cannot restart its catalog.
Prepared counts never imply readiness; exact receipt rows are durable, while
KAS-54 owns checked lifecycle activation consumption/bootstrap/Serving.

Primary references consulted: [rusqlite 0.40.2](https://docs.rs/rusqlite/0.40.2/rusqlite/),
[SQLite PRAGMA](https://www.sqlite.org/pragma.html),
[atomic commit](https://www.sqlite.org/atomiccommit.html),
[hard allocator limit](https://www.sqlite.org/c3ref/hard_heap_limit64.html).
rusqlite0.40.2 and libsqlite3-sys0.38.2 package manifests declare MIT; their license
files were reviewed. Bundled SQLite amalgamation header dedicates SQLite to the
public domain. No reference-checkout code was copied. Exact dependency hashes are
in Cargo.lock; runtime source/build options are in catalog-qualification.log.

Development failures are distinct from final acceptance: initial incomplete-source
check exited101; initial Clippy exited101 on large_enum_variant/result_large_err.
The two narrow owned-value allowances and charged-allocation rationale are documented
in the design note. First full matrix exited101:614 passed,9 failed,1 ignored;
all nine catalog cases failed SQLite extended1550 opening proc-fd symlink parents.
Deeper crash stages were blocked there, not independently observed failures.
Repair uses canonical pathname with checked directory/database inode. Subsequent
focused inventories passed9/0/1, then12/0/1 after negatives/allocator qualification.
See development-failures.log and catalog-qualification.log.

Final selected commands on final source:
- scripts/dev-build cargo fmt --all -- --check: exit0.
- scripts/dev-build cargo check --locked --all-targets -p kascada: exit0.
- scripts/preflight-clippy.sh -p kascada: exit0.
- scripts/dev-build cargo test --locked --no-fail-fast -p kascada: exit101,
  625 passed,1 failed,1 ignored across27 result groups; catalog12 passed.
- scripts/dev-build cargo test --locked -p kascada --lib
  io::reconciliation::tests::truncate_body_panic_after_mutation_is_unknown_without_witness_and_closes_actual_pins
  -- --exact --nocapture: exit0,1 passed.

The full matrix is NOT green. Unrelated reconciliation panic test failed at
src/io/reconciliation/tests.rs:732, assertion ctx.validate(&ctx.token()).is_err();
helper intentionally panicked at reconciliation.rs:470 and fixture propagated
Disconnected at tests.rs:59. The unchanged isolated retry passed. The same changed package later failed again, while two clean fetched-base full
matrices passed. Treat the default-parallel harness result as an unresolved diagnosis, not a proven
baseline failure; no I/O
source was changed or expectation weakened. Raw full failure and retry logs retained.
No backtrace was enabled in the failing matrix; exact panic locations are recorded.


Independent review repair: retained producer ranges now must form contiguous issued
intervals from zero, with the final issued bound equal to producer_high; corrupted
lowered high-water or range-start records fail reopen. Unsupported finite time/byte
retention is refused before format/create and on persisted reopen. Production grant
issuance now validates the existing owner storage scope, including actual route
fencing, and negatives call the actual issuer with foreign identity/config/epoch
owners and a different compio runtime. Refusals return the exact owned charged
receipt; namespace files remain unchanged. No mocked grant issuer is used.

Final repair focused command (same locked package, --lib catalog::tests:: -- --nocapture):
exit0,14 passed,0 failed,1 ignored (explicit crash child). fmt --check, locked
all-target check and canonical Clippy each exit0. A test-development attempt
failed compilation E0382 (consumed owner after prepare_empty) in check/Clippy/test;
repaired by separately bound negative owners before canonical preparation.
Physical foreign-root cross-runtime transfer cannot reach this issuer: RootLease
is owner-local and canonical runtime admission permits one root. The executable
issuer negatives therefore use actual foreign durable directory identity owners,
actual separately bound config/epoch owners, actual fenced storage route, and a
separate compio runtime, with exact returned receipt custody/no namespace mutation.

Final post-review full package command, unchanged default environment:
scripts/dev-build cargo test --locked --no-fail-fast -p kascada: exit101,
627 passed,1 failed,1 ignored across27 groups. Catalog14 passed; earlier
reconciliation fencing case passed this run. Failure instead:
storage::authority::tests::damaged_linked_and_foreign_authority_records_cannot_reissue,
src/storage/creation.rs:891 fixture assertion reports owned file I/O System
Os code11/WouldBlock/Resource temporarily unavailable. No retry or unrelated
repair was performed. The default-parallel harness diagnosis remains unresolved; two
clean fetched-base matrices were green, so no baseline-failure exemption is claimed.
Raw evidence is review-repair-package.log; this does not establish an unrelated regression.
All three review source findings are repaired and focused verified, with fresh
independent staged-diff review still required. No capability deferral was introduced.


Controlled final validation configuration (source unchanged):
scripts/dev-build cargo test --locked --no-fail-fast -p kascada -- --test-threads=1
exited0:628 passed,0 failed,1 ignored across27 result groups (lib433 passed).
Log: isolated-package.log (trailing whitespace normalized for diff hygiene; exact original /tmp/kas-53-isolated-package.log). The configuration isolates test-level resource
competition while retaining every assertion, each test's internal concurrency,
actual SQL/crash subprocess stages and all selected integration/doc targets.
It is the passing integrated qualification configuration. It neither proves a
baseline cause nor resolves the prior default-parallel harness failures: those
remain visible here and must be stated as a PR/ticket validation limitation.
No catalog capacity or semantic acceptance is deferred, KAS-54 remains untouched,
and no unrelated source/test expectation was repaired or weakened. This final
update changes evidence only; no additional build was needed on unchanged source.
