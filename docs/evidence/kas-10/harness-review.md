# KAS-10 harness failure review

An independent agent reviewed `tools/qualify_adapters.py` on 2026-10-04
(SHA-256 `0a59e816ca9f4f0fe198ad7b3be5175dde3d9223b7f0378689f599ffd8655a82`). Its
container-control and cleanup code matched the previously reviewed KAS-9 harness;
KAS-10 changes the unique name/ownership label, evidence scope, and source list
(including the SharedFd patch). The review covered bounded control-client
termination/reaping, interruption output retention, exact label/name ownership
discovery, removal by verified ID, absence checks, and before/after artifact hashes.
The requested-driver JSON is configuration evidence; actual driver assertions
reside in the selected Rust contracts. Execution-time source hashes need the
separately recorded frozen build commands for source/artifact provenance.

Two additional Python diagnostics used `TemporaryDirectory` paths beginning
`kas10-harness-review-`, fake `file`/`podman` executables prepended to PATH, and a
small dummy artifact. No real containers, broker state, or reference checkouts
were changed. These diagnostics test harness failure handling only.

Both invoked the actual tool with this argument structure (`<scratch>` substitutes
for the deleted temporary directory):

```text
/usr/bin/python3 tools/qualify_adapters.py --driver polling \
  --output <scratch>/<scenario>-output --artifact <scratch>/artifacts/fixture
```

- `fail`: the control client exited 3; its transcript deliberately began with a
  diagnostic line, so verification rejected it. Cleanup inspect returned 125;
  exact-label/name lookup found the fixture, removal used only `fixture-id`, and
  absence returned 1. The harness exited 1 and saved the error and partial stdout.
- `signal`: the control client printed/flushed a diagnostic and blocked. The
  wrapper waited for its ready marker, sent SIGTERM to the harness, and boundedly
  awaited termination. The harness killed/reaped the control process group,
  exited 143, recorded `SystemExit(143)`, preserved partial stdout, removed the
  verified fixture ID, and verified absence (1).

The fake ownership lookup checked that the filter matched the stored unique
`io.kascada.kas10-owner` label. Both fixtures asserted successful removal, absence,
retained failure evidence, and that their simulated container state disappeared.
Their wrapper had a 15-second process deadline. Scratch files were deleted after
assertions passed; the private fixture source was not preserved, so this is a
review record, not a reproducible fixture artifact or actual container acceptance.
The separately retained native/polling manifests are the real qualification.
