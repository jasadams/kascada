# Actual Roll progress evidence — KAS-18

The two trigger directories contain actual canonical actor output from four tests
per GNU backend: content size/age rolling and EpochStart-only size/age dormancy.
The independent Python oracle checked identities, revisions, inventory terminals,
exact successor/predecessor headers and unchanged retained checkpoint hash.
Trigger-source-sha256.json captures the integrated source at this evidence copy.
These tests are below Serving and do not establish recovery or power-loss behavior.

Original failed multi-roll logs are preserved, including the validation-only scope
misuse and the later actual preintent Native-item admission refusal. The latter GDB
trace shows actual helper-output admission during state replacement plan preparation,
not a physical I/O failure. No larger quota or relaxed failure expectation was used.
The multi-roll tests are still being integrated/qualified; these logs are not green
qualification. Full roll crashes, exact Preparing reconciliation, restart handoff and
constrained final matrix remain outstanding.

The narrow serial helper-root move passes all32 existing physical publication
tests on each GNU backend. Removing redundant validation-only capture aliases
preserves exact borrowed owner-scope identity matching; all9 checkpoint entries
pass both GNU backends with both CHECKPOINT_ORACLE and CHECKPOINT_CRASH_ORACLE
flags (including actual SIGKILL images). Independent source review and strict
all-target Clippy pass. The three saved helper aliases and one saved capture
alias still do not resolve the third-roll Native-item limit.

The fixed serial publication session is design-only. It must preserve an
independently tracked IO worker and precharged descriptor/job/lane custody
through worker panic and actual helper/native-op retirement. Exact guard-return
ordering, concrete layout/net capacity and physical cancellation tests remain
prerequisites. No speculative session is enabled. Preparing reconciliation is
also design-only; it cannot substitute initial CreationGrant or guessed epochs.
