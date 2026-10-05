# Retained checkpoint discovery source review and focused qualification

Verdict: no remaining source blocker found for the read-only candidate mode of
the sole bounded scanner. This is a prerequisite slice, not KAS18 completion,
physical import, checkpoint authority, Preparing resume, recovery or L2
Arcstream compatibility.

Reviewed production SHA-256:

- `src/io/inventory.rs`: `0ac5a58710923dac9c8e239a1d0caec7462db7bbcf7710dd1541fa7c83874a15`.
- `src/io.rs`: `e0c8ec19e589acd597c96134dc357134bc50402757b83eb8595ae19d1c5712f5`.
- `docs/design/retained-checkpoint-discovery.md`: `9520084bd7f27ffe63a881f2f15fc6bf75eeeb60d2f3d7ba15426d82dbc6dcc2`.

The separately owned qualification test file is
`src/io/inventory/retained_tests.rs`, SHA-256
`e6a8da7e1758992dd2facc03277e9b2f03a25d5240ff28eb33a1169cf3f004d8`.
Root independently reviewed its assertions and scope. Production edits belonged
to root; the review agent authored only tests and review/evidence notes.

## Source findings and resolution

The candidate path preserves known-name priority and the original mask. It
parses exactly 27 ASCII bytes with sixteen lowercase hex digits, nonzero generation
at/below H, and exact scratch NUL termination for rooted no-follow fstatat. Regular
nlink1 checks are shared with known names. Known count plus accepted candidate
allowance cannot exceed 645, candidate allowance is at most128, and helper slots
derive from that combined bound, at most82. No numeric enumeration through H or
second directory parser was introduced.

`PaidCandidates` owns vector capacity and its credit together. The sole buffer
moves from custody into Cursor, helper body, Turn and eventually immutable output;
no clone, replacement allocation or post-EOF admission occurs. Output disposal
frees the vector before refunding its credit. Unconsumed paid result disposal
occurs outside the physical mutex. Helpers remain distinct and monotonic, and
partial initializer abandonment retains the existing accepted bounded custodian.
Root-probe and cursor descriptor reservations remain separate, and physical
helper retirement precedes cursor release into the existing funded close path.

Review found that the local IO operation byte charge omitted candidate backing
although Native backing was already correctly charged. Root added the exact
candidate bytes to `reserve_exact`; exact mode adds zero. The escaping output
still retains its own Native credit after its operation admission retires.

Root also corrected FIFO fairness: after successful exact cursor close observation,
the worker extracts its Lane, ends the custody borrow, then drops the Lane before
pure sorting. No scanner IO can follow EOF and actual close, so the Lane is no
longer required for physical custody. Job/control/original directory and candidate
funding remain owned through normal worker/custodian retirement. Sorting counts
shift pairs and completed no-shift outer steps against its sixteen-unit quantum.

## Focused tests and retained logs

Both commands passed all **nine** focused tests against the final source:

```sh
KASCADA_TEST_DRIVER=polling cargo test --lib io::inventory::retained_tests -- --test-threads=1 --nocapture
KASCADA_TEST_DRIVER=native cargo test --lib io::inventory::retained_tests -- --test-threads=1 --nocapture
cargo clippy --lib --tests -- -D warnings
```

Complete stdout/stderr is retained beside this note in
`kas18-retained-independent-polling.log`,
`kas18-retained-independent-native.log` and
`kas18-retained-independent-clippy.log`. Clippy passed on the final shared source.
Earlier Clippy failures belonged to concurrent workspace inline-layout annotations
and were corrected by that author; no retained-test lint was suppressed.

The maximum actual directory contains517 known files and128 candidates. Two
independent real cursors return every known presence bit and sorted generations,
with descriptor reservations back at baseline before success. After scanner and
receipt disposal, exactly1024 bytes/one Native item remain for the escaped paid
candidate backing, and local IO operation admission is back at baseline. Dropping
the output refunds that exact final credit. Literal host file contents remain
unchanged; these files are deliberately labelled unqualified hints, not snapshots.

Actual filesystem negatives cover zero, uppercase, malformed/foreign names,
generation above H,129 candidates, symlink/directory/nlink2 candidates, and invalid
policy/combined capacity. Generation1, u64::MAX and exact known-checkpoint priority
are exercised. Paid pure-sort fixtures cover reverse input, duplicate values and
abandoned incremental work. Partial public initialization is cancelled or forced
to refuse Native admission after exactly64 guard references, without opening a
cursor, then returns to the exact physical resource baseline.

Held actual post-publication helper fixtures retain an actual Open result and
paid candidate in its real slot. They qualify accepted Foundation Closing under
full Native pressure, dropped public interest, and actual helper panic after
result publication. Public success waits for cursor close; failure cannot publish
hints. The original root files stay unchanged and all pools/counts return to zero
after actual supervisor/helper joins.

An intermediate native run exposed a test-only baseline race: unrelated creation
helper tail aliases retired after baseline capture, leaving272 fewer Native bytes
and four fewer items. The failed log is preserved as
`kas18-retained-independent-native-baseline-failure.log`. Baseline preparation now
waits for actual helper outstanding zero before bounded task reaping; exact refund
assertions remain unchanged. Final tests pass on both backends.

## Limits

The review agent did not run the complete IO/preparation suites; root owns the
final unchanged96 IO and15 preparation checks per backend. Candidate-bearing
worker panic and sorter-versus-unrelated-IO scheduling are source-reviewed but
have no additional direct fixture here. Duplicate candidate values are tested
through the shared sorter, not claimed as actual kernel duplicate dirents.
Existing scanner fixtures separately qualify worker panic and saved duplicate
dirents; this evidence does not expand their scope.

Presence, canonical spelling and H do not prove immutable namespace, content,
durable publication, physical import or retained-history authority. Every hint
still needs complete identity/hash/shape/source-prefix projection qualification;
shared allocator roles, exclusion, actual custody handoff and resume authority
remain separate unfinished reconciliation gates. No quota increase, complete
engine-custody fit or constrained-MUSL qualification is asserted.
