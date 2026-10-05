# Current integrated roll qualification — KAS-18

GNU polling and native regressions pass on the source hashes in `manifest.json`.
This supersedes earlier third-roll/final-checkpoint admission failures without
changing quotas, deadlines, assertions or the canonical publication path.
Historical failed evidence remains in its original directories.

Each backend passes the unchanged multiroll test (None/LZ4, three successive
rolls, interleaved commits/checkpoint and final checkpoint), with an independent
complete source/inventory/checkpoint oracle. Both also pass nine checkpoint
entries, four size/age and epoch-only trigger entries, 24 actual attempted-stage
fault cases, and six actual SIGKILL cases. Separate checkpoint-oracle runs enable
both optional host-oracle flags and invoke the pinned Java decoder. The first
checkpoint runs omitted those flags and establish only their ordinary assertions;
they are retained rather than relabelled as oracle runs.

`results.json` records commands, exit codes and original log locations. Actual
exports and oracle JSON are copied here with artifact hashes in `manifest.json`.
The roll fault matrix spans both codecs, three publication stages, and
Write/FileSync/Rename/DirectorySync errors. Attempted uncertain outcomes fence
mutation, preserve the committed source, and return no successful roll. Process
kills occur after qualified intent, durable successor header, and the observed
final receipt. The parent verifies SIGKILL; the independent oracle checks exact
persisted images and original Native payloads.

Close-terminal/helper-panic corrections and 76 IO tests per backend are documented
in `../close-terminal/io-retirement.md`. Independent source review covers that
implementation and the new fault/crash harness in
`../metadata-chain/session-review.md`. Harness outcomes here were rerun by the
coordinator, not inferred from review or IO subtotal savings.

Exact Preparing reconciliation, fresh-process replay/import and recovered actor
handoff remain missing. The final constrained MUSL source-freeze matrix is also
outstanding. SIGKILL retains kernel page cache and establishes no power-loss
guarantee. These checks do not establish Kafka Serving or Arcstream replacement.
