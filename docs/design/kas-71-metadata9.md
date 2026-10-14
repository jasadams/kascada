# KAS-71 Metadata9 boundary and evidence plan

Base:0d6b820b76ba364ad0a2ba72a4d9497563c1e3af. Live KAS-71 read;
completed prerequisites KAS-55 discovery and KAS-57 committed epoch authority.
Fresh worktree instructions: CLAUDE.md, AGENTS.md, .claude/team.md,
.claude/build-test.md, feature-implementation-engineer role, CODING_STANDARDS,
goals/architecture/MVP, compatibility/discovery/ownership/position designs,
current remaining-work-plan and full canonical backlog-fast skill.

Owned files: src/protocol/{codec.rs,mod.rs,tests.rs}; focused
src/bootstrap/metadata_tests.rs and module declaration in produce_tests.rs;
tools/metadata/{Metadata.java,Epoch.java}; docs/design/kas-71-metadata9.md;
docs/evidence/kas-71 acceptance map/logs/manifest. Update literal API version
expectations and position fixture's old no-automatic-epoch expectation when actual
client negotiation changes it. Ledger addition coordinated by parent.

Invariant: one borrowed bounded decoder and one exact-size allocation-free encoder
serve Metadata8 and9.9 adds request/response-header tags, compact arrays/strings and
nested tags, retaining null(all topics) versus empty(no topics) and per-topic
invalid17/unknown3/unavailable-owner5 semantics. Unknown tags skip with checked
sizes and strict ordering; malformed/truncated/unsupported input closes honestly.
Counts are capped before scanning against configured topics and frame bytes.
Output reservation remains exact and under existing reply budgets. No tag values
allocate; response emits no unknown tags. Leader epochs come from immutable
catalog-qualified Binding and owner availability is checked through the same
bounded control slot before a leader is exposed. Cluster/broker identity and
listener endpoint remain authoritative configured inputs, not client echoes.

Distribution fit: listener encoding never issues authority or performs storage
I/O. Local owner qualification remains separate from broker leadership; stable
identities/current epochs retain existing future distributed authority boundaries.
No writer, storage format, capacity, retry or shared partition state change.

Alternative rejected: pretending Metadata8 epochs are reliable to Java or
advertising9 with8 bytes. Kafka3.4 treats epochs as reliable only with Metadata9.
Primary schema sources: Apache Kafka3.4 MetadataRequest/Response JSON; no upstream
code copied. Flexible9 has no topic UUID fields (introduced10), same authorized
operation fields as8; request header2 and response header1 (ApiVersions response
remains its mandated header0).

Evidence: literal request/response schemas and all prefixes/tag/count malformed
cases; actual sockets/two listeners and generated pinned-Java codecs verify
schema/errors/null/empty/fields. A focused public consumer fixture seeks using
epoch0 and awaits position() to trigger automatic OFL without requiring Fetch
payload pressure acceptance. Each new consumer session must observe original
OFL3 correlation and successful partition results for both owners, before and
after real same-root restart, no synthetic requests/client overrides. KAS-72 owns
Fetch89 correction; combined full producer/fetch fixture remains KAS-22.

Checks: worktree foreground queued fmt --check, locked all-target check -p kascada,
project Clippy; protocol, discovery, positions and new metadata/Java scenarios,
--no-fail-fast and independent scenarios both Native/Polling, pinned Java SHA
inputs. Collect all outcomes on one revision before repairs. Completion: supported9
truthful and8 preserved, every focused AC proved, no unresolved owned failures,
staged independent final architecture/failure review followed by coordinator
PR/current-head CI. No power-loss/Arcstream/general Kafka claim.
