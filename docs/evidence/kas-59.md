# KAS-59 producer identity evidence

Base: 78bf28cbc8230023a08d1b913cf6b7dd191fe9a6. Design and owned boundaries:
[producer identity allocation](../design/kas-59-producer-identities.md).
KAS-23 is Done. KAS-60 owns supported idempotent Produce; KAS-24 retains
unchanged default Java producer acceptance. This allocation slice is not producer
idempotence qualification.

## Current acceptance map

| Contract | Evidence |
| --- | --- |
| API22v3 fresh durable IDs/epoch0, including supplied previous identity | `producer_id_wire_real_java_fresh_ids_restart_and_unsupported_produce`: pinned Kafka3.4 generated request/response codec over actual sockets, fresh IDs over three broker incarnations. Focused `producer_id` test run passed before additional failure fixtures were added. |
| Unsupported transaction/options and malformed framing | Real wire transactional ID, invalid timeout and identity-pair refusals; codec every-prefix truncation, trailing bytes, tags, invalid identity pair and maximum prior epoch; exact response size/error/PID/epoch literals. |
| Actual issued authority and canonical partition admission | Catalog-owned `KnownProducerAuthority` installed into ordinary and recovered actors; actual catalog/owner tests cover issued/unknown/wrong identity/incarnation/closed issuer; canonical actor test covers actual allocated PID, stale producer epoch, unknown PID and closed catalog with unchanged committed/assigned tail. Final all-target suite passed. |
| Crash/lost response/restart | Actual catalog subprocess SIGKILL before commit with flushed hot journal and after durable commit before receipt; reopen and fresh allocation assert only committed reservations remain burned. Dropped catalog receipt test independently checks publication and reopen. Final all-target suite passed. |
| Namespace failure | Wire test renames the live catalog, observes storage error/fencing, restores namespace, verifies continued refusal until restart and then next ID. Final all-target suite passed. |
| Bounded exhaustion | Existing catalog operation-ledger limit check; new real wire allocation through operation budget128, repeat terminal storage errors, independent SQLite high-water/count readback and startup refusal with full ledger. Final all-target suite passed. |
| Truthful activation | Exact API registry adds only InitProducerId3; known PID Produce remains error43, unissued PID59 on both owners, no fabricated success. Transactional/control semantics remain unsupported. |
| Resource/other supported behavior | Final serial all-target suite and required format/check/Clippy gates passed. Existing broker fixtures verify pools/counts return to zero on shutdown. |

## Commands and limitations

- `python3 tools/produce/prepare_java.py --output /tmp/kascada-java3.4`: exit0;
  Kafka 3.4.0, LZ4 1.8.0 and SLF4J 1.7.36 artifacts verified against checked-in
  SHA256 pins; Java runtime checked before broker startup.
- `scripts/dev-build cargo fmt --all -- --check`: exit0 on final formatted source.
- `scripts/dev-build cargo check --locked --all-targets -p kascada`: exit0 on final
  source.
- `scripts/preflight-clippy.sh -p kascada`: exit0 on final source.
- `KASCADA_KAFKA_CLIENT_CLASSPATH=<pinned classpath> KASCADA_TEST_DRIVER=polling
  scripts/dev-build cargo test --locked --no-fail-fast --all-targets
  -- --test-threads=1`: exit0; 507 library tests passed, 2 explicit subprocess
  crash harnesses were ignored by their annotations, and every integration,
  contract and example target passed. This includes the Java 3.4 real-wire and
  broker restart fixture.
- An initial parallel all-target test run had three transient `EAGAIN`
  (`WouldBlock`) runtime-I/O setup failures. A serial run had one failure in the
  unrelated runtime stop-notification test; its isolated rerun and the final full
  serial run passed. No test expectation or implementation was changed to mask
  those observations.
- `git diff --cached --check`: exit0. Independent final architecture/failure
  review approved the staged code at diff hash
  `ee5a6203cbe32154d1c0a517c3b2a0782032dbc7e72bdf82f018453ba86efaa7` before this
  evidence-map-only update; final source code and behavior are unchanged.

Java allocation evidence uses the unmodified pinned generated protocol codec,
not an automatic producer send. Unchanged default Java producer idempotence,
five-range retries/lost Produce replies/expiry and integrated client acceptance
remain KAS-60/KAS-24. No Arcstream or client settings changed. No transaction,
replication, physical power-loss or unlimited-ID-capacity claim. SQLite EXTRA,
filesystem synchronization and namespace qualification retain KAS-53's documented
failure model. Exhausted operation history refuses allocation and a new boot;
this ticket does not compact or rewrite authoritative history.
