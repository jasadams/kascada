# Actual checkpoint process-crash images

The qualification test launches six isolated child processes: Java none/LZ4
bodies, each stopped by a real parent-issued SIGKILL at three actual canonical
checkpoint boundaries. The parent waits for termination and reaps the child
before reopening its files. An RAII child guard also kills/reaps on assertion
failure; the parent owns temporary fixture cleanup.

The boundaries are:

1. Durable burn state already renamed and its directory synchronized, before
   attempting the new checkpoint publication. State has high-water generation3
   and still references retained checkpoint2. Checkpoint3 does not exist.
2. Checkpoint3 has been published and synchronized. The final state temporary
   file has also completed its actual fdatasync, but its rename has not begun.
   The reachable state still references checkpoint2; the unreferenced candidate
   checkpoint3 is present. The checkpoint receipt remains pending.
3. The final state reference has been acknowledged. Its checkpoint3 and state
   whole-file hashes, transmitted through a fixed host channel, match fresh host
   reads after the kill. State revision3 references checkpoint revision2,
   generation3, captured C15, group6 and the exact retained source extent.

These are observations of process-crash bytes, not a power-loss test, restart
recovery implementation, or adoption of an orphan checkpoint. KAS-19 must qualify
canonical recovery separately. No child graceful drain or Rust cleanup runs
before the parent reopens the files.

Host channel/gate backing and aliases are created before the pipeline. The owner
uses a nonblocking fixed-size notification after reaching the physical boundary;
only the host notifier writes stdout. The retained checkpoint ticket is asserted
pending at the first two stages. Both original checkpoint2 and source segment1
remain readable at every stage. Host wire checks verify complete file/header and
payload CRCs, identity/revision/reference fields, every frame CRC, five complete
native batches, original compressed record bodies and all five retry ranges.

With `KASCADA_CHECKPOINT_CRASH_ORACLE=1`, each reopened journal is independently
replayed. Five derivative client inputs per case retain the original Java vector
body and use the actual client sequence plus recomputed Kafka CRC. Kafka3.4.0's
separate Java decoder validates those exact derivatives before the Python native
source/reducer oracle is allowed to use them. Python does not decode compressed
Kafka records. The checkpoint's complete producer/epoch/time projection must
match its exact sealed source prefix. Each Java subprocess has a finite host
execution timeout.

The development GNU polling run passed both harness entries: six actual SIGKILL
children, thirty separate derivative Java decodes, six independent full-journal
checks and six retained checkpoint source checks. `polling.log` and `polling/`
contain its actual output/artifacts. `oracle-first-attempt.log` preserves an
initial harness error using the checkpoint-only snapshot parser for state; the
correct independent state-control parser is used in the passing run. An earlier
stdout marker parser error was corrected before oracle qualification. Neither
failure changed engine behavior.

The final frozen GNU/native/MUSL matrix is coordinated by the root agent; its
logs and artifacts are separate from this development run. This note makes no
claim that a skipped opt-in Python/Java check ran inside a constrained container.

The final frozen GNU logs now also pass for both polling and native. Each
`../qualification/frozen-final/checkpoint-crash-<driver>/` contains six distinct
actual crash/source oracle JSONs, covering all three stages and both codecs.
These frozen runs therefore establish twelve process-crash images and sixty
separate derivative-client Java decodes in total. The constrained matrix's final
status remains the root coordinator's qualification responsibility.

Separately, `../qualification/frozen-final/checkpoint-source-{polling,native}.json`
both report success and unchanged before/after reference/artifact hashes. For
each backend, each codec has six independently Java-decoded client derivatives
and six separately Java-decoded assigned stored batches. Both actual CP3/C15 and
CP4/C18 projections match their exact sealed source prefixes, and the final
state's CP4 reference/hash matches the reopened checkpoint. The evidence-only
verifier records the actual commands, pins decoder/jars against generation
provenance, and checks all decoder/jar/oracle/source/artifact hashes unchanged.
