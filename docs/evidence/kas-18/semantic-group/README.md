# Pure semantic group prerequisite — KAS-18/KAS-19

Five composed tests pass against actual canonical four-generation None/LZ4 journals
at64/127/65536-byte Native/framing work quanta. They assert literal producer retry
ranges, epochs, global broker time, C and continuing group sequence. Repaired
framing-valid corruptions fail semantic validation; labelled tombstone, duplicate,
missing companion, time, pressure, producer-mode and untracked cases are covered.
Independent review/rerun is recorded in source-review.md and independent-tests.log.
Strict all-target Clippy passes on this source; tests.log records the root run.

The fixed operand publishes no partial effects. It uses the existing canonical
producer/epoch transitions and allocates nothing. Caller-supplied projection facts
and Native summaries are assumptions requiring exact reader binding. A decoded
seal alone cannot qualify framing or source membership.

No production source reader/CPU work is activated. Simultaneous operand/result and
caller frames, immutable inputs, Native/LZ4 scratch and persistent projection
capacity must all be funded before that integration. Full checkpoint-prefix
comparison, physical import, provenance, resynchronization and Preparing resume
remain unfinished. These tests do not complete KAS-18 or KAS-19 and supply no
recovered actor, Kafka Serving or constrained-source qualification.
