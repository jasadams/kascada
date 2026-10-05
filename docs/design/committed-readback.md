# KAS-16: committed whole-batch readback

This owner-local storage API is below Kafka Fetch and Serving. The append actor
remains the sole mutable owner. A read captures L, C and the committed group
sequence once, and scans only the captured committed history. A is never a read
boundary. An offset inside a batch selects that entire native batch; offset C
returns an empty result. Kafka byte limits, wait policies and response encoding
remain later protocol work.

History uses a precharged fixed backing of 128 committed groups. Exhaustion
refuses further append admission until segment maintenance exists. This is an
explicit initial engine limit, not evidence of indefinite streaming. Selection
uses resumable bounded scans, so lookup cannot monopolize the owner while writes,
sync completions or collection deadlines wait. The actor permits one read
selection and one read flight, within its existing bounded mailbox.

Before executing a read, prepare its exact response buffer, optional exact LZ4
expansion workspace, operation scope, canonical descriptor/root pins, positioned
read job, completion and tracked task. Source offsets and lengths come from
committed publication records; the descriptor must match the canonical physical
ledger. Drop before execution refunds unattempted resources. Execution and
validation consume held credits and may drain during Closing. Detached caller
interest does not cancel kernel work or release its backing early.

The native header is compared with the assigned header from the actual committed
framing output. The shared Stored native validator checks CRC, records, compression
and producer metadata against the committed descriptor, processing at most 64 KiB
and 128 records per turn. Compressed bytes are returned unchanged. Neither read
success nor read failure advances or rolls back C. Short committed reads and
corruption fail explicitly; the actor fences the owner on storage damage.

Alternatives rejected: reopening by a path loses the canonical descriptor binding;
reading to A exposes unsynchronized data; decoding on the shard without bounded
steps stalls other partitions; a mutable shared Core creates a second ownership
path. Evidence must include actual descriptor IO for none and LZ4 batches, captured
C before a later commit, offset-inside-batch selection, empty C, corruption,
pressure, detached interest and Closing, with actual helper/task retirement.
