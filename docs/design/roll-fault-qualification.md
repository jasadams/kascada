# Actual roll failure and process-crash qualification — KAS-18

The roll's only physical writer remains append::metadata_chain, with the same
fixed serial IO session and qualified intent/header/final barriers. This work
adds cfg(test) inputs to that existing path, not another append/recovery path or
production authority. Complete fixture representation remains charged in actual
inferred actor/metadata frames. No quotas, retry deadlines or expected failures
are relaxed to fit fixtures.

Named injected Write/FileSync/Rename/DirectorySync refusals run preceding real
syscalls and qualify uncertain-outcome fencing, not kernel/device failures.
The test checks each stage, no successful roll receipt, unchanged committed data
frontiers and refusal of subsequent mutation. Independent host decoding compares
actual state/header/retained source/checkpoint and labels attempted artifacts.

Separate child processes run the real actor with pinned Java None/LZ4 batches.
A host notifier captures the actual old state before roll using a bounded
owner-to-host notification and a finite gate; synchronous fixture reads/stdout
stay off shard executors. It reports readiness only after the asserted physical
boundary: qualified intent before successor creation; complete successor before
final state installation; or an observed successful final roll receipt. The
parent sends actual SIGKILL, waits for exit, then independently checks persisted
state, exact header, complete source/native bytes and checkpoint reference.

The gates are bounded qualification holds, not physical kernel stalls. SIGKILL
preserves kernel page cache and is not power-loss proof. Byte relationship/source
verification does not establish a fresh recovered actor, ResumePreparing authority
or Serving. Exact Preparing reconciliation and strict restart handoff remain
separate required work. Parent/child notifications carry only fixture bytes and
observed hashes; no notification manufactures a durability capability.
