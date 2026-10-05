# KAS-1 evidence

These artifacts pin a local base-stack Kafka request-capture scenario. They do
not inventory remote production or prove broker durability or business output.
Arcstream's local override and credentials are excluded.

- `artifact-manifest.json`: source/file hashes, worktree differences, exact image
  IDs/digests, binary dependency evidence and Flink job JAR hash.
- `capture-containers.json`: initial exploratory run commands, selected nonsecret
  environment and final container addresses. Restarts can change addresses;
  replay scenario events provide addresses at container startup.
- `requests.jsonl.gz`: exploratory metadata trace, including initial failed
  startup, proxy instrumentation upgrades and controlled disconnects. Connection
  IDs are scoped by each `proxy_start`, not globally unique.
- `replay/`: clean replay from the checked-in harness, with scenario markers,
  peer addresses, active GraphQL subscriptions, request metadata,
  job/checkpoint observations and topic configs.
- `replay-startup-only/`: earlier diagnostic replay before discovering that query
  consumers only poll when GraphQL subscriptions have active receivers. Its
  startup/group requests do not prove the query fetch/commit paths.
- `trace-summary.json`: generated API/version, batch, isolation and commit-error
  observations. Per-component claims use explicit peer mapping, not guessed
  client identity from a default client ID.
- `exploratory-summary.json`: aggregate observations for the exploratory trace;
  component identities are deliberately left unmapped.
- `*-config.txt` and `checkpoints-*.json`: exploratory configuration/checkpoint
  snapshots; fresh topics have three partitions and replication factor one.

## Reproduce

Requires Linux/Podman, Python 3 with `websockets==15.0.1`, enough resources for the pinned Redpanda/Flink/
FlareDB/query images, and those exact image IDs available locally. The harness
uses the IDs in the manifest; it does not silently pull mutable replacement tags.

```sh
python3 -m unittest discover -s tools/compatibility -v
python3 tools/compatibility/capture_arcstream.py \
  --arcstream-root /home/jason/repos/arcstream \
  --output /tmp/kascada-kas1-replay-evidence \
  --prefix kascada-kas1-replay
```

Output must be empty and network/container names must be unused. The script
creates only its own network and containers and cleans them up afterwards. It
provisions topics before starting named-topic Flink sources, then captures normal
and small finite backfill workloads, real GraphQL subscriptions, query rebalance,
checkpoint commits, broker reconnect and query restart. Input config hashes are
checked. Query endpoints use randomly assigned localhost-only ports for the
subscription clients; external services, object stores and existing volumes are
excluded. Ownership labels scope cleanup, including normal SIGTERM termination.

Checkpoint directories are transient container-local paths, suitable for observing
checkpoint/offset-commit requests; this does not reproduce base Compose's shared
checkpoint volume or establish checkpoint recovery after container replacement.
The backfill workload/date/rate is a finite diagnostic scenario, not a production
throughput measurement. Session event-time windows need separate business-output
validation during MVP qualification.

The proxy accepts plaintext framed Kafka only. Its output contains request
API/version/correlation, lengths, hashed client IDs, selected batch headers,
isolation level and selected response status, with no event payloads or raw
topic/group/client strings. Inspect decode-error records before trusting optional
decoded fields. Limits apply to frames/connections/pending requests. Captures
copy frames and synchronously write logs, so exclude the proxy from benchmarks.

Raw metadata JSONL can be large. Preserve a compressed copy and its SHA256;
never replace request evidence with producer counters or fabricate fixtures for
requests that were not observed.

```sh
python3 tools/compatibility/summarize_trace.py \
  docs/evidence/kas-1/replay/requests.jsonl.gz \
  --scenario docs/evidence/kas-1/replay/scenario.jsonl \
  --output docs/evidence/kas-1/trace-summary.json
```
