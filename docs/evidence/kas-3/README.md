# KAS-3 runtime experiment evidence

The runtime decision is recorded in [runtime-io.md](../../design/runtime-io.md).
This directory contains source research, kernel/container preflight and measured
two-shard TCP/file experiments. None implements Kafka or validates broker crash
recovery. Opaque frames are appended, synchronized and independently read back.

## Reproduction and isolation

Build the isolated crate with its lockfile:

```sh
cargo test --locked --manifest-path tools/runtime-probe/Cargo.toml
cargo build --locked --release --target x86_64-unknown-linux-musl --manifest-path tools/runtime-probe/Cargo.toml
python3 tools/run_runtime_probe.py --backend tokio --output /tmp/kas3-tokio-new
python3 tools/run_runtime_probe.py --backend compio --driver poll --output /tmp/kas3-poll-new
python3 tools/run_runtime_probe.py --backend compio --driver io-uring --seccomp docs/evidence/kas-3/seccomp-io-uring.json --output /tmp/kas3-native-new
```

The musl Rust target must be installed. The driver uses the locally pinned Python
image recorded in each manifest; change `--image` for a different local runtime
image and record that difference. Each unique container uses loopback only,
one CPU quota, 768 MiB cgroup memory, experiment-owned files and a bounded
watchdog. The driver checks its ownership label before removal. No reference
project or Arcstream container is modified. Binary/image/policy hashes and exact
commands are in manifests, raw cgroup/process samples in `resources.jsonl`, final
state/cleanup in separate JSON. External streaming hashes verify the four disk
files against each phase's independently checked payloads and reported digests.

## Container I/O qualification

`kernel-preflight.json` shows host ring creation succeeds but the ordinary Podman
seccomp policy returns ENOSYS. `kernel-preflight-allowed.json` shows ring creation
with the narrowly adjusted experiment policy. `seccomp-base.json` preserves
the original `/usr/share/containers/seccomp.json`; `seccomp-io-uring.json` adds only
io_uring_setup/enter/register to the allow list. `seccomp-change.json` records the
base digest and scope. These probes establish ring creation, not every opcode's
support. The subsequent native TCP/write/sync/read scenarios supply operation
evidence on this host. A deployment must inspect its own effective policy.

## Retained failed trial

`tokio-all` is a rejected intermediate-build diagnostic (exit 2), with
`classification.json`. The competing byte-pressure client used a sleep rather
than waiting for the first request to hold credit; shared-host scheduling allowed
it to finish first. The error-path expected count also omitted the newly added
healthy partition. Both fixture checks were corrected before accepted runs.
The rejected trial remains available and must not be counted as acceptance.

`compio-poll-all` is a rejected native-only build qualification (exit 1, ENOSYS,
no phase result). Compio's default features did not include polling; without its
fusion driver, `driver_type(Poll)` is ignored. The corrected experiment explicitly
enables both backends and asserts the actual driver on each owner before traffic.
Earlier native-only host runs requested as Poll were therefore native runs;
they are not fallback evidence. See the retained classification and manifests.

[The intermediate Tokio pending diagnostic](intermediate-tokio-pending-diagnostic.json)
is a rejected host run with the exact source/binary hashes and explanation in
[its classification](intermediate-tokio-pending-classification.json). The worker
could finish before the completion future's first poll. A bounded submission
handshake now transfers job/credit first, observes pending admitted completion,
then allows real worker I/O while the owner retains the future.

## Interpretation

`final-build.json` pins source/configuration/toolchain hashes. Accepted final
pressure runs are `tokio-all-final`, `compio-native-all-final` and
`compio-poll-all-final`; each has nine passing scenarios. The corresponding
`*-idle-final` and `*-light-final` directories contain six timed runs on the same
binary. [final-summary.json](final-summary.json) combines those nine accepted runs.
[quota-affinity-summary.json](quota-affinity-summary.json) covers the two additional
native runs with `--cpus 0.1` and `--affinity 0,1`. All use the 768 MiB cap;
quota/affinity cases repeat all nine pressure scenarios.

The earlier `tokio-all-accepted`, `compio-native-all`, `tokio-idle` and `tokio-light`
are successful intermediate native-only-build observations, with different binary
hashes. They are retained for provenance and excluded from the final matched matrix.
Intermediate timed summaries are likewise not the final decision measurements.

For another timed run, add `--scenario idle` or `--scenario light`; each defaults
to 30 seconds and light load is paced. Generate summaries with
`python3 tools/summarize_runtime_probe.py DIR... --output NEW.json`.
Sampler startup can precede container creation, yielding a retained sampling error;
short phase windows may have no full boundary coverage. Acceptance comes from
the experiment, independent driver validation and cleanup, not sampler availability.

Measurements retain host load and distinguish probe checks from driver-accepted
execution. Short phases can lack resource samples bracketing production; missing
coverage is reported rather than invented. Long idle/light intervals show sampled
process cost, with setup/verification included at boundaries. Sampled RSS is not a
broker memory budget, and maximum service gaps include intentional gates and
client pacing. Synchronization per opaque request is not the future group-commit
policy. No speed ranking follows from this contended shared host.
