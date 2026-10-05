# KAS-7 production build pins

Recorded 2026-10-04. This qualifies dependency resolution and library compilation,
not runtime workers, selected driver execution, Kafka compatibility, durable storage
or broker performance. The runtime probe remains an isolated separate workspace.

## Pins and resolved features

`rust-toolchain.toml` selects Rust **1.98.0**, minimal profile, rustfmt/clippy and
the `x86_64-unknown-linux-musl` standard-library target. Observed tools:

```text
rustc 1.98.0 (88d9e12ae 2026-08-18)
rustc commit 88d9e12ae178fab0fb5cc050a94da85685d449ea
cargo 1.98.0 (797e8a9bc 2026-08-05)
LLVM 22.1.8
host x86_64-unknown-linux-gnu
installed targets x86_64-unknown-linux-gnu, x86_64-unknown-linux-musl
```

Production `Cargo.toml` uses `compio = "=0.19.2"`, `default-features = false`,
and explicit `runtime`, `net`, `fs`, `time`, `io-uring`, `polling` features.
`Cargo.lock` resolves 86 registry packages with checksums. Relevant locked versions:

| Package | Version |
| --- | --- |
| compio | 0.19.2 |
| compio-driver | 0.12.5 |
| compio-runtime | 0.12.6 |
| compio-fs | 0.12.1 |
| compio-net | 0.12.5 |
| compio-io | 0.10.1 |
| compio-buf | 0.8.3 |
| compio-executor | 0.1.4 |
| polling | 3.11.0 |
| io-uring | 0.7.15 |

`cargo tree -e features -i compio` shows no enabled Compio `default` feature;
`cargo tree -e features -i compio-driver` confirms both driver `io-uring` and
`polling` features. This supplies the Linux fusion build required for explicit
selection. It does not assert which driver any future shard actually runs;
F2 must verify the actual driver on every owner before admission.

## Completed checks

These commands exited zero against the pinned production manifest/lockfile:

```sh
cargo generate-lockfile --offline
cargo metadata --locked --offline --format-version 1
cargo tree --locked --offline -e features -i compio
cargo tree --locked --offline -e features -i compio-driver
cargo build --locked --offline
cargo build --locked --offline --target x86_64-unknown-linux-musl
```

Both builds compile the production **library**; there is no linked broker executable
or static-binary deployment qualification in this evidence. Native and MUSL builds
completed in 17.48 and 28.13 seconds respectively on this host; these incidental
build times are not a benchmark. Shared Cargo cache/artifact locks were observed.
The probe's manifest, lockfile, sources and evidence were not modified.

First use of the version-named Rust toolchain provisioned its MUSL std component
through rustup. Cargo's `--offline` covers dependency resolution/builds after the
toolchain is provisioned; it does not prevent rustup first-use downloads. A fresh
machine needs the exact toolchain/components and a populated Cargo cache or vendored
dependencies. This is not an air-gapped bootstrap claim. Changing the direct version,
transitive lockfile, toolchain or target reopens applicable build/runtime evidence.

## Dependency licensing and release limits

Cargo metadata reports Compio and its core subcrates as MIT; compio-send-wrapper
reports MIT/Apache-2.0. Across all 86 registry packages, declared license strings are:

| Declared expression | Packages |
| --- | ---: |
| MIT | 27 |
| MIT OR Apache-2.0 | 44 |
| Apache-2.0 OR MIT | 4 |
| MIT/Apache-2.0 | 4 |
| Apache-2.0/MIT | 1 |
| Unlicense OR MIT | 2 |
| Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | 2 |
| (MIT OR Apache-2.0) AND Unicode-3.0 | 1 |
| Zlib | 1 |

The additional expressions belong to rustix/linux-raw-sys, unicode-ident and slotmap.
These are package metadata declarations, including cross-target lockfile packages,
not a completed distribution-notice/legal audit. Keep attribution/notice generation
and the project's own publication/license decision as release prerequisites;
`publish = false` remains unchanged. SQLite is not added here: its later catalog
slice must pin and qualify the exact binding/runtime/build separately.

## Manifest provenance

SHA-256 after lock generation:

```text
Cargo.toml            113c6e5b819699006e65d7a681d9ecdf36120365f08a781d185325248c0a51c8
Cargo.lock            b1c01126fe9518c1812fb5d4d5e469d0014ccff5c7760a05b96adfa0e9c7a09b
rust-toolchain.toml   85f1b9e1062fc6bf809a22ed2f5c224f6fe21df93f17282de5a5362f9db3c6b8
```

Root-owned foundation code and accounting validation have their own acceptance
evidence. Successful dependency compilation cannot substitute for those tests.
