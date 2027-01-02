# Working on Kascada

Kascada is a single-node, Kafka-compatible broker. Read [README.md](README.md) first.

## Principles

- Keep it simple. Prefer plain code and well-known crates over custom frameworks.
  A feature should cost lines in proportion to what it does.
- Real clients are the test of compatibility. A feature counts as supported when
  an unchanged Kafka client (librdkafka, the Java client) works against it in a test.
- Never pretend. An unsupported feature must be refused with a clear error and
  must not be advertised in ApiVersions. Never silently ignore a setting.
- Never acknowledge data before it is durable (with fsync on, the default).

## Build and test

```sh
cargo fmt --all
cargo clippy --all-targets -- -D warnings
cargo test
```

`cargo test` runs the unit tests and the librdkafka client tests in
`tests/librdkafka.rs`. Add a client test for any new client-visible behaviour, and
a unit test for storage or group logic.

A crash test, for any feature, logs what each of its processes does and keeps the logs
when it fails: use `CrashDir` and `subscribe` in `src/crash_logs.rs`, or in Java do as
`ci/ReadProcessWrite.java` does. They are kept in `target/crash-logs/`, and CI uploads
them. Read them before naming a cause.

For changes that could affect Arcstream, run its stack on Kascada as described in
the README and check that data reaches FlareDB and the query API.

## Tracking

Tickets live in the KAS team in Trakkt: https://trakkt.app/teams/kas/issues
