# Routing fixture refusal and blocked cleanup

The original full native 768 MiB contract run timed out after 45 seconds; see
[original output](../../contracts-native-768/stdout.txt). Its exact owner error
was unobservable. A separate diagnostic made peer receives Stop-aware and
reported owner failure; native attempt 25 captured
`second peer send: NoAdmission(Busy)` in [parallel-025.txt](parallel-025.txt).
That is a legitimate refusal before mailbox admission. The original fixture
assumed all sends succeeded and could leave its peer awaiting an unsent message.

The preserved diagnostic [test source](routing_contract.rs), commands and
summary describe that reproduction. The fixed test bounds retries of the
original retained, unaccepted envelope, terminates retries after a successful
handoff, and preserves the order, cancellation and credit assertions. A new
full-queue case independently verifies exactly-once preparation. Repetition
results cover 100 native and 20 polling MUSL host runs; final capped-container
qualification is recorded separately in `contracts-*-r2`.
