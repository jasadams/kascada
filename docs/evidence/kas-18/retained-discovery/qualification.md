# Retained-discovery integrated regression — KAS-18

The source hashes in final-io-source.json match the independently reviewed
scanner and qualification tests. Both GNU I/O backends passed all96 IO tests
and15 preparation tests, with original assertions and resource limits.
Commands and exit codes are in final-io-results.json; adjacent logs preserve
full output. Log paths in the original results refer to their execution location
under /tmp; same basename logs are archived here.

Root independently read all549 qualification-test lines and the14-line actual
helper-quiescence correction. Exact refund assertions remain intact. These
regressions cover the scanner integration, not source replay, physical-ledger
import or Preparing resume. KAS-18 remains in progress.
