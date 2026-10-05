# KAS-18 isolated custody integration diagnostics

This is staged integration evidence, not a completed roll writer or main integration.
The first canonical startup attempt overflowed the default worker stack; the small
typed InitialDriver startup state removes copies of the large empty running actor
without changing stack limits or panic qualification.

The subsequent polling append suite passed 30 of 31 checks. GDB on exactly that
binary traced the remaining FIFO fairness test to Native pool item admission:
used=256, requested=1, limit=256 in RootLease::try_clone from preclaim_append_parts.
The final KAS-17 CPU/runtime corrections are present; the unchanged main fairness
test also passes. This is an admission failure, not a physical FIFO violation.

Append-parts Binding retained a separate RootLease although its exact owned
AdmissionScope already retains the same rooted ScopeBacking. Scope validates
assignment, root, route and fencing during accepted execution; FileHandle also
retains its actual rooted descriptor through close. Removing only the duplicate
pin preserves the borrowed root and exact three-way identity checks at preclaim
and retains scope on every terminal path. The same fairness test passes after
that dedup without any budget, timeout or expectation change. Broader checks
and independent source review are required before main integration.

Inventory bounded retirement keeps its preaccepted owner-local task. Moving
retirement into a normal actor epilogue would miss panic/Drop paths unless the
terminal actor state were redesigned; that broader change was rejected here.
