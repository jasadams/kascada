# Remaining Preparing publication program — KAS-18

Proposed extension of the sole IO metadata session; semantic resume authority
remains a separate full-source/named-state/resynchronization gate.

The existing Complete program has three stages: guarded state replacement,
immutable generation publication, guarded replacement of the prospective state.
Preparing resume cannot fabricate completion of stage0 or increment H again.
Add a closed IO program enum with exactly these shapes: Complete(three files),
MissingHeader(header then final state), ExistingHeader(final state). The latter
programs consume the actual existing state predecessor; they never construct a
prospective pre-intent predecessor or rewrite the durable intent. Policies remain
exact NewGeneration for header and ReplacePartitionState for state.

Reuse the same publication_file_outputs, execute_file_work, serial worker,
PhysicalRoot, lane/sync acquisition and independent retirement custodian. Keep
the fixed maximum3 result/binding/work slots and maximum6 monotonic helper
guards; drop unused never-dispatched guards during preparation. A private stage
count bounds worker/request/poll operations. All supplied files/plans, descriptor
pins, observed-close controls and actual worker/custodian layouts are funded
before start. Return the exact input program and predecessor on refusal.

The existing three-file public facade keeps its exact refusal type and delegates
to the same preparer. Resume uses the closed remaining-program facade; it adds
no generic callbacks, fake receipts or alternate file executor. IO knows only
physical publication policy, not permission to resume. The storage qualifier must
preclaim this complete plan and all existing-file/ancestor resync before mutation,
then supply linear ResumePreparing after actual barriers. Current assignment
fencing/drop/uncertain failures retain every attempted artifact and ledger.

Evidence for the IO slice: actual absent-header two-stage and already-present
header one-stage publication; exact displaced-state/close witnesses, guarded
predecessor conflict, dropped interest and worker/helper retirement, both IO
backends, unchanged complete-program regression. This slice cannot close18
without its full canonical storage integration and crash qualification.
