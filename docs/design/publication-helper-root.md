# Serial publication helper root custody — KAS-18

A publication needs one owned root pin for its filesystem helpers. The open and
finish helpers run serially; reserving two root aliases for them adds a Native
item without extending a distinct lifetime. Actual multi-roll qualification
exposed this pressure while all quotas stayed unchanged.

Preflight now reserves one helper RootLease. OpenPublicationJob owns it while
performing the original root verification and exclusive creation. Successful
completion returns that same lease inside OpenedPublication with the opened
files. The accepted owner task moves it into FinishPublicationJob, which performs
the original second root verification, guarded rename and directory sync. No
clone, ordinary admission or pathname weakening occurs after creation.

The rooted DirectoryHandle and each FileCore retain their own independent root
obligations throughout the tracked publication and actual descriptor close.
Opening failure releases the helper pin only after the helper has physically
finished. Transfer/sync failure releases its returned pin with the terminal
artifact; finish dispatch refusal retains it in the returned helper job. Dropped
outer interest does not cancel tracked IO or release an in-flight helper pin.

The changed completion and task layouts are charged through their actual
size_of-based preclaims. This removes one Native alias per publication, three for
the fixed metadata chain. It does not assert that this alone resolves the entire
multi-roll peak, increase quotas, reset completion controls or introduce a second
publication path.

The independent source review found no lifetime/authority weakening. Existing32
publication tests pass on both GNU backends after this change. Actual third-roll
qualification still refuses before intent while preclaiming ledger identity; the
three-item saving is insufficient. No successful multi-roll or milestone completion
is claimed from this optimization.
