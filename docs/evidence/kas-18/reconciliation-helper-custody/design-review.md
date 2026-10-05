# Independent fixed reconciliation custody design review

Conditionally cleared `docs/design/reconciliation-helper-custody.md` against the
existing fixed three-existing/three-orphan ReconciliationJob and the audited
PhysicalRoot monotonic helper retirement primitive. This is a correction to the
sole existing syscall path, not a variable recovery executor or resume issuer.

The existing code has two consequential failure gaps: its worker alone owns
the backing pins for raw helper FD numbers, and helper body panic does not
complete its private receipt. Independently accepted owner-local custody must
retain every original root/directory/file/SharedFd pin, ancestor and root-probe
descriptor reservation, Job, Lane and SyncLane before dispatch. Worker Drop must
latch terminal before its inner future drops. No raw-FD borrower may outlive these
pins on worker unwind or lost public interest.

Reusing one fixed PhysicalRoot helper guard and retiring five unused guards is
sound and avoids changing its publication result variants. Original Completion
transport can remain separate. Its private references must belong to custody
as needed so unconsumed witness/name-credit results are actually disposed after
worker failure. There must be no reference cycle or stranded permanent receipt.

The separate helper unbox call must dispose the real Box before body execution.
Catch owned-body unwind so descriptor/path/identity/credit fields retire first.
Publish original success or TerminalGuard TaskFailed outside active unwind, then
drop the actual helper retirement guard outside unwind and resume the original
panic for helper-pool supervision. Success cannot publish its outer receipt
before actual helper retirement. Failure remains mutation-unknown and supplies
no resync or orphan-removal grant.

Implementation still requires exact custody/worker/retirement frame and alias
preclaims, unchanged FIFO entry, no post-dispatch admission, and actual held
helper worker-panic, body-panic, interest-drop, Closing/full-Native, following-IO
exclusion and final-zero-join tests. Source and evidence review must follow the
freeze. This design verdict establishes neither transient peak fit nor whole
645-file reconciliation, source authority, Preparing resume or Serving.
