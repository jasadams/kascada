# Socket control under helper pressure

KAS-9 extends the vendored MIT-licensed Compio driver 0.12.5 patch described in
[KAS-8 provenance](../kas-8/helper-patch.md). The added change is confined to
`vendor/compio-driver/src/sys/op/socket/poll.rs`.

Upstream sends polling-mode ShutdownSocket and CloseSocket through the blocking
helper pool. Kascada deliberately bounds that pool and returns owned errors when
it is full. A refused shutdown cannot wake an already submitted read; releasing
its buffer or calling that a successful drain would violate the lifecycle contract.

Polling ShutdownSocket now executes the socket control syscall as an immediate
operation, like the polling driver's existing immediate nonblocking socket data
calls. CloseSocket checks SO_LINGER: sockets without positive linger close as an
immediate operation; positive linger retains upstream's helper path. Session
construction excludes positive linger and requires exclusive control of the
socket. File I/O and sync remain off the owner executor. Native mode continues to
use io_uring Shutdown and Close operations.

This change gives the supported session cleanup path independence from file-helper
saturation. It does not promise bounded peer delivery, arbitrary externally
configured linger behavior, or recovery from a catastrophic driver failure. The
fixture tests must demonstrate shutdown and actual descriptor retirement while
both helper execution and its queue are occupied.
