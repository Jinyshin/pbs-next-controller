# Phase 3 two-rank MPI probe

## Scope

An operator can enable a single two-rank group in `pbs-next-pbsworks` using the
existing `PBS_VSCATTER_PROBE` startup setting. The default is off. Both members
and their Allocation must be provisioned and pinned by UID. The trial uses
UID/GID 1001, the pinned MPI image, two distinct Kubernetes workers and one
PBS job with two one-CPU vscatter chunks. The image, tenant and rank count are
fixed. A general-purpose MPI submission interface is outside this scope.

## Dispatch and recovery

The controller that wins the transition to `LaunchClaimed` may send one
request to a separately provisioned, trusted local adapter. The operator must
start that adapter before enabling the trial. The controller binary does not
install the adapter, manage SSH, or grant exec rights. Without the adapter,
there is no MPI execution. Never turn on AutoMPI for recovery.

The local Unix packet socket is scoped to the Allocation UID. Both endpoints
must check their peer credentials. The adapter validates the current controller
and Lease, Allocation version, job and session, both Pod versions, workers,
node UIDs, IPs and containers before dispatching the fixed program as the
tenant. The adapter must refuse a stale request. The controller waits at most
40 seconds for evidence. This budget is for a short test.

A verified receipt can record success or the controlled rank 1 exit 73.
A lost reply cannot authorize a second dispatch. A successor configured only
with RecoverJobID can clean up the pinned group without an MPI result.
A missing result means unknown. Released records resource cleanup only.
The probe uses the existing Pod controller and release status update.
The MPI event source is registered only for explicit AutoMPI trials.

## Lab observations before source integration

| PBS job | Scenario | Observed result |
| --- | --- | --- |
| 386 | Automatic dispatch | Two ranks verified, sum 50005000, exit 0 |
| 387 | Injected rank 1 failure | Exit 73 preserved through Released |
| 388 | Controller stopped during MPI | New exchange after stop, completion before election, no acknowledgment, no replay, recovery-only cleanup |

Job 388 used the trial controller and a C6C recovery-only successor.
The PBS server stayed active. The launcher remained available. Long-running
MPI across an elected successor, launcher loss, PBS server failover and GPU
workloads require separate validation. The observed timings include the test
adapter and should not be used as application throughput measurements.

## Regression checks

Run `go test -count=1 ./...` and `go vet ./...` on Linux. The peer test needs
local Unix packet sockets. `TestP3E6Handoff` exercises a canceled leader,
a mismatched recovery job and a successor with MPI support. The ordinary
path can be measured with `BenchmarkP3C6CCheck` and the in-memory wait path
with `BenchmarkP3E1Active`. Neither benchmark measures total service CPU.
