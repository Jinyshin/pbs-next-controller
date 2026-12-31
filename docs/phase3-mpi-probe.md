# Phase 3 MPI probes on two workers

## Scope

An operator can enable one UID-pinned group in `pbs-next-pbsworks` with
`PBS_VSCATTER_PROBE` at controller startup. The default is off. Each member
uses one Pod and one PBS vscatter chunk on a distinct Kubernetes worker.
The two chunks belong to one PBS job. Both members and their Allocation
must be provisioned and pinned by UID. Trials use the pinned image, UID/GID
1001 and 256 MiB per Pod. CPU values are aggregate requests and limits.

| MPILayout | Ranks on first / second worker | CPUs per Pod | Total ranks |
| --- | --- | --- | --- |
| Omitted | 0 / 1 | 1 | 2 |
| vscatter-2x2x1 | 0, 1 / 2, 3 | 2 | 4 |

Worker order follows the pinned PBS placement. The four-rank option requires
AutoMPI for dispatch or RecoverJobID for recovery. Use exactly one mode.
The lab planner and launcher are separate tools. This probe supports two
fixed layouts. It does not provide a general MPI submission interface.

## Dispatch and recovery

The controller that wins the transition to `LaunchClaimed` may send one
request to a separately provisioned, trusted local adapter. The operator must
start that adapter before enabling the trial. The controller binary does not
install the adapter, manage SSH, or grant exec rights. Without the adapter,
there is no MPI execution. Never turn on AutoMPI for recovery.

The local Unix packet socket is scoped to the Allocation UID. The four-rank
socket uses the suffix `-4.sock` and a separate response format. Both endpoints
must check their peer credentials. The adapter validates the current controller
and Lease, Allocation version, job and session, both Pod versions, workers,
node UIDs, IPs and containers before dispatching the fixed program as the
tenant. The adapter must refuse a stale request. The controller waits at most
40 seconds for evidence. This budget is for a short test.

A verified receipt can record success for either layout. Only the two-rank
protocol also records the controlled rank 1 exit 73. A lost reply cannot
authorize a second dispatch. Four-rank recovery requires a matching job
and an existing launch claim. A missing result means unknown. Released
records resource cleanup only. The probe uses the existing Pod controller
and release status update. The MPI event source is registered only for
explicit AutoMPI trials.

## Lab observations before source integration

| PBS job | Scenario | Observed result |
| --- | --- | --- |
| 386 | Automatic dispatch | Two ranks verified, sum 50005000, exit 0 |
| 387 | Injected rank 1 failure | Exit 73 preserved through Released |
| 388 | Controller stopped during MPI | New exchange after stop, completion before election, no acknowledgment, no replay, recovery-only cleanup |
| 390 | Automatic dispatch | Four ranks verified, sum 50005000, exit 0 |
| 391 | Injected rank 3 failure | Local exit 73, four rank PIDs gone, acknowledgment withheld, outcome unknown |
| 392 | Controller stopped during MPI | Four ranks verified a new challenge after stop and finished before election. Success was unacknowledged. The successor released the job without a second launch barrier. |

Job 388 used a C6C recovery-only successor. Job 392 used F3 on both sides
with the successor restricted to that job. In both tests the PBS server and
launcher stayed active. Long-running MPI across an elected successor,
launcher loss, PBS server failover, more than two workers and GPU workloads
require separate validation. Observed timings include the test adapter.

## Regression checks

Run `go test -count=1 ./...` and `go vet ./...` on Linux. The peer test needs
local Unix packet sockets. TestP3E6Handoff covers the original recovery
path. TestP3F3 checks framing, layout separation, placement and recovery.
BenchmarkP3C6CCheck, BenchmarkP3E1Active and BenchmarkP3F3Active measure
individual code paths. Measure total service CPU separately.
