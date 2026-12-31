package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
)

const mpiBudget = 40 * time.Second

// An opt-in in-process event source. Register once before Pod workers
// start. No additional API watch, periodic wakeup or standby goroutine.
type mpiDispatch struct {
	layout string
	start  func(*mpiAttempt)
	send   func(context.Context, mpiRequest) string
	active *mpiAttempt
	result string
}

type mpiAttempt struct {
	launch   *scatterLaunch
	deadline time.Time
	done     chan string
	cancel   context.CancelFunc
}

func newMPIDispatch() *mpiDispatch { return &mpiDispatch{send: mpiSend} }

func (r *PodReconciler) MPIEnabled() bool { return r.probe != nil && r.probe.mpi != nil }

// Implements source.Source. Only the existing Reconcile winner may offer.
// The controller's lifetime bounds the task, independently of a single
// Reconcile. Do not block SyncLock on the adapter or on a worker.
func (d *mpiDispatch) Start(ctx context.Context, q workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
	if d.start != nil || q == nil {
		return fmt.Errorf("invalid MPI event source")
	}
	d.start = func(a *mpiAttempt) {
		task, cancel := context.WithDeadline(ctx, a.deadline)
		a.cancel = cancel
		go func() {
			defer cancel()
			d.run(task, a)
			if ctx.Err() == nil {
				var req ctrl.Request
				req.Namespace = "pbs-next-pbsworks"
				req.Name = a.launch.ranks[0].name
				q.Add(req)
			}
		}()
	}
	return nil
}

// Do not collapse an unknown receipt into a successful smaller job.
func (d *mpiDispatch) accepts(result string) bool {
	switch d.layout {
	case "":
		return result == mpiOK || result == mpiRank73
	case mpiLayout4:
		return result == mpiOK4
	default:
		return false
	}
}

func (d *mpiDispatch) run(task context.Context, a *mpiAttempt) {
	l := a.launch
	req := mpiRequest{Layout: d.layout, Allocation: string(l.allocation), ClaimRV: l.claimRV, Job: string(l.job), Session: l.session}
	for i, p := range l.ranks {
		req.Pair[i] = mpiPeer{p.name, string(p.uid), p.version, p.worker, string(p.nodeUID), p.ip.String(), p.containerID}
	}
	result := mpiUnknown
	if task.Err() == nil && time.Until(a.deadline) > mpiBudget-5*time.Second {
		if reply := d.send(task, req); task.Err() == nil && d.accepts(reply) {
			result = reply
		}
	}
	ctrl.LoggerFrom(task).Info("VScatter MPI dispatch completed", "allocation", req.Allocation, "jobID", req.Job, "session", req.Session, "outcome", result)
	a.done <- result
}

func (d *mpiDispatch) offer(l *scatterLaunch) bool {
	if d.start == nil || d.active != nil || l == nil || len(l.ranks) != 2 || l.claimRV == "" || !scatterUUID(l.allocation) || l.job.Validate() != nil || l.session <= 0 {
		return false
	}
	deadline := time.Now().Add(mpiBudget)
	a := &mpiAttempt{launch: l, deadline: deadline, done: make(chan string, 1)}
	d.active = a
	d.start(a)
	return true
}

func (d *mpiDispatch) abort() {
	if a := d.active; a != nil && d.result == "" {
		a.cancel()
		d.result = mpiUnknown
	}
}

func (d *mpiDispatch) matches(obj *unstructured.Unstructured) bool {
	if d.active == nil {
		return false
	}
	l := d.active.launch
	st, _ := obj.Object["status"].(map[string]any)
	md, ok := obj.Object["metadata"].(map[string]any)
	return ok && md["uid"] == string(l.allocation) && md["resourceVersion"] == l.claimRV && md["deletionTimestamp"] == nil &&
		st["phase"] == "LaunchClaimed" && st["launchClaimed"] == true && st["deleteClaimed"] == nil &&
		st["jobID"] == string(l.job) && st["sessionID"] == int64(l.session)
}

func (d *mpiDispatch) wait(now time.Time, obj *unstructured.Unstructured, p *corev1.Pod) time.Duration {
	a := d.active
	if a == nil || d.result != "" {
		return 0
	}
	left := a.deadline.Sub(now)
	if left > 0 && left <= mpiBudget && d.matches(obj) && p.DeletionTimestamp == nil && !terminal(p) {
		for _, r := range a.launch.ranks {
			if p.UID == r.uid && p.Name == r.name && p.ResourceVersion == r.version && p.Spec.NodeName == r.worker {
				select {
				case d.result = <-a.done:
					return 0
				default:
					return left
				}
			}
		}
	}
	d.abort()
	return 0
}

func (d *mpiDispatch) outcome(obj *unstructured.Unstructured) string {
	if d.matches(obj) && d.accepts(d.result) {
		return d.result
	}
	return mpiUnknown
}
