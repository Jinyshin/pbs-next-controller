package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"pbs-next-controller/internal/pbs"
)

const retryKey = "pbs-next.io/rerun"

type rerunClient interface {
	ListNodes(context.Context) ([]pbs.VNode, error)
	RerunJob(context.Context, pbs.JobID) error
}

// Sent is the last execution for which a command may have reached PBS.
// Persist before sending: an ambiguous result must survive leader changes.
type retryState struct {
	UID           string
	Job           pbs.JobID
	Worker        string
	Run           int
	Sent          int
	Attempts      int
	After         time.Time
	StartFailures int
	SentAt        time.Time
	NextPoll      time.Time
	Queued        bool
}

func readRetry(p *corev1.Pod, id pbs.JobID) (retryState, error) {
	var state retryState
	raw, ok := p.Annotations[retryKey]
	if !ok {
		return state, nil
	}
	if json.Unmarshal([]byte(raw), &state) != nil || state.UID != string(p.UID) || state.Job != id ||
		state.Run <= 0 || state.Sent < 0 || state.Sent > state.Run || state.Worker == "" || state.StartFailures < 0 || state.Attempts < 0 || state.After.IsZero() {
		return state, fmt.Errorf("invalid rerun record for %s", id)
	}
	return state, nil
}

func (r *PodReconciler) saveRetry(ctx context.Context, p *corev1.Pod, state retryState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	before := p.DeepCopy()
	p.Annotations[retryKey] = string(raw)
	return r.save(ctx, before, p)
}

func (r *PodReconciler) matchesPlaceholder(p *corev1.Pod, a pbs.AllocationResult) bool {
	return p.UID != "" && p.Annotations[IntentKey] == string(p.UID) && p.Annotations[JobIDKey] == string(a.JobID) &&
		controllerutil.ContainsFinalizer(p, Finalizer) && p.Labels[Managed] == "true" &&
		hasGate(p) && p.Spec.NodeName == "" && p.DeletionTimestamp == nil && !terminal(p) &&
		a.JobID.Validate() == nil && a.PBSState == "R" && a.Status == "allocated" && a.NCPUs == 1 && a.SleepInfinity &&
		a.Owner != "" && a.Owner == r.RerunOwner && a.Name == "pn-"+strings.ReplaceAll(string(p.UID), "-", "")
}

// Do not reclaim a second reservation on this worker while the first is unresolved.
func (r *PodReconciler) workerRetryPending(ctx context.Context, worker string, uid string) (bool, error) {
	var pods corev1.PodList
	if err := r.Reader.List(ctx, &pods); err != nil {
		return false, err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if (p.Namespace != Namespace && p.Namespace != UserNamespace) || string(p.UID) == uid || !hasGate(p) || p.Annotations[retryKey] == "" {
			continue
		}
		state, err := readRetry(p, pbs.JobID(p.Annotations[JobIDKey]))
		if err != nil {
			return false, err
		}
		if state.Worker != worker || state.Sent != state.Run || state.Queued {
			continue
		}
		if r.retryNow().Before(state.NextPoll) {
			return true, nil
		}
		a, err := r.Allocation.GetAllocation(ctx, state.Job)
		if err != nil {
			return false, err
		}
		if a.PBSState != "Q" && a.PBSState != "F" && a.RunCount <= state.Sent {
			return true, nil
		}
	}
	return false, nil
}

// Cross-check the controller-owned Allocation, independently of Pod annotations.
func (r *PodReconciler) verifyRetryJob(ctx context.Context, p *corev1.Pod, a pbs.AllocationResult) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)
	key := client.ObjectKey{Namespace: p.Namespace, Name: "pod-" + string(p.UID)}
	if err := r.Reader.Get(ctx, key, obj); err != nil {
		return err
	}
	uid, _, _ := unstructured.NestedString(obj.Object, "spec", "podUID")
	id, _, _ := unstructured.NestedString(obj.Object, "status", "jobID")
	cpu, _, _ := unstructured.NestedInt64(obj.Object, "spec", "cpu")
	if uid != string(p.UID) || id != string(a.JobID) || cpu != int64(a.K8sCPU) || obj.GetDeletionTimestamp() != nil {
		return fmt.Errorf("allocation does not confirm ownership of %s", a.JobID)
	}
	if r.HA != nil {
		if _, err := r.HA.Check(ctx); err != nil {
			return err
		}
	}
	latest, err := r.Allocation.GetAllocation(ctx, a.JobID)
	if err != nil {
		return err
	}
	if latest != a {
		return fmt.Errorf("PBS execution changed for %s", a.JobID)
	}
	return ctx.Err()
}

func (r *PodReconciler) handleCPUConflict(ctx context.Context, p *corev1.Pod, node *corev1.Node, a pbs.AllocationResult, state retryState) error {
	log := ctrl.LoggerFrom(ctx).WithValues("jobID", a.JobID, "runCount", a.RunCount)
	if !r.matchesPlaceholder(p, a) || !a.Rerunnable || a.RunCount < 1 || a.RunCount >= 20 {
		log.Info("WARNING: automatic rerun blocked; check identity, Rerunable and run_count (limit 20)", "rerunnable", a.Rerunnable)
		return nil
	}
	if state.Run > a.RunCount {
		return fmt.Errorf("stale execution for %s", a.JobID)
	}
	if state.Run != a.RunCount || state.Worker != a.Worker {
		if err := r.SyncWorker(ctx, a.Worker); err != nil {
			return err
		}
		state.UID = string(p.UID)
		state.Job = a.JobID
		state.Run = a.RunCount
		state.Worker = a.Worker
		state.StartFailures = 0
		state.After = r.retryNow().Add(3 * time.Second << min(state.Attempts, 3))
		return r.saveRetry(ctx, p, state)
	}
	if r.retryNow().Before(state.After) {
		return nil
	}
	busy, err := r.workerRetryPending(ctx, a.Worker, string(p.UID))
	if err != nil || busy {
		return err
	}
	if err := r.SyncWorker(ctx, a.Worker); err != nil {
		return err
	}
	nodes, err := r.Rerun.ListNodes(ctx)
	if err != nil {
		return err
	}
	over := false
	for _, v := range nodes {
		if v.Name == a.VNode && v.Worker == a.Worker && !v.IsOffline() && v.AssignedK8sCPU >= a.K8sCPU && v.AssignedK8sCPU > v.AvailableK8sCPU {
			over = true
		}
	}
	if !over {
		return nil
	}
	var current corev1.Node
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(node), &current); err != nil {
		return err
	}
	if current.UID != node.UID || current.Spec.Unschedulable || current.Labels["kubernetes.io/hostname"] != a.Worker {
		return nil
	}
	ready := false
	for _, c := range current.Status.Conditions {
		if c.Type == corev1.NodeReady {
			ready = c.Status == corev1.ConditionTrue
		}
	}
	used, err := r.projectedCPUMilli(ctx, a.Worker, p)
	if err != nil || !ready || used <= current.Status.Allocatable.Cpu().MilliValue() {
		return err
	}
	if err := r.verifyRetryJob(ctx, p, a); err != nil {
		return err
	}
	previous := state
	state.SentAt = r.retryNow()
	state.NextPoll = time.Time{}
	state.Queued = false
	state.Sent = a.RunCount
	state.Attempts++
	if err := r.saveRetry(ctx, p, state); err != nil {
		return err
	}
	// The optimistic patch is the last Pod version check. Never resend on timeout.
	if err := r.Rerun.RerunJob(ctx, a.JobID); err != nil {
		if errors.Is(err, pbs.ErrNotStarted) {
			// Revert only this attempt, using the resourceVersion returned by saveRetry.
			delay := 3 * time.Second << min(previous.StartFailures, 3)
			previous.StartFailures++
			previous.After = r.retryNow().Add(delay)
			log.Error(err, "qrerun did not start; recheck before retry", "delay", delay)
			return r.saveRetry(ctx, p, previous)
		}
		log.Error(err, "qrerun outcome unknown; observing PBS without resending")
		return nil
	}
	log.Info("Requested PBS placeholder rerun", "worker", a.Worker)
	return nil
}

const (
	rerunWarningAfter = time.Minute
	rerunSlowPoll     = 30 * time.Second
)

func (r *PodReconciler) retryNow() time.Time {
	if r.retryClock != nil {
		return r.retryClock()
	}
	return time.Now()
}

func (s retryState) inFlight() bool { return s.Sent > 0 && s.Sent == s.Run }

// A timeout is a reason to alert, never proof that the command was lost.
func (r *PodReconciler) waitForRerun(ctx context.Context, p *corev1.Pod, s retryState, reason string, urgent bool) (ctrl.Result, error) {
	now := r.retryNow()
	// A confirmed Q ends the old timer. A later outage gets its own window.
	if !urgent && s.Queued && s.NextPoll.IsZero() {
		s.Queued = false
		s.SentAt = now
		if err := r.saveRetry(ctx, p, s); err != nil {
			return ctrl.Result{}, err
		}
	}
	if !urgent && s.NextPoll.IsZero() && now.Sub(s.SentAt) < rerunWarningAfter {
		return ctrl.Result{RequeueAfter: min(3*time.Second, s.SentAt.Add(rerunWarningAfter).Sub(now))}, nil
	}
	msg := fmt.Sprintf("qrerun %s run %d: %s; automatic resend blocked", s.Job, s.Sent, reason)
	if err := r.recordAllocation(ctx, p, "Uncertain", map[string]interface{}{"message": msg}); err != nil {
		return ctrl.Result{}, err
	}
	first := s.NextPoll.IsZero()
	s.NextPoll = now.Add(rerunSlowPoll)
	if err := r.saveRetry(ctx, p, s); err != nil {
		return ctrl.Result{}, err
	}
	if first {
		ctrl.LoggerFrom(ctx).Error(pbs.ErrUncertain, "Check PBS rerun manually", "jobID", s.Job, "run", s.Sent, "reason", reason)
	}
	return ctrl.Result{RequeueAfter: rerunSlowPoll}, nil
}

// Q proves requeue, not a new execution. Keep the previous run as a fence.
func (r *PodReconciler) resolveRerun(ctx context.Context, p *corev1.Pod, s *retryState, a pbs.AllocationResult) error {
	if err := r.recordAllocation(ctx, p, "Submitted", map[string]interface{}{"message": ""}); err != nil {
		return err
	}
	s.NextPoll = time.Time{}
	s.Queued = a.PBSState == "Q"
	if !s.Queued {
		s.Run = a.RunCount
		s.Worker = a.Worker
		s.StartFailures = 0
		s.After = r.retryNow().Add(3 * time.Second << min(s.Attempts, 3))
	}
	return r.saveRetry(ctx, p, *s)
}
