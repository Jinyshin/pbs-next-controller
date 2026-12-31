package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Only a complete persisted allocation can authorize group cleanup. Never
// reconstruct a missing pin, adopt a same-name Pod or guess a job from qstat.
type scatterRelease struct {
	*scatterGroup
	obj     *unstructured.Unstructured
	phase   string
	req     pbs.VScatterRequest
	session int64
	claimed bool
}

func (r *PodReconciler) pinnedRelease(obj *unstructured.Unstructured) (*scatterRelease, error) {
	g, err := r.scatterGroup(obj)
	if err != nil {
		return nil, err
	}
	st, _ := obj.Object["status"].(map[string]any)
	phase, _ := st["phase"].(string)
	launch, hasLaunch := st["launchClaimed"]
	claim, hasClaim := st["deleteClaimed"]
	if (hasClaim && (claim != true || (phase != "Releasing" && phase != "Released"))) || (hasLaunch && launch != true) {
		return nil, fmt.Errorf("invalid scatter claims")
	}
	switch phase {
	case "Allocated", "Staging":
		if hasLaunch {
			return nil, fmt.Errorf("unexpected launch claim")
		}
	case "LaunchClaimed", "Running":
		if !hasLaunch {
			return nil, fmt.Errorf("missing launch claim")
		}
	case "Releasing", "Released":
	default:
		return nil, fmt.Errorf("cannot release unconfirmed group phase %q", phase)
	}
	for _, key := range []string{"worker", "nodeUID", "vnode"} {
		if _, ok := st[key]; ok {
			return nil, fmt.Errorf("mixed scatter status")
		}
	}
	id, _ := st["jobID"].(string)
	sid, _ := st["sessionID"].(int64)
	pins, _ := st["placements"].([]any)
	if sid <= 0 || pbs.JobID(id).Validate() != nil || len(pins) != len(g.targets) {
		return nil, fmt.Errorf("incomplete scatter pins")
	}
	seenWorkers, seenUIDs := map[string]bool{}, map[string]bool{}
	for i, raw := range pins {
		pin, _ := raw.(map[string]any)
		w, _ := pin["worker"].(string)
		uid, _ := pin["nodeUID"].(string)
		if w == "" || uid == "" || seenWorkers[w] || seenUIDs[uid] || pin["vnode"] != "k8s-"+w || pin["ncpus"] != int64(g.cpu) {
			return nil, fmt.Errorf("invalid scatter pin %d", i)
		}
		seenWorkers[w], seenUIDs[uid] = true, true
		g.targets[i].worker = w
		g.targets[i].nodeUID = types.UID(uid)
	}
	req := pbs.VScatterRequest{JobID: pbs.JobID(id), Name: "pn-" + strings.ReplaceAll(string(g.targets[0].uid), "-", ""),
		Owner: r.tenantOwner(obj.GetNamespace()), Chunks: len(g.targets), CPUsPerChunk: g.cpu}
	return &scatterRelease{g, obj, phase, req, sid, hasClaim}, nil
}

func (s *scatterRelease) matches(a pbs.VScatterAllocation) bool {
	if a.Request != s.req || (a.PBSState != "R" && a.PBSState != "F") || int64(a.SessionID) != s.session || len(a.Placements) != len(s.targets) {
		return false
	}
	for i, c := range a.Placements {
		if c.Worker != s.targets[i].worker || c.VNode != "k8s-"+c.Worker || c.NCPUs != s.cpu {
			return false
		}
	}
	return true
}

func (s *scatterRelease) snapshot(ctx context.Context, reader client.Reader) ([]*corev1.Pod, error) {
	var list corev1.PodList
	if err := reader.List(ctx, &list, client.InNamespace(s.obj.GetNamespace())); err != nil {
		return nil, err
	}
	if list.Continue != "" {
		return nil, fmt.Errorf("incomplete rank snapshot")
	}
	pods := make([]*corev1.Pod, len(s.targets))
	for i := range list.Items {
		p := &list.Items[i]
		rank, ok := s.rank[p.Name]
		ours := p.Annotations[scatterGroupKey] == string(s.obj.GetUID())
		if !ok && !ours {
			continue
		}
		if !ok || !ours || p.Namespace != s.obj.GetNamespace() || pods[rank] != nil || p.UID != s.targets[rank].uid ||
			p.ResourceVersion == "" || p.Labels[Managed] != "true" || p.Spec.RestartPolicy != corev1.RestartPolicyNever ||
			len(p.Spec.Containers) != 1 || len(p.Spec.InitContainers)+len(p.Spec.EphemeralContainers) != 0 ||
			p.Annotations[DeleteKey] != "" || p.Annotations[ReleaseKey] != "" || p.Annotations["pbs-next.io/rerun"] != "" {
			return nil, fmt.Errorf("unsafe group member %s", p.Name)
		}
		intent, job := "", ""
		if rank == 0 {
			intent, job = string(p.UID), string(s.req.JobID)
		}
		if p.Annotations[IntentKey] != intent || p.Annotations[JobIDKey] != job {
			return nil, fmt.Errorf("rank %d job changed", rank)
		}
		if s.phase == "Released" {
			if p.DeletionTimestamp == nil {
				return nil, fmt.Errorf("live rank after release")
			}
			if !controllerutil.ContainsFinalizer(p, Finalizer) {
				continue
			}
		} else if !controllerutil.ContainsFinalizer(p, Finalizer) {
			return nil, fmt.Errorf("missing rank finalizer")
		}
		worker := s.targets[rank].worker
		if hasGate(p) {
			if len(p.Spec.SchedulingGates) != 1 || p.Spec.NodeName != "" || len(p.Spec.NodeSelector) != 0 || p.Annotations[WorkerKey] != "" {
				return nil, fmt.Errorf("invalid waiting rank %d", rank)
			}
		} else if s.phase == "Allocated" || len(p.Spec.SchedulingGates) != 0 || p.Annotations[WorkerKey] != worker ||
			len(p.Spec.NodeSelector) != 1 || p.Spec.NodeSelector[corev1.LabelHostname] != worker || (p.Spec.NodeName != "" && p.Spec.NodeName != worker) {
			return nil, fmt.Errorf("changed rank %d placement", rank)
		}
		pods[rank] = p
	}
	if s.phase != "Released" {
		for i, p := range pods {
			if p == nil {
				return nil, fmt.Errorf("missing rank %d before release", i)
			}
		}
	}
	return pods, nil
}

// A terminating container is not a stopped container. A rank whose gate
// was removed just before a crash may never have bound to a worker.
func scatterStopped(p *corev1.Pod) bool {
	if p.DeletionTimestamp == nil {
		return false
	}
	if p.Spec.NodeName == "" {
		return (hasGate(p) || pendingCancellation(p)) && p.Status.Phase == corev1.PodPending &&
			p.Status.StartTime == nil && p.Status.PodIP == "" && p.Status.HostIP == "" && len(p.Status.PodIPs)+len(p.Status.HostIPs) == 0 &&
			len(p.Status.ContainerStatuses)+len(p.Status.InitContainerStatuses)+len(p.Status.EphemeralContainerStatuses) == 0
	}
	if !terminal(p) || len(p.Status.ContainerStatuses) != 1 {
		return false
	}
	c := p.Status.ContainerStatuses[0]
	return c.Name == p.Spec.Containers[0].Name && c.State.Terminated != nil && c.State.Running == nil && c.State.Waiting == nil && !c.Ready
}

func (s *scatterRelease) checkNodes(ctx context.Context, reader client.Reader) error {
	var nodes corev1.NodeList
	if err := reader.List(ctx, &nodes); err != nil {
		return err
	}
	if nodes.Continue != "" {
		return fmt.Errorf("partial node list")
	}
	ready := make(map[string]types.UID, len(nodes.Items))
	for i := range nodes.Items {
		n := &nodes.Items[i]
		if _, dup := ready[n.Name]; dup {
			return fmt.Errorf("duplicate node")
		}
		ready[n.Name] = ""
		if n.DeletionTimestamp != nil || n.Labels[corev1.LabelHostname] != n.Name {
			continue
		}
		for _, c := range n.Status.Conditions {
			if c.Type == corev1.NodeReady {
				if ready[n.Name] != "" || c.Status != corev1.ConditionTrue {
					ready[n.Name] = ""
					break
				}
				ready[n.Name] = n.UID
			}
		}
	}
	for _, t := range s.targets {
		if ready[t.worker] != t.nodeUID {
			return fmt.Errorf("unconfirmed worker %s", t.worker)
		}
	}
	return nil
}

func (s *scatterRelease) persist(ctx context.Context, r *PodReconciler, phase string, claim bool) error {
	st := runtime.DeepCopyJSON(s.obj.Object["status"].(map[string]any))
	if s.phase == "LaunchClaimed" && phase == "Releasing" && r.MPIEnabled() && s.obj.GetUID() == r.probe.AllocationUID {
		// Carry the bounded outcome on the existing cleanup CAS. No extra write.
		st["message"] = r.probe.mpi.outcome(s.obj)
	}
	st["phase"] = phase
	st["updatedAt"] = time.Now().UTC().Format(time.RFC3339)
	if claim {
		st["deleteClaimed"] = true
	}
	next, err := r.patchScatterStatus(ctx, s.obj, s.phase, st)
	if err != nil {
		return err
	}
	s.obj, s.phase, s.claimed = next, phase, s.claimed || claim
	return nil
}

// One pass, invoked only by a group supervisor, never by a rank. A fresh
// explicit cancellation must refer to the exact revision the caller saw.
// A persisted release can resume on another leader without that intent.
func (r *PodReconciler) releaseScatter(ctx context.Context, expected *unstructured.Unstructured, cancel bool) (ctrl.Result, error) {
	if expected == nil || expected.GroupVersionKind() != allocationGVK || expected.GetUID() == "" || r.Reader == nil || r.Client == nil || r.SyncLock == nil || r.HA == nil {
		return ctrl.Result{}, fmt.Errorf("missing release prerequisites")
	}
	r.SyncLock.Lock()
	defer r.SyncLock.Unlock()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(expected), obj); err != nil {
		return ctrl.Result{}, err
	}
	if obj.GetUID() != expected.GetUID() {
		return ctrl.Result{}, fmt.Errorf("replaced group")
	}
	return r.releaseScatterLocked(ctx, obj, expected, cancel)
}

// Both entry points hold SyncLock and supply a direct Allocation read.
func (r *PodReconciler) releaseScatterLocked(ctx context.Context, obj, expected *unstructured.Unstructured, cancel bool) (ctrl.Result, error) {
	s, err := r.pinnedRelease(obj)
	if err != nil {
		return ctrl.Result{}, err
	}
	key := "scatter-release/" + string(obj.GetUID())
	wait := ctrl.Result{RequeueAfter: 3 * time.Second}
	pods, err := s.snapshot(ctx, r.Reader)
	if err != nil {
		r.HA.forget(key)
		return ctrl.Result{}, err
	}
	if s.phase == "Released" {
		return ctrl.Result{}, r.finishScatter(ctx, pods)
	}
	if s.phase != "Releasing" {
		if expected.GetResourceVersion() != obj.GetResourceVersion() {
			return ctrl.Result{}, fmt.Errorf("stale release request")
		}
		allSucceeded := true
		for _, p := range pods {
			// Staging is performed synchronously under SyncLock. Never reopen
			// a remaining gate in a partially committed batch.
			allSucceeded = allSucceeded && p.Status.Phase == corev1.PodSucceeded
			if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || (s.phase == "Staging" && (hasGate(p) || terminal(p))) {
				cancel = true
			}
		}
		// An early successful rank does not cancel a still-running peer.
		if !cancel && !allSucceeded {
			return ctrl.Result{}, nil
		}
		if _, err := r.HA.Check(ctx); err != nil {
			return ctrl.Result{}, err
		}
		if err := s.persist(ctx, r, "Releasing", false); err != nil {
			return ctrl.Result{}, err
		}
	}
	stopped := true
	for _, p := range pods {
		if p.DeletionTimestamp == nil {
			uid, rv := p.UID, p.ResourceVersion
			if err := r.Delete(ctx, p, client.Preconditions{UID: &uid, ResourceVersion: &rv}); err != nil {
				return ctrl.Result{}, err
			}
			stopped = false
		} else if !scatterStopped(p) {
			stopped = false
		}
	}
	if !stopped {
		r.HA.forget(key)
		return wait, nil
	}
	result, err := r.releaseScatterPBS(ctx, s, pods, key)
	if err != nil {
		r.HA.forget(key)
	}
	return result, err
}

func (r *PodReconciler) releaseScatterPBS(ctx context.Context, s *scatterRelease, pods []*corev1.Pod, key string) (ctrl.Result, error) {
	wait := ctrl.Result{RequeueAfter: 3 * time.Second}
	source, ok := r.Allocation.(pbs.VScatterReader)
	if !ok {
		return ctrl.Result{}, fmt.Errorf("missing group reader")
	}
	jobs, err := r.jobsFor(s.obj.GetNamespace())
	if err != nil {
		return ctrl.Result{}, err
	}
	host, err := r.HA.Check(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	a, err := source.GetVScatterAllocation(ctx, s.req)
	if err != nil {
		return ctrl.Result{}, err
	}
	if a.Request == s.req && a.PBSState == "E" {
		r.HA.forget(key)
		return wait, nil
	}
	if !s.matches(a) {
		return ctrl.Result{}, fmt.Errorf("missing or changed PBS group evidence")
	}
	if a.PBSState == "F" {
		listed, err := jobs.ListJobs(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		for _, j := range listed {
			if j.ID == s.req.JobID || j.Name == s.req.Name {
				return ctrl.Result{}, fmt.Errorf("PBS group still listed, retain finalizers")
			}
		}
	} else {
		r.HA.forget(key)
		if s.claimed {
			return ctrl.Result{}, fmt.Errorf("%w: group delete already claimed for %s, inspect if still running", pbs.ErrUncertain, s.req.JobID)
		}
	}
	if err := s.checkNodes(ctx, r.Reader); err != nil {
		return ctrl.Result{}, err
	}
	fresh, err := s.snapshot(ctx, r.Reader)
	if err != nil {
		return ctrl.Result{}, err
	}
	for i, p := range fresh {
		if p.ResourceVersion != pods[i].ResourceVersion || !scatterStopped(p) {
			return ctrl.Result{}, fmt.Errorf("rank %d changed during PBS lookup", i)
		}
	}
	if now, err := r.HA.Check(ctx); err != nil || host != now || ctx.Err() != nil {
		return ctrl.Result{}, errHAUncertain
	}
	if a.PBSState == "R" {
		// Persist before the one outbound mutation. If either reply is lost,
		// later passes only read PBS. A stuck R needs operator investigation.
		if err := s.persist(ctx, r, "Releasing", true); err != nil {
			return ctrl.Result{}, err
		}
		if now, err := r.HA.Check(ctx); err != nil || host != now || ctx.Err() != nil {
			return ctrl.Result{}, errHAUncertain
		}
		result, err := jobs.DeleteJob(ctx, s.req.JobID)
		if err != nil {
			return ctrl.Result{}, err
		}
		if result != pbs.DeleteRequested && result != pbs.DeleteAlreadyFinished {
			return ctrl.Result{}, pbs.ErrUncertain
		}
		return wait, nil
	}
	// Pins are immutable. A different revision starts a new observation.
	if !r.HA.confirm(key, host, s.obj.GetResourceVersion()) {
		return ctrl.Result{RequeueAfter: haConfirmWindow}, nil
	}
	if err := s.persist(ctx, r, "Released", false); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.finishScatter(ctx, fresh)
}

func (r *PodReconciler) finishScatter(ctx context.Context, pods []*corev1.Pod) error {
	for _, p := range pods {
		if p != nil && !scatterStopped(p) {
			return fmt.Errorf("rank %s still active", p.Name)
		}
	}
	for _, p := range pods {
		if p == nil {
			continue
		}
		next := p.DeepCopy()
		controllerutil.RemoveFinalizer(next, Finalizer)
		if err := r.save(ctx, p, next); err != nil {
			return err
		}
	}
	return nil
}
