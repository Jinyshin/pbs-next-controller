package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"pbs-next-controller/internal/config"
	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Operator-controlled allowlist for one pre-provisioned pair. This probe
// stops at the launch barrier unless the one-shot MPI adapter is enabled.
type scatterProbe struct {
	MPILayout                         string `json:"MPILayout,omitempty"`
	AutoMPI                           bool   `json:"AutoMPI,omitempty"`
	mpi                               *mpiDispatch
	Namespace                         string
	AllocationUID, AnchorUID, PeerUID types.UID
	UID, GID                          int64
	Image, ImageID                    string
	RecoverJobID                      pbs.JobID
	profile                           scatterProfile
}

func scatterUUID(u types.UID) bool {
	if len(u) != 36 {
		return false
	}
	for i, c := range u {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return u != "00000000-0000-0000-0000-000000000000"
}

// ConfigureScatterProbe is called before manager startup only. Absence of
// PBS_VSCATTER_PROBE leaves the existing single-Pod controller unchanged.
func (r *PodReconciler) ConfigureScatterProbe(raw string) error {
	var v scatterProbe
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	if r.probe != nil || d.Decode(&v) != nil || d.Decode(new(any)) != io.EOF {
		return fmt.Errorf("invalid PBS_VSCATTER_PROBE configuration")
	}
	v.profile = scatterProfile{v.Image, v.ImageID, v.UID, v.GID}
	user, ok := config.TenantUsername(v.Namespace)
	_, static := r.Tenants[v.Namespace]
	_, evidence := r.Allocation.(scatterEvidence)
	if !ok || static || r.tenantOwner(v.Namespace) != user || r.DynamicTenants == nil || r.DynamicTenants.SubmitClient == nil ||
		r.DynamicTenants.Ready == nil || r.DynamicTenants.Client == nil || !r.WorkloadTypeEnabled || r.Reader == nil || r.Client == nil ||
		r.SyncLock == nil || r.HA == nil || !evidence || !v.profile.valid() || !strings.HasPrefix(v.Image, "localhost/") ||
		!scatterUUID(v.AnchorUID) || !scatterUUID(v.PeerUID) || !scatterUUID(v.AllocationUID) ||
		v.AnchorUID == v.PeerUID || v.AnchorUID == v.AllocationUID || v.PeerUID == v.AllocationUID ||
		(v.RecoverJobID != "" && v.RecoverJobID.Validate() != nil) {
		return fmt.Errorf("placement probe requires unique pinned UIDs, a trusted local image, HA and JIT tenant routing")
	}
	if v.MPILayout != "" && (v.MPILayout != mpiLayout4 || (!v.AutoMPI && v.RecoverJobID == "")) {
		return fmt.Errorf("unsupported MPI layout or missing execution mode")
	}
	if v.AutoMPI || v.MPILayout == mpiLayout4 {
		if (v.AutoMPI && v.RecoverJobID != "") || v.Namespace != "pbs-next-pbsworks" || v.UID != 1001 || v.GID != 1001 ||
			v.Image != "localhost/pbs-next-mpi:p3a2-c4af7f588d46" || v.ImageID != "sha256:933c6411014c2ac7487114e816509bb6f8357129a3ff5fba9bb604d10fa81361" {
			return fmt.Errorf("MPI requires a pinned lab profile and exclusive mode")
		}
	}
	if v.AutoMPI {
		v.mpi = newMPIDispatch()
		v.mpi.layout = v.MPILayout
	}
	r.probe = &v
	return nil
}

// Each of the two lab profiles uses one CPU per MPI process. Placement
// still owns exactly two Pods. Only the operator selects the layout.
func (v *scatterProbe) cpusPerMember() int {
	if v.MPILayout == mpiLayout4 {
		return 2
	}
	return 1
}

func (v *scatterProbe) member(p *corev1.Pod) bool {
	return p.Namespace == v.Namespace && (p.UID == v.AnchorUID || p.UID == v.PeerUID)
}

func (v *scatterProbe) matches(obj *unstructured.Unstructured, g *scatterGroup) bool {
	return obj.GetNamespace() == v.Namespace && obj.GetUID() == v.AllocationUID &&
		g.cpu == v.cpusPerMember() && len(g.targets) == 2 && g.targets[0].uid == v.AnchorUID && g.targets[1].uid == v.PeerUID
}

func (v *scatterProbe) resources(p *corev1.Pod) bool {
	if len(p.Spec.Containers) != 1 || p.Spec.Resources != nil || len(p.Spec.Overhead) != 0 {
		return false
	}
	c := p.Spec.Containers[0].Resources
	cpu := int64(v.cpusPerMember())
	return len(c.Requests) == 2 && len(c.Limits) == 2 && c.Requests.Cpu().CmpInt64(cpu) == 0 && c.Limits.Cpu().CmpInt64(cpu) == 0 &&
		c.Requests.Memory().CmpInt64(256<<20) == 0 && c.Limits.Memory().CmpInt64(256<<20) == 0
}

func probeJob(g *scatterGroup, id pbs.JobID, owner string) pbs.VScatterRequest {
	return pbs.VScatterRequest{JobID: id, Name: "pn-" + strings.ReplaceAll(string(g.targets[0].uid), "-", ""),
		Owner: owner, Chunks: len(g.targets), CPUsPerChunk: g.cpu}
}

// Reconcile already owns SyncLock. Both rank events drive one Allocation.
// Status changes are not watched: bounded requeues bridge only transitions
// without Pod events and the period while PBS is assigning the pair.
func (r *PodReconciler) reconcileProbe(ctx context.Context, p *corev1.Pod) (ctrl.Result, error) {
	v := r.probe
	var done ctrl.Result
	next := ctrl.Result{RequeueAfter: time.Second}
	if p.Annotations[scatterGroupKey] != string(v.AllocationUID) || !controllerutil.ContainsFinalizer(p, Finalizer) || p.Labels[Managed] != "true" {
		return done, reconcile.TerminalError(fmt.Errorf("missing trusted probe membership"))
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)
	key := client.ObjectKey{Namespace: v.Namespace, Name: "group-" + string(v.AnchorUID)}
	if err := r.Reader.Get(ctx, key, obj); err != nil {
		return done, err
	}
	g, err := r.scatterGroup(obj)
	if err != nil || !v.matches(obj, g) {
		return done, reconcile.TerminalError(fmt.Errorf("probe identity mismatch"))
	}
	rank, ok := g.rank[p.Name]
	if !ok || g.targets[rank].uid != p.UID {
		return done, reconcile.TerminalError(fmt.Errorf("unexpected probe rank"))
	}
	st, _ := obj.Object["status"].(map[string]any)
	phase, _ := st["phase"].(string)
	if v.mpi != nil && phase != "LaunchClaimed" {
		v.mpi.abort()
	}
	if v.RecoverJobID != "" && phase != "Submitting" && st["jobID"] != string(v.RecoverJobID) {
		return done, reconcile.TerminalError(fmt.Errorf("recovery cannot start or replace a job"))
	}
	// Four-rank recovery is limited to a consumed launch claim. Never
	// remove scheduling gates or start a new attempt in recovery mode.
	if v.MPILayout == mpiLayout4 && v.RecoverJobID != "" &&
		(st["launchClaimed"] != true || (phase != "LaunchClaimed" && phase != "Releasing" && phase != "Released")) {
		return done, reconcile.TerminalError(fmt.Errorf("four-rank recovery needs an existing launch claim"))
	}
	switch phase {
	case "Pending":
		id, err := r.submitScatterOnce(ctx, obj)
		if err != nil {
			if id != "" {
				ctrl.LoggerFrom(ctx).Info("Verify group submission receipt", "jobID", id, "allocation", obj.GetUID())
			}
			return done, err
		}
		return next, nil
	case "Submitting", "Submitted":
		return r.pinProbe(ctx, obj, g, phase, st, p)
	case "Allocated", "Staging":
		// Re-evaluate incomplete transitions under the same lock. Never
		// restart a partially staged batch. Cleanup uses C5's fresh reads.
		if p.DeletionTimestamp != nil || terminal(p) || (phase == "Staging" && hasGate(p)) {
			return r.releaseScatterLocked(ctx, obj, obj, true)
		}
		ts, _ := st["updatedAt"].(string)
		since, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return done, fmt.Errorf("missing probe phase timestamp")
		}
		remaining := time.Until(since.Add(2 * time.Minute))
		if remaining <= 0 {
			return r.releaseScatterLocked(ctx, obj, obj, true)
		}
		launch, err := r.advanceScatterLocked(ctx, obj, v.profile)
		if errors.Is(err, errScatterWaiting) {
			// Ready changes wake the existing Pod watcher. A single deadline
			// also covers missing image/container events.
			return ctrl.Result{RequeueAfter: remaining}, nil
		}
		if err != nil {
			// A peer event may be lost during takeover. Only start release
			// for a deleted, terminal or partially staged set.
			result, cleanupErr := r.releaseScatterLocked(ctx, obj, obj, false)
			if cleanupErr != nil {
				return done, errors.Join(err, cleanupErr)
			}
			if result.RequeueAfter > 0 {
				return result, nil
			}
			return done, err
		}
		if launch != nil {
			ctrl.LoggerFrom(ctx).Info("VScatter probe reached launch barrier", "jobID", launch.job, "session", launch.session, "allocation", launch.allocation, "members", len(launch.ranks), "ranks", len(launch.ranks)*v.cpusPerMember())
			if v.mpi != nil && ctx.Err() == nil && v.mpi.offer(launch) {
				return ctrl.Result{RequeueAfter: mpiBudget}, nil
			}
			return next, nil
		}
		return ctrl.Result{RequeueAfter: 2 * time.Minute}, nil
	case "LaunchClaimed":
		// Only an in-memory handoff from our own CAS can delay cleanup.
		if v.mpi != nil {
			if left := v.mpi.wait(time.Now(), obj, p); left > 0 {
				return ctrl.Result{RequeueAfter: left}, nil
			}
		}
		return r.releaseScatterLocked(ctx, obj, obj, true)
	case "Releasing", "Released":
		return r.releaseScatterLocked(ctx, obj, obj, false)
	default:
		return done, reconcile.TerminalError(fmt.Errorf("unsupported probe phase %q", phase))
	}
}

// Use the actual anchor response as a second durable receipt. If a reply
// was lost before either write, only an operator-confirmed job ID can
// authorize lookup. A matching name by itself never authorizes adoption.
func (r *PodReconciler) probeReceipt(ctx context.Context, p *corev1.Pod, id pbs.JobID) error {
	if id.Validate() != nil || p.UID != r.probe.AnchorUID || p.Annotations[scatterGroupKey] != string(r.probe.AllocationUID) ||
		p.ResourceVersion == "" || !hasGate(p) || p.Spec.NodeName != "" || !controllerutil.ContainsFinalizer(p, Finalizer) ||
		p.Annotations[IntentKey] != "" || p.Annotations[JobIDKey] != "" {
		return fmt.Errorf("invalid probe receipt target")
	}
	next := p.DeepCopy()
	next.Annotations[IntentKey] = string(p.UID)
	next.Annotations[JobIDKey] = string(id)
	if err := r.save(ctx, p, next); err != nil {
		return err
	}
	if next.UID != p.UID || next.ResourceVersion == p.ResourceVersion || next.Annotations[JobIDKey] != string(id) ||
		next.Annotations[IntentKey] != string(p.UID) || !hasGate(next) || next.Spec.NodeName != "" {
		return fmt.Errorf("probe receipt not retained")
	}
	return nil
}

func (r *PodReconciler) verifyProbeJob(ctx context.Context, q pbs.VScatterRequest) error {
	jobs, err := r.jobsFor(r.probe.Namespace)
	if err != nil {
		return err
	}
	list, err := jobs.ListJobs(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, j := range list {
		if j.ID != q.JobID && j.Name != q.Name {
			continue
		}
		owner, host, hasHost := strings.Cut(j.Owner, "@")
		if found || j.ID != q.JobID || j.Name != q.Name || owner != q.Owner || (hasHost && (host == "" || strings.Contains(host, "@"))) ||
			j.RemoteCommand != "/bin/sleep" || len(j.CommandArgs) != 1 || j.CommandArgs[0] != "infinity" {
			return fmt.Errorf("conflicting group receipt")
		}
		found = true
	}
	if !found {
		return fmt.Errorf("%w: missing group receipt", pbs.ErrUncertain)
	}
	return nil
}

func (r *PodReconciler) pinProbe(ctx context.Context, obj *unstructured.Unstructured, g *scatterGroup, phase string, st map[string]any, trigger *corev1.Pod) (ctrl.Result, error) {
	var done ctrl.Result
	wait := ctrl.Result{RequeueAfter: 3 * time.Second}
	for field := range st {
		if field == "phase" || field == "updatedAt" || field == "message" || (field == "jobID" && phase == "Submitted") {
			continue
		}
		return done, fmt.Errorf("unexpected unpinned status field %s", field)
	}
	v := r.probe
	anchor := trigger
	if trigger.UID != v.AnchorUID {
		anchor = &corev1.Pod{}
		if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: v.Namespace, Name: g.targets[0].name}, anchor); err != nil {
			return done, err
		}
	}
	if anchor.UID != v.AnchorUID || anchor.Annotations[scatterGroupKey] != string(v.AllocationUID) || !hasGate(anchor) || anchor.Spec.NodeName != "" ||
		!controllerutil.ContainsFinalizer(anchor, Finalizer) || anchor.Labels[Managed] != "true" || !v.profile.waitingPod(anchor) || !v.resources(anchor) {
		return done, fmt.Errorf("invalid probe anchor")
	}
	receipt := pbs.JobID(anchor.Annotations[JobIDKey])
	intent := anchor.Annotations[IntentKey]
	if (receipt == "" && intent != "") || (receipt != "" && (receipt.Validate() != nil || intent != string(anchor.UID))) {
		return done, fmt.Errorf("partial anchor receipt")
	}
	raw, _ := st["jobID"].(string)
	id := pbs.JobID(raw)
	if phase == "Submitting" {
		id = receipt
		if id == "" {
			id = v.RecoverJobID
		}
		if id == "" {
			return done, reconcile.TerminalError(fmt.Errorf("%w: inspect submission for %s; no automatic replay", pbs.ErrUncertain, obj.GetName()))
		}
	}
	if id.Validate() != nil || (receipt != "" && receipt != id) || (v.RecoverJobID != "" && v.RecoverJobID != id) {
		return done, fmt.Errorf("group job mismatch")
	}
	q := probeJob(g, id, r.tenantOwner(v.Namespace))
	host, err := r.HA.Check(ctx)
	if err != nil {
		return done, err
	}

	source, ok := r.Allocation.(scatterEvidence)
	if !ok {
		return done, fmt.Errorf("group reader unavailable")
	}
	a, err := source.GetVScatterAllocation(ctx, q)
	if err != nil {
		return done, err
	}
	if a.Request != q {
		return done, fmt.Errorf("wrong PBS identity")
	}
	switch a.PBSState {
	case "Q", "H", "W":
		return wait, nil
	case "R":
		if a.SessionID <= 0 || len(a.Placements) != q.Chunks {
			return done, fmt.Errorf("missing placement")
		}
	default:
		return done, fmt.Errorf("unexpected unpinned job state %q", a.PBSState)
	}
	// A queued or held job requires only the targeted CLI lookup.
	if phase == "Submitting" {
		if err := r.verifyProbeJob(ctx, q); err != nil {
			return done, err
		}
	}
	vnodes, nodes, err := r.scatterNodes(ctx, source)
	if err != nil {
		return done, err
	}
	if current, err := r.HA.Check(ctx); err != nil || current != host || ctx.Err() != nil {
		return done, errHAUncertain
	}
	if phase == "Submitting" {
		if _, err := scatterPlacements(a, vnodes, nodes, nil); err != nil {
			return done, err
		}
		if receipt == "" {
			if err := r.probeReceipt(ctx, anchor, id); err != nil {
				return done, err
			}
		}
		if _, err := r.scatterTransition(ctx, obj, "Submitting", "Submitted", id); err != nil {
			return done, err
		}
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	if receipt == "" {
		return done, fmt.Errorf("submitted probe missing anchor receipt")
	}
	if err := r.pinScatterPlacement(ctx, anchor, obj, a, vnodes, nodes, anchor.DeletionTimestamp != nil); err != nil {
		return done, err
	}
	return ctrl.Result{RequeueAfter: time.Second}, nil
}
