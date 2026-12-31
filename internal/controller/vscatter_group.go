package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"

	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/translator"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// The controller reserves this marker. A group member never falls
// through to single-Pod submission, including with the probe disabled.
const scatterGroupKey = "pbs-next.io/group-uid"

type scatterTarget struct {
	name    string
	uid     types.UID
	version string
	worker  string
	nodeUID types.UID
}

type scatterGroup struct {
	barrier *scatterBarrier
	cpu     int
	rank    map[string]int
	targets []scatterTarget
}

func (r *PodReconciler) scatterGroup(obj *unstructured.Unstructured) (*scatterGroup, error) {
	if !r.WorkloadTypeEnabled || obj == nil || obj.GroupVersionKind() != allocationGVK ||
		obj.GetDeletionTimestamp() != nil || obj.GetUID() == "" || obj.GetResourceVersion() == "" ||
		!r.managedNamespace(obj.GetNamespace()) || r.tenantOwner(obj.GetNamespace()) == "" {
		return nil, fmt.Errorf("untrusted vscatter group")
	}
	spec, _ := obj.Object["spec"].(map[string]any)
	refs, _ := spec["members"].([]any)
	cpu, _ := spec["cpu"].(int64)
	count := len(refs)
	if count < 2 || count > pbs.MaxVScatterChunks || spec["chunks"] != int64(count) || cpu < 1 || cpu > math.MaxInt32/int64(count) {
		return nil, fmt.Errorf("invalid vscatter shape")
	}
	g := &scatterGroup{cpu: int(cpu), rank: make(map[string]int, count), targets: make([]scatterTarget, count)}
	seen := make(map[string]bool, count)
	for i, raw := range refs {
		ref, _ := raw.(map[string]any)
		name, _ := ref["name"].(string)
		uid, _ := ref["uid"].(string)
		if _, ok := g.rank[name]; ok || name == "" || uid == "" || seen[uid] {
			return nil, fmt.Errorf("invalid vscatter member %d", i)
		}
		if i == 0 && (spec["podName"] != name || spec["podUID"] != uid || obj.GetName() != "group-"+uid) {
			return nil, fmt.Errorf("vscatter anchor mismatch")
		}
		g.rank[name] = i
		seen[uid] = true
		g.targets[i] = scatterTarget{name: name, uid: types.UID(uid)}
	}
	return g, nil
}

// One complete Pod snapshot per pass, regardless of rank count. This first
// group path is deliberately exclusive with other outstanding PBS Pods.
// It does not apply the single-Pod terminating-peer exception to a group.
func (r *PodReconciler) scatterSnapshot(ctx context.Context, obj *unstructured.Unstructured, g *scatterGroup,
	workers map[string]int, nodes map[string]*corev1.Node, job pbs.JobID) (*corev1.Pod, error) {
	var pods corev1.PodList
	if r.Reader == nil {
		return nil, fmt.Errorf("missing live reader")
	}
	if g.barrier != nil && g.barrier.firstPods != nil {
		pods = *g.barrier.firstPods
		g.barrier.firstPods = nil
	} else if err := r.Reader.List(ctx, &pods); err != nil {
		return nil, err
	}
	if pods.Continue != "" {
		return nil, fmt.Errorf("incomplete Pod snapshot")
	}
	found := make([]bool, len(g.targets))
	remaining := make([]int64, len(g.targets))
	for worker, i := range workers {
		capacity := nodes[worker].Status.Allocatable.Cpu().MilliValue()
		if capacity < int64(g.cpu)*1000 {
			return nil, fmt.Errorf("insufficient CPU on %s", worker)
		}
		remaining[i] = capacity - int64(g.cpu)*1000
	}
	var anchor *corev1.Pod
	for j := range pods.Items {
		p := &pods.Items[j]
		i, member := g.rank[p.Name]
		if member && p.Namespace == obj.GetNamespace() {
			t := &g.targets[i]
			if found[i] || p.UID != t.uid || p.ResourceVersion == "" || (t.version != "" && p.ResourceVersion != t.version) ||
				p.Annotations[scatterGroupKey] != string(obj.GetUID()) || p.DeletionTimestamp != nil ||
				p.Labels[Managed] != "true" || !controllerutil.ContainsFinalizer(p, Finalizer) ||
				p.Spec.Affinity != nil || p.Spec.RestartPolicy != corev1.RestartPolicyNever || len(p.Spec.Containers) != 1 ||
				len(p.Spec.EphemeralContainers) != 0 || p.Annotations[DeleteKey] != "" || p.Annotations["pbs-next.io/rerun"] != "" {
				return nil, fmt.Errorf("changed or ineligible vscatter member %s", p.Name)
			}
			readyPass := g.barrier != nil && g.barrier.staged
			if !readyPass && (p.Status.Phase != corev1.PodPending || !hasGate(p) || len(p.Spec.SchedulingGates) != 1 ||
				p.Spec.NodeName != "" || len(p.Spec.NodeSelector) > 0 || p.Annotations[WorkerKey] != "" ||
				len(p.Status.ContainerStatuses) != 0 || p.Status.Resources != nil || p.Status.AllocatedResources != nil) {
				return nil, fmt.Errorf("expected waiting vscatter member %s", p.Name)
			}
			container := &p.Spec.Containers[0]
			cpu, err := translator.RequestedCPU(p)
			if err != nil || cpu != g.cpu || container.Resources.Requests.Cpu().CmpInt64(int64(g.cpu)) != 0 ||
				len(p.Spec.ResourceClaims) != 0 || len(container.Resources.Claims) != 0 ||
				(readyPass && podCPUMilli(p) != int64(cpu)*1000) {
				return nil, fmt.Errorf("vscatter CPU mismatch for %s", p.Name)
			}
			if g.barrier != nil {
				if r.probe != nil && !r.probe.resources(p) {
					return nil, fmt.Errorf("unexpected probe resources")
				}
				if err := g.barrier.observe(i, *t, p); err != nil {
					return nil, err
				}
			}
			if i == 0 {
				anchor = p
			}
			if i == 0 && job != "" {
				if p.Annotations[IntentKey] != string(p.UID) || p.Annotations[JobIDKey] != string(job) {
					return nil, fmt.Errorf("anchor job changed")
				}
			} else if p.Annotations[IntentKey] != "" || p.Annotations[JobIDKey] != "" {
				return nil, fmt.Errorf("unexpected independent submission for %s", p.Name)
			}
			found[i] = true
			t.version = p.ResourceVersion
			continue
		}
		if p.Annotations[scatterGroupKey] == string(obj.GetUID()) {
			return nil, fmt.Errorf("unexpected group member")
		}
		if terminal(p) && !controllerutil.ContainsFinalizer(p, Finalizer) {
			continue
		}
		if r.managedPod(p) || (isPBSNamespace(p.Namespace) && (p.Labels[Managed] == "true" || controllerutil.ContainsFinalizer(p, Finalizer))) {
			return nil, fmt.Errorf("outstanding PBS peer %s/%s", p.Namespace, p.Name)
		}
		if idx, ok := workers[p.Spec.NodeName]; ok {
			used := podCPUMilli(p)
			if used < 0 || used > remaining[idx] {
				return nil, fmt.Errorf("insufficient CPU on %s", p.Spec.NodeName)
			}
			remaining[idx] -= used
		}
	}
	for i, ok := range found {
		if !ok {
			return nil, fmt.Errorf("missing vscatter member %d", i)
		}
	}
	return anchor, nil
}

// Compare identity, version and phase in the same operation as the write.
// Do not change the caller's evidence, even on a failed request.
func (r *PodReconciler) scatterTransition(ctx context.Context, obj *unstructured.Unstructured, from, to string, id pbs.JobID) (*unstructured.Unstructured, error) {
	status := map[string]any{"phase": to, "updatedAt": time.Now().UTC().Format(time.RFC3339)}
	previous, _ := obj.Object["status"].(map[string]any)
	if _, consumed := previous["launchClaimed"]; consumed {
		return nil, fmt.Errorf("launch already claimed")
	}
	if from == "Allocated" && to == "Staging" || from == "Staging" && to == "LaunchClaimed" {
		if previous["jobID"] != string(id) || previous["sessionID"] == nil || previous["placements"] == nil {
			return nil, fmt.Errorf("missing pinned placement")
		}
		status["placements"] = previous["placements"]
		status["sessionID"] = previous["sessionID"]
		if to == "LaunchClaimed" {
			status["launchClaimed"] = true
		}
	} else if !(from == "Pending" && to == "Submitting" || from == "Submitting" && to == "Submitted") {
		return nil, fmt.Errorf("unexpected scatter transition")
	}
	if id != "" {
		status["jobID"] = string(id)
	}
	return r.patchScatterStatus(ctx, obj, from, status)
}

func (r *PodReconciler) patchScatterStatus(ctx context.Context, obj *unstructured.Unstructured, from string, status map[string]any) (*unstructured.Unstructured, error) {
	data, err := json.Marshal([]struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}{
		{"test", "/metadata/uid", string(obj.GetUID())},
		{"test", "/metadata/resourceVersion", obj.GetResourceVersion()},
		{"test", "/status/phase", from},
		{"replace", "/status", status},
	})
	if err != nil {
		return nil, err
	}
	next := obj.DeepCopy()
	if err := r.Status().Patch(ctx, next, client.RawPatch(types.JSONPatchType, data)); err != nil {
		return nil, err
	}
	stored, _ := next.Object["status"].(map[string]any)
	if next.GetUID() != obj.GetUID() || next.GetResourceVersion() == "" || next.GetResourceVersion() == obj.GetResourceVersion() ||
		next.GetDeletionTimestamp() != nil || !reflect.DeepEqual(next.Object["spec"], obj.Object["spec"]) || !reflect.DeepEqual(stored, status) {
		return nil, fmt.Errorf("unconfirmed group transition to %s", status["phase"])
	}
	return next, nil
}

// Claim Pending using a resourceVersion-conditional status update. A timeout,
// process crash or ambiguous response leaves Submitting for recovery. No
// automatic retry or fallback. Caller must serialize with the existing lock.
func (r *PodReconciler) submitScatterOnce(ctx context.Context, obj *unstructured.Unstructured) (pbs.JobID, error) {
	g, err := r.scatterGroup(obj)
	if err != nil {
		return "", err
	}
	status, _ := obj.Object["status"].(map[string]any)
	if status["phase"] != "Pending" || r.HA == nil || r.Client == nil {
		return "", fmt.Errorf("vscatter submission not pending or HA unavailable")
	}
	for k := range status {
		if k != "phase" && k != "message" && k != "updatedAt" {
			return "", fmt.Errorf("prior vscatter status present")
		}
	}
	ns := obj.GetNamespace()
	if err := r.tenantReady(ctx, ns); err != nil {
		return "", err
	}
	jobs, err := r.submitJobsFor(ns)
	if err != nil {
		return "", err
	}
	submit, ok := jobs.(pbs.VScatterSubmitter)
	if !ok {
		return "", fmt.Errorf("tenant has no vscatter submitter")
	}
	if r.probe != nil {
		if !r.probe.matches(obj, g) || r.probe.RecoverJobID != "" {
			return "", fmt.Errorf("probe cannot submit group")
		}
		g.barrier = &scatterBarrier{profile: r.probe.profile, pods: make([]*corev1.Pod, len(g.targets))}
	}
	anchor, err := r.scatterSnapshot(ctx, obj, g, nil, nil, "")
	if err != nil {
		return "", err
	}
	host, err := r.HA.Check(ctx)
	if err != nil {
		return "", err
	}
	claim, err := r.scatterTransition(ctx, obj, "Pending", "Submitting", "")
	if err != nil {
		return "", err
	}
	if r.probe != nil {
		if after, err := r.HA.Check(ctx); err != nil || host != after || ctx.Err() != nil {
			return "", errHAUncertain
		}
	}
	req := pbs.JobRequest{Name: "pn-" + strings.ReplaceAll(string(anchor.UID), "-", ""), Queue: "workq",
		WorkloadType: pbs.WorkloadK8s, NCPUs: g.cpu, HoldUntilReleased: true}
	// Bound only the pilot placeholder in case the controller loses
	// both submission receipts. Existing workloads keep their policy.
	if r.probe != nil {
		req.WalltimeSeconds = 1200
	}
	id, err := submit.SubmitVScatter(ctx, req, len(g.targets))
	if err == nil {
		err = id.Validate()
	}
	if err != nil {
		return id, fmt.Errorf("%w: verify group %s before any retry: %w", pbs.ErrUncertain, obj.GetName(), err)
	}
	if r.probe != nil {
		if err := r.probeReceipt(ctx, anchor, id); err != nil {
			return id, fmt.Errorf("%w: persist probe receipt: %w", pbs.ErrUncertain, err)
		}
	}
	if _, err := r.scatterTransition(ctx, claim, "Submitting", "Submitted", id); err != nil {
		return id, fmt.Errorf("%w: persist group job %s: %w", pbs.ErrUncertain, id, err)
	}
	return id, nil
}

// Read-only feasibility plan from a pinned placement. No gate patches or MPI
// launch. Callers must supply fresh PBS/node evidence and revalidate authority
// at commit time. Successful planning is not atomic cross-Pod admission.
func (r *PodReconciler) planScatterGates(ctx context.Context, obj *unstructured.Unstructured, a pbs.VScatterAllocation,
	vnodes map[string]pbs.VNode, nodes map[string]*corev1.Node) ([]scatterTarget, error) {
	g, err := r.scatterGroup(obj)
	if err != nil {
		return nil, err
	}
	return r.checkScatterPlan(ctx, obj, g, a, vnodes, nodes)
}

func (r *PodReconciler) checkScatterPlan(ctx context.Context, obj *unstructured.Unstructured, g *scatterGroup, a pbs.VScatterAllocation,
	vnodes map[string]pbs.VNode, nodes map[string]*corev1.Node) ([]scatterTarget, error) {
	status, _ := obj.Object["status"].(map[string]any)
	phase := "Allocated"
	if g.barrier != nil && g.barrier.staged {
		phase = "Staging"
	}
	if status["phase"] != phase || len(a.Placements) != len(g.targets) || a.Request.JobID.Validate() != nil {
		return nil, fmt.Errorf("expected pinned allocation")
	}
	workers := make(map[string]int, len(g.targets))
	for i, c := range a.Placements {
		n := nodes[c.Worker]
		if _, dup := workers[c.Worker]; dup || n == nil || c.Worker == "" || vnodes[c.VNode].AssignedNCPUs != g.cpu {
			return nil, fmt.Errorf("ambiguous group worker %d", i)
		}
		workers[c.Worker] = i
		g.targets[i].worker = c.Worker
		g.targets[i].nodeUID = n.UID
	}
	anchor, err := r.scatterSnapshot(ctx, obj, g, workers, nodes, a.Request.JobID)
	if err != nil {
		return nil, err
	}
	if phase == "Staging" {
		pinned, _ := status["placements"].([]any)
		if len(pinned) != len(g.targets) || status["sessionID"] != int64(a.SessionID) || a.SessionID <= 0 || a.PBSState != "R" {
			return nil, fmt.Errorf("unconfirmed staging session")
		}
		if _, err := scatterPlacements(a, vnodes, nodes, pinned); err != nil {
			return nil, err
		}
	} else if err := r.recordVScatterPlacement(ctx, anchor, obj, a, vnodes, nodes); err != nil {
		return nil, err
	}
	if _, err := r.scatterSnapshot(ctx, obj, g, workers, nodes, a.Request.JobID); err != nil {
		return nil, err
	}
	return g.targets, nil
}
