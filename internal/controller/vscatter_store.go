package controller

import (
	"context"
	"encoding/json"
	"fmt"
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

// recordVScatterPlacement only pins a complete placement for a submitted
// group. Its key is disjoint from pod-<UID>. It never creates a record,
// changes a gate, confirms HA or authorizes release. The future group
// reconciler must provide fresh snapshots from one stable HA attempt.
func (r *PodReconciler) recordVScatterPlacement(ctx context.Context, anchor *corev1.Pod,
	obj *unstructured.Unstructured, a pbs.VScatterAllocation,
	vnodes map[string]pbs.VNode, nodes map[string]*corev1.Node) error {
	return r.pinScatterPlacement(ctx, anchor, obj, a, vnodes, nodes, false)
}

// A cancelling probe can persist the original assignment solely to release
// it when a still-gated anchor has acquired a deletion timestamp.
func (r *PodReconciler) pinScatterPlacement(ctx context.Context, anchor *corev1.Pod,
	obj *unstructured.Unstructured, a pbs.VScatterAllocation,
	vnodes map[string]pbs.VNode, nodes map[string]*corev1.Node, cancelling bool) error {
	if cancelling && (r.probe == nil || anchor == nil || anchor.UID != r.probe.AnchorUID || anchor.DeletionTimestamp == nil || !scatterStopped(anchor) || !hasGate(anchor) || obj == nil || obj.GetUID() != r.probe.AllocationUID || anchor.Annotations[scatterGroupKey] != string(obj.GetUID())) {
		return fmt.Errorf("unconfirmed cancelling anchor")
	}
	q := a.Request
	if anchor == nil || anchor.Namespace == "" || anchor.Name == "" || anchor.UID == "" ||
		anchor.Labels[Managed] != "true" || !controllerutil.ContainsFinalizer(anchor, Finalizer) ||
		(!cancelling && anchor.DeletionTimestamp != nil) || terminal(anchor) || !hasGate(anchor) || anchor.Spec.NodeName != "" ||
		anchor.Annotations[WorkerKey] != "" || anchor.Annotations[IntentKey] != string(anchor.UID) ||
		q.JobID.Validate() != nil || anchor.Annotations[JobIDKey] != string(q.JobID) ||
		q.Name != "pn-"+strings.ReplaceAll(string(anchor.UID), "-", "") ||
		q.Owner == "" || q.Owner != r.tenantOwner(anchor.Namespace) {
		return fmt.Errorf("vscatter anchor or PBS identity mismatch")
	}
	if obj == nil || obj.GroupVersionKind() != allocationGVK || obj.GetUID() == "" || obj.GetResourceVersion() == "" ||
		obj.GetDeletionTimestamp() != nil || obj.GetNamespace() != anchor.Namespace ||
		obj.GetName() != "group-"+string(anchor.UID) {
		return fmt.Errorf("missing or invalid vscatter allocation")
	}
	spec, _ := obj.Object["spec"].(map[string]any)
	status, _ := obj.Object["status"].(map[string]any)
	cpu, err := translator.RequestedCPU(anchor)
	if err != nil || cpu != q.CPUsPerChunk || spec["cpu"] != int64(cpu) ||
		spec["podUID"] != string(anchor.UID) || spec["podName"] != anchor.Name ||
		spec["chunks"] != int64(q.Chunks) || status["jobID"] != string(q.JobID) ||
		q.Chunks < 2 || q.Chunks > pbs.MaxVScatterChunks || len(a.Placements) != q.Chunks ||
		a.PBSState != "R" || a.SessionID <= 0 {
		return fmt.Errorf("unconfirmed vscatter allocation or shape")
	}
	for _, key := range []string{"worker", "vnode", "nodeUID"} {
		if _, present := status[key]; present {
			return fmt.Errorf("mixed placement fields")
		}
	}
	previous, hasPlacement := status["placements"]
	session, hasSession := status["sessionID"]
	var pinned []any
	switch status["phase"] {
	case "Submitted":
		if hasPlacement || hasSession {
			return fmt.Errorf("unexpected partial vscatter placement")
		}
	case "Allocated":
		pinned, _ = previous.([]any)
		if len(pinned) != q.Chunks || session != int64(a.SessionID) {
			return fmt.Errorf("vscatter session or placement size changed")
		}
	default:
		return fmt.Errorf("unexpected vscatter phase")
	}
	placements, err := scatterPlacements(a, vnodes, nodes, pinned)
	if err != nil || pinned != nil {
		return err
	}

	// One conditional status patch. Check identity and version on the server,
	// then publish the whole ordered list in the same operation.
	ops := []struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}{
		{"test", "/metadata/uid", string(obj.GetUID())},
		{"test", "/metadata/resourceVersion", obj.GetResourceVersion()},
		{"test", "/status/phase", "Submitted"},
		{"test", "/status/jobID", string(q.JobID)},
		{"add", "/status/sessionID", int64(a.SessionID)},
		{"add", "/status/placements", placements},
		{"replace", "/status/phase", "Allocated"},
		{"add", "/status/updatedAt", time.Now().UTC().Format(time.RFC3339)},
	}
	data, err := json.Marshal(ops)
	if err != nil {
		return err
	}
	next := obj.DeepCopy()
	if err := r.Status().Patch(ctx, next, client.RawPatch(types.JSONPatchType, data)); err != nil {
		return err
	}
	stored, _ := next.Object["status"].(map[string]any)
	if next.GetUID() != obj.GetUID() || next.GetResourceVersion() == "" || next.GetResourceVersion() == obj.GetResourceVersion() ||
		stored["phase"] != "Allocated" || stored["jobID"] != string(q.JobID) ||
		stored["sessionID"] != int64(a.SessionID) || !reflect.DeepEqual(stored["placements"], placements) {
		return fmt.Errorf("vscatter status not retained")
	}
	return nil
}

// Use the dedicated workers only. A hybrid vnode can transiently advertise
// k8s alone, so workload type by itself is insufficient.
func scatterPlacements(a pbs.VScatterAllocation, vnodes map[string]pbs.VNode, nodes map[string]*corev1.Node, pinned []any) ([]any, error) {
	var out []any
	if pinned == nil {
		out = make([]any, 0, len(a.Placements))
	} else if len(pinned) != len(a.Placements) {
		return nil, fmt.Errorf("vscatter placement length mismatch")
	}
	seen := make(map[string]bool, len(a.Placements))
	for i, c := range a.Placements {
		v := vnodes[c.VNode]
		n := nodes[c.Worker]
		if c.NCPUs <= 0 || c.NCPUs != a.Request.CPUsPerChunk || c.Worker == "" || c.VNode != "k8s-"+c.Worker ||
			v.Name != c.VNode || v.Worker != c.Worker || !v.K8sOnly || !v.IsHealthy() ||
			v.AssignedNCPUs < c.NCPUs || v.AssignedNCPUs > v.AvailableNCPUs ||
			n == nil || n.Name != c.Worker || n.UID == "" || seen[string(n.UID)] ||
			n.DeletionTimestamp != nil || n.Spec.Unschedulable || n.Labels[corev1.LabelHostname] != n.Name {
			return nil, fmt.Errorf("invalid vscatter placement at index %d", i)
		}
		ready := false
		for _, cond := range n.Status.Conditions {
			if cond.Type == corev1.NodeReady {
				if ready || cond.Status != corev1.ConditionTrue {
					return nil, fmt.Errorf("ambiguous or unready worker %s", n.Name)
				}
				ready = true
			}
		}
		if !ready {
			return nil, fmt.Errorf("missing readiness for worker %s", n.Name)
		}
		seen[string(n.UID)] = true
		if pinned != nil {
			old, _ := pinned[i].(map[string]any)
			if old["vnode"] != c.VNode || old["worker"] != c.Worker || old["nodeUID"] != string(n.UID) || old["ncpus"] != int64(c.NCPUs) {
				return nil, fmt.Errorf("pinned vscatter placement changed at index %d", i)
			}
			continue
		}
		out = append(out, map[string]any{"vnode": c.VNode, "worker": c.Worker, "nodeUID": string(n.UID), "ncpus": int64(c.NCPUs)})
	}
	return out, nil
}
