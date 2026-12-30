package controller

import (
	"context"
	"os"
	"strings"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// One attempt, one predecessor. No reservation is written to PBS or Kubernetes.
type gateHold struct {
	node                   *corev1.Node
	incoming               *corev1.Pod
	job                    *pbs.AllocationResult
	spare, milli           int64
	peerID                 pbs.JobID
	key, fingerprint, host string
}

func (g *gateHold) fitsVNode(v pbs.VNode) bool {
	return g.milli == 0 || (v.K8sOnly && v.AssignedNCPUs >= 0 &&
		v.AvailableNCPUs > v.AssignedNCPUs && int64(v.AvailableNCPUs-v.AssignedNCPUs) >= g.milli/1000)
}

// Only the release reconciler can advance or consume this evidence.
func (h *HAReadiness) pendingFinish(key string) (string, string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	obs, ok := h.observations[key]
	now := h.now()
	return h.host, obs.fingerprint, ok && h.host != "" && obs.fingerprint != "" &&
		now.Sub(h.since) >= haStableWindow && !obs.firstSeen.Before(h.since) &&
		!obs.lastSeen.Before(obs.firstSeen) && !now.Before(obs.lastSeen) &&
		now.Sub(obs.lastSeen) <= haMaxGap/3 && !now.Before(h.last) && now.Sub(h.last) <= haMaxGap/3
}

func (g *gateHold) stillPending(h *HAReadiness) bool {
	host, fingerprint, ok := h.pendingFinish(g.key)
	return ok && host == g.host && fingerprint == g.fingerprint
}

func simpleGatePod(p *corev1.Pod) bool {
	return p.Labels[Managed] == "true" && p.UID != "" && p.Annotations[IntentKey] == string(p.UID) &&
		p.Spec.RestartPolicy == corev1.RestartPolicyNever && len(p.Spec.Containers) == 1 &&
		len(p.Spec.InitContainers) == 0 && len(p.Spec.EphemeralContainers) == 0 && len(p.Spec.Volumes) == 0
}

func (r *PodReconciler) reserveTerminatingPeer(ctx context.Context, g *gateHold, p *corev1.Pod) bool {
	// Default off. Never bypass the release checks for a live container or a shared volume.
	if os.Getenv("PBS_GATE_RESERVED_OVERLAP") != "true" || g.milli != 0 || !r.WorkloadTypeEnabled ||
		r.HA == nil || r.Allocation == nil || r.Reader == nil || g.node.UID == "" ||
		g.job.Worker != g.node.Name || g.job.VNode != "k8s-"+g.node.Name ||
		g.job.PBSState != "R" || g.job.Status != "allocated" || g.job.NCPUs <= 0 ||
		g.job.JobID.Validate() != nil || g.incoming.Annotations[JobIDKey] != string(g.job.JobID) ||
		g.incoming.DeletionTimestamp != nil || g.incoming.Spec.NodeName != "" || !hasGate(g.incoming) ||
		!simpleGatePod(g.incoming) || !simpleGatePod(p) || p.Namespace != g.incoming.Namespace ||
		p.UID == g.incoming.UID || p.DeletionTimestamp == nil || !terminal(p) || hasGate(p) ||
		p.Spec.NodeName != g.node.Name || p.Annotations[WorkerKey] != g.node.Name ||
		p.Status.QOSClass != corev1.PodQOSGuaranteed || len(p.Status.ContainerStatuses) != 1 {
		return false
	}
	if p.Status.Phase != corev1.PodFailed && p.Status.Phase != corev1.PodSucceeded {
		return false
	}
	cs := p.Status.ContainerStatuses[0]
	id := pbs.JobID(p.Annotations[JobIDKey])
	milli := podCPUMilli(p)
	if id.Validate() != nil || id == g.job.JobID || cs.Name != p.Spec.Containers[0].Name ||
		cs.RestartCount != 0 || cs.Ready || cs.State.Terminated == nil || cs.State.Terminated.FinishedAt.IsZero() ||
		cs.State.Terminated.Reason == "ContainerStatusUnknown" || cs.State.Running != nil || cs.State.Waiting != nil ||
		milli <= 0 || milli%1000 != 0 || milli > g.spare {
		return false
	}
	// Skip all remote work until the normal release path has observed a candidate.
	key := string(p.UID) + "/release"
	expectedHost, expectedFP, pending := r.HA.pendingFinish(key)
	if !pending || !strings.HasPrefix(expectedFP, "false/"+string(id)+"/F/") {
		return false
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)
	k := client.ObjectKey{Namespace: p.Namespace, Name: "pod-" + string(p.UID)}
	if r.Reader.Get(ctx, k, obj) != nil || obj.GetDeletionTimestamp() != nil || obj.GetUID() == "" ||
		obj.GetName() != k.Name || obj.GetNamespace() != k.Namespace {
		return false
	}
	spec, _ := obj.Object["spec"].(map[string]interface{})
	status, _ := obj.Object["status"].(map[string]interface{})
	msg, _, err := unstructured.NestedString(obj.Object, "status", "message")
	if err != nil || strings.Contains(msg, "15007") || spec["podUID"] != string(p.UID) ||
		spec["podName"] != p.Name || spec["cpu"] != milli/1000 || status["phase"] != "Releasing" ||
		status["nodeUID"] != string(g.node.UID) || status["jobID"] != string(id) ||
		status["worker"] != g.node.Name || status["vnode"] != g.job.VNode {
		return false
	}
	host, err := r.HA.Check(ctx)
	if err != nil || host != expectedHost {
		return false
	}
	a, err := r.Allocation.GetAllocation(ctx, id)
	if err != nil || a.PBSState != "F" || a.JobID != id || !r.matchesOwnerAndName(p, a) ||
		(a.Worker != "" && a.Worker != g.node.Name) || (a.VNode != "" && a.VNode != g.job.VNode) ||
		(a.NCPUs != 0 && int64(a.NCPUs) != milli/1000) {
		return false
	}
	after, err := r.HA.Check(ctx)
	fp := allocationFingerprint(false, a)
	if err != nil || after != host || expectedFP != fp {
		return false
	}
	g.milli, g.peerID, g.key, g.fingerprint, g.host = milli, id, key, fp, host
	return g.stillPending(r.HA)
}
