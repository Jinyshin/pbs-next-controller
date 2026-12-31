package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A supervisor should wait for a Pod event on this result, without a timer.
var errScatterWaiting = errors.New("waiting for group readiness")

// Supplied by the trusted supervisor, never inferred from member Pod fields.
// The probe image is preloaded. The runtime ID is the CRI image config digest.
type scatterProfile struct {
	image, imageID string
	uid, gid       int64
}

type scatterRank struct {
	scatterTarget
	containerID string
	ip          netip.Addr
}

// Returned only to the winner of the launch CAS. A recorded claim is
// evidence for recovery, never permission to issue another launch.
type scatterLaunch struct {
	claimRV    string
	allocation types.UID
	job        pbs.JobID
	session    int
	ranks      []scatterRank
}

type scatterBarrier struct {
	firstPods *corev1.PodList
	profile   scatterProfile
	staged    bool
	pods      []*corev1.Pod
	ranks     []scatterRank
}

func (v scatterProfile) valid() bool {
	hex, ok := strings.CutPrefix(v.imageID, "sha256:")
	return ok && len(hex) == 64 && strings.Trim(hex, "0123456789abcdef") == "" && v.image != "" && v.uid > 0 && v.gid > 0
}

// Only a bounded sleep may start as a result of a gate patch. No MPI
// command, shell, pod-supplied hooks or polling loop are involved.
func (v scatterProfile) waitingPod(p *corev1.Pod) bool {
	s := &p.Spec
	sc := s.SecurityContext
	if len(s.Containers) != 1 || len(s.InitContainers) != 0 || len(s.EphemeralContainers) != 0 ||
		len(s.Volumes) != 0 || s.HostNetwork || s.HostPID || s.HostIPC ||
		(s.ShareProcessNamespace != nil && *s.ShareProcessNamespace) ||
		s.AutomountServiceAccountToken == nil || *s.AutomountServiceAccountToken ||
		sc == nil || sc.RunAsUser == nil || *sc.RunAsUser != v.uid || sc.RunAsGroup == nil || *sc.RunAsGroup != v.gid ||
		sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot || sc.SupplementalGroupsPolicy == nil ||
		*sc.SupplementalGroupsPolicy != corev1.SupplementalGroupsPolicyStrict ||
		len(sc.SupplementalGroups) > 0 || sc.FSGroup != nil || sc.SeccompProfile == nil ||
		sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		return false
	}
	c := &s.Containers[0]
	cs := c.SecurityContext
	mem := c.Resources.Requests.Memory()
	return mem.Sign() > 0 && mem.Cmp(*c.Resources.Limits.Memory()) == 0 &&
		c.Name == "compute" && c.Image == v.image && c.ImagePullPolicy == corev1.PullNever &&
		slices.Equal(c.Command, []string{"/usr/bin/sleep", "600"}) && len(c.Args) == 0 &&
		len(c.Env) == 0 && len(c.EnvFrom) == 0 && len(c.VolumeMounts) == 0 && len(c.VolumeDevices) == 0 &&
		c.Lifecycle == nil && c.StartupProbe == nil && c.LivenessProbe == nil && c.ReadinessProbe == nil &&
		cs != nil && cs.AllowPrivilegeEscalation != nil && !*cs.AllowPrivilegeEscalation &&
		(cs.Privileged == nil || !*cs.Privileged) && (cs.RunAsUser == nil || *cs.RunAsUser == v.uid) &&
		(cs.RunAsGroup == nil || *cs.RunAsGroup == v.gid) && (cs.RunAsNonRoot == nil || *cs.RunAsNonRoot) &&
		(cs.SeccompProfile == nil || cs.SeccompProfile.Type == corev1.SeccompProfileTypeRuntimeDefault) &&
		cs.Capabilities != nil && len(cs.Capabilities.Add) == 0 && slices.Contains(cs.Capabilities.Drop, "ALL")
}

var scatterToleration = corev1.Toleration{Key: "pbs-next.io/dedicated", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule}

func scatterPlaced(p *corev1.Pod, worker string) bool {
	return p.DeletionTimestamp == nil && len(p.Spec.SchedulingGates) == 0 &&
		p.Annotations[WorkerKey] == worker && len(p.Spec.NodeSelector) == 1 &&
		p.Spec.NodeSelector[corev1.LabelHostname] == worker && slices.Contains(p.Spec.Tolerations, scatterToleration)
}

func (b *scatterBarrier) observe(i int, t scatterTarget, p *corev1.Pod) error {
	if !b.profile.waitingPod(p) {
		return fmt.Errorf("unsafe wait profile for rank %d", i)
	}
	if !b.staged {
		for _, tol := range p.Spec.Tolerations {
			if tol.Key == scatterToleration.Key || (tol.Key == "" && tol.Operator == corev1.TolerationOpExists) {
				return fmt.Errorf("unexpected toleration on rank %d", i)
			}
		}
		b.pods[i] = p
		return nil
	}
	if !scatterPlaced(p, t.worker) || p.Spec.NodeName != t.worker || p.Status.Phase != corev1.PodRunning ||
		p.Status.QOSClass != corev1.PodQOSGuaranteed || len(p.Status.ContainerStatuses) != 1 {
		return fmt.Errorf("rank %d is not running on its assigned worker", i)
	}
	ready := false
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodReady {
			if ready || cond.Status != corev1.ConditionTrue {
				return fmt.Errorf("rank %d readiness uncertain", i)
			}
			ready = true
		}
	}
	c := &p.Status.ContainerStatuses[0]
	ip, err := netip.ParseAddr(p.Status.PodIP)
	if !ready || !c.Ready || c.Name != p.Spec.Containers[0].Name || c.RestartCount != 0 || c.State.Running == nil ||
		c.State.Terminated != nil || c.State.Waiting != nil || c.LastTerminationState.Terminated != nil ||
		c.ContainerID == "" || strings.TrimPrefix(c.ImageID, "containerd://") != b.profile.imageID || err != nil || !ip.IsGlobalUnicast() || ip.Zone() != "" {
		return fmt.Errorf("rank %d runtime not ready or changed", i)
	}
	t.version = p.ResourceVersion
	rank := scatterRank{scatterTarget: t, containerID: c.ContainerID, ip: ip.Unmap()}
	if old := b.ranks[i]; old.containerID != "" && old != rank {
		return fmt.Errorf("rank %d runtime drift", i)
	}
	b.ranks[i] = rank
	return nil
}

func (b *scatterBarrier) uniqueRanks() bool {
	ips := make(map[netip.Addr]bool, len(b.ranks))
	ids := make(map[string]bool, len(b.ranks))
	for _, rank := range b.ranks {
		if !rank.ip.IsValid() || ips[rank.ip] || rank.containerID == "" || ids[rank.containerID] {
			return false
		}
		ips[rank.ip] = true
		ids[rank.containerID] = true
	}
	return true
}

// Each Pod write has its own preconditions. A partial batch is left in
// Staging, with only inert containers. Never retry a batch from this method.
func (r *PodReconciler) stageScatterPod(ctx context.Context, p *corev1.Pod, t scatterTarget, v scatterProfile) error {
	tolerations := append(slices.Clone(p.Spec.Tolerations), scatterToleration)
	data, err := json.Marshal([]struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}{
		{"test", "/metadata/uid", string(t.uid)},
		{"test", "/metadata/resourceVersion", t.version},
		{"test", "/metadata/annotations/pbs-next.io~1group-uid", p.Annotations[scatterGroupKey]},
		{"test", "/spec/schedulingGates", []corev1.PodSchedulingGate{{Name: GateName}}},
		{"add", "/metadata/annotations/pbs-next.io~1worker", t.worker},
		{"add", "/spec/nodeSelector", map[string]string{corev1.LabelHostname: t.worker}},
		{"add", "/spec/tolerations", tolerations},
		{"replace", "/spec/schedulingGates", []corev1.PodSchedulingGate{}},
	})
	if err != nil {
		return err
	}
	next := &corev1.Pod{}
	next.Name = t.name
	next.Namespace = p.Namespace
	if err := r.Patch(ctx, next, client.RawPatch(types.JSONPatchType, data)); err != nil {
		return err
	}
	if next.UID != t.uid || next.Name != t.name || next.Namespace != p.Namespace || next.ResourceVersion == "" ||
		next.ResourceVersion == t.version || next.Annotations[scatterGroupKey] != p.Annotations[scatterGroupKey] ||
		!scatterPlaced(next, t.worker) || !v.waitingPod(next) || (next.Spec.NodeName != "" && next.Spec.NodeName != t.worker) {
		return fmt.Errorf("unconfirmed rank placement for %s", t.name)
	}
	return nil
}

type scatterEvidence interface {
	pbs.VScatterReader
	ListNodes(context.Context) ([]pbs.VNode, error)
}

// For an event-driven group supervisor only. No watcher, timer or launcher
// is registered here. Caller supplies the protected Allocation snapshot.
// A nil launch after successful staging means wait for member Ready events.
func (r *PodReconciler) advanceScatter(ctx context.Context, obj *unstructured.Unstructured, v scatterProfile) (*scatterLaunch, error) {
	if r.SyncLock == nil || r.HA == nil || r.Reader == nil || r.Client == nil || !v.valid() {
		return nil, fmt.Errorf("missing group prerequisites")
	}
	r.SyncLock.Lock()
	defer r.SyncLock.Unlock()
	return r.advanceScatterLocked(ctx, obj, v)
}

// Reconcile already holds the shared submission/release lock.
func (r *PodReconciler) advanceScatterLocked(ctx context.Context, obj *unstructured.Unstructured, v scatterProfile) (*scatterLaunch, error) {
	g, err := r.scatterGroup(obj)
	if err != nil {
		return nil, err
	}
	st, _ := obj.Object["status"].(map[string]any)
	staged := st["phase"] == "Staging"
	for _, key := range []string{"launchClaimed", "worker", "vnode", "nodeUID"} {
		if _, present := st[key]; present {
			return nil, fmt.Errorf("unexpected scatter field %s", key)
		}
	}
	if !staged && st["phase"] != "Allocated" {
		return nil, fmt.Errorf("group not eligible to advance")
	}
	source, ok := r.Allocation.(scatterEvidence)
	if !ok {
		return nil, fmt.Errorf("group evidence unavailable")
	}
	id, _ := st["jobID"].(string)
	req := pbs.VScatterRequest{JobID: pbs.JobID(id), Name: "pn-" + strings.ReplaceAll(string(g.targets[0].uid), "-", ""),
		Owner: r.tenantOwner(obj.GetNamespace()), Chunks: len(g.targets), CPUsPerChunk: g.cpu}
	if req.JobID.Validate() != nil {
		return nil, fmt.Errorf("invalid pinned group job")
	}
	b := &scatterBarrier{profile: v, staged: staged}
	if staged {
		b.ranks = make([]scatterRank, req.Chunks)
	} else {
		b.pods = make([]*corev1.Pod, req.Chunks)
	}
	g.barrier = b
	if staged {
		// This is the first of the two direct reads, not an additional LIST.
		// Check waiting ranks before touching PBS, then reuse it for CPU and
		// full identity checks. The second snapshot must still match.
		b.firstPods = &corev1.PodList{}
		if err := r.Reader.List(ctx, b.firstPods); err != nil {
			return nil, err
		}
		if b.firstPods.Continue != "" {
			return nil, fmt.Errorf("partial group snapshot")
		}
		ready := 0
		waiting := false
		for i := range b.firstPods.Items {
			p := &b.firstPods.Items[i]
			if p.Namespace != obj.GetNamespace() {
				continue
			}
			rank, belongs := g.rank[p.Name]
			if !belongs {
				continue
			}
			if p.UID != g.targets[rank].uid || p.DeletionTimestamp != nil || terminal(p) || hasGate(p) {
				return nil, fmt.Errorf("rank %d missing, terminal or incompletely staged", rank)
			}
			if p.Status.Phase != corev1.PodRunning ||
				len(p.Status.ContainerStatuses) != 1 || !p.Status.ContainerStatuses[0].Ready ||
				!slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue }) {
				waiting = true
			}
			ready++
		}
		if ready != req.Chunks {
			return nil, fmt.Errorf("incomplete rank set")
		}
		if waiting {
			return nil, errScatterWaiting
		}
	}
	if err := r.tenantReady(ctx, obj.GetNamespace()); err != nil {
		return nil, err
	}
	host, err := r.HA.Check(ctx)
	if err != nil {
		return nil, err
	}
	a, err := source.GetVScatterAllocation(ctx, req)
	if err != nil {
		return nil, err
	}
	if a.Request != req || a.PBSState != "R" || a.SessionID <= 0 || st["sessionID"] != int64(a.SessionID) ||
		len(a.Placements) != req.Chunks {
		return nil, fmt.Errorf("group PBS identity, session or shape changed")
	}
	vnodes, nodes, err := r.scatterNodes(ctx, source)
	if err != nil {
		return nil, err
	}
	targets, err := r.checkScatterPlan(ctx, obj, g, a, vnodes, nodes)
	if err != nil {
		return nil, err
	}
	if current, err := r.HA.Check(ctx); err != nil || current != host || ctx.Err() != nil {
		return nil, fmt.Errorf("%w: group authority changed", errHAUncertain)
	}
	if !staged {
		if _, err := r.scatterTransition(ctx, obj, "Allocated", "Staging", req.JobID); err != nil {
			return nil, err
		}
		for i, t := range targets {
			if err := r.stageScatterPod(ctx, b.pods[i], t, v); err != nil {
				return nil, fmt.Errorf("staging stopped at rank %d: %w", i, err)
			}
		}
		return nil, nil
	}
	if !b.uniqueRanks() {
		return nil, fmt.Errorf("ambiguous group endpoints")
	}
	claim, err := r.scatterTransition(ctx, obj, "Staging", "LaunchClaimed", req.JobID)
	if err != nil {
		return nil, err
	}
	return &scatterLaunch{claimRV: claim.GetResourceVersion(), allocation: obj.GetUID(), job: req.JobID, session: a.SessionID, ranks: b.ranks}, nil
}

func (r *PodReconciler) scatterNodes(ctx context.Context, source scatterEvidence) (map[string]pbs.VNode, map[string]*corev1.Node, error) {
	all, err := source.ListNodes(ctx)
	if err != nil {
		return nil, nil, err
	}
	vnodes := make(map[string]pbs.VNode, len(all))
	for _, vn := range all {
		if _, dup := vnodes[vn.Name]; dup {
			return nil, nil, fmt.Errorf("duplicate vnode")
		}
		vnodes[vn.Name] = vn
	}
	var list corev1.NodeList
	if err := r.Reader.List(ctx, &list); err != nil {
		return nil, nil, err
	}
	if list.Continue != "" {
		return nil, nil, fmt.Errorf("partial worker snapshot")
	}
	nodes := make(map[string]*corev1.Node, len(list.Items))
	for i := range list.Items {
		n := &list.Items[i]
		if nodes[n.Name] != nil {
			return nil, nil, fmt.Errorf("duplicate Node")
		}
		nodes[n.Name] = n
	}
	return vnodes, nodes, nil
}
