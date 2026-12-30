package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type b48Reader struct {
	client.Reader
	object             *unstructured.Unstructured
	result             pbs.AllocationResult
	failure            error
	host               string
	gets, jobs, probes int
	switchHost         bool
}

func (b *b48Reader) Get(_ context.Context, k client.ObjectKey, out client.Object, _ ...client.GetOption) error {
	b.gets++
	if k.Name != b.object.GetName() || k.Namespace != b.object.GetNamespace() {
		return errors.New("unexpected read")
	}
	*out.(*unstructured.Unstructured) = *b.object.DeepCopy()
	return nil
}
func (b *b48Reader) ActiveServer(context.Context) (string, error) {
	b.probes++
	return b.host, nil
}
func (b *b48Reader) GetAllocation(_ context.Context, id pbs.JobID) (pbs.AllocationResult, error) {
	b.jobs++
	if b.switchHost {
		b.host = "second"
	}
	return b.result, b.failure
}

func TestB48ReservedOverlap(t *testing.T) {
	for _, tc := range []string{
		"fits", "off", "unknown_mode", "missing_finalizer", "other_worker",
		"not_terminated", "missing_time", "unknown_exit", "not_deleting", "restarted",
		"volume", "wrong_node", "denied", "wrong_cpu", "wrong_phase",
		"hybrid", "short", "no_ha", "ha_switch", "missing",
		"wrong_owner", "wrong_job", "running", "no_observation", "stale",
		"different_observation", "two_pending", "changed", "gone", "new_peer",
		"fresh_cpu", "full_pbs", "mixed_vnode",
	} {
		t.Run(tc, func(t *testing.T) {
			t.Setenv("PBS_GATE_RESERVED_OVERLAP", "true")
			ctx := context.Background()
			now := time.Unix(1000, 0)
			end := metav1.NewTime(now.Add(-5 * time.Second))
			cpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}
			n := &v1.Node{}
			n.Name, n.UID = "worker01", "node-1"
			first := &v1.Pod{}
			first.UID, first.Name, first.Namespace, first.ResourceVersion = "uid-first", "first", UserNamespace, "9"
			first.DeletionTimestamp = &end
			first.Finalizers = []string{Finalizer}
			first.Annotations = map[string]string{WorkerKey: n.Name, IntentKey: string(first.UID), JobIDKey: "1.fake"}
			first.Labels = map[string]string{Managed: "true"}
			first.Spec.NodeName = n.Name
			first.Spec.RestartPolicy = v1.RestartPolicyNever
			first.Spec.Containers = []v1.Container{{Name: "compute", Resources: v1.ResourceRequirements{Requests: cpu, Limits: cpu}}}
			first.Status.Phase = v1.PodFailed
			first.Status.QOSClass = v1.PodQOSGuaranteed
			first.Status.ContainerStatuses = []v1.ContainerStatus{{Name: "compute", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{FinishedAt: end, ExitCode: 143}}}}
			next := first.DeepCopy()
			next.DeletionTimestamp = nil
			next.UID, next.Name, next.Spec.NodeName = "uid-next", "next", ""
			next.Annotations = map[string]string{IntentKey: string(next.UID), JobIDKey: "2.fake"}
			next.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: GateName}}
			next.Status = v1.PodStatus{Phase: v1.PodPending}
			hold := gateHold{node: n, incoming: next, spare: 1000, job: &pbs.AllocationResult{JobID: "2.fake", Worker: n.Name, VNode: "k8s-worker01", Status: "allocated", PBSState: "R", NCPUs: 1}}
			obj := &unstructured.Unstructured{}
			obj.SetGroupVersionKind(allocationGVK)
			obj.SetName("pod-uid-first")
			obj.SetNamespace(first.Namespace)
			obj.SetUID("allocation-1")
			spec := map[string]any{"podUID": string(first.UID), "podName": first.Name, "cpu": int64(1)}
			status := map[string]any{"phase": "Releasing", "worker": n.Name, "nodeUID": string(n.UID), "vnode": hold.job.VNode, "jobID": "1.fake"}
			obj.Object["spec"], obj.Object["status"] = spec, status
			b := &b48Reader{host: "master", object: obj, result: pbs.AllocationResult{JobID: "1.fake", Name: "pn-uidfirst", Owner: "pbsworks", PBSState: "F"}}
			ha := NewHAReadiness(b)
			ha.now = func() time.Time { return now }
			ha.host, ha.since, ha.last = b.host, now.Add(-time.Minute), now
			key := "uid-first/release"
			if ha.confirm(key, b.host, allocationFingerprint(false, b.result)) {
				t.Fatal("confirmed early")
			}
			now = now.Add(time.Second)
			r := &PodReconciler{Reader: b, HA: ha, WorkloadTypeEnabled: true, PlaceholderOwner: "pbsworks", Allocation: b}
			switch tc {
			case "off":
				t.Setenv("PBS_GATE_RESERVED_OVERLAP", "")
			case "unknown_mode":
				t.Setenv("PBS_GATE_RESERVED_OVERLAP", "on")
			case "missing_finalizer":
				first.Finalizers = nil
			case "other_worker":
				first.Annotations[WorkerKey] = "worker02"
				first.Spec.NodeName = "worker02"
			case "not_terminated":
				first.Status.ContainerStatuses[0].State.Terminated = nil
			case "missing_time":
				first.Status.ContainerStatuses[0].State.Terminated.FinishedAt = metav1.Time{}
			case "unknown_exit":
				first.Status.ContainerStatuses[0].State.Terminated.Reason = "ContainerStatusUnknown"
			case "not_deleting":
				first.DeletionTimestamp = nil
			case "restarted":
				first.Status.ContainerStatuses[0].RestartCount = 1
			case "volume":
				next.Spec.Volumes = []v1.Volume{{Name: "data"}}
			case "wrong_node":
				status["nodeUID"] = "other"
			case "denied":
				status["message"] = "PBS 15007"
			case "wrong_cpu":
				spec["cpu"] = int64(2)
			case "wrong_phase":
				status["phase"] = "Running"
			case "hybrid":
				hold.job.VNode = "hybrid-worker01"
			case "short":
				hold.spare = 999
			case "no_ha":
				r.HA = nil
			case "ha_switch":
				b.switchHost = true
			case "missing":
				b.failure = pbs.ErrNotFound
			case "wrong_owner":
				b.result.Owner = "other"
			case "wrong_job":
				b.result.JobID = "2.fake"
			case "running":
				b.result.PBSState = "R"
			case "no_observation":
				ha.forget(key)
			case "stale":
				now = now.Add(11 * time.Second)
			case "different_observation":
				ha.confirm(key, b.host, allocationFingerprint(true, b.result))
			}
			before := ha.observations[key]
			pods := &v1.PodList{Items: []v1.Pod{*first, *next}}
			if tc == "two_pending" {
				other := first.DeepCopy()
				other.UID = "other"
				pods.Items = append(pods.Items, *other)
			}
			versions, err := r.verifyGatePeers(ctx, n.Name, pods, &hold)
			if tc != "ha_switch" && ha.observations[key] != before {
				t.Fatal("gate modified release evidence")
			}
			if b.gets > 1 || b.jobs > 1 || b.probes > 2 {
				t.Fatal("unexpected extra calls")
			}
			switch tc {
			case "other_worker", "missing_finalizer":
				if err != nil || hold.milli != 0 || b.jobs+b.gets+b.probes != 0 {
					t.Fatal("nonblocking peer affected gate", err)
				}
				return
			case "off", "unknown_mode", "short", "hybrid", "no_observation", "stale", "different_observation":
				if b.jobs+b.gets+b.probes != 0 {
					t.Fatal("unexpected remote I/O")
				}
			case "fits", "changed", "gone", "new_peer", "fresh_cpu", "full_pbs", "mixed_vnode":
				if err != nil || hold.milli != 1000 || b.jobs != 1 || b.gets != 1 || b.probes != 2 {
					t.Fatal("eligible peer", err, hold.milli)
				}
				if r.visitActivePods(n.Name, pods, false, func(*v1.Pod) error { return nil }) == nil {
					t.Fatal("submission rules changed")
				}
				latest := pods.DeepCopy()
				vnode := pbs.VNode{K8sOnly: true, AvailableNCPUs: 2, AssignedNCPUs: 1}
				switch tc {
				case "changed":
					latest.Items[0].ResourceVersion = "10"
				case "gone":
					latest.Items = latest.Items[1:]
				case "new_peer":
					other := first.DeepCopy()
					other.UID = "other"
					latest.Items = append(latest.Items, *other)
				case "fresh_cpu":
					other := first.DeepCopy()
					other.UID = "other"
					other.Namespace = "kube-system"
					other.Status.Phase = v1.PodRunning
					other.Finalizers = nil
					other.Labels = nil
					other.Annotations = nil
					latest.Items = append(latest.Items, *other)
				case "full_pbs":
					vnode.AssignedNCPUs = 2
				case "mixed_vnode":
					vnode.K8sOnly = false
				}
				allowed := hold.fitsVNode(vnode) && gateSnapshotCPU(latest, n.Name, next) <= 2000-hold.milli && r.confirmGatePeers(n.Name, latest, versions) == nil
				if allowed != (tc == "fits") {
					t.Fatal("unexpected refreshed gate decision", allowed)
				}
				if tc == "fits" {
					now = before.firstSeen.Add(haConfirmWindow - time.Second)
					if ha.confirm(key, b.host, before.fingerprint) {
						t.Fatal("HA window shortened")
					}
					now = before.firstSeen.Add(haConfirmWindow)
					if !ha.confirm(key, b.host, before.fingerprint) || hold.stillPending(ha) {
						t.Fatal("release confirmation changed")
					}
				}
				return
			}
			if err == nil {
				t.Fatal("unsafe peer allowed")
			}
		})
	}
}
