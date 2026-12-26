package controller

import (
	"context"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"pbs-next-controller/internal/pbs"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
)

type allocationProbe struct {
	job pbs.AllocationResult
}

func (f *allocationProbe) GetAllocation(context.Context, pbs.JobID) (pbs.AllocationResult, error) {
	return f.job, nil
}

type allocationFixture struct {
	t   *testing.T
	r   *PodReconciler
	f   *allocationProbe
	key client.ObjectKey
}

func newAllocationFixture(t *testing.T) *allocationFixture {
	p := syncPod("gated", "", "8")
	p.Namespace = Namespace
	p.Labels = map[string]string{Managed: "true"}
	p.Finalizers = []string{Finalizer}
	p.Annotations = map[string]string{IntentKey: string(p.UID), JobIDKey: "82.master"}
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	n, m := syncNode("worker01"), syncNode("worker02")
	for _, node := range []*corev1.Node{n, m} {
		node.Labels = map[string]string{"kubernetes.io/hostname": node.Name}
	}
	agent := syncPod("agent", "worker01", "250m")
	agent.UID = "other"
	sub := &unstructured.Unstructured{}
	sub.SetGroupVersionKind(allocationGVK)
	sub.SetName("pod-" + string(p.UID))
	sub.SetNamespace(p.Namespace)
	sub.Object["spec"] = map[string]any{"podUID": string(p.UID), "podName": p.Name, "cpu": int64(8)}
	sub.Object["status"] = map[string]any{"phase": "Submitted", "jobID": "82.master"}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	scheme.AddKnownTypeWithName(allocationGVK, sub)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(sub).WithObjects(n, m, p, agent, sub).Build()
	f := &allocationProbe{job: pbs.AllocationResult{JobID: "82.master", Name: "pn-poduid", Owner: "pbsworks", PBSState: "R", Status: "allocated", VNode: "k8s-worker01", Worker: "worker01", NCPUs: 8, SleepInfinity: true, Rerunnable: true, RunCount: 1}}
	r := &PodReconciler{Client: c, Reader: c, Allocation: f, PlaceholderOwner: "pbsworks"}
	return &allocationFixture{t, r, f, client.ObjectKeyFromObject(p)}
}
func (x *allocationFixture) pod() *corev1.Pod {
	p := &corev1.Pod{}
	if err := x.r.Get(x.t.Context(), x.key, p); err != nil {
		x.t.Fatal(err)
	}
	return p
}
func (x *allocationFixture) tick(gated bool) {
	x.t.Helper()
	if _, err := x.r.Reconcile(x.t.Context(), ctrl.Request{NamespacedName: x.key}); err != nil {
		x.t.Fatal(err)
	}
	if hasGate(x.pod()) != gated {
		x.t.Fatalf("unexpected gate state: %v", x.pod().Annotations)
	}
}

func TestReservationWaitsForCapacity(t *testing.T) {
	x := newAllocationFixture(t)
	x.tick(true)
	x.tick(true)

	agent := syncPod("agent", "worker01", "250m")
	if err := x.r.Delete(t.Context(), agent); err != nil {
		t.Fatal(err)
	}

	x.tick(false)

	p := x.pod()
	if p.Annotations[JobIDKey] != "82.master" ||
		p.Annotations[WorkerKey] != "worker01" {
		t.Fatal("original reservation must be preserved")
	}
}

func TestLegacyRerunRecordKeepsGate(t *testing.T) {
	x := newAllocationFixture(t)
	x.f.job.Worker = "worker02"
	x.f.job.VNode = "k8s-worker02"

	p := x.pod()
	p.Annotations["pbs-next.io/rerun"] = "unconfirmed"
	if err := x.r.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}

	x.tick(true)
}

type testVNodeReader struct {
	node pbs.VNode
}

func (r testVNodeReader) GetVNode(context.Context, string) (pbs.VNode, error) {
	return r.node, nil
}

func TestGateChecksTargetVNodeState(t *testing.T) {
	for _, state := range []string{
		"free", "job-busy", "offline", "down", "state-unknown,down", "stale",
	} {
		t.Run(state, func(t *testing.T) {
			x := newAllocationFixture(t)
			x.f.job.Worker = "worker02"
			x.f.job.VNode = "k8s-worker02"

			x.r.VNodes = testVNodeReader{node: pbs.VNode{
				Name:           "k8s-worker02",
				Worker:         "worker02",
				State:          state,
				AvailableNCPUs: 8,
				AssignedNCPUs:  8,
			}}

			x.tick(state != "free" && state != "job-busy")
		})
	}
}

func TestGatedJobFinishedDeletesPod(t *testing.T) {
	x := newAllocationFixture(t)
	x.f.job.PBSState = "F"
	x.f.job.Status = "inactive"

	if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key}); err != nil {
		t.Fatal(err)
	}

	if x.pod().DeletionTimestamp == nil {
		t.Fatal("gated Pod must be deleted after confirmed PBS termination")
	}
}
