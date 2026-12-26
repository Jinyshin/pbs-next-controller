package controller

import (
	"context"
	"fmt"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"pbs-next-controller/internal/pbs"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"testing"
)

type gateAllocationReader struct {
	next    int
	pending bool
}

func (m gateAllocationReader) GetAllocation(_ context.Context, id pbs.JobID) (pbs.AllocationResult, error) {
	a := pbs.AllocationResult{JobID: id, Worker: "worker01", VNode: "k8s-worker01", NCPUs: 4, Status: "allocated",
		Name: "pn-uidfirst", Owner: "pbsworks", SleepInfinity: true, PBSState: "R"}
	if id == "2.fake" {
		a.Name = "pn-uidnext"
		a.NCPUs = m.next
		if m.pending {
			a.PBSState, a.Status = "Q", "pending"
		}
	}
	return a, nil
}
func TestGateCPUCapacity(t *testing.T) {
	for _, tc := range []struct {
		name          string
		normal, extra int
		pending, gate bool
	}{
		{"waiting", 250, 4, true, true}, {"fits", 250, 3, false, false}, {"exact", 0, 4, false, false}, {"stale", 250, 4, false, true},
		{"approved_unbound", 250, 4, false, true}, {"exact_with_system", 1000, 3, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			if err := v1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			scheme.AddKnownTypeWithName(allocationGVK, &unstructured.Unstructured{})
			n := &v1.Node{}
			n.Name = "worker01"
			n.UID = "node-001"
			n.Labels = map[string]string{"kubernetes.io/hostname": n.Name}
			n.Status.Allocatable = v1.ResourceList{v1.ResourceCPU: resource.MustParse("8")}
			n.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}
			makePod := func(name string, milli int) *v1.Pod {
				p := &v1.Pod{}
				p.Name = name
				p.Namespace = UserNamespace
				p.Spec.NodeName = n.Name
				p.UID = types.UID("uid-" + name)
				p.Status.Phase = v1.PodRunning
				p.Spec.RestartPolicy = v1.RestartPolicyNever
				cpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse(fmt.Sprintf("%dm", milli))}
				p.Spec.Containers = []v1.Container{{Name: "run", Resources: v1.ResourceRequirements{Requests: cpu, Limits: cpu}}}
				return p
			}
			first := makePod("first", 4000)
			if tc.name == "approved_unbound" {
				first.Spec.NodeName = ""
				first.Status.Phase = v1.PodPending
			}
			next := makePod("next", tc.extra*1000)
			next.Spec.NodeName = ""
			next.Status.Phase = v1.PodPending
			next.Spec.SchedulingGates = []v1.PodSchedulingGate{{Name: GateName}}
			objects := []client.Object{n, first, next}
			if tc.normal > 0 {
				sys := makePod("agent", tc.normal)
				sys.Namespace = "kube-system"
				objects = append(objects, sys)
			}
			var sub *unstructured.Unstructured
			for i, p := range []*v1.Pod{first, next} {
				p.Labels = map[string]string{Managed: "true"}
				p.Finalizers = []string{Finalizer}
				p.Annotations = map[string]string{IntentKey: string(p.UID), JobIDKey: fmt.Sprintf("%d.fake", i+1)}
				cpus := int64(tc.extra)
				if i == 0 {
					p.Annotations[WorkerKey] = n.Name
					cpus = 4
				}
				sub = &unstructured.Unstructured{}
				sub.SetGroupVersionKind(allocationGVK)
				sub.SetName("pod-" + string(p.UID))
				sub.SetNamespace(p.Namespace)
				sub.Object["spec"] = map[string]any{"podUID": string(p.UID), "podName": p.Name, "cpu": cpus}
				if i == 0 {
					sub.Object["status"] = map[string]any{"nodeUID": string(n.UID), "phase": "Running"}
				}
				objects = append(objects, sub)
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(sub).WithObjects(objects...).Build()
			r := &PodReconciler{PlaceholderOwner: "pbsworks", Reader: c, Client: c, Allocation: gateAllocationReader{tc.extra, tc.pending}}
			key := client.ObjectKeyFromObject(next)
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			if err != nil {
				t.Fatal(err)
			}
			got := &v1.Pod{}
			if err = c.Get(ctx, key, got); err != nil {
				t.Fatal(err)
			}
			t.Logf("pending=%v requested=%dm/8000m gateRemaining=%v selector=%v", tc.pending, 4000+tc.normal+tc.extra*1000, hasGate(got), got.Spec.NodeSelector)
			if hasGate(got) != tc.gate {
				t.Fatal("unexpected scheduling gate state")
			}
		})
	}
}
