package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	"pbs-next-controller/internal/pbs"
)

func syncNode(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.NodeStatus{
		Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")},
		Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
	}}
}

func syncPod(name, worker, cpu string) *corev1.Pod {
	resources := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)}
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kube-system", UID: "pod-uid"},
		Spec: corev1.PodSpec{NodeName: worker, RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{
			Name: "main", Resources: corev1.ResourceRequirements{Requests: resources, Limits: resources},
		}}}}
}

func TestInventoryPreservesCapacity(t *testing.T) {
	for _, tc := range []struct {
		name            string
		total, assigned int
		phase           corev1.PodPhase
		want            int
	}{
		{"other worker busy", 8, 0, corev1.PodRunning, 7},
		{"running allocation", 8, 6, corev1.PodRunning, 7},
		{"below assigned", 8, 8, corev1.PodRunning, 7},
		{"unchanged", 7, 6, corev1.PodRunning, -1},
		{"agent finished", 7, 6, corev1.PodSucceeded, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent := syncPod("agent", "worker01", "250m")
			agent.Status.Phase = tc.phase
			kube := fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), agent)
			a := &trackerAdmin{nodes: []pbs.VNode{
				{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: tc.total, AssignedNCPUs: tc.assigned},
				{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableNCPUs: 8, AssignedNCPUs: 4},
			}}
			if tc.assigned == 6 {
				pod := syncPod("managed", "worker01", "6")
				pod.Namespace = Namespace
				pod.Labels = map[string]string{Managed: "true"}
				pod.Annotations = map[string]string{IntentKey: string(pod.UID), WorkerKey: "worker01", JobIDKey: "2.fake"}
				if _, err := kube.CoreV1().Pods(Namespace).Create(t.Context(), pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			s := ResourceSync{Kube: kube, Admin: a, Reader: gateAllocationReader{next: 6}}
			if err := s.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(a.writes) != 0 {
				t.Fatal(a.writes)
			}
		})
	}
}

func TestLiveSyncIsolatesUncertainWorker(t *testing.T) {
	pod := syncPod("managed", "worker01", "4")
	pod.Namespace = Namespace
	pod.Labels = map[string]string{Managed: "true"}
	pod.Annotations = map[string]string{IntentKey: string(pod.UID), WorkerKey: "worker01", JobIDKey: "2.fake"}
	kube := fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), pod)
	a := &trackerAdmin{nodes: []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 3, AssignedNCPUs: 4},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableNCPUs: 7},
	}}
	s := ResourceSync{Kube: kube, Admin: a, Reader: gateAllocationReader{next: 4, pending: true}}
	if err := s.Sync(t.Context()); err == nil || len(a.writes) != 0 {
		t.Fatalf("%v %v", err, a.writes)
	}
}

func TestLiveSyncHAChange(t *testing.T) {
	probe := &fakeHAProbe{host: "primary", state: "free"}
	h := NewHAReadiness(probe)
	now := time.Now()
	h.now = func() time.Time { return now }
	_, _ = h.Check(t.Context())
	now = now.Add(haStableWindow)
	a := &trackerAdmin{nodes: []pbs.VNode{{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 7}}}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01")), Admin: a, HA: h}
	probe.host = "secondary"
	if err := s.Sync(t.Context()); !errors.Is(err, errHAUncertain) || len(a.writes) != 0 {
		t.Fatalf("%v %v", err, a.writes)
	}
}

type failingSyncAdmin struct{ trackerAdmin }

func (a *failingSyncAdmin) UpdateNode(ctx context.Context, c pbs.NodeUpdate) (pbs.VNode, error) {
	if c.VNode == "k8s-worker01" {
		return pbs.VNode{}, pbs.ErrPermission
	}
	return a.trackerAdmin.UpdateNode(ctx, c)
}
func TestInventoryDoesNotRequireWritePermission(t *testing.T) {
	a := &failingSyncAdmin{}
	a.nodes = []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 8},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableNCPUs: 8},
	}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), syncPod("one", "worker01", "250m"), syncPod("two", "worker02", "250m")), Admin: a}
	if err := s.Sync(t.Context()); err != nil || len(a.writes) != 0 {
		t.Fatalf("%v %v", err, a.writes)
	}
}

type syncJobs struct {
	pbs.JobClient
	submitted int
}

func (j *syncJobs) SubmitJob(_ context.Context, _ pbs.JobRequest) (pbs.JobID, error) {
	j.submitted++
	return "2.fake", nil
}

func TestLiveSyncQueuesWhenFull(t *testing.T) {
	a := &trackerAdmin{nodes: []pbs.VNode{{Name: "k8s-worker01", Worker: "worker01", State: "job-busy", AvailableNCPUs: 8, AssignedNCPUs: 8}}}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01"), syncPod("agent", "worker01", "250m")), Admin: a}
	assertSubmissionAfterSync(t, s)
	if len(a.writes) != 0 {
		t.Fatal(a.writes)
	}
}

func TestLiveSyncCordonWithAllocation(t *testing.T) {
	node := syncNode("worker01")
	node.Spec.Unschedulable = true
	kube := fake.NewSimpleClientset(node, syncNode("worker02"), syncPod("agent", "worker01", "250m"))
	a := &trackerAdmin{nodes: []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 8, AssignedNCPUs: 4},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableNCPUs: 8},
	}}
	s := ResourceSync{Kube: kube, Admin: a}
	assertSubmissionAfterSync(t, s)
	if len(a.writes) != 0 {
		t.Fatal(a.writes)
	}

	node.Spec.Unschedulable = false
	if _, err := kube.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(a.writes) != 0 {
		t.Fatal(a.writes)
	}
}

func assertSubmissionAfterSync(t *testing.T, s ResourceSync) {
	t.Helper()
	p := syncPod("new", "", "2")
	p.Namespace = Namespace
	p.Labels = map[string]string{Managed: "true"}
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	sub := &unstructured.Unstructured{}
	sub.SetGroupVersionKind(allocationGVK)
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	scheme.AddKnownTypeWithName(allocationGVK, sub)
	c := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(p).WithStatusSubresource(sub).Build()
	if err := s.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	jobs := &syncJobs{}
	r := PodReconciler{Client: c, Reader: c, Jobs: jobs, PlaceholderOwner: "pbsworks", Allocation: gateAllocationReader{pending: true}}
	key := client.ObjectKeyFromObject(p)
	for i := 0; i < 2; i++ {
		if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}
	var got corev1.Pod
	if err := c.Get(t.Context(), key, &got); err != nil {
		t.Fatal(err)
	}
	if jobs.submitted != 1 || got.Annotations[JobIDKey] != "2.fake" || !hasGate(&got) {
		t.Fatalf("submits=%d pod=%v", jobs.submitted, got.ObjectMeta)
	}
}

func TestCPUConflictKeepsGateWithoutRerun(t *testing.T) {
	x := newAllocationFixture(t)
	x.f.job.Worker = "worker02"
	x.f.job.VNode = "k8s-worker02"
	agent := syncPod("two", "worker02", "250m")
	agent.UID = "two"
	if err := x.r.Create(t.Context(), agent); err != nil {
		t.Fatal(err)
	}
	a := &failingSyncAdmin{}
	a.nodes = []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 8},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableNCPUs: 8, AssignedNCPUs: 8},
	}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), syncPod("one", "worker01", "250m"), agent), Admin: a}

	if err := s.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}

	x.tick(true)

	if len(a.writes) != 0 {
		t.Fatal(a.writes)
	}
}

func TestHAAllowsJobBusy(t *testing.T) {
	probe := &fakeHAProbe{host: "primary", state: "job-busy"}
	h := NewHAReadiness(probe)

	now := time.Now()
	h.now = func() time.Time { return now }

	_, _ = h.Check(t.Context())
	now = now.Add(haStableWindow)

	host, err := h.Check(t.Context())
	if err != nil || host != "primary" {
		t.Fatalf("job-busy is not an HA failure: %s %v", host, err)
	}
}

func TestPreviewCacheIsReadOnly(t *testing.T) {
	ctx := t.Context()
	other := syncNode("worker03")
	other.Spec.Unschedulable = true
	cache := ctrlfake.NewClientBuilder().WithObjects(syncNode("worker01"), other,
		syncPod("agent", "worker01", "250m")).Build()
	direct := fake.NewSimpleClientset()
	a := &trackerAdmin{nodes: []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableNCPUs: 8},
		{Name: "hybrid-worker03", Worker: "worker03", State: "free", AvailableNCPUs: 8},
	}}
	s := ResourceSync{Kube: direct, PreviewCache: cache, Admin: a, report: &previewReport{}}
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(strings.Fields(s.report.last), " ")
	if !strings.Contains(got, "worker01 8000 250 0 8 0 7 8") || !strings.Contains(got, "worker03 8000 0 0 8 0 0 8") {
		t.Fatal(got)
	}
	before := *s.report
	a.nodes[0], a.nodes[1] = a.nodes[1], a.nodes[0]
	if err := s.Sync(ctx); err != nil || *s.report != before {
		t.Fatalf("unstable preview %v %v", err, s.report)
	}
	if err := cache.Delete(ctx, other); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(ctx); err == nil {
		t.Fatal("missing cached node must report failure")
	}
	if len(direct.Actions()) != 0 || len(a.writes) != 0 {
		t.Fatal("preview used direct client or wrote PBS")
	}
	if err := cache.Create(ctx, syncNode("worker03")); err != nil {
		t.Fatal(err)
	}
	if err := s.track(ctx, applyIdle); err == nil || len(direct.Actions()) == 0 || len(a.writes) != 0 {
		t.Fatal("apply must consult direct inventory")
	}
	s.Kube = nil
	if err := s.track(ctx, applyIdle); err == nil || len(a.writes) != 0 {
		t.Fatal("cache alone must never authorize apply")
	}
}

func TestPreviewReportHeartbeat(t *testing.T) {
	var r previewReport
	now := time.Now()
	if !r.changedOrDue("first", now) || r.changedOrDue("first", now.Add(299*time.Second)) ||
		!r.changedOrDue("first", now.Add(5*time.Minute)) || !r.changedOrDue("changed", now.Add(301*time.Second)) {
		t.Fatal("expected initial, heartbeat and changed snapshots only")
	}
}
