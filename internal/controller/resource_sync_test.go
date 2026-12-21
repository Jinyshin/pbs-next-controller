package controller

import (
	"context"
	"errors"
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

func TestLiveSync(t *testing.T) {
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
				{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: tc.total, AssignedK8sCPU: tc.assigned},
				{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableK8sCPU: 8, AssignedK8sCPU: 4},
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
			if tc.want < 0 {
				if len(a.writes) != 0 {
					t.Fatal(a.writes)
				}
				return
			}
			if len(a.writes) != 1 || a.writes[0].VNode != "k8s-worker01" || a.writes[0].K8sCPU != tc.want {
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
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 3, AssignedK8sCPU: 4},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableK8sCPU: 7},
	}}
	s := ResourceSync{Kube: kube, Admin: a, Reader: gateAllocationReader{next: 4, pending: true}}
	if err := s.Sync(t.Context()); err == nil || len(a.writes) != 1 || a.writes[0].VNode != "k8s-worker02" {
		t.Fatalf("%v %v", err, a.writes)
	}
}

func TestLiveSyncBeforeSubmit(t *testing.T) {
	p := syncPod("new", "", "2")
	p.Namespace = Namespace
	p.Labels = map[string]string{Managed: "true"}
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	c := ctrlfake.NewClientBuilder().WithObjects(p).Build()
	calls := 0
	r := PodReconciler{Client: c, Reader: c, SyncResources: func(context.Context) error { calls++; return errors.New("uncertain") }}
	key := client.ObjectKeyFromObject(p)
	got, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	if err != nil || got.RequeueAfter == 0 || calls != 1 {
		t.Fatalf("result=%v err=%v calls=%d", got, err, calls)
	}
	var saved corev1.Pod
	if err := c.Get(t.Context(), key, &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Annotations[IntentKey] != "" || len(saved.Finalizers) > 0 || !hasGate(&saved) {
		t.Fatal(saved.ObjectMeta)
	}
}

func TestLiveSyncHAChange(t *testing.T) {
	probe := &fakeHAProbe{host: "primary", state: "free"}
	h := NewHAReadiness(probe)
	now := time.Now()
	h.now = func() time.Time { return now }
	_, _ = h.Check(t.Context())
	now = now.Add(haStableWindow)
	a := &trackerAdmin{nodes: []pbs.VNode{{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 7}}}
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
func TestLiveSyncWriteFailure(t *testing.T) {
	a := &failingSyncAdmin{}
	a.nodes = []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 8},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableK8sCPU: 8},
	}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), syncPod("one", "worker01", "250m"), syncPod("two", "worker02", "250m")), Admin: a}
	if err := s.Sync(t.Context()); !errors.Is(err, pbs.ErrPermission) || len(a.writes) != 1 || a.writes[0].VNode != "k8s-worker02" {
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
	a := &trackerAdmin{nodes: []pbs.VNode{{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 8, AssignedK8sCPU: 8}}}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01"), syncPod("agent", "worker01", "250m")), Admin: a}
	assertSubmissionAfterSync(t, s)
	if len(a.writes) != 1 || a.writes[0].K8sCPU != 7 {
		t.Fatal(a.writes)
	}
}

func TestLiveSyncCordonWithAllocation(t *testing.T) {
	node := syncNode("worker01")
	node.Spec.Unschedulable = true
	kube := fake.NewSimpleClientset(node, syncNode("worker02"), syncPod("agent", "worker01", "250m"))
	a := &trackerAdmin{nodes: []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 8, AssignedK8sCPU: 4},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableK8sCPU: 8},
	}}
	s := ResourceSync{Kube: kube, Admin: a}
	assertSubmissionAfterSync(t, s)
	if len(a.writes) != 1 {
		t.Fatal(a.writes)
	}
	w := a.writes[0]
	if w.VNode != a.nodes[0].Name || w.K8sCPU != 0 || w.Expected == nil || *w.Expected != a.nodes[0] {
		t.Fatalf("cordon must carry the busy vnode snapshot: %+v", w)
	}

	// After the job finishes, uncordon must still account for the agent.
	a.nodes[0].AvailableK8sCPU = 0
	a.nodes[0].AssignedK8sCPU = 0
	node.Spec.Unschedulable = false
	if _, err := kube.CoreV1().Nodes().Update(t.Context(), node, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(a.writes) != 2 || a.writes[1].VNode != w.VNode || a.writes[1].K8sCPU != 7 {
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
	jobs := &syncJobs{}
	r := PodReconciler{Client: c, Reader: c, Jobs: jobs, SyncResources: s.Sync, Allocation: gateAllocationReader{pending: true}}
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

func TestSyncWorkerScope(t *testing.T) {
	for _, tc := range []struct {
		name, worker   string
		fail           bool
		offlineOnWrite bool
	}{
		{"only worker02", "worker02", false, false},
		{"target write failure", "worker01", true, false},
		{"missing worker", "worker03", true, false},
		{"empty scope", "", true, false},
		{"offline before write", "worker02", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin := &failingSyncAdmin{}
			admin.nodes = []pbs.VNode{
				{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 8},
				{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableK8sCPU: 8, AssignedK8sCPU: 8},
			}
			if tc.offlineOnWrite {
				admin.offlineOnWrite = "k8s-worker02"
			}
			kube := fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), syncPod("one", "worker01", "250m"), syncPod("two", "worker02", "250m"))
			s := ResourceSync{Kube: kube, Admin: admin}
			err := s.SyncWorker(t.Context(), tc.worker)
			if (err != nil) != tc.fail {
				t.Fatalf("unexpected result: %v", err)
			}
			if tc.worker == "worker02" {
				if len(admin.writes) != 1 || admin.writes[0].VNode != "k8s-worker02" || admin.writes[0].K8sCPU != 7 {
					t.Fatal(admin.writes)
				}
			} else if len(admin.writes) != 0 {
				t.Fatal(admin.writes)
			}
		})
	}
}

func TestRerunWorker02AfterWorker01WriteFailure(t *testing.T) {
	x := newRerunFixture(t)
	x.f.job.Worker = "worker02"
	x.f.job.VNode = "k8s-worker02"
	agent := syncPod("two", "worker02", "250m")
	agent.UID = "two"
	if err := x.r.Create(t.Context(), agent); err != nil {
		t.Fatal(err)
	}
	a := &failingSyncAdmin{}
	a.nodes = []pbs.VNode{
		{Name: "k8s-worker01", Worker: "worker01", State: "free", AvailableK8sCPU: 8},
		{Name: "k8s-worker02", Worker: "worker02", State: "free", AvailableK8sCPU: 8, AssignedK8sCPU: 8},
	}
	s := ResourceSync{Kube: fake.NewSimpleClientset(syncNode("worker01"), syncNode("worker02"), syncPod("one", "worker01", "250m"), agent), Admin: a}
	x.r.SyncResources = s.Sync
	x.r.SyncWorker = s.SyncWorker
	if !errors.Is(s.Sync(t.Context()), pbs.ErrPermission) {
		t.Fatal("expected worker01 to block global sync")
	}
	a.writes = nil
	x.tick(0, true)
	if len(a.writes) != 1 || a.writes[0].VNode != "k8s-worker02" || a.writes[0].K8sCPU != 7 {
		t.Fatal(a.writes)
	}
	a.nodes[1].AvailableK8sCPU = 7
	x.expire()
	x.tick(1, true)
	x.tick(1, true)
}
