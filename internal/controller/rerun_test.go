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
	"time"
)

type retryPBS struct {
	job     pbs.AllocationResult
	calls   int
	total   int
	failure error
}

func (f *retryPBS) GetAllocation(context.Context, pbs.JobID) (pbs.AllocationResult, error) {
	return f.job, nil
}
func (f *retryPBS) ListNodes(context.Context) ([]pbs.VNode, error) {
	return []pbs.VNode{{Name: f.job.VNode, Worker: f.job.Worker, State: "free", AvailableK8sCPU: f.total, AssignedK8sCPU: 8}}, nil
}
func (f *retryPBS) RerunJob(_ context.Context, id pbs.JobID) error {
	if id != f.job.JobID {
		panic("wrong job")
	}
	f.calls++
	return f.failure
}

type rerunFixture struct {
	t   *testing.T
	r   *PodReconciler
	f   *retryPBS
	key client.ObjectKey
}

func newRerunFixture(t *testing.T) *rerunFixture {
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
	f := &retryPBS{total: 7, job: pbs.AllocationResult{JobID: "82.master", Name: "pn-poduid", Owner: "pbsworks", PBSState: "R", Status: "allocated", VNode: "k8s-worker01", Worker: "worker01", K8sCPU: 8, NCPUs: 1, SleepInfinity: true, Rerunnable: true, RunCount: 1}}
	r := &PodReconciler{Client: c, Reader: c, Allocation: f, Rerun: f, PlaceholderOwner: "pbsworks", SyncWorker: func(context.Context, string) error { return nil }}
	return &rerunFixture{t, r, f, client.ObjectKeyFromObject(p)}
}
func (x *rerunFixture) pod() *corev1.Pod {
	p := &corev1.Pod{}
	if err := x.r.Get(x.t.Context(), x.key, p); err != nil {
		x.t.Fatal(err)
	}
	return p
}
func (x *rerunFixture) tick(calls int, gated bool) {
	x.t.Helper()
	if _, err := x.r.Reconcile(x.t.Context(), ctrl.Request{NamespacedName: x.key}); err != nil {
		x.t.Fatal(err)
	}
	if x.f.calls != calls || hasGate(x.pod()) != gated {
		x.t.Fatalf("calls=%d pod=%v", x.f.calls, x.pod().Annotations)
	}
}
func (x *rerunFixture) expire() {
	p := x.pod()
	state, err := readRetry(p, x.f.job.JobID)
	if err != nil || state.Run == 0 {
		x.t.Fatalf("missing retry: %v", err)
	}
	state.After = time.Now().Add(-time.Minute)
	if err := x.r.saveRetry(x.t.Context(), p, state); err != nil {
		x.t.Fatal(err)
	}
}
func TestRerunNewExecution(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.tick(0, true)
	x.expire()
	x.tick(1, true)
	x.tick(1, true)
	x.f.job.PBSState = "Q"
	x.f.job.Status = "pending"
	x.tick(1, true)
	x.f.job.PBSState = "R"
	x.f.job.Status = "allocated"
	x.f.job.RunCount++
	x.tick(1, true)
	s, _ := readRetry(x.pod(), x.f.job.JobID)
	if s.After.Before(time.Now().Add(4 * time.Second)) {
		t.Fatal("retry interval did not increase")
	}
	x.expire()
	x.tick(2, true)
	x.f.job.RunCount++
	x.f.job.Worker = "worker02"
	x.f.job.VNode = "k8s-worker02"
	x.tick(2, false)
	p := x.pod()
	if p.Annotations[WorkerKey] != "worker02" || p.Spec.NodeSelector["kubernetes.io/hostname"] != "worker02" || p.Annotations[retryKey] != "" {
		t.Fatal(p.Annotations)
	}
}
func TestRerunUnknownAfterRestart(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.expire()
	x.f.failure = context.DeadlineExceeded
	x.tick(1, true)
	x.r = &PodReconciler{Client: x.r.Client, Reader: x.r.Reader, Allocation: x.f, Rerun: x.f, PlaceholderOwner: "pbsworks", SyncWorker: x.r.SyncWorker}
	x.tick(1, true)
	x.f.job.Worker = "worker02"
	x.f.job.VNode = "k8s-worker02"
	x.tick(1, true)
	x.f.job.RunCount++
	x.tick(1, false)
}
func TestRerunGuards(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*pbs.AllocationResult)
	}{
		{"limit", func(a *pbs.AllocationResult) { a.RunCount = 20 }},
		{"missing counter", func(a *pbs.AllocationResult) { a.RunCount = 0 }},
		{"not rerunnable", func(a *pbs.AllocationResult) { a.Rerunnable = false }},
		{"ordinary job", func(a *pbs.AllocationResult) { a.SleepInfinity = false }},
		{"wrong name", func(a *pbs.AllocationResult) { a.Name = "another" }},
		{"wrong owner", func(a *pbs.AllocationResult) { a.Owner = "another" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newRerunFixture(t)
			tc.change(&x.f.job)
			x.tick(0, true)
			if x.pod().Annotations[retryKey] != "" {
				t.Fatal("unsafe rerun armed")
			}
		})
	}
}
func TestRerunNoOverbooking(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.expire()
	x.f.total = 8
	x.tick(0, true)
}
func TestRerunConcurrentChange(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.expire()
	x.r.SyncWorker = func(ctx context.Context, _ string) error {
		p := x.pod()
		p.Annotations["changed"] = "true"
		return x.r.Update(ctx, p)
	}
	if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key}); err == nil || x.f.calls != 0 {
		t.Fatalf("err=%v calls=%d", err, x.f.calls)
	}
}

func TestRerunSecondWorkerConflict(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.expire()
	x.tick(1, true)
	other := syncPod("new-agent", "worker02", "250m")
	other.UID = "agent-2"
	if err := x.r.Create(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	x.f.job.RunCount++
	x.f.job.Worker = "worker02"
	x.f.job.VNode = "k8s-worker02"
	x.tick(1, true)
	x.expire()
	x.tick(2, true)
}

func TestRerunWaitsForOtherJob(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.expire()
	p := x.pod()
	p.Name = "another"
	p.UID = "another"
	p.ResourceVersion = ""
	p.Annotations[JobIDKey] = "81.master"
	p.Annotations[IntentKey] = "another"
	delete(p.Annotations, retryKey)
	if err := x.r.Create(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := x.r.saveRetry(t.Context(), p, retryState{UID: "another", Job: "81.master", Worker: "worker01", Run: 1, Sent: 1, Attempts: 1, After: time.Now()}); err != nil {
		t.Fatal(err)
	}
	x.tick(0, true)
}

// The clock advances only when the test requests it. No sleeps or real PBS calls.
type rerunProbe struct {
	*retryPBS
	reads   int
	readErr error
	onSend  func()
}

func (f *rerunProbe) GetAllocation(ctx context.Context, id pbs.JobID) (pbs.AllocationResult, error) {
	f.reads++
	if f.readErr != nil {
		return pbs.AllocationResult{}, f.readErr
	}
	return f.retryPBS.GetAllocation(ctx, id)
}
func (f *rerunProbe) RerunJob(ctx context.Context, id pbs.JobID) error {
	if f.onSend != nil {
		f.onSend()
	}
	return f.retryPBS.RerunJob(ctx, id)
}
func (x *rerunFixture) arm(now *time.Time) *rerunProbe {
	probe := &rerunProbe{retryPBS: x.f}
	x.r.retryClock = func() time.Time { return *now }
	x.r.Allocation = probe
	x.r.Rerun = probe
	x.tick(0, true)
	*now = now.Add(3 * time.Second)
	return probe
}
func (x *rerunFixture) poll(want time.Duration) {
	x.t.Helper()
	result, err := x.r.Reconcile(x.t.Context(), ctrl.Request{NamespacedName: x.key})
	if err != nil || result.RequeueAfter != want {
		x.t.Fatalf("got %v err=%v want %v", result, err, want)
	}
}
func (x *rerunFixture) phase(want string) {
	x.t.Helper()
	sub := &unstructured.Unstructured{}
	sub.SetGroupVersionKind(allocationGVK)
	if err := x.r.Get(x.t.Context(), client.ObjectKey{Name: "pod-pod-uid", Namespace: Namespace}, sub); err != nil {
		x.t.Fatal(err)
	}
	got, _, _ := unstructured.NestedString(sub.Object, "status", "phase")
	msg, _, _ := unstructured.NestedString(sub.Object, "status", "message")
	if got != want || (msg != "") != (want == "Uncertain") {
		x.t.Fatalf("phase=%s message=%q", got, msg)
	}
}

func TestRerunStartBackoff(t *testing.T) {
	x := newRerunFixture(t)
	now := time.Now()
	x.arm(&now)
	x.f.failure = pbs.ErrNotStarted
	for i, d := range []int{3, 6, 12, 24, 24} {
		x.tick(i+1, true)
		state, err := readRetry(x.pod(), x.f.job.JobID)
		if err != nil || state.Sent != 0 || state.After.Sub(now) != time.Duration(d)*time.Second {
			t.Fatalf("%+v %v", state, err)
		}
		now = state.After.Add(-time.Millisecond)
		x.tick(i+1, true)
		now = state.After
	}
	x.f.failure = nil
	x.tick(6, true)
	x.tick(6, true)
}
func TestRerunStartFailureCapacityRecovered(t *testing.T) {
	x := newRerunFixture(t)
	now := time.Now()
	x.arm(&now)
	x.f.failure = pbs.ErrNotStarted
	x.tick(1, true)
	p := syncPod("agent", "worker01", "250m")
	if err := x.r.Delete(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	x.tick(1, false)
}
func TestRerunObserveDeadline(t *testing.T) {
	for _, mode := range []string{"same R", "lookup error", "permission stderr", "success still old R"} {
		t.Run(mode, func(t *testing.T) {
			x := newRerunFixture(t)
			now := time.Now()
			probe := x.arm(&now)
			x.f.failure = context.DeadlineExceeded
			if mode == "permission stderr" {
				x.f.failure = pbs.ErrPermission
			}
			if mode == "success still old R" {
				x.f.failure = nil
			}
			x.tick(1, true)
			if mode == "lookup error" {
				probe.readErr = context.DeadlineExceeded
			}
			now = now.Add(59 * time.Second)
			x.poll(time.Second)
			x.phase("Submitted")
			now = now.Add(time.Second)
			x.poll(30 * time.Second)
			x.phase("Uncertain")
			reads := probe.reads
			// Rebuild the reconciler as a new leader.
			x.r = &PodReconciler{Client: x.r.Client, Reader: x.r.Reader, Allocation: probe, Rerun: probe, PlaceholderOwner: "pbsworks", SyncWorker: x.r.SyncWorker, retryClock: func() time.Time { return now }}
			now = now.Add(29 * time.Second)
			x.poll(time.Second)
			if probe.reads != reads {
				t.Fatal("early PBS read")
			}
			now = now.Add(time.Second)
			x.poll(30 * time.Second)
			if probe.reads != reads+1 {
				t.Fatal("missing slow poll")
			}
			probe.readErr = nil
			now = now.Add(30 * time.Second)
			x.f.job.RunCount++
			x.f.job.Worker = "worker02"
			x.f.job.VNode = "k8s-worker02"
			x.tick(1, false)
			x.phase("Allocated")
		})
	}
}
func TestRerunQueueClearsWarning(t *testing.T) {
	x := newRerunFixture(t)
	now := time.Now()
	x.arm(&now)
	x.tick(1, true)
	now = now.Add(time.Minute)
	x.poll(30 * time.Second)
	x.f.job.PBSState = "Q"
	x.f.job.Status = "pending"
	now = now.Add(30 * time.Second)
	x.poll(3 * time.Second)
	now = now.Add(time.Hour)
	x.poll(3 * time.Second)
	x.phase("Submitted")
	if x.f.calls != 1 || !hasGate(x.pod()) {
		t.Fatal("Q must wait")
	}
}
func TestRerunUnexpectedState(t *testing.T) {
	for _, code := range []string{"H", "F"} {
		t.Run(code, func(t *testing.T) {
			x := newRerunFixture(t)
			now := time.Now()
			x.arm(&now)
			x.tick(1, true)
			x.f.job.PBSState = code
			x.poll(30 * time.Second)
			x.phase("Uncertain")
			if x.f.calls != 1 || !hasGate(x.pod()) {
				t.Fatal("unsafe recovery")
			}
		})
	}
}
func TestRerunLateStartFailure(t *testing.T) {
	x := newRerunFixture(t)
	now := time.Now()
	probe := x.arm(&now)
	probe.onSend = func() {
		p := x.pod()
		state, _ := readRetry(p, x.f.job.JobID)
		state.Sent = 2
		state.Run = 2
		if err := x.r.saveRetry(t.Context(), p, state); err != nil {
			t.Fatal(err)
		}
	}
	x.f.failure = pbs.ErrNotStarted
	if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key}); err == nil {
		t.Fatal("expected optimistic lock failure")
	}
	s, _ := readRetry(x.pod(), x.f.job.JobID)
	if s.Sent != 2 {
		t.Fatal("newer intent overwritten")
	}
}

func TestRerunHAOutage(t *testing.T) {
	x := newRerunFixture(t)
	now := time.Now()
	x.arm(&now)
	x.tick(1, true)
	h := NewHAReadiness(&fakeHAProbe{host: "secondary", state: "down"})
	h.now = func() time.Time { return now }
	x.r.HA = h
	now = now.Add(time.Minute)
	x.poll(30 * time.Second)
	x.phase("Uncertain")
	if x.f.calls != 1 || !hasGate(x.pod()) {
		t.Fatal("retried during HA outage")
	}
}

func TestRerunQueueResetsObservationWindow(t *testing.T) {
	x := newRerunFixture(t)
	now := time.Now()
	probe := x.arm(&now)
	x.tick(1, true)
	x.f.job.PBSState = "Q"
	x.f.job.Status = "pending"
	x.poll(3 * time.Second)
	now = now.Add(time.Hour)
	probe.readErr = context.DeadlineExceeded
	x.poll(3 * time.Second)
	x.phase("Submitted")
	now = now.Add(time.Minute)
	x.poll(30 * time.Second)
	x.phase("Uncertain")
}

func TestRerunWorkerIsolation(t *testing.T) {
	for _, tc := range []struct {
		name, broken string
		conflict     bool
		want         int
	}{
		{"other worker write failure", "", true, 1},
		{"other worker allocation unavailable", "worker02", true, 1},
		{"target allocation unavailable", "worker01", true, 0},
		{"gate still requires global verification", "worker01", false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := newRerunFixture(t)
			x.r.SyncResources = func(context.Context) error { return pbs.ErrPermission }
			if tc.broken != "" {
				p := syncPod("unverified", tc.broken, "1")
				p.Namespace = Namespace
				p.UID = "unverified"
				p.Labels = map[string]string{Managed: "true"}
				p.Annotations = map[string]string{WorkerKey: tc.broken, JobIDKey: "99.master", IntentKey: string(p.UID)}
				if err := x.r.Create(t.Context(), p); err != nil {
					t.Fatal(err)
				}
			}
			if !tc.conflict {
				x.f.job.Worker = "worker02"
				x.f.job.VNode = "k8s-worker02"
			}
			x.tick(0, true)
			if tc.want > 0 {
				x.expire()
			}
			x.tick(tc.want, true)
			if tc.want == 0 && x.pod().Annotations[retryKey] != "" {
				t.Fatal("unexpected retry")
			}
		})
	}
}

func TestRerunTargetSyncFailure(t *testing.T) {
	for _, failAt := range []int{1, 2} {
		x := newRerunFixture(t)
		calls := 0
		x.r.SyncWorker = func(_ context.Context, worker string) error {
			calls++
			if worker != x.f.job.Worker {
				t.Fatalf("unexpected worker %s", worker)
			}
			if calls == failAt {
				return pbs.ErrPermission
			}
			return nil
		}
		if failAt == 2 {
			x.tick(0, true)
			x.expire()
		}
		_, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key})
		if err != pbs.ErrPermission || calls != failAt || x.f.calls != 0 || !hasGate(x.pod()) {
			t.Fatalf("err=%v sync=%d rerun=%d", err, calls, x.f.calls)
		}
	}
}

func TestRerunBeforeSendHAUnavailable(t *testing.T) {
	x := newRerunFixture(t)
	x.tick(0, true)
	x.expire()
	x.r.HA = NewHAReadiness(&fakeHAProbe{host: "secondary", state: "down"})
	x.tick(0, true)
}
