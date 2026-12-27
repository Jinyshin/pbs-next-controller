package controller

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/pbs/graphql"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func (x *allocationFixture) wantPhase(want string) {
	x.t.Helper()
	a := &unstructured.Unstructured{}
	a.SetGroupVersionKind(allocationGVK)
	key := client.ObjectKey{Namespace: x.key.Namespace, Name: "pod-" + string(x.pod().UID)}
	if err := x.r.Get(x.t.Context(), key, a); err != nil {
		x.t.Fatal(err)
	}
	if phase, _, _ := unstructured.NestedString(a.Object, "status", "phase"); phase != want {
		x.t.Fatalf("want %s, got %v", want, a.Object["status"])
	}
}

func approvedPod(t *testing.T, bind bool) *allocationFixture {
	x := newAllocationFixture(t)
	x.r.Jobs = &workloadJobs{job: pbs.Job{ID: x.f.job.JobID, Name: x.f.job.Name}}
	x.f.job.Worker, x.f.job.VNode = "worker02", "k8s-worker02"
	node := &corev1.Node{}
	if err := x.r.Get(t.Context(), client.ObjectKey{Name: "worker02"}, node); err != nil {
		t.Fatal(err)
	}
	node.UID = "node-b"
	if err := x.r.Update(t.Context(), node); err != nil {
		t.Fatal(err)
	}
	x.tick(false)
	p := x.pod()
	if bind {
		p.Spec.NodeName = "worker02"
		if err := x.r.Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		p.Status.Phase = corev1.PodRunning
	} else {
		p.Status.Phase = corev1.PodPending
	}
	if err := x.r.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	return x
}

func TestRunningWithoutPlacement(t *testing.T) {
	for _, mode := range []string{"single", "HA"} {
		t.Run(mode, func(t *testing.T) {
			x := approvedPod(t, true)
			now := time.Now()
			if mode == "HA" {
				x.r.HA = NewHAReadiness(&fakeHAProbe{host: "primary"})
				x.r.HA.now = func() time.Time { return now }
				_, _ = x.r.HA.Check(t.Context())
				now = now.Add(haStableWindow)
			}
			x.tick(false)
			x.wantPhase("Running")
			original := x.f.job
			x.f.job.Status = "pending"
			x.f.job.Worker, x.f.job.VNode, x.f.job.NCPUs = "", "", 0
			for range 3 {
				x.tick(false)
				if x.pod().DeletionTimestamp != nil {
					t.Fatal("incomplete R triggered Pod deletion")
				}
				x.wantPhase("Uncertain")
				now = now.Add(haConfirmWindow + time.Second)
			}
			x.f.job = original
			x.tick(false)
			x.wantPhase("Running")
			if p := x.pod(); p.UID != "pod-uid" || p.Annotations[JobIDKey] != string(original.JobID) || p.DeletionTimestamp != nil {
				t.Fatal("changed original Pod or PBS reservation")
			}
			x.f.job.Status, x.f.job.PBSState = "inactive", "F"
			x.tick(false)
			if mode == "HA" {
				if x.pod().DeletionTimestamp != nil {
					t.Fatal("unconfirmed F triggered Pod deletion")
				}
				now = now.Add(haConfirmWindow)
				x.tick(false)
			}
			if x.pod().DeletionTimestamp == nil {
				t.Fatal("confirmed F did not terminate Pod")
			}
		})
	}
}

func TestOwnerRequiredInBothModes(t *testing.T) {
	for _, mode := range []string{"standard", "hybrid"} {
		t.Run(mode, func(t *testing.T) {
			x := newAllocationFixture(t)
			x.r.WorkloadTypeEnabled = mode == "hybrid"
			if x.r.WorkloadTypeEnabled {
				x.f.job.WorkloadType = pbs.WorkloadK8s
			}
			x.f.job.Owner = "other"
			x.f.job.Worker, x.f.job.VNode = "worker02", "k8s-worker02"
			jobs := &workloadJobs{job: pbs.Job{ID: x.f.job.JobID, Name: x.f.job.Name}}
			x.r.Jobs = jobs
			p := x.pod()
			delete(p.Annotations, JobIDKey)
			if id, err := x.r.recoverSubmission(t.Context(), p); err == nil || id != "" {
				t.Error("adopted foreign Job")
			}
			if _, err := x.r.releaseAllocation(t.Context(), x.pod(), jobs.job.ID); err == nil || jobs.deleted {
				t.Error("deleted foreign Job")
			}
			_, _ = x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key})
			if !hasGate(x.pod()) {
				t.Error("approved foreign Job")
			}
		})
	}
}

func TestDeleteAfterGateRemoval(t *testing.T) {
	for _, mode := range []string{"pending", "bound", "unknown", "HA outage"} {
		t.Run(mode, func(t *testing.T) {
			x := approvedPod(t, mode == "bound")
			jobs := x.r.Jobs.(*workloadJobs)
			p := x.pod()
			if mode == "unknown" {
				p.Status.Phase = corev1.PodUnknown
				if err := x.r.Status().Update(t.Context(), p); err != nil {
					t.Fatal(err)
				}
			}
			if err := x.r.Delete(t.Context(), p); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			if mode == "HA outage" {
				probe := &fakeHAProbe{}
				x.r.HA = NewHAReadiness(probe)
				x.r.HA.now = func() time.Time { return now }
				x.tick(false)
				if jobs.deleted || !slices.Contains(x.pod().Finalizers, Finalizer) {
					t.Fatal("release while HA uncertain")
				}
				probe.host = "secondary"
				now = now.Add(10 * time.Second)
				x.tick(false)
				if jobs.deleted {
					t.Fatal("release before HA stability window")
				}
				now = now.Add(haStableWindow)
			}
			x.tick(false)
			if mode == "bound" || mode == "unknown" {
				if jobs.deleted || !slices.Contains(x.pod().Finalizers, Finalizer) {
					t.Fatal("released a possibly running Pod")
				}
				return
			}
			if !jobs.deleted || !slices.Contains(x.pod().Finalizers, Finalizer) {
				t.Fatal("expected PBS delete with finalizer retained")
			}
			x.wantPhase("Releasing")
			jobs.deleted = false
			x.tick(false)
			if jobs.deleted {
				t.Fatal("repeated PBS delete")
			}
			x.f.job.PBSState, x.f.job.Status = "F", "inactive"
			if x.r.HA != nil {
				x.tick(false)
				now = now.Add(haConfirmWindow)
			}
			if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key}); err != nil {
				t.Fatal(err)
			}
			if err := x.r.Get(t.Context(), x.key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
				t.Fatalf("deletion incomplete: %v", err)
			}
			a := &unstructured.Unstructured{}
			a.SetGroupVersionKind(allocationGVK)
			if err := x.r.Get(t.Context(), client.ObjectKey{Namespace: p.Namespace, Name: "pod-" + string(p.UID)}, a); err != nil {
				t.Fatal(err)
			}
			if phase, _, _ := unstructured.NestedString(a.Object, "status", "phase"); phase != "Released" {
				t.Fatal(phase)
			}
		})
	}
}

type submissionProbe struct {
	workloadJobs
	calls int
	err   error
}

func (j *submissionProbe) SubmitJob(_ context.Context, request pbs.JobRequest) (pbs.JobID, error) {
	j.calls++
	if j.err != nil {
		return "", j.err
	}
	j.job = pbs.Job{ID: "91.master", Name: request.Name}
	return j.job.ID, nil
}

func (x *allocationFixture) newSubmission(name string, jobs *submissionProbe) *allocationFixture {
	x.t.Helper()
	p := syncPod(name, "", "2")
	p.Namespace = "pbs-next-" + name
	p.UID = types.UID(name)
	p.Finalizers = []string{"example.org/other"}
	p.Labels = map[string]string{Managed: "true"}
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	if err := x.r.Create(x.t.Context(), p); err != nil {
		x.t.Fatal(err)
	}
	if x.r.Tenants == nil {
		x.r.Tenants = map[string]Tenant{}
	}
	x.r.Tenants[p.Namespace] = Tenant{Owner: name, Jobs: jobs}
	return &allocationFixture{x.t, x.r, x.f, client.ObjectKeyFromObject(p)}
}

func (x *allocationFixture) wantCleared() {
	x.t.Helper()
	p := x.pod()
	if p.Annotations[IntentKey] != "" || p.Annotations[JobIDKey] != "" || !slices.Equal(p.Finalizers, []string{"example.org/other"}) || !hasGate(p) {
		x.t.Fatalf("stale submission or other finalizer lost: %v %v", p.Annotations, p.Finalizers)
	}
}

func TestSubmitNotAccepted(t *testing.T) {
	for _, cause := range []error{pbs.ErrActiveServerUnavailable, pbs.ErrNotStarted, pbs.ErrSubmitRejected} {
		t.Run(cause.Error(), func(t *testing.T) {
			j := &submissionProbe{err: cause}
			x := newAllocationFixture(t).newSubmission("alice", j)
			x.tick(true)
			x.wantCleared()
			x.wantPhase("Failed")
			b := x.newSubmission("bob", &submissionProbe{})
			b.tick(true)
			if b.pod().Annotations[JobIDKey] != "91.master" {
				t.Fatal("other user blocked")
			}
			j.err = nil
			x.tick(true)
			if j.calls != 2 || x.pod().Annotations[JobIDKey] != "91.master" {
				t.Fatal("could not retry after recovery")
			}
		})
	}
}

type failAllocationCreate struct{ client.Client }

func (c failAllocationCreate) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if _, ok := obj.(*unstructured.Unstructured); ok {
		return errors.New("allocation unavailable")
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestAllocationWriteFailedBeforeSend(t *testing.T) {
	j := &submissionProbe{}
	x := newAllocationFixture(t).newSubmission("alice", j)
	x.r.Client = failAllocationCreate{x.r.Client}
	if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key}); err == nil || j.calls != 0 {
		t.Fatal("expected storage error before submit")
	}
	x.wantCleared()
}

func TestUncertainSubmitIsNotReplayed(t *testing.T) {
	for _, cause := range []error{io.ErrUnexpectedEOF, errors.Join(pbs.ErrUncertain, pbs.ErrNotStarted)} {
		t.Run(cause.Error(), func(t *testing.T) {
			j := &submissionProbe{err: cause}
			x := newAllocationFixture(t).newSubmission("alice", j)
			x.tick(true)
			x.tick(true)
			x.wantPhase("Uncertain")
			if p := x.pod(); j.calls != 1 || p.Annotations[IntentKey] != string(p.UID) || !slices.Contains(p.Finalizers, Finalizer) {
				t.Fatal("lost intent or replayed submit")
			}
			b := x.newSubmission("bob", &submissionProbe{})
			b.tick(true)
			if b.pod().Annotations[JobIDKey] != "91.master" {
				t.Error("other user could not submit")
			}
			if err := x.r.checkActiveAllocations(t.Context(), "worker02"); err == nil {
				t.Fatal("allowing gate despite unknown placement")
			}
			j.job = pbs.Job{ID: "90.master", Name: "pn-alice"}
			x.f.job.Name, x.f.job.JobID, x.f.job.Owner, x.f.job.NCPUs = "pn-alice", "90.master", "alice", 2
			x.tick(true)
			if j.calls != 1 || x.pod().Annotations[JobIDKey] != "90.master" {
				t.Fatal("failed to recover original job exactly once")
			}
		})
	}
}

type bindDuringRead struct {
	x *allocationFixture
}

func (b bindDuringRead) GetAllocation(ctx context.Context, id pbs.JobID) (pbs.AllocationResult, error) {
	p := b.x.pod()
	p.Spec.NodeName = "worker02"
	if err := b.x.r.Update(ctx, p); err != nil {
		b.x.t.Fatal(err)
	}
	return b.x.f.GetAllocation(ctx, id)
}

func TestBindDuringCancellationRetainsReservation(t *testing.T) {
	x := approvedPod(t, false)
	if err := x.r.Delete(t.Context(), x.pod()); err != nil {
		t.Fatal(err)
	}
	x.r.Allocation = bindDuringRead{x}
	x.tick(false)
	p := x.pod()
	if p.Spec.NodeName == "" || x.r.Jobs.(*workloadJobs).deleted || !slices.Contains(p.Finalizers, Finalizer) {
		t.Fatal("released despite concurrent binding")
	}
}

func TestIntentUpdatesDoNotSpin(t *testing.T) {
	p := newAllocationFixture(t).newSubmission("alice", &submissionProbe{}).pod()
	intent := p.DeepCopy()
	intent.Annotations = map[string]string{IntentKey: string(p.UID)}
	intent.Finalizers = append(intent.Finalizers, Finalizer)
	update := func(old, now *corev1.Pod) bool {
		return shouldReconcileUpdate(event.UpdateEvent{ObjectOld: old, ObjectNew: now})
	}
	if update(p, intent) || update(intent, p) {
		t.Fatal("intent write bypassed scheduled retry")
	}
	deleting := p.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	accepted := intent.DeepCopy()
	accepted.Annotations[JobIDKey] = "91.master"
	if !update(intent, deleting) || !update(p, accepted) {
		t.Fatal("ignored deletion or confirmed Job ID")
	}
}

type conflictOnRollback struct {
	client.Client
	conflicted bool
}

func (c *conflictOnRollback) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if !c.conflicted && obj.GetAnnotations()[IntentKey] == "" {
		c.conflicted = true
		p := &corev1.Pod{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(obj), p); err != nil {
			return err
		}
		if err := c.Delete(ctx, p); err != nil {
			return err
		}
		return apierrors.NewConflict(corev1.Resource("pods"), p.Name, errors.New("deletion raced with rollback"))
	}
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestCancelDuringRollback(t *testing.T) {
	j := &submissionProbe{err: pbs.ErrNotStarted}
	x := newAllocationFixture(t).newSubmission("alice", j)
	c := &conflictOnRollback{Client: x.r.Client}
	x.r.Client = c
	x.tick(true)
	x.wantCleared()
	x.tick(true)
	if !c.conflicted || x.pod().DeletionTimestamp == nil || j.calls != 1 {
		t.Fatal("rollback did not respect concurrent deletion")
	}
}

func TestRecoveryMustMatchReservedCPU(t *testing.T) {
	x := newAllocationFixture(t)
	p := x.pod()
	delete(p.Annotations, JobIDKey)
	x.r.Jobs = &workloadJobs{job: pbs.Job{ID: x.f.job.JobID, Name: x.f.job.Name}}
	x.f.job.NCPUs--
	if id, err := x.r.recoverSubmission(t.Context(), p); err == nil || id != "" {
		t.Fatal("adopted mismatched CPU reservation")
	}
}

func TestForeignJobCannotTerminatePod(t *testing.T) {
	for _, state := range []string{"Q", "F"} {
		t.Run(state, func(t *testing.T) {
			x := approvedPod(t, true)
			x.f.job.PBSState = state
			x.f.job.Status = "pending"
			if state == "F" {
				x.f.job.Status = "inactive"
			}
			x.f.job.Owner = "other"
			x.tick(false)
			if x.pod().DeletionTimestamp != nil {
				t.Fatal("foreign state triggered Pod deletion")
			}
			x.wantPhase("Uncertain")
		})
	}
}

func TestRejectedExecutionUser(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"data":{"createJob":{"node":null,"error":{"errorCode":"15023","errorMessage":"Bad UID for job execution"}}}}`)
	}))
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	jobs, err := graphql.NewClient(server.URL, "test", ca, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	x := newAllocationFixture(t).newSubmission("alice", &submissionProbe{})
	x.r.Tenants[x.key.Namespace] = Tenant{Owner: "alice", Jobs: jobs}
	result, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key})
	if err != nil || result != (ctrl.Result{}) {
		t.Fatalf("unexpected retry after PBS refusal: %v %v", result, err)
	}
	x.wantPhase("Failed")
	x.wantCleared()
	if err := x.r.checkActiveAllocations(t.Context(), "worker02"); err != nil {
		t.Fatalf("rejected submission blocks an unrelated gate: %v", err)
	}
	// After fixing authorization, a Pod update can retry the same UID.
	x.r.Tenants[x.key.Namespace] = Tenant{Owner: "alice", Jobs: &submissionProbe{}}
	x.tick(true)
	if x.pod().Annotations[JobIDKey] != "91.master" {
		t.Fatal("could not retry same Pod after correction")
	}
}

// A tenant may own the name on both controllers while PBS distinguishes
// the submission and request hosts. The controller must never switch users.
func TestReleaseDeniedThenAuthorized(t *testing.T) {
	x := approvedPod(t, true)
	p := x.pod()
	p.Status.Phase = corev1.PodFailed
	if err := x.r.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := x.r.Delete(t.Context(), p); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer rocky-token" {
			t.Error("wrong tenant")
		}
		io.WriteString(w, `{"data":{"deleteJob":{"node":null,"error":{"errorCode":15007,"jobId":"82.master","errorMessage":"Unauthorized Request"}}}}`)
	}))
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	denied, err := graphql.NewClient(server.URL, "rocky-token", ca, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	x.f.job.Owner = "rocky"
	x.r.Tenants = map[string]Tenant{x.key.Namespace: {Owner: "rocky", Jobs: denied}}
	req := ctrl.Request{NamespacedName: x.key}
	status := func() (string, string) {
		a := &unstructured.Unstructured{}
		a.SetGroupVersionKind(allocationGVK)
		if err := x.r.Get(t.Context(), client.ObjectKey{Namespace: p.Namespace, Name: "pod-" + string(p.UID)}, a); err != nil {
			t.Fatal(err)
		}
		m, _, _ := unstructured.NestedString(a.Object, "status", "message")
		return a.GetResourceVersion(), m
	}
	var last string
	for range 2 {
		res, err := x.r.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter < 10*time.Second || res.RequeueAfter > 30*time.Second {
			t.Fatalf("unbounded or immediate permission retry: %v %v", res, err)
		}
		x.wantPhase("Releasing")
		rv, msg := status()
		if msg != "PBS 15007: delete denied; check Job_Owner and request host" || last != "" && last != rv {
			t.Fatalf("missing reason or repeated status churn: %q rv=%s previous=%s", msg, rv, last)
		}
		last = rv
		current := x.pod()
		if current.Annotations[ReleaseKey] != "" || !slices.Contains(current.Finalizers, Finalizer) || x.r.Jobs.(*workloadJobs).deleted {
			t.Fatal("denial acknowledged, finalizer lost, or fallback used")
		}
	}
	authorized := &workloadJobs{}
	x.r.Tenants[p.Namespace] = Tenant{Owner: "rocky", Jobs: authorized}
	x.tick(false)
	if !authorized.deleted || x.pod().Annotations[ReleaseKey] != "requested" {
		t.Fatal("corrected authorization did not resume deletion")
	}
	if _, msg := status(); msg != "PBS deletion requested" {
		t.Fatal(msg)
	}
	x.f.job.PBSState, x.f.job.Status = "F", "inactive"
	if _, err := x.r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := x.r.Get(t.Context(), x.key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("finalizer not released: %v", err)
	}
	if _, msg := status(); msg != "PBS release confirmed" {
		t.Fatal(msg)
	}
}

type deleteProbe struct {
	workloadJobs
	result pbs.DeleteResult
	err    error
}

func (d *deleteProbe) DeleteJob(context.Context, pbs.JobID) (pbs.DeleteResult, error) {
	return d.result, d.err
}

func TestReleaseRequiresPositiveAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name      string
		result    pbs.DeleteResult
		err, want error
	}{
		{"already finished", pbs.DeleteAlreadyFinished, nil, nil},
		{"not found", "", pbs.ErrNotFound, nil},
		{"empty result", "", nil, pbs.ErrProtocol},
		{"uncertain permission", "", errors.Join(pbs.ErrDeleteDenied, pbs.ErrUncertain), pbs.ErrUncertain},
		{"uncertain missing", "", errors.Join(pbs.ErrNotFound, pbs.ErrUncertain), pbs.ErrUncertain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			x := approvedPod(t, false)
			if err := x.r.Delete(t.Context(), x.pod()); err != nil {
				t.Fatal(err)
			}
			x.r.Jobs = &deleteProbe{result: tc.result, err: tc.err}
			_, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key})
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			x.wantPhase("Releasing")
			p := x.pod()
			if p.Annotations[ReleaseKey] != "" || !slices.Contains(p.Finalizers, Finalizer) {
				t.Fatal("unconfirmed release marked accepted")
			}
			auth := &workloadJobs{}
			x.r.Jobs = auth
			x.f.job.Owner = "other"
			if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key}); err == nil || auth.deleted {
				t.Fatal("missing identity check on retry")
			}
		})
	}
}
