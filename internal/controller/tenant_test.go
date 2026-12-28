package controller

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"pbs-next-controller/internal/pbs"
)

type tenantTestClient struct {
	pbs.JobClient
}

func TestTenantRouting(t *testing.T) {
	legacy := &tenantTestClient{}
	rocky := &tenantTestClient{}

	r := &PodReconciler{
		Jobs:             legacy,
		PlaceholderOwner: "pbsworks",
		Tenants: map[string]Tenant{
			"pbs-next-rocky": {
				Owner: "rocky",
				Jobs:  rocky,
			},
		},
	}

	got := r.tenantFor("pbs-next-rocky")
	if got.Owner != "rocky" || got.Jobs != rocky {
		t.Fatal("rocky identity mismatch")
	}

	got = r.tenantFor(Namespace)
	if got.Owner != "pbsworks" || got.Jobs != legacy {
		t.Fatal("legacy identity mismatch")
	}
}

// Register a second tenant while the same Reconciler is running. No startup
// map, controller restart, or fallback to the service user's token.
func TestDynamicTenantRegistration(t *testing.T) {
	x := newAllocationFixture(t)
	aliceJobs := &submissionProbe{}
	bobJobs := &submissionProbe{}
	baseJobs := &submissionProbe{}
	x.r.Jobs = baseJobs
	ready := map[string]bool{"alice": true}
	var checks, clients []string
	x.r.DynamicTenants = &DynamicTenantSource{
		Client: func(user string) pbs.JobClient {
			clients = append(clients, user)
			switch user {
			case "alice":
				return aliceJobs
			case "bob":
				return bobJobs
			default:
				t.Fatalf("unexpected PBS identity %s", user)
				return nil
			}
		},
		Ready: func(_ context.Context, user string) error {
			checks = append(checks, user)
			if !ready[user] {
				return os.ErrNotExist
			}
			return nil
		},
	}
	alice := x.newSubmission("alice", aliceJobs)
	bob := x.newSubmission("bob", bobJobs)
	x.r.Tenants = nil
	alice.tick(true)
	if aliceJobs.calls != 1 || !reflect.DeepEqual(clients, []string{"alice"}) {
		t.Fatal("first tenant not routed")
	}
	bobReq := ctrl.Request{NamespacedName: bob.key}
	res, err := x.r.Reconcile(t.Context(), bobReq)
	if err != nil || res.RequeueAfter < 30*time.Second || bobJobs.calls != 0 {
		t.Fatalf("unregistered tenant not deferred: %v %v", res, err)
	}
	bob.wantCleared()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)
	if err := x.r.Reader.Get(t.Context(), client.ObjectKey{Namespace: bob.key.Namespace, Name: "pod-" + string(bob.pod().UID)}, obj); !apierrors.IsNotFound(err) {
		t.Fatalf("missing credential created allocation: %v", err)
	}
	// The site's credential provider provisions Bob without restarting.
	ready["bob"] = true
	bob.tick(true)
	if bobJobs.calls != 1 || baseJobs.calls != 0 ||
		!reflect.DeepEqual(checks, []string{"alice", "bob", "bob"}) ||
		!reflect.DeepEqual(clients, []string{"alice", "bob"}) {
		t.Fatal("unexpected credential reads, fallback, or missing submission")
	}
	if x.r.tenantOwner("pbs-next-bob") != "bob" {
		t.Fatal("wrong PBS owner for newly observed namespace")
	}
}

func TestDynamicTenantSafetyAndWatch(t *testing.T) {
	x := newAllocationFixture(t)
	x.r.DynamicTenants = &DynamicTenantSource{
		Client: func(user string) pbs.JobClient { t.Fatal("safety discovery created PBS client"); return nil },
		Ready:  func(context.Context, string) error { t.Fatal("safety discovery queried credentials"); return nil },
	}
	p := syncPod("other-tenant", "", "2")
	p.Namespace = "pbs-next-newuser"
	p.UID = "newuser"
	p.Finalizers = []string{Finalizer}
	p.Annotations = map[string]string{IntentKey: string(p.UID)}
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	// Deliberately omit the managed label to exercise the safety net.
	if err := x.r.Create(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	filter := x.r.podEventFilter()
	if !filter.Create(event.CreateEvent{Object: p}) ||
		!filter.Update(event.UpdateEvent{ObjectOld: p.DeepCopy(), ObjectNew: p}) {
		t.Fatal("dynamic finalizer-bearing Pod excluded from watch")
	}
	if err := x.r.checkActiveAllocations(t.Context(), "worker02"); err == nil || !strings.Contains(err.Error(), "other-tenant") {
		t.Fatalf("unknown placement outside startup namespace list ignored: %v", err)
	}
	// Unrelated namespaces may have arbitrary labels; never act on them.
	outside := p.DeepCopy()
	outside.Namespace = "default"
	outside.Labels = map[string]string{Managed: "true"}
	if filter.Create(event.CreateEvent{Object: outside}) {
		t.Fatal("ordinary namespace enqueued")
	}
	outside.Namespace = "pbs-next-root"
	if filter.Create(event.CreateEvent{Object: outside}) {
		t.Fatal("reserved tenant enqueued")
	}
}

func TestDynamicTenantReleaseAfterCredentialLoss(t *testing.T) {
	x := newAllocationFixture(t)
	legacy := &workloadJobs{}
	x.r.Jobs = legacy
	denied := &deleteProbe{err: pbs.ErrNotStarted}
	var requests []string
	x.r.DynamicTenants = &DynamicTenantSource{
		Client: func(user string) pbs.JobClient { requests = append(requests, user); return denied },
		Ready: func(context.Context, string) error {
			t.Fatal("release requires independent verification, not submit readiness")
			return nil
		},
	}
	p := syncPod("cancelled", "", "8")
	p.Namespace = "pbs-next-chanmin"
	p.UID = "cancelled"
	p.Labels = map[string]string{Managed: "true"}
	p.Finalizers = []string{Finalizer}
	p.Annotations = map[string]string{IntentKey: string(p.UID), JobIDKey: string(x.f.job.JobID)}
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	if err := x.r.Create(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := x.r.Delete(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	x.f.job.Owner = "chanmin"
	x.f.job.Name = "pn-cancelled"
	key := client.ObjectKeyFromObject(p)
	if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); !errors.Is(err, pbs.ErrNotStarted) {
		t.Fatalf("expected unavailable credential, got %v", err)
	}
	got := &corev1.Pod{}
	if err := x.r.Reader.Get(t.Context(), key, got); err != nil ||
		!controllerutil.ContainsFinalizer(got, Finalizer) ||
		got.Annotations[ReleaseKey] != "" || legacy.deleted ||
		!reflect.DeepEqual(requests, []string{"chanmin"}) {
		t.Fatalf("lost tenant, cleanup safety, or fallback: %v", err)
	}
	denied.err = nil
	denied.result = pbs.DeleteRequested
	if _, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := x.r.Reader.Get(t.Context(), key, got); err != nil || got.Annotations[ReleaseKey] != "requested" {
		t.Fatal("did not resume cancellation", err)
	}
}

func TestJITSeparatesSubmitAndLifecycleClients(t *testing.T) {
	x := newAllocationFixture(t)
	active := &submissionProbe{}
	cleanup := &submissionProbe{}
	legacy := &submissionProbe{}
	x.r.Jobs = legacy
	x.r.DynamicTenants = &DynamicTenantSource{
		Client:       func(string) pbs.JobClient { return cleanup },
		SubmitClient: func(string) pbs.JobClient { return active },
		Ready:        func(context.Context, string) error { return nil },
	}
	alice := x.newSubmission("alice", active)
	x.r.Tenants = nil
	alice.tick(true)
	if active.calls != 1 || cleanup.calls != 0 || legacy.calls != 0 {
		t.Fatal("submit bypassed enabled-only client")
	}
	lifecycle, err := x.r.jobsFor("pbs-next-alice")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lifecycle.SubmitJob(t.Context(), pbs.JobRequest{}); !errors.Is(err, pbs.ErrNotStarted) || cleanup.calls != 0 {
		t.Fatal("lifecycle credential permitted submit", err)
	}
}
