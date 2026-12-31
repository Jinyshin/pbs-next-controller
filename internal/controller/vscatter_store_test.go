package controller

import (
	"context"
	"reflect"
	"testing"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type scatterFixture struct {
	p      *corev1.Pod
	obj    *unstructured.Unstructured
	a      pbs.VScatterAllocation
	v      map[string]pbs.VNode
	n      map[string]*corev1.Node
	r      *PodReconciler
	writes int
}

func newScatterFixture(t testing.TB) *scatterFixture {
	t.Helper()
	f := &scatterFixture{p: syncPod("anchor", "", "1"), obj: &unstructured.Unstructured{},
		v: map[string]pbs.VNode{}, n: map[string]*corev1.Node{}}
	f.p.UID = "eba579de-d3c9-495b-a442-8e2c1dcedf65"
	f.p.Namespace = Namespace
	f.p.Labels = map[string]string{Managed: "true"}
	f.p.Finalizers = []string{Finalizer}
	f.p.Annotations = map[string]string{IntentKey: string(f.p.UID), JobIDKey: "88.master"}
	f.p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	f.obj.SetGroupVersionKind(allocationGVK)
	f.obj.SetNamespace(Namespace)
	f.obj.SetName("group-" + string(f.p.UID))
	f.obj.SetUID("allocation-uid")
	f.obj.Object["spec"] = map[string]any{"podName": f.p.Name, "podUID": string(f.p.UID), "cpu": int64(1), "chunks": int64(2)}
	f.obj.Object["spec"].(map[string]any)["members"] = []any{
		map[string]any{"name": f.p.Name, "uid": string(f.p.UID)},
		map[string]any{"name": "peer", "uid": "peer-uid"},
	}
	f.obj.Object["status"] = map[string]any{"phase": "Submitted", "jobID": "88.master"}
	f.a = pbs.VScatterAllocation{Request: pbs.VScatterRequest{JobID: "88.master", Name: "pn-eba579ded3c9495ba4428e2c1dcedf65", Owner: "pbsworks", Chunks: 2, CPUsPerChunk: 1}, PBSState: "R", SessionID: 123}
	for _, name := range []string{"worker02", "worker01"} {
		n := syncNode(name)
		n.UID = types.UID("id-" + name)
		n.Labels = map[string]string{corev1.LabelHostname: name}
		f.n[name] = n
		vn := "k8s-" + name
		f.v[vn] = pbs.VNode{Name: vn, Worker: name, State: "free", K8sOnly: true, AvailableNCPUs: 8, AssignedNCPUs: 1}
		f.a.Placements = append(f.a.Placements, pbs.VScatterChunk{VNode: vn, Worker: name, NCPUs: 1})
	}
	s := runtime.NewScheme()
	s.AddKnownTypeWithName(allocationGVK, f.obj)
	c := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(f.obj).WithObjects(f.obj.DeepCopy()).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if sub != "status" {
					t.Fatalf("unexpected write %s", sub)
				}
				f.writes++
				return c.Status().Patch(ctx, o, p, opts...)
			},
		}).Build()
	f.r = &PodReconciler{PlaceholderOwner: "pbsworks", Client: c, Reader: c}
	f.reload(t)
	return f
}

func (f *scatterFixture) reload(t testing.TB) {
	t.Helper()
	if err := f.r.Get(t.Context(), client.ObjectKeyFromObject(f.obj), f.obj); err != nil {
		t.Fatal(err)
	}
}

func (f *scatterFixture) store(t testing.TB) error {
	return f.r.recordVScatterPlacement(t.Context(), f.p, f.obj, f.a, f.v, f.n)
}

func TestP3C3PinOnce(t *testing.T) {
	f := newScatterFixture(t)
	before := f.obj.DeepCopy()
	if err := f.store(t); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f.obj, before) || !hasGate(f.p) {
		t.Fatal("caller snapshot or gate changed")
	}
	f.reload(t)
	status := f.obj.Object["status"].(map[string]any)
	want := []any{
		map[string]any{"worker": "worker02", "nodeUID": "id-worker02", "vnode": "k8s-worker02", "ncpus": int64(1)},
		map[string]any{"worker": "worker01", "nodeUID": "id-worker01", "vnode": "k8s-worker01", "ncpus": int64(1)},
	}
	if status["phase"] != "Allocated" || status["sessionID"] != int64(123) || !reflect.DeepEqual(status["placements"], want) {
		t.Fatal(status)
	}
	if err := f.store(t); err != nil || f.writes != 1 {
		t.Fatalf("unchanged snapshot: %v, writes=%d", err, f.writes)
	}
	f.a.SessionID++
	if f.store(t) == nil {
		t.Fatal("session drift")
	}
	f.a.SessionID--
	parts := f.a.Placements
	parts[0], parts[1] = parts[1], parts[0]
	if f.store(t) == nil {
		t.Fatal("reordered")
	}
	parts[0], parts[1] = parts[1], parts[0]
	f.n["worker01"].UID = "replacement"
	if f.store(t) == nil || f.writes != 1 {
		t.Fatal("rewrote pinned placement")
	}
}

func TestP3C3Conflict(t *testing.T) {
	f := newScatterFixture(t)
	other := f.obj.DeepCopy()
	other.SetLabels(map[string]string{"changed": "yes"})
	if err := f.r.Update(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	if err := f.store(t); err == nil || f.writes != 1 {
		t.Fatalf("expected one rejected stale patch, got %v %d", err, f.writes)
	}
	f.reload(t)
	if f.obj.Object["status"].(map[string]any)["phase"] != "Submitted" {
		t.Fatal("stale write accepted")
	}
}

func TestP3C3RefuseBeforePatch(t *testing.T) {
	for name, mutate := range map[string]func(*scatterFixture){
		"owner":         func(f *scatterFixture) { f.a.Request.Owner = "other" },
		"uid":           func(f *scatterFixture) { f.p.UID = "new" },
		"job":           func(f *scatterFixture) { f.a.Request.JobID = "89.master" },
		"old_schema":    func(f *scatterFixture) { delete(f.obj.Object["spec"].(map[string]any), "chunks") },
		"mixed":         func(f *scatterFixture) { f.obj.Object["status"].(map[string]any)["worker"] = "worker01" },
		"terminal":      func(f *scatterFixture) { f.obj.Object["status"].(map[string]any)["phase"] = "Released" },
		"partial":       func(f *scatterFixture) { f.a.Placements = f.a.Placements[:1] },
		"ungated":       func(f *scatterFixture) { f.p.Spec.SchedulingGates = nil },
		"second_cpu":    func(f *scatterFixture) { f.a.Placements[1].NCPUs = 2 },
		"duplicate_uid": func(f *scatterFixture) { f.n["worker01"].UID = f.n["worker02"].UID },
		"cordon":        func(f *scatterFixture) { f.n["worker01"].Spec.Unschedulable = true },
		"not_ready":     func(f *scatterFixture) { f.n["worker01"].Status.Conditions = nil },
		"missing":       func(f *scatterFixture) { delete(f.n, "worker01") },
		"hybrid": func(f *scatterFixture) {
			v := f.v["k8s-worker01"]
			v.Name = "hybrid-worker01"
			f.v[v.Name] = v
			f.a.Placements[1].VNode = v.Name
		},
		"unassigned": func(f *scatterFixture) { v := f.v["k8s-worker01"]; v.AssignedNCPUs = 0; f.v[v.Name] = v },
	} {
		t.Run(name, func(t *testing.T) {
			f := newScatterFixture(t)
			mutate(f)
			if err := f.store(t); err == nil || f.writes != 0 {
				t.Fatalf("error=%v patches=%d", err, f.writes)
			}
		})
	}
}

func BenchmarkP3C3Pinned(b *testing.B) {
	f := newScatterFixture(b)
	if err := f.store(b); err != nil {
		b.Fatal(err)
	}
	f.reload(b)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := f.r.recordVScatterPlacement(ctx, f.p, f.obj, f.a, f.v, f.n); err != nil {
			b.Fatal(err)
		}
	}
	if f.writes != 1 {
		b.Fatalf("unexpected writes: %d", f.writes)
	}
}
