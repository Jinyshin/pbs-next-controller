package controller

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/pbs/graphql"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const probeNS = "pbs-next-pbsworks"

type probeTest struct {
	expectedSlots int
	*releaseFixture
	cfg                     scatterProbe
	submits, lists, deletes atomic.Int32
	truncate, duplicate     atomic.Bool
}

func (x *probeTest) httpHandler(t testing.TB, w http.ResponseWriter, req *http.Request) {
	var in struct {
		OperationName string
		Variables     map[string]json.RawMessage
	}
	if req.Method != "POST" || json.NewDecoder(req.Body).Decode(&in) != nil {
		t.Error("bad wire request")
		return
	}
	want := "Bearer lifecycle"
	if in.OperationName == "SubmitJob" {
		want = "Bearer enabled"
	}
	if req.Header.Get("Authorization") != want {
		t.Error("wrong credential scope")
	}
	switch in.OperationName {
	case "SubmitJob":
		x.submits.Add(1)
		var j struct {
			Name, RemoteCommand string
			CommandArgs         []string
			Rerunnable          *bool
			ResourcesRequested  struct {
				TaskCount      struct{ Min, Max int }
				JobPlacement   int
				JobResources   struct{ WallClockTime int }
				TasksResources []struct {
					Index           string
					Slots           int
					CustomResources []struct{ Name, Value string }
				}
			}
		}
		if json.Unmarshal(in.Variables["input"], &j) != nil || j.Name != "pn-eba579ded3c9495ba4428e2c1dcedf65" || j.RemoteCommand != "/bin/sleep" || len(j.CommandArgs) != 1 || j.CommandArgs[0] != "infinity" || j.Rerunnable == nil || *j.Rerunnable ||
			j.ResourcesRequested.JobResources.WallClockTime != 1200 || j.ResourcesRequested.TaskCount.Min != 2 || j.ResourcesRequested.TaskCount.Max != 2 || j.ResourcesRequested.JobPlacement != 5 || len(j.ResourcesRequested.TasksResources) != 2 {
			t.Errorf("wrong group submission %+v", j)
		}
		for i, task := range j.ResourcesRequested.TasksResources {
			cr := task.CustomResources
			if task.Index != fmt.Sprint(i) || task.Slots != x.expectedSlots || len(cr) != 1 || cr[0].Name != "workload_type" || cr[0].Value != "k8s" {
				t.Errorf("wrong resources for task %d: %+v", i, task)
			}
		}
		if x.truncate.Load() {
			fmt.Fprint(w, `{"data":`)
			return
		}
		fmt.Fprint(w, `{"data":{"createJob":{"node":{"jobId":"88.master","status":{"state":0}}}}}`)
	case "ListJobs":
		x.lists.Add(1)
		edges := ""
		if x.deletes.Load() == 0 {
			edges = `{"node":{"jobId":"88.master","name":"pn-eba579ded3c9495ba4428e2c1dcedf65","owner":"pbsworks@master","remoteCommand":"/bin/sleep","commandArgs":["infinity"]}}`
			if x.duplicate.Load() {
				edges += "," + strings.Replace(edges, "88.master", "89.master", 1)
			}
		}
		fmt.Fprintf(w, `{"data":{"jobs":{"edges":[%s],"pageInfo":{"hasNextPage":false}}}}`, edges)
	case "DeleteJob":
		if string(in.Variables["id"]) != `"88.master"` {
			t.Error("wrong delete job")
		}
		x.deletes.Add(1)
		fmt.Fprint(w, `{"data":{"deleteJob":{"node":{"jobId":"88.master"}}}}`)
	default:
		t.Error("unexpected operation", in.OperationName)
	}
}

func (x *probeTest) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if len(opts) > 0 && (&client.ListOptions{}).ApplyOptions(opts).Namespace != probeNS {
		return errors.New("wrong tenant")
	}
	return x.barrierTest.List(ctx, list)
}

func probeSetup(t testing.TB) *probeTest {
	return probeSetupCPU(t, 1)
}

func probeSetupCPU(t testing.TB, slots int) *probeTest {
	t.Helper()
	x := &probeTest{releaseFixture: newRelease(t), expectedSlots: slots}
	f := x.f
	if slots == 2 {
		f.obj.Object["spec"].(map[string]any)["cpu"] = int64(2)
		f.a.Request.CPUsPerChunk = 2
		for i := range f.a.Placements {
			pin := &f.a.Placements[i]
			pin.NCPUs = 2
			vnode := f.v[pin.VNode]
			vnode.AssignedNCPUs = 2
			f.v[pin.VNode] = vnode
		}
	} else if slots != 1 {
		t.Fatal("unsupported fixture")
	}
	x.cfg = scatterProbe{Namespace: probeNS, AnchorUID: f.p.UID, PeerUID: "d326c773-45d7-493c-abb3-0c269309c310", AllocationUID: "e87a133a-06c2-41fc-97b2-15e7cc609b7c",
		UID: 1001, GID: 1001, Image: x.profile.image, ImageID: x.profile.imageID}
	a, b := x.pod(t, "anchor"), x.pod(t, "peer")
	b.UID = x.cfg.PeerUID
	for _, p := range []*corev1.Pod{a, b} {
		if slots == 2 {
			res := &p.Spec.Containers[0].Resources
			cpu := res.Requests.Cpu().DeepCopy()
			cpu.Set(2)
			res.Requests[corev1.ResourceCPU] = cpu
			res.Limits[corev1.ResourceCPU] = cpu
		}
		p.Namespace = probeNS
		p.Annotations = map[string]string{scatterGroupKey: string(x.cfg.AllocationUID)}
	}
	obj := f.obj
	obj.SetNamespace(probeNS)
	obj.SetUID(x.cfg.AllocationUID)
	obj.Object["spec"].(map[string]any)["members"].([]any)[1].(map[string]any)["uid"] = string(b.UID)
	obj.Object["status"] = map[string]any{"phase": "Pending"}
	x.barrierTest.Client = fake.NewClientBuilder().WithScheme(x.Client.Scheme()).WithStatusSubresource(obj).WithObjects(obj.DeepCopy(), a, b).Build()
	r := f.r
	r.Reader = x
	r.Client = x
	r.Allocation = x
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { x.httpHandler(t, w, req) }))
	t.Cleanup(server.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	c, err := graphql.NewClient(server.URL, "unused", ca, 4*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	scoped := func(token string) func(string) pbs.JobClient {
		return func(user string) pbs.JobClient {
			if user != "pbsworks" {
				t.Fatal("wrong tenant")
			}
			return c.WithTokenSource(func(context.Context) (string, error) { return token, nil })
		}
	}
	r.Jobs = nil
	r.DynamicTenants = &DynamicTenantSource{Client: scoped("lifecycle"), SubmitClient: scoped("enabled"), Ready: func(context.Context, string) error { return nil }}
	return x
}
func (x *probeTest) configure(t testing.TB) {
	t.Helper()
	raw, _ := json.Marshal(x.cfg)
	if err := x.f.r.ConfigureScatterProbe(string(raw)); err != nil {
		t.Fatal(err)
	}
}
func (x *probeTest) step(t testing.TB, name, want string, deny bool) ctrl.Result {
	t.Helper()
	result, err := x.f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: probeNS, Name: name}})
	if deny != (err != nil) {
		t.Fatalf("%s expected %s, refused=%v, err=%v", name, want, deny, err)
	}
	x.f.reload(t)
	st := x.f.obj.Object["status"].(map[string]any)
	if st["phase"] != want {
		t.Fatalf("wanted %s got %v", want, st)
	}
	if x.submits.Load() > 1 || x.deletes.Load() > 1 {
		t.Fatal("duplicate mutation")
	}
	return result
}
func (x *probeTest) rank(t testing.TB, name string) *corev1.Pod {
	t.Helper()
	p := &corev1.Pod{}
	if err := x.Client.Get(t.Context(), client.ObjectKey{Namespace: probeNS, Name: name}, p); err != nil {
		t.Fatal(err)
	}
	return p
}
func (x *probeTest) running(t testing.TB, name string, i int) {
	t.Helper()
	p := x.rank(t, name)
	w := x.f.a.Placements[i].Worker
	if !scatterPlaced(p, w) {
		t.Fatal("wrong staging")
	}
	p.Spec.NodeName = w
	if err := x.Client.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	p.Status = corev1.PodStatus{Phase: corev1.PodRunning, QOSClass: corev1.PodQOSGuaranteed, PodIP: fmt.Sprintf("10.42.0.%d", 10+i),
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: "compute", ImageID: x.profile.imageID, ContainerID: "containerd://" + name, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}}
	if err := x.Client.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
}

func TestP3C6GraphQLController(t *testing.T) {
	x := probeSetup(t)
	x.step(t, "peer", "Pending", false)
	if x.submits.Load() != 0 || x.podLists != 0 {
		t.Fatal("probe was not off")
	}
	x.configure(t)
	x.step(t, "peer", "Submitted", false)
	if x.submits.Load() != 1 || x.lists.Load() != 0 || x.rank(t, "anchor").Annotations[JobIDKey] != "88.master" || x.rank(t, "peer").Annotations[JobIDKey] != "" {
		t.Fatal("submission receipt")
	}
	x.f.a.PBSState = "Q"
	if x.step(t, "anchor", "Submitted", false).RequeueAfter <= 0 || x.nodeLists != 0 {
		t.Fatal("queued reads")
	}
	x.f.a.PBSState = "R"
	x.step(t, "anchor", "Allocated", false)
	x.step(t, "peer", "Staging", false)
	reads := x.pbsReads
	x.running(t, "anchor", 0)
	result := x.step(t, "anchor", "Staging", false)
	if result.RequeueAfter < time.Minute || x.pbsReads != reads {
		t.Fatal("polling for peer")
	}
	x.running(t, "peer", 1)
	x.step(t, "peer", "LaunchClaimed", false)
	if x.deletes.Load() != 0 || x.lists.Load() != 0 {
		t.Fatal("unexpected outbound request")
	}
	x.step(t, "anchor", "Releasing", false)
	x.step(t, "peer", "Releasing", false)
	if x.deletes.Load() != 0 || x.removals != 2 {
		t.Fatal("delete before termination")
	}
	for _, name := range []string{"anchor", "peer"} {
		p := x.rank(t, name)
		p.Status.Phase = corev1.PodSucceeded
		c := &p.Status.ContainerStatuses[0]
		c.Ready = false
		c.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
		if err := x.Client.Status().Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	x.step(t, "peer", "Releasing", false)
	if x.deletes.Load() != 1 {
		t.Fatal("expected one delete")
	}
	x.f.a.PBSState = "F"
	x.step(t, "peer", "Releasing", false)
	x.now = x.now.Add(haConfirmWindow)
	x.step(t, "anchor", "Released", false)
	var pods corev1.PodList
	if err := x.Client.List(t.Context(), &pods); err != nil || len(pods.Items) != 0 || x.lists.Load() != 2 {
		t.Fatal("incomplete cleanup", err)
	}
}

func TestP3C6AmbiguousSubmission(t *testing.T) {
	x := probeSetup(t)
	x.configure(t)
	x.truncate.Store(true)
	x.step(t, "anchor", "Submitting", true)
	x.step(t, "peer", "Submitting", true)
	if x.submits.Load() != 1 || x.lists.Load() != 0 || x.pbsReads != 0 {
		t.Fatal("blind adoption")
	}
	// Simulate an operator provisioning a confirmed ID at process startup.
	x.f.r.probe = nil
	x.cfg.RecoverJobID = "88.master"
	x.configure(t)
	x.duplicate.Store(true)
	x.step(t, "anchor", "Submitting", true)
	x.duplicate.Store(false)
	x.f.a.PBSState = "H"
	x.step(t, "anchor", "Submitting", false)
	x.f.a.PBSState = "R"
	x.step(t, "peer", "Submitted", false)
	x.step(t, "peer", "Allocated", false)
	if x.submits.Load() != 1 || x.lists.Load() != 2 || x.deletes.Load() != 0 {
		t.Fatal("wrong recovery call count")
	}
}

func TestP3C6ProbeConfig(t *testing.T) {
	x := probeSetup(t)
	for name, edit := range map[string]func(*scatterProbe){
		"legacy":     func(v *scatterProbe) { v.Namespace = Namespace },
		"foreign":    func(v *scatterProbe) { v.Namespace = "kube-system" },
		"missing":    func(v *scatterProbe) { v.AllocationUID = "" },
		"duplicate":  func(v *scatterProbe) { v.PeerUID = v.AnchorUID },
		"malformed":  func(v *scatterProbe) { v.AnchorUID = types.UID("broken") },
		"zero":       func(v *scatterProbe) { v.UID = 0 },
		"image":      func(v *scatterProbe) { v.Image = "remote:latest" },
		"digest":     func(v *scatterProbe) { v.ImageID = "sha256:bad" },
		"partial_id": func(v *scatterProbe) { v.RecoverJobID = "88" },
	} {
		t.Run(name, func(t *testing.T) {
			v := x.cfg
			edit(&v)
			raw, _ := json.Marshal(v)
			if x.f.r.ConfigureScatterProbe(string(raw)) == nil {
				t.Fatal("unsafe config")
			}
		})
	}
	raw, _ := json.Marshal(x.cfg)
	for _, bad := range []string{"", "{}", string(raw) + "{}", "null", `{"unsupported":1}`} {
		if x.f.r.ConfigureScatterProbe(bad) == nil {
			t.Fatal("invalid config")
		}
	}
	x.f.r.DynamicTenants.SubmitClient = nil
	if x.f.r.ConfigureScatterProbe(string(raw)) == nil {
		t.Fatal("missing JIT")
	}
}

func TestP3C6NoMutation(t *testing.T) {
	for name, edit := range map[string]func(*probeTest){
		"wrong_allocation": func(x *probeTest) { x.cfg.AllocationUID = "acef5579-f219-453a-b675-cd49ccf05327" },
		"wrong_peer":       func(x *probeTest) { x.cfg.PeerUID = "acef5579-f219-453a-b675-cd49ccf05327" },
		"recovery_only":    func(x *probeTest) { x.cfg.RecoverJobID = "88.master" },
		"unsafe_command": func(x *probeTest) {
			x.change = func(l *corev1.PodList) { l.Items[1].Spec.Containers[0].Command = []string{"false"} }
		},
		"memory": func(x *probeTest) {
			x.change = func(l *corev1.PodList) {
				c := &l.Items[1].Spec.Containers[0]
				mem := c.Resources.Requests.Memory().DeepCopy()
				mem.Set(512 << 20)
				c.Resources.Requests[corev1.ResourceMemory] = mem
				c.Resources.Limits[corev1.ResourceMemory] = mem
			}
		},
		"gate": func(x *probeTest) { x.change = func(l *corev1.PodList) { l.Items[0].Spec.SchedulingGates = nil } },
		"missing_marker": func(x *probeTest) {
			p := x.rank(t, "anchor")
			delete(p.Annotations, scatterGroupKey)
			if err := x.Client.Update(t.Context(), p); err != nil {
				t.Fatal(err)
			}
		},
		"credential": func(x *probeTest) {
			x.f.r.DynamicTenants.Ready = func(context.Context, string) error { return errors.New("draining") }
		},
		"ha": func(x *probeTest) { x.probe.host = "second" },
	} {
		t.Run(name, func(t *testing.T) {
			x := probeSetup(t)
			edit(x)
			x.configure(t)
			x.step(t, "anchor", "Pending", true)
			if x.submits.Load()+x.deletes.Load()+x.lists.Load() != 0 || x.claims+x.patches+x.pbsReads+x.removals != 0 {
				t.Fatal("unsafe action")
			}
		})
	}
}

func TestP3C6Cancellation(t *testing.T) {
	for _, which := range []string{"anchor", "peer"} {
		t.Run(which, func(t *testing.T) {
			x := probeSetup(t)
			x.configure(t)
			x.step(t, "anchor", "Submitted", false)
			if err := x.Client.Delete(t.Context(), x.rank(t, which)); err != nil {
				t.Fatal(err)
			}
			x.step(t, "peer", "Allocated", false)
			x.step(t, "anchor", "Releasing", false)
			if x.removals != 1 || x.deletes.Load() != 0 {
				t.Fatal("expected pending peer cleanup")
			}
			x.step(t, "peer", "Releasing", false)
			if x.deletes.Load() != 1 || x.submits.Load() != 1 {
				t.Fatal("not one shared job")
			}
		})
	}
}
func TestP3C6InterruptedStaging(t *testing.T) {
	x := probeSetup(t)
	x.configure(t)
	x.step(t, "anchor", "Submitted", false)
	x.step(t, "anchor", "Allocated", false)
	x.failAt = x.patches + 2
	x.step(t, "peer", "Staging", true)
	if hasGate(x.rank(t, "anchor")) || !hasGate(x.rank(t, "peer")) {
		t.Fatal("expected partial gate patch")
	}
	x.step(t, "anchor", "Releasing", false)
	x.step(t, "peer", "Releasing", false)
	if x.removals != 2 || x.deletes.Load() != 1 {
		t.Fatal("partial cleanup")
	}
}
func TestP3C6ReceiptRecovery(t *testing.T) {
	x := probeSetup(t)
	x.configure(t)
	// Cause the allocation CAS after the durable anchor write to fail.
	x.f.r.Client = &probeConflict{probeTest: x}
	x.step(t, "anchor", "Submitting", true)
	if x.rank(t, "anchor").Annotations[JobIDKey] != "88.master" {
		t.Fatal("missing receipt")
	}
	x.f.r.Client = x
	x.step(t, "peer", "Submitted", false)
	x.step(t, "anchor", "Allocated", false)
	if x.lists.Load() != 1 || x.submits.Load() != 1 {
		t.Fatal("duplicate submission")
	}
}

type probeConflict struct{ *probeTest }

func (x *probeConflict) Patch(ctx context.Context, o client.Object, p client.Patch, opts ...client.PatchOption) error {
	if err := x.probeTest.Patch(ctx, o, p, opts...); err != nil {
		return err
	}
	obj := x.f.obj.DeepCopy()
	if err := x.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return err
	}
	obj.SetLabels(map[string]string{"new": "version"})
	return x.Client.Update(ctx, obj)
}
func BenchmarkP3C6ProbeMember(b *testing.B) {
	v := &scatterProbe{Namespace: probeNS, AnchorUID: "eba579de-d3c9-495b-a442-8e2c1dcedf65", PeerUID: "d326c773-45d7-493c-abb3-0c269309c310"}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: probeNS, UID: v.PeerUID}}
	b.ReportAllocs()
	for b.Loop() {
		if !v.member(p) {
			b.Fatal("missed probe")
		}
	}
}

func TestP3C6CUnclaimedPair(t *testing.T) {
	x := probeSetup(t)
	r := x.f.r
	ready := r.DynamicTenants.Ready
	r.DynamicTenants.Ready = func(context.Context, string) error {
		t.Fatal("unclaimed Pod requested credentials")
		return nil
	}
	hold := corev1.PodSchedulingGate{Name: scatterPendingGate}
	normal := corev1.PodSchedulingGate{Name: GateName}
	for i, name := range []string{"anchor", "peer"} {
		p := x.rank(t, name)
		p.Annotations, p.Finalizers = nil, nil
		p.Spec.SchedulingGates = []corev1.PodSchedulingGate{normal, hold}
		if i == 1 {
			p.Spec.SchedulingGates = []corev1.PodSchedulingGate{hold, normal}
		}
		if err := x.Client.Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if result := x.step(t, name, "Pending", false); !result.IsZero() {
				t.Fatal("unexpected polling")
			}
		}
	}
	if x.podLists+x.nodeLists+x.pbsReads+x.patches+x.claims+x.removals != 0 ||
		x.submits.Load()+x.lists.Load()+x.deletes.Load() != 0 {
		t.Fatal("unexpected IO while waiting for membership")
	}
	r.DynamicTenants.Ready = ready
	x.configure(t)
	// A pinned UID is not enough. Half a promotion must not submit.
	for _, name := range []string{"anchor", "peer"} {
		x.step(t, name, "Pending", true)
		p := x.rank(t, name)
		p.Annotations = map[string]string{scatterGroupKey: string(x.cfg.AllocationUID)}
		p.Finalizers = []string{Finalizer}
		p.Spec.SchedulingGates = []corev1.PodSchedulingGate{normal}
		if err := x.Client.Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
		if name == "anchor" {
			x.step(t, name, "Pending", true)
		}
	}
	if x.submits.Load() != 0 || x.claims != 0 {
		t.Fatal("partial promotion claimed a job")
	}
	x.step(t, "peer", "Submitted", false)
	if x.submits.Load() != 1 || x.rank(t, "peer").Annotations[JobIDKey] != "" {
		t.Fatal("expected one group submission")
	}
}

func TestP3C6COrdinaryPod(t *testing.T) {
	x := probeSetup(t)
	p := x.rank(t, "anchor")
	p.Annotations, p.Finalizers = nil, nil
	p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
	if err := x.Client.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	calls := 0
	x.f.r.DynamicTenants.Ready = func(context.Context, string) error {
		calls++
		return errors.New("ordinary tenant not ready")
	}
	if got := x.step(t, "anchor", "Pending", false); got.RequeueAfter != 30*time.Second || calls != 1 {
		t.Fatalf("ordinary Pod path changed: %+v, readiness calls %d", got, calls)
	}
}

func BenchmarkP3C6CCheck(b *testing.B) {
	for _, name := range []string{"ordinary", "pending"} {
		p := &corev1.Pod{}
		p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: GateName}}
		expected := name == "pending"
		if expected {
			p.Spec.SchedulingGates = append(p.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: scatterPendingGate})
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if scatterPendingPod(p) != expected {
					b.Fatal("wrong hold decision")
				}
			}
		})
	}
}
