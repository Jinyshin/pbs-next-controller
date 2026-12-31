package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type barrierTest struct {
	client.Client
	pbs.AllocationReader
	f                                                          *scatterFixture
	profile                                                    scatterProfile
	probe                                                      *fakeHAProbe
	pbsReads, vnodeReads, nodeLists, podLists, patches, claims int
	change                                                     func(*corev1.PodList)
	afterList                                                  func()
	failAt                                                     int
	lostReply                                                  bool
}

func (b *barrierTest) GetVScatterAllocation(_ context.Context, req pbs.VScatterRequest) (pbs.VScatterAllocation, error) {
	b.pbsReads++
	if req != b.f.a.Request {
		return pbs.VScatterAllocation{}, fmt.Errorf("unexpected job request")
	}
	return b.f.a, nil
}
func (b *barrierTest) ListNodes(context.Context) ([]pbs.VNode, error) {
	b.vnodeReads++
	return []pbs.VNode{b.f.v["k8s-worker01"], b.f.v["k8s-worker02"]}, nil
}
func (b *barrierTest) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if len(opts) != 0 {
		return fmt.Errorf("filtered group snapshot")
	}
	switch x := list.(type) {
	case *corev1.NodeList:
		b.nodeLists++
		x.Items = []corev1.Node{*b.f.n["worker01"], *b.f.n["worker02"]}
	case *corev1.PodList:
		b.podLists++
		if err := b.Client.List(ctx, x); err != nil {
			return err
		}
		if b.change != nil {
			b.change(x)
		}
		if b.afterList != nil {
			b.afterList()
		}
	default:
		return fmt.Errorf("unexpected list")
	}
	return nil
}
func (b *barrierTest) Patch(ctx context.Context, p client.Object, patch client.Patch, opts ...client.PatchOption) error {
	b.patches++
	if b.failAt == b.patches {
		current := &corev1.Pod{}
		if err := b.Client.Get(ctx, client.ObjectKeyFromObject(p), current); err != nil {
			return err
		}
		current.Labels["drift"] = "yes"
		if err := b.Client.Update(ctx, current); err != nil {
			return err
		}
	}
	return b.Client.Patch(ctx, p, patch, opts...)
}

type barrierStatus struct {
	client.SubResourceWriter
	b *barrierTest
}

func (b *barrierTest) Status() client.SubResourceWriter { return barrierStatus{b.Client.Status(), b} }
func (w barrierStatus) Patch(ctx context.Context, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
	w.b.claims++
	if err := w.SubResourceWriter.Patch(ctx, o, p, opts...); err != nil {
		return err
	}
	if w.b.lostReply {
		return context.DeadlineExceeded
	}
	return nil
}
func barrierSetup(t testing.TB) *barrierTest {
	t.Helper()
	f, s := scatterSetup(t, true)
	b := &barrierTest{f: f, probe: &fakeHAProbe{host: "master"}, profile: scatterProfile{"localhost/mpi:probe", "sha256:" + strings.Repeat("1", 64), 1001, 1001}}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	scheme.AddKnownTypeWithName(allocationGVK, f.obj)
	strict := corev1.SupplementalGroupsPolicyStrict
	yes, no := true, false
	for i := range s.pods.Items {
		p := &s.pods.Items[i]
		p.Spec.AutomountServiceAccountToken = &no
		p.Spec.SecurityContext = &corev1.PodSecurityContext{RunAsUser: &b.profile.uid, RunAsGroup: &b.profile.gid, RunAsNonRoot: &yes,
			SupplementalGroupsPolicy: &strict, SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}}
		c := &p.Spec.Containers[0]
		c.Name = "compute"
		c.Image = b.profile.image
		c.ImagePullPolicy = corev1.PullNever
		c.Command = []string{"/usr/bin/sleep", "600"}
		c.Resources.Requests[corev1.ResourceMemory] = resource.MustParse("256Mi")
		c.Resources.Limits[corev1.ResourceMemory] = resource.MustParse("256Mi")
		c.SecurityContext = &corev1.SecurityContext{AllowPrivilegeEscalation: &no, Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}}
	}
	b.Client = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(f.obj).WithObjects(f.obj.DeepCopy(), &s.pods.Items[0], &s.pods.Items[1]).Build()
	f.r.Reader = b
	f.r.Client = b
	f.r.Allocation = b
	f.r.SyncLock = &sync.Mutex{}
	h := NewHAReadiness(b.probe)
	f.r.HA = h
	now := time.Now()
	h.now = func() time.Time { return now }
	if _, err := h.Check(t.Context()); !errors.Is(err, errHAUncertain) {
		t.Fatal(err)
	}
	now = now.Add(haStableWindow)
	f.reload(t)
	return b
}
func (b *barrierTest) advance(t testing.TB) (*scatterLaunch, error) {
	return b.f.r.advanceScatter(t.Context(), b.f.obj, b.profile)
}
func (b *barrierTest) phase(t testing.TB, want string) {
	t.Helper()
	b.f.reload(t)
	st := b.f.obj.Object["status"].(map[string]any)
	if st["phase"] != want || st["jobID"] != "88.master" || st["sessionID"] != int64(123) || len(st["placements"].([]any)) != 2 ||
		(want == "LaunchClaimed") != (st["launchClaimed"] == true) {
		t.Fatal(st)
	}
}
func (b *barrierTest) stage(t testing.TB) {
	t.Helper()
	if l, err := b.advance(t); err != nil || l != nil {
		t.Fatalf("stage: %v %v", l, err)
	}
	b.phase(t, "Staging")
	if b.patches != 2 || b.claims != 1 || b.pbsReads != 1 || b.vnodeReads != 1 || b.nodeLists != 1 || b.podLists != 2 {
		t.Fatal("wrong group call count")
	}
}
func (b *barrierTest) pod(t testing.TB, name string) *corev1.Pod {
	t.Helper()
	p := &corev1.Pod{}
	if err := b.Client.Get(t.Context(), client.ObjectKey{Namespace: Namespace, Name: name}, p); err != nil {
		t.Fatal(err)
	}
	return p
}
func (b *barrierTest) ready(t testing.TB, i int) {
	t.Helper()
	p := b.pod(t, []string{"anchor", "peer"}[i])
	worker := b.f.a.Placements[i].Worker
	if !scatterPlaced(p, worker) || !b.profile.waitingPod(p) {
		t.Fatal("not staged", p.Name)
	}
	p.Spec.NodeName = worker
	if err := b.Client.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	p.Status = corev1.PodStatus{Phase: corev1.PodRunning, QOSClass: corev1.PodQOSGuaranteed, PodIP: fmt.Sprintf("10.42.0.%d", 10+i),
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: "compute", ImageID: b.profile.imageID, ContainerID: "containerd://" + p.Name, Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}}}}
	if err := b.Client.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
}
func (b *barrierTest) deny(t testing.TB) {
	t.Helper()
	if l, err := b.advance(t); err == nil || l != nil {
		t.Fatalf("unexpected approval %v %v", l, err)
	}
}

func TestP3C4BBarrier(t *testing.T) {
	b := barrierSetup(t)
	b.stage(t)
	b.ready(t, 1)
	if l, err := b.advance(t); l != nil || !errors.Is(err, errScatterWaiting) {
		t.Fatal(l, err)
	}
	b.phase(t, "Staging")
	if b.patches != 2 || b.claims != 1 || b.pbsReads != 1 || b.vnodeReads != 1 || b.nodeLists != 1 || b.podLists != 3 {
		t.Fatal("wrote before ready")
	}
	b.ready(t, 0)
	stale := b.f.obj.DeepCopy()
	l, err := b.advance(t)
	if err != nil || l == nil || l.job != "88.master" || l.session != 123 || l.allocation != b.f.obj.GetUID() ||
		len(l.ranks) != 2 || l.ranks[0].worker != "worker02" || l.ranks[1].worker != "worker01" ||
		l.ranks[0].name != "anchor" || l.ranks[1].ip.String() != "10.42.0.11" {
		t.Fatal(l, err)
	}
	if b.claims != 2 || b.patches != 2 || b.pbsReads != 2 || b.podLists != 5 {
		t.Fatal("extra calls")
	}
	b.f.obj = stale
	b.deny(t)
	b.phase(t, "LaunchClaimed")
	reads := b.pbsReads
	b.deny(t)
	if b.pbsReads != reads || b.patches != 2 {
		t.Fatal("replayed consumed claim")
	}
}

func TestP3C4BPartialStage(t *testing.T) {
	for _, fail := range []int{1, 2} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			b := barrierSetup(t)
			b.failAt = fail
			b.deny(t)
			b.phase(t, "Staging")
			if !hasGate(b.pod(t, "peer")) || hasGate(b.pod(t, "anchor")) != (fail == 1) {
				t.Fatal("unexpected partial patch")
			}
			if fail == 2 {
				b.ready(t, 0)
			}
			b.deny(t)
			if b.patches != fail || b.claims != 1 {
				t.Fatal("replayed gate")
			}
		})
	}
}

func TestP3C4BLostClaim(t *testing.T) {
	for _, which := range []string{"stage", "launch"} {
		t.Run(which, func(t *testing.T) {
			b := barrierSetup(t)
			if which == "launch" {
				b.stage(t)
				b.ready(t, 0)
				b.ready(t, 1)
			}
			before := b.patches
			b.lostReply = true
			b.deny(t)
			b.lostReply = false
			if which == "stage" {
				b.phase(t, "Staging")
			} else {
				b.phase(t, "LaunchClaimed")
			}
			b.deny(t)
			if b.patches != before {
				t.Fatal("replay after lost response")
			}
		})
	}
}

func TestP3C4BFailClosed(t *testing.T) {
	for _, which := range []string{"command", "image", "env", "uid", "hook", "privilege", "token", "drift", "ready", "restart", "qos", "duplicate_ip", "duplicate_id", "wrong_worker", "replaced_node", "cordon", "session", "pbs_end", "cpu", "image_id", "ha_change", "deleted", "container_changed"} {
		t.Run(which, func(t *testing.T) {
			b := barrierSetup(t)
			pre := beforeStagingCase(which)
			if !pre {
				b.stage(t)
				b.ready(t, 0)
				b.ready(t, 1)
			}
			b.change = func(ps *corev1.PodList) {
				p, q := &ps.Items[0], &ps.Items[1]
				c := &p.Spec.Containers[0]
				switch which {
				case "command":
					c.Command = []string{"/usr/bin/mpiexec"}
				case "image":
					c.Image = "other"
				case "env":
					c.Env = []corev1.EnvVar{{Name: "TEST", Value: "x"}}
				case "uid":
					*p.Spec.SecurityContext.RunAsUser = 2001
				case "hook":
					c.Lifecycle = &corev1.Lifecycle{}
				case "privilege":
					*c.SecurityContext.AllowPrivilegeEscalation = true
				case "token":
					*p.Spec.AutomountServiceAccountToken = true
				case "drift":
					if b.podLists%2 == 0 {
						p.ResourceVersion = "new"
					}
				case "ready":
					p.Status.Conditions = nil
				case "restart":
					p.Status.ContainerStatuses[0].RestartCount = 1
				case "qos":
					p.Status.QOSClass = corev1.PodQOSBurstable
				case "duplicate_ip":
					p.Status.PodIP = q.Status.PodIP
				case "duplicate_id":
					p.Status.ContainerStatuses[0].ContainerID = q.Status.ContainerStatuses[0].ContainerID
				case "wrong_worker":
					p.Spec.NodeName = q.Spec.NodeName
				case "cpu":
					ps.Items = append(ps.Items, *syncPod("other", "worker01", "7001m"))
				case "image_id":
					p.Status.ContainerStatuses[0].ImageID = "wrong"
				case "deleted":
					now := metav1.Now()
					p.DeletionTimestamp = &now
				case "container_changed":
					if b.podLists%2 == 0 {
						p.Status.ContainerStatuses[0].ContainerID = "different"
					}
				}
			}
			switch which {
			case "replaced_node":
				b.f.n["worker01"].UID = "replacement"
			case "cordon":
				b.f.n["worker01"].Spec.Unschedulable = true
			case "session":
				b.f.a.SessionID++
			case "pbs_end":
				b.f.a.PBSState = "F"
			case "ha_change":
				b.afterList = func() {
					if b.podLists == 4 {
						b.probe.host = "second"
					}
				}
			}
			before, claims := b.patches, b.claims
			b.deny(t)
			if b.patches != before || b.claims != claims {
				t.Fatal("unexpected change")
			}
		})
	}
}
func beforeStagingCase(which string) bool {
	switch which {
	case "command", "image", "env", "uid", "hook", "privilege", "token", "drift":
		return true
	}
	return false
}

func TestP3C4BNoSingleDispatch(t *testing.T) {
	b := barrierSetup(t)
	for _, name := range []string{"peer", "anchor"} {
		p := b.pod(t, name)
		key := client.ObjectKeyFromObject(p)
		result, err := b.f.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		if err != nil || !result.IsZero() || b.patches != 0 || b.claims != 0 || b.pbsReads != 0 {
			t.Fatal(result, err)
		}
	}
}

func BenchmarkP3C4BWaitCheck(b *testing.B) {
	h := barrierSetup(b)
	p := h.pod(b, "peer")
	b.ReportAllocs()
	for b.Loop() {
		if !h.profile.waitingPod(p) {
			b.Fatal("profile")
		}
	}
}

// Isolate two observations of two running ranks and endpoint uniqueness.
// Excludes LIST, PBS, CPU projection and all writes.
func BenchmarkP3C4BReadyPair(b *testing.B) {
	h := barrierSetup(b)
	h.stage(b)
	h.ready(b, 0)
	h.ready(b, 1)
	pods := []*corev1.Pod{h.pod(b, "anchor"), h.pod(b, "peer")}
	targets := make([]scatterTarget, 2)
	for i, p := range pods {
		targets[i] = scatterTarget{name: p.Name, uid: p.UID, worker: p.Spec.NodeName, version: p.ResourceVersion, nodeUID: h.f.n[p.Spec.NodeName].UID}
	}
	b.ReportAllocs()
	for b.Loop() {
		check := scatterBarrier{profile: h.profile, staged: true, ranks: make([]scatterRank, 2)}
		for range 2 {
			for i, p := range pods {
				if err := check.observe(i, targets[i], p); err != nil {
					b.Fatal(err)
				}
			}
		}
		if !check.uniqueRanks() {
			b.Fatal("duplicate endpoint")
		}
	}
}
