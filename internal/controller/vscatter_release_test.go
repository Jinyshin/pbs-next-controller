package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type releaseFixture struct {
	*barrierTest
	pbs.JobClient
	now                        time.Time
	deletes, lists, removals   int
	listed                     []pbs.Job
	delErr, listErr, errorRead error
	afterRead                  func()
}

func newRelease(t testing.TB) *releaseFixture {
	b := barrierSetup(t)
	x := &releaseFixture{barrierTest: b, now: b.f.r.HA.now()}
	b.f.r.HA.now = func() time.Time { return x.now }
	b.f.r.Jobs = x
	b.f.r.Reader = x
	b.f.r.Client = x
	b.f.r.Allocation = x
	return x
}
func (x *releaseFixture) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if len(opts) > 0 {
		o := (&client.ListOptions{}).ApplyOptions(opts)
		if _, ok := list.(*corev1.PodList); !ok || o.Namespace != Namespace || o.LabelSelector != nil || o.FieldSelector != nil {
			return fmt.Errorf("wrong list scope")
		}
	}
	return x.barrierTest.List(ctx, list)
}
func (x *releaseFixture) GetVScatterAllocation(ctx context.Context, req pbs.VScatterRequest) (pbs.VScatterAllocation, error) {
	a, err := x.barrierTest.GetVScatterAllocation(ctx, req)
	if x.afterRead != nil {
		x.afterRead()
	}
	if x.errorRead != nil {
		return pbs.VScatterAllocation{}, x.errorRead
	}
	return a, err
}
func (x *releaseFixture) Delete(ctx context.Context, o client.Object, opts ...client.DeleteOption) error {
	d := (&client.DeleteOptions{}).ApplyOptions(opts)
	p := d.Preconditions
	if p == nil || p.ResourceVersion == nil || *p.ResourceVersion != o.GetResourceVersion() || p.UID == nil || *p.UID != o.GetUID() || d.GracePeriodSeconds != nil {
		return errors.New("unprotected Pod DELETE")
	}
	x.removals++
	return x.Client.Delete(ctx, o, opts...)
}
func (x *releaseFixture) DeleteJob(ctx context.Context, id pbs.JobID) (pbs.DeleteResult, error) {
	x.deletes++
	if id != "88.master" {
		panic("wrong job")
	}
	o := x.f.obj.DeepCopy()
	if err := x.Client.Get(ctx, client.ObjectKeyFromObject(o), o); err != nil {
		panic(err)
	}
	st := o.Object["status"].(map[string]any)
	if st["phase"] != "Releasing" || st["deleteClaimed"] != true {
		panic("missing durable claim")
	}
	return pbs.DeleteRequested, x.delErr
}
func (x *releaseFixture) ListJobs(context.Context) ([]pbs.Job, error) {
	x.lists++
	return x.listed, x.listErr
}
func (x *releaseFixture) pass(t testing.TB, cancel bool) ctrl.Result {
	t.Helper()
	res, err := x.f.r.releaseScatter(t.Context(), x.f.obj, cancel)
	if err != nil {
		t.Fatal(err)
	}
	x.f.reload(t)
	return res
}
func (x *releaseFixture) reject(t testing.TB, cancel bool) {
	t.Helper()
	if _, err := x.f.r.releaseScatter(t.Context(), x.f.obj, cancel); err == nil {
		t.Fatal("expected refusal")
	}
	x.f.reload(t)
}
func (x *releaseFixture) check(t testing.TB, phase string, launch, del bool) {
	t.Helper()
	x.f.reload(t)
	st := x.f.obj.Object["status"].(map[string]any)
	if st["phase"] != phase || (st["launchClaimed"] == true) != launch || (st["deleteClaimed"] == true) != del || st["jobID"] != "88.master" || st["sessionID"] != int64(123) || len(st["placements"].([]any)) != 2 {
		t.Fatal(st)
	}
}
func (x *releaseFixture) absent(t testing.TB) {
	t.Helper()
	for _, name := range []string{"anchor", "peer"} {
		if err := x.Client.Get(t.Context(), client.ObjectKey{Namespace: Namespace, Name: name}, &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatal(name, err)
		}
	}
}
func (x *releaseFixture) terminate(t testing.TB, name string) {
	t.Helper()
	p := x.pod(t, name)
	p.Status.Phase = corev1.PodSucceeded
	c := &p.Status.ContainerStatuses[0]
	c.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
	c.Ready = false
	if err := x.Client.Status().Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
}

func TestP3C5PartialStage(t *testing.T) {
	for _, rank := range []int{1, 2} {
		t.Run(fmt.Sprint(rank), func(t *testing.T) {
			x := newRelease(t)
			x.failAt = rank
			x.deny(t)
			x.phase(t, "Staging")
			x.failAt = 0
			reads := x.pbsReads
			x.pass(t, false)
			x.check(t, "Releasing", false, false)
			if x.removals != 2 || x.pbsReads != reads || x.deletes != 0 {
				t.Fatal("early PBS access")
			}
			x.deny(t)
			x.pass(t, false)
			x.check(t, "Releasing", false, true)
			if x.deletes != 1 || x.pbsReads != reads+1 || x.removals != 2 {
				t.Fatal("expected one group read/delete")
			}
			x.f.a.PBSState = "E"
			x.pass(t, false)
			x.f.a.PBSState = "F"
			if x.pass(t, false).RequeueAfter != haConfirmWindow {
				t.Fatal("expected confirmation")
			}
			x.now = x.now.Add(haConfirmWindow - time.Second)
			x.pass(t, false)
			x.check(t, "Releasing", false, true)
			x.now = x.now.Add(time.Second)
			x.pass(t, false)
			x.check(t, "Released", false, true)
			x.absent(t)
			reads = x.pbsReads
			x.pass(t, false)
			if x.pbsReads != reads || x.deletes != 1 || x.removals != 2 {
				t.Fatal("replay")
			}
		})
	}
}

func TestP3C5Idle(t *testing.T) {
	x := newRelease(t)
	x.pass(t, false)
	if x.pbsReads+x.claims+x.removals != 0 {
		t.Fatal("idle work")
	}
	if x.podLists != 1 || x.nodeLists != 0 {
		t.Fatal("unexpected idle reads")
	}
}
func TestP3C5Launched(t *testing.T) {
	x := newRelease(t)
	x.stage(t)
	x.ready(t, 0)
	x.ready(t, 1)
	x.pass(t, false)
	if l, err := x.advance(t); err != nil || l == nil {
		t.Fatal(l, err)
	}
	x.phase(t, "LaunchClaimed")
	x.pass(t, false)
	reads := x.pbsReads
	x.terminate(t, "peer")
	x.pass(t, false)
	x.check(t, "LaunchClaimed", true, false)
	if x.removals != 0 {
		t.Fatal("successful rank cancelled its peer")
	}
	x.pass(t, true)
	x.check(t, "Releasing", true, false)
	x.pass(t, false)
	if x.deletes != 0 || x.pbsReads != reads {
		t.Fatal("released with live anchor")
	}
	x.terminate(t, "anchor")
	x.delErr = context.DeadlineExceeded
	x.reject(t, false)
	x.check(t, "Releasing", true, true)
	x.reject(t, true)
	if x.deletes != 1 {
		t.Fatal("ambiguous delete replayed")
	}
	x.f.a.PBSState = "F"
	x.pass(t, false)
	x.now = x.now.Add(haConfirmWindow)
	x.failAt = x.patches + 2
	x.reject(t, false)
	x.check(t, "Released", true, true)
	reads = x.pbsReads
	x.pass(t, false)
	x.absent(t)
	if x.pbsReads != reads || x.deletes != 1 || x.removals != 2 {
		t.Fatal("side effect replayed after finalizer conflict")
	}
}

func TestP3C5LostReply(t *testing.T) {
	for _, at := range []string{"intent", "delete", "release"} {
		t.Run(at, func(t *testing.T) {
			x := newRelease(t)
			if at == "intent" {
				x.lostReply = true
				x.reject(t, true)
				if x.removals != 0 {
					t.Fatal("acted without confirmation")
				}
				x.lostReply = false
			}
			x.pass(t, true)
			if at == "delete" {
				x.lostReply = true
				x.reject(t, false)
				x.lostReply = false
				x.reject(t, false)
				if x.deletes != 0 {
					t.Fatal("delete after lost claim")
				}
			}
			x.f.a.PBSState = "F"
			x.pass(t, false)
			x.now = x.now.Add(haConfirmWindow)
			if at == "release" {
				x.lostReply = true
				x.reject(t, false)
				x.lostReply = false
				if x.patches != 0 {
					t.Fatal("unconfirmed finalization")
				}
			}
			x.pass(t, false)
			x.check(t, "Released", false, at == "delete")
			x.absent(t)
			if x.deletes != 0 || x.removals != 2 {
				t.Fatal("unexpected deletion")
			}
		})
	}
}

func TestP3C5RejectBeforeDelete(t *testing.T) {
	for name, change := range map[string]func(*releaseFixture){
		"missing":    func(x *releaseFixture) { x.change = func(l *corev1.PodList) { l.Items = l.Items[:1] } },
		"replaced":   func(x *releaseFixture) { x.change = func(l *corev1.PodList) { l.Items[1].UID = "other" } },
		"incomplete": func(x *releaseFixture) { x.change = func(l *corev1.PodList) { l.Continue = "page" } },
		"foreign": func(x *releaseFixture) {
			x.change = func(l *corev1.PodList) { delete(l.Items[0].Annotations, scatterGroupKey) }
		},
		"extra": func(x *releaseFixture) {
			x.change = func(l *corev1.PodList) { p := l.Items[0]; p.Name = "other"; l.Items = append(l.Items, p) }
		},
		"job": func(x *releaseFixture) {
			x.change = func(l *corev1.PodList) { l.Items[1].Annotations[JobIDKey] = "99.master" }
		},
		"finalizer": func(x *releaseFixture) { x.change = func(l *corev1.PodList) { l.Items[1].Finalizers = nil } },
		"worker":    func(x *releaseFixture) { x.change = func(l *corev1.PodList) { l.Items[0].Spec.NodeName = "worker03" } },
		"ha":        func(x *releaseFixture) { x.probe.host = "second" },
		"stale":     func(x *releaseFixture) { x.f.obj.SetResourceVersion("old") },
		"group_uid": func(x *releaseFixture) { x.f.obj.SetUID("other") },
	} {
		t.Run(name, func(t *testing.T) {
			x := newRelease(t)
			change(x)
			x.reject(t, true)
			if x.claims+x.removals+x.deletes+x.patches != 0 {
				t.Fatal("unexpected mutation")
			}
		})
	}
}
func TestP3C5Retain(t *testing.T) {
	for name, change := range map[string]func(*releaseFixture){
		"session":     func(x *releaseFixture) { x.f.a.SessionID++ },
		"order":       func(x *releaseFixture) { p := x.f.a.Placements; p[0], p[1] = p[1], p[0] },
		"cpu":         func(x *releaseFixture) { x.f.a.Placements[0].NCPUs++ },
		"missing_job": func(x *releaseFixture) { x.errorRead = pbs.ErrNotFound },
		"sparse":      func(x *releaseFixture) { x.f.a.PBSState = "F"; x.f.a.SessionID = 0; x.f.a.Placements = nil },
		"ha":          func(x *releaseFixture) { x.afterRead = func() { x.probe.host = "second" } },
		"node":        func(x *releaseFixture) { x.f.n["worker02"].UID = "changed" },
		"not_ready":   func(x *releaseFixture) { x.f.n["worker01"].Status.Conditions = nil },
		"bind": func(x *releaseFixture) {
			x.afterRead = func() { x.change = func(l *corev1.PodList) { l.Items[1].Spec.NodeName = "worker01" } }
		},
		"drift": func(x *releaseFixture) {
			x.afterRead = func() { x.change = func(l *corev1.PodList) { l.Items[0].ResourceVersion = "other" } }
		},
		"duplicate": func(x *releaseFixture) {
			x.f.a.PBSState = "F"
			x.listed = []pbs.Job{{ID: "91.master", Name: x.f.a.Request.Name}}
		},
		"still_visible": func(x *releaseFixture) { x.f.a.PBSState = "F"; x.listed = []pbs.Job{{ID: "88.master"}} },
		"list_error":    func(x *releaseFixture) { x.f.a.PBSState = "F"; x.listErr = context.DeadlineExceeded },
	} {
		t.Run(name, func(t *testing.T) {
			x := newRelease(t)
			x.pass(t, true)
			change(x)
			x.reject(t, false)
			x.check(t, "Releasing", false, false)
			if x.deletes+x.patches != 0 {
				t.Fatal("unsafe release")
			}
		})
	}
}
func TestP3C5ResetConfirmation(t *testing.T) {
	x := newRelease(t)
	x.pass(t, true)
	x.f.a.PBSState = "F"
	x.pass(t, false)
	x.now = x.now.Add(haConfirmWindow)
	x.listErr = context.DeadlineExceeded
	x.reject(t, false)
	x.listErr = nil
	x.pass(t, false)
	x.check(t, "Releasing", false, false)
	x.now = x.now.Add(haConfirmWindow)
	x.pass(t, false)
	x.absent(t)
}

func BenchmarkP3C5MatchPinnedPair(b *testing.B) {
	x := newRelease(b)
	s, err := x.f.r.pinnedRelease(x.f.obj)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if !s.matches(x.f.a) {
			b.Fatal("mismatch")
		}
	}
}

func TestP3C5Takeover(t *testing.T) {
	x := newRelease(t)
	x.pass(t, true)
	x.pass(t, false)
	x.check(t, "Releasing", false, true)
	x.f.a.PBSState = "F"
	x.pass(t, false)
	// New leader reuses only API/PBS data. No in-memory observation survives.
	leader := NewHAReadiness(x.probe)
	leader.now = func() time.Time { return x.now }
	x.f.r.HA = leader
	x.reject(t, false)
	x.now = x.now.Add(haStableWindow)
	x.f.a.PBSState = "R"
	x.reject(t, false)
	x.f.a.PBSState = "F"
	x.pass(t, false)
	x.check(t, "Releasing", false, true)
	x.now = x.now.Add(haConfirmWindow)
	x.pass(t, false)
	x.check(t, "Released", false, true)
	x.absent(t)
	if x.deletes != 1 || x.removals != 2 {
		t.Fatal("leader replayed a mutation")
	}
}

func TestP3C5PartialPodDeletion(t *testing.T) {
	x := newRelease(t)
	x.afterList = func() {
		x.afterList = nil
		p := x.pod(t, "peer")
		p.Labels["changed"] = "true"
		if err := x.Client.Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	x.reject(t, true)
	x.check(t, "Releasing", false, false)
	if x.pod(t, "anchor").DeletionTimestamp == nil || x.pod(t, "peer").DeletionTimestamp != nil {
		t.Fatal("expected only first rank deleting")
	}
	x.pass(t, false)
	if x.removals != 3 || x.deletes != 0 {
		t.Fatal("unexpected retry of already deleting rank")
	}
	x.pass(t, false)
	if x.removals != 3 || x.deletes != 1 {
		t.Fatal("missing one group delete")
	}
}

func TestP3C5KeepOtherFinalizer(t *testing.T) {
	x := newRelease(t)
	p := x.pod(t, "peer")
	p.Finalizers = append(p.Finalizers, "example.org/other")
	if err := x.Client.Update(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	x.pass(t, true)
	x.f.a.PBSState = "F"
	x.pass(t, false)
	x.now = x.now.Add(haConfirmWindow)
	x.pass(t, false)
	x.pass(t, false)
	p = x.pod(t, "peer")
	if p.DeletionTimestamp == nil || len(p.Finalizers) != 1 || p.Finalizers[0] != "example.org/other" {
		t.Fatal("unrelated finalizer changed")
	}
}
