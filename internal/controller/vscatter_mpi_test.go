package controller

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
)

const e1Tag = "localhost/pbs-next-mpi:p3a2-c4af7f588d46"
const e1ID = "sha256:933c6411014c2ac7487114e816509bb6f8357129a3ff5fba9bb604d10fa81361"

func mpiFixture(t testing.TB) *probeTest {
	t.Helper()
	x := probeSetup(t)
	x.cfg.AutoMPI = true
	x.cfg.Image = e1Tag
	x.cfg.ImageID = e1ID
	x.profile.image = e1Tag
	x.profile.imageID = e1ID
	for _, name := range []string{"anchor", "peer"} {
		p := x.rank(t, name)
		p.Spec.Containers[0].Image = e1Tag
		if err := x.Client.Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	x.configure(t)
	x.step(t, "peer", "Submitted", false)
	x.step(t, "anchor", "Allocated", false)
	x.step(t, "peer", "Staging", false)
	x.running(t, "anchor", 0)
	x.running(t, "peer", 1)
	return x
}

func TestP3E1Reject(t *testing.T) {
	for _, k := range []string{"recovery", "uid", "digest", "tag"} {
		t.Run(k, func(t *testing.T) {
			x := probeSetup(t)
			x.cfg.AutoMPI = true
			x.cfg.Image = e1Tag
			x.cfg.ImageID = e1ID
			switch k {
			case "recovery":
				x.cfg.RecoverJobID = "88.master"
			case "uid":
				x.cfg.UID++
			case "digest":
				x.cfg.ImageID = x.profile.imageID
			case "tag":
				x.cfg.Image = x.profile.image
			}
			raw, _ := json.Marshal(x.cfg)
			if x.f.r.ConfigureScatterProbe(string(raw)) == nil || x.f.r.MPIEnabled() {
				t.Fatal("unsafe activation")
			}
		})
	}
}

type mpiQueue struct {
	workqueue.TypedRateLimitingInterface[ctrl.Request]
	wake chan ctrl.Request
}

func (q *mpiQueue) Add(r ctrl.Request) { q.wake <- r }

func TestP3E1Dispatch(t *testing.T) {
	for _, scenario := range []string{"ok", "rank73", "lost_claim", "takeover", "cancel", "drift", "deadline", "lost_result", "leader_cancel", "wrong_version"} {
		t.Run(scenario, func(t *testing.T) {
			x := mpiFixture(t)
			r := x.f.r
			d := r.probe.mpi
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			events := &mpiQueue{wake: make(chan ctrl.Request, 1)}
			if d.Start(ctx, events) != nil || d.Start(ctx, events) == nil {
				t.Fatal("event source startup")
			}
			started := make(chan mpiRequest, 1)
			resume := make(chan struct{})
			ended := make(chan struct{})
			d.send = func(task context.Context, q mpiRequest) string {
				defer close(ended)
				started <- q
				select {
				case <-task.Done():
					return mpiUnknown
				case <-resume:
				}
				if scenario == "rank73" {
					return mpiRank73
				}
				if scenario == "lost_result" {
					return "unverified"
				}
				return mpiOK
			}
			x.lostReply = scenario == "lost_claim"
			x.step(t, "peer", "LaunchClaimed", x.lostReply)
			x.lostReply = false
			if scenario == "lost_claim" {
				if d.active != nil || len(started) != 0 {
					t.Fatal("ambiguous launch dispatched")
				}
			} else {
				if d.active == nil || d.offer(d.active.launch) {
					t.Fatal("missing or replayable dispatch")
				}
				select {
				case q := <-started:
					if q.Allocation != string(x.cfg.AllocationUID) || q.ClaimRV != x.f.obj.GetResourceVersion() || q.Job != "88.master" || q.Session <= 0 || q.Pair[0].UID != string(x.cfg.AnchorUID) || q.Pair[1].UID != string(x.cfg.PeerUID) || q.Pair[0].IP == q.Pair[1].IP || q.Pair[1].RV == "" || q.Pair[0].Container != "containerd://anchor" {
						t.Fatalf("wrong evidence %+v", q)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("no launch")
				}
				reads, pins := x.pbsReads, x.claims
				for _, name := range []string{"peer", "anchor"} {
					if got := x.step(t, name, "LaunchClaimed", false); got.RequeueAfter <= 0 || got.RequeueAfter > mpiBudget || x.pbsReads != reads || x.claims != pins || x.removals != 0 {
						t.Fatal("unexpected hold work")
					}
				}
				p := x.rank(t, "peer")
				switch scenario {
				case "takeover":
					cancel()
					r.probe = nil
					x.configure(t)
					if r.probe.mpi.active != nil {
						t.Fatal("replayed after takeover")
					}
				case "cancel":
					if err := x.Client.Delete(t.Context(), p); err != nil {
						t.Fatal(err)
					}
				case "drift":
					p.Labels["drift"] = "true"
					if err := x.Client.Update(t.Context(), p); err != nil {
						t.Fatal(err)
					}
				case "deadline":
					d.active.deadline = time.Now().Add(-time.Second)
				case "wrong_version":
					bad := x.f.obj.DeepCopy()
					bad.SetResourceVersion("stale")
					if d.wait(time.Now(), bad, p) != 0 {
						t.Fatal("stale group")
					}
				case "leader_cancel":
					cancel()
				default:
					close(resume)
				}
				if scenario == "drift" || scenario == "deadline" || scenario == "cancel" {
					x.step(t, "peer", "Releasing", false)
				}
				select {
				case <-ended:
				case <-time.After(3 * time.Second):
					t.Fatal("dispatch did not stop")
				}
				if ctx.Err() == nil {
					select {
					case req := <-events.wake:
						if req.Name != "anchor" || req.Namespace != probeNS {
							t.Fatal("wrong event")
						}
					case <-time.After(3 * time.Second):
						t.Fatal("no wakeup")
					}
				} else if scenario == "leader_cancel" {
					select {
					case result := <-d.active.done:
						if result != mpiUnknown {
							t.Fatal("reported success")
						}
						d.active.done <- result
					case <-time.After(3 * time.Second):
						t.Fatal("task failed to finish")
					}
				}
			}
			x.step(t, "peer", "Releasing", false)
			st := x.f.obj.Object["status"].(map[string]any)
			want := mpiUnknown
			if scenario == "ok" {
				want = mpiOK
			} else if scenario == "rank73" {
				want = mpiRank73
			}
			removals := 2
			if scenario == "cancel" {
				removals = 1
			}
			if st["message"] != want || x.submits.Load() != 1 || x.deletes.Load() != 0 || x.removals != removals {
				t.Fatalf("release mismatch %+v removals %d", st, x.removals)
			}
		})
	}
}

func BenchmarkP3E1Active(b *testing.B) {
	x := mpiFixture(b)
	d := x.f.r.probe.mpi
	d.start = func(a *mpiAttempt) { a.cancel = func() {} }
	x.step(b, "peer", "LaunchClaimed", false)
	p := x.rank(b, "peer")
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if d.wait(now, x.f.obj, p) <= 0 {
			b.Fatal("bad delay")
		}
	}
}

func TestP3E1ReleaseReceipt(t *testing.T) { checkMPIRelease(t, mpiOK, mpiOK) }
func TestP3E3Release(t *testing.T) {
	for _, tc := range []struct{ name, reply, want string }{
		{"confirmed73", mpiRank73, mpiRank73},
		{"closed", "", mpiUnknown},
		{"unverified", "exit 73", mpiUnknown},
		{"wrong_rank", "MPI rank 0 failed, exit 73", mpiUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) { checkMPIRelease(t, tc.reply, tc.want) })
	}
}
func checkMPIRelease(t *testing.T, reply, want string) {
	x := mpiFixture(t)
	d := x.f.r.probe.mpi
	q := &mpiQueue{wake: make(chan ctrl.Request, 1)}
	d.send = func(context.Context, mpiRequest) string { return reply }
	if err := d.Start(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	x.step(t, "peer", "LaunchClaimed", false)
	select {
	case <-q.wake:
	case <-time.After(3 * time.Second):
		t.Fatal("no receipt")
	}
	x.step(t, "anchor", "Releasing", false)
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
	if st := x.f.obj.Object["status"].(map[string]any); st["message"] != want || x.submits.Load() != 1 || x.deletes.Load() != 1 || st["launchClaimed"] != true || st["deleteClaimed"] != true {
		t.Fatal(st)
	}
}
