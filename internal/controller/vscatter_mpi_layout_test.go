package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	ctrl "sigs.k8s.io/controller-runtime"
)

func TestP3F3Frame(t *testing.T) {
	for _, k := range []string{"four", "old_success", "old_fail", "stale", "other_width", "trailing", "missing", "new_for_old", "bad_shape"} {
		t.Run(k, func(t *testing.T) {
			x, y := net.Pipe()
			defer x.Close()
			defer y.Close()
			req := mpiRequest{Layout: mpiLayout4, Session: 23}
			if k == "new_for_old" {
				req.Layout = ""
			}
			if k == "bad_shape" {
				req.Layout = "vscatter-2x4x1"
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			done := make(chan bool, 1)
			go func() {
				defer y.Close()
				var buf [4096]byte
				n, err := y.Read(buf[:])
				if k == "bad_shape" {
					done <- n == 0
					return
				}
				if n == 0 || err != nil {
					done <- false
					return
				}
				var fields map[string]any
				if json.Unmarshal(buf[:n], &fields) != nil {
					done <- false
					return
				}
				if k == "new_for_old" {
					if _, ok := fields["Layout"]; ok {
						done <- false
						return
					}
				} else if fields["Layout"] != mpiLayout4 {
					done <- false
					return
				}
				prefix, extra := "MPI2 OK 4 ", ""
				switch k {
				case "old_success":
					prefix = "MPI1 OK "
				case "old_fail":
					prefix = "MPI1 FAIL 1 73 "
				case "stale":
					buf[2] ^= 1
				case "other_width":
					prefix = "MPI2 OK 8 "
				case "trailing":
					extra = "!"
				case "missing":
					done <- true
					return
				}
				_, err = fmt.Fprintf(y, "%s%x%s", prefix, sha256.Sum256(buf[:n]), extra)
				done <- err == nil
			}()
			got := mpiPacket(ctx, x, req)
			x.Close()
			want := mpiUnknown
			if k == "four" {
				want = mpiOK4
			}
			if !<-done || got != want {
				t.Fatal(k, got)
			}
		})
	}
}

func TestP3F3ProtocolIsolation(t *testing.T) {
	old := mpiRequest{Allocation: "test"}
	four := mpiRequest{Allocation: "test", Layout: mpiLayout4}
	if old.socketPath() != "/run/pbs-next-mpi/test.sock" || four.socketPath() != "/run/pbs-next-mpi/test-4.sock" || (mpiRequest{Layout: "invalid"}).socketPath() != "" {
		t.Fatal("wrong adapter routing")
	}
	for _, tt := range []struct {
		layout, answer string
		ok             bool
	}{
		{"", mpiOK, true}, {"", mpiRank73, true}, {"", mpiOK4, false},
		{mpiLayout4, mpiOK, false}, {mpiLayout4, mpiRank73, false}, {mpiLayout4, mpiOK4, true},
		{mpiLayout4, mpiUnknown, false}, {"other", mpiOK4, false},
	} {
		d := mpiDispatch{layout: tt.layout}
		if d.accepts(tt.answer) != tt.ok {
			t.Fatal(tt)
		}
	}
}

func f3Setup(t testing.TB, slots int) *probeTest {
	t.Helper()
	x := probeSetupCPU(t, slots)
	x.cfg.AutoMPI = true
	x.cfg.MPILayout = mpiLayout4
	x.cfg.Image, x.cfg.ImageID = e1Tag, e1ID
	x.profile.image, x.profile.imageID = e1Tag, e1ID
	for _, name := range []string{"anchor", "peer"} {
		p := x.rank(t, name)
		p.Spec.Containers[0].Image = e1Tag
		if err := x.Client.Update(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	return x
}

func TestP3F3NoSubmit(t *testing.T) {
	for _, k := range []string{"unknown", "no_mode", "auto_recover", "foreign_image", "wrong_uid", "legacy_group", "legacy_mode", "peer_cpu", "peer_memory", "recover_pending"} {
		t.Run(k, func(t *testing.T) {
			slots := 2
			if k == "legacy_group" {
				slots = 1
			}
			x := f3Setup(t, slots)
			r := x.f.r
			invalid := true
			switch k {
			case "unknown":
				x.cfg.MPILayout = "vscatter-2x4x1"
			case "no_mode":
				x.cfg.AutoMPI = false
			case "auto_recover":
				x.cfg.RecoverJobID = "88.master"
			case "foreign_image":
				x.cfg.Image = "localhost/other:probe"
			case "wrong_uid":
				x.cfg.UID++
			default:
				invalid = false
				switch k {
				case "legacy_mode":
					x.cfg.MPILayout = ""
				case "recover_pending":
					x.cfg.AutoMPI = false
					x.cfg.RecoverJobID = "88.master"
				case "peer_cpu", "peer_memory":
					p := x.rank(t, "peer")
					c := &p.Spec.Containers[0]
					if k == "peer_cpu" {
						c.Resources.Limits[corev1.ResourceCPU] = resource.MustParse("1")
						c.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("1")
					} else {
						c.Resources.Limits[corev1.ResourceMemory] = resource.MustParse("512Mi")
						c.Resources.Requests[corev1.ResourceMemory] = resource.MustParse("512Mi")
					}
					if err := x.Client.Update(t.Context(), p); err != nil {
						t.Fatal(err)
					}
				}
			}
			if invalid {
				data, err := json.Marshal(x.cfg)
				if err != nil || r.ConfigureScatterProbe(string(data)) == nil || r.probe != nil {
					t.Fatal("unsafe config")
				}
			} else {
				x.configure(t)
				x.step(t, "peer", "Pending", true)
			}
			if x.submits.Load() != 0 || x.claims != 0 || x.removals != 0 || x.deletes.Load() != 0 {
				t.Fatal("unexpected mutation")
			}
		})
	}
}

func f3Ready(t testing.TB) *probeTest {
	t.Helper()
	x := f3Setup(t, 2)
	x.configure(t)
	x.step(t, "peer", "Submitted", false)
	x.step(t, "anchor", "Allocated", false)
	st := x.f.obj.Object["status"].(map[string]any)
	pins := st["placements"].([]any)
	if len(pins) != 2 || pins[0].(map[string]any)["ncpus"] != int64(2) || pins[1].(map[string]any)["ncpus"] != int64(2) {
		t.Fatal(st)
	}
	x.step(t, "peer", "Staging", false)
	x.running(t, "anchor", 0)
	reads := x.pbsReads
	if x.step(t, "anchor", "Staging", false).RequeueAfter <= 0 || x.pbsReads != reads || x.f.r.probe.mpi.active != nil {
		t.Fatal("started before second member")
	}
	x.running(t, "peer", 1)
	return x
}

func TestP3F3NoPartialGate(t *testing.T) {
	x := f3Setup(t, 2)
	x.configure(t)
	x.step(t, "peer", "Submitted", false)
	x.step(t, "anchor", "Allocated", false)
	before := x.patches
	x.f.n["worker01"].Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("1999m")
	if l, e := x.advance(t); e == nil || l != nil || x.patches != before || !hasGate(x.rank(t, "anchor")) || !hasGate(x.rank(t, "peer")) {
		t.Fatal("partial launch")
	}
}

func TestP3F3Lifecycle(t *testing.T) {
	for _, mode := range []string{"ok", "legacy_reply", "no_result", "recover", "successor", "wrong_job"} {
		t.Run(mode, func(t *testing.T) {
			x := f3Ready(t)
			r := x.f.r
			d := r.probe.mpi
			q := &mpiQueue{wake: make(chan ctrl.Request, 2)}
			calls := atomic.Int32{}
			request := make(chan mpiRequest, 2)
			d.send = func(ctx context.Context, req mpiRequest) string {
				calls.Add(1)
				request <- req
				if mode == "legacy_reply" {
					return mpiOK
				}
				if mode != "ok" {
					return mpiUnknown
				}
				a, b := net.Pipe()
				defer a.Close()
				defer b.Close()
				go func() {
					var buf [4096]byte
					n, e := b.Read(buf[:])
					if e != nil {
						return
					}
					fmt.Fprintf(b, "MPI2 OK 4 %x", sha256.Sum256(buf[:n]))
				}()
				return mpiPacket(ctx, a, req)
			}
			if err := d.Start(t.Context(), q); err != nil {
				t.Fatal(err)
			}
			x.step(t, "peer", "LaunchClaimed", false)
			select {
			case <-q.wake:
			case <-time.After(3 * time.Second):
				t.Fatal("no completion")
			}
			var req mpiRequest
			select {
			case req = <-request:
			default:
				t.Fatal("missing request")
			}
			if req.Layout != mpiLayout4 || req.Job != "88.master" || req.Session != 123 ||
				req.ClaimRV != x.f.obj.GetResourceVersion() || req.Allocation != string(x.cfg.AllocationUID) ||
				req.Pair[0].UID != string(x.cfg.AnchorUID) || req.Pair[1].UID != string(x.cfg.PeerUID) ||
				req.Pair[0].Worker != "worker02" || req.Pair[1].Worker != "worker01" ||
				req.Pair[0].IP == req.Pair[1].IP || d.offer(d.active.launch) {
				t.Fatalf("wrong dispatch %+v", req)
			}
			var want any = mpiUnknown
			if mode == "ok" {
				want = mpiOK4
			}
			if mode == "recover" || mode == "wrong_job" || mode == "successor" {
				r.probe = nil
				x.cfg.AutoMPI = mode == "successor"
				if !x.cfg.AutoMPI {
					x.cfg.RecoverJobID = "88.master"
					want = nil
				}
				if mode == "wrong_job" {
					x.cfg.RecoverJobID = "89.master"
				}
				x.configure(t)
				if r.MPIEnabled() != x.cfg.AutoMPI {
					t.Fatal("wrong activation")
				}
				if mode == "wrong_job" {
					x.step(t, "anchor", "LaunchClaimed", true)
					if calls.Load() != 1 || x.submits.Load() != 1 || x.removals != 0 || x.deletes.Load() != 0 {
						t.Fatal("foreign recovery")
					}
					return
				}
				if x.cfg.AutoMPI {
					r.probe.mpi.start = func(*mpiAttempt) { t.Fatal("replayed launch") }
				}
			}
			x.step(t, "anchor", "Releasing", false)
			if x.removals != 2 || x.deletes.Load() != 0 {
				t.Fatal("incorrect termination ordering")
			}
			for _, name := range []string{"anchor", "peer"} {
				p := x.rank(t, name)
				p.Status.Phase = corev1.PodSucceeded
				cs := &p.Status.ContainerStatuses[0]
				cs.Ready = false
				cs.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
				if err := x.Client.Status().Update(t.Context(), p); err != nil {
					t.Fatal(err)
				}
			}
			x.step(t, "peer", "Releasing", false)
			if x.deletes.Load() != 1 {
				t.Fatal("expected exactly one delete")
			}
			x.f.a.PBSState = "F"
			x.step(t, "peer", "Releasing", false)
			x.now = x.now.Add(haConfirmWindow)
			x.step(t, "anchor", "Released", false)
			st := x.f.obj.Object["status"].(map[string]any)
			var list corev1.PodList
			if err := x.Client.List(t.Context(), &list); err != nil || len(list.Items) != 0 {
				t.Fatal("incomplete cleanup", err)
			}
			if st["message"] != want || st["launchClaimed"] != true || st["deleteClaimed"] != true ||
				calls.Load() != 1 || x.submits.Load() != 1 || x.deletes.Load() != 1 || x.lists.Load() != 2 {
				t.Fatal(st)
			}
		})
	}
}

func BenchmarkP3F3Active(b *testing.B) {
	x := f3Ready(b)
	d := x.f.r.probe.mpi
	d.start = func(a *mpiAttempt) { a.cancel = func() {} }
	x.step(b, "peer", "LaunchClaimed", false)
	p := x.rank(b, "peer")
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if d.wait(now, x.f.obj, p) <= 0 {
			b.Fatal("lost claim")
		}
	}
}
