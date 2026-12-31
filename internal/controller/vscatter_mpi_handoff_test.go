package controller

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
)

// An adapter may finish after cancellation. Neither its late reply nor a
// retained LaunchClaimed allocation gives a successor permission to run MPI.
func TestP3E6Handoff(t *testing.T) {
	for _, mode := range []string{"recovery_only", "wrong_job", "auto_successor"} {
		t.Run(mode, func(t *testing.T) {
			x := mpiFixture(t)
			r := x.f.r
			d := r.probe.mpi
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			queue := &mpiQueue{wake: make(chan ctrl.Request, 2)}
			var sends atomic.Int32
			started := make(chan struct{}, 1)
			d.send = func(task context.Context, request mpiRequest) string {
				sends.Add(1)
				started <- struct{}{}
				<-task.Done()
				return mpiOK
			}
			if err := d.Start(ctx, queue); err != nil {
				t.Fatal(err)
			}
			x.step(t, "peer", "LaunchClaimed", false)
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("missing initial dispatch")
			}
			cancel()
			select {
			case result := <-d.active.done:
				if result != mpiUnknown {
					t.Fatal("accepted late success")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("dispatch did not cancel")
			}
			r.probe = nil
			x.cfg.AutoMPI = mode == "auto_successor"
			if !x.cfg.AutoMPI {
				x.cfg.RecoverJobID = "88.master"
			}
			if mode == "wrong_job" {
				x.cfg.RecoverJobID = "89.master"
			}
			x.configure(t)
			if r.MPIEnabled() != x.cfg.AutoMPI {
				t.Fatal("wrong successor mode")
			}
			if mode == "wrong_job" {
				for _, rank := range []string{"anchor", "peer"} {
					x.step(t, rank, "LaunchClaimed", true)
				}
				if sends.Load() != 1 || x.submits.Load() != 1 || x.removals != 0 || x.deletes.Load() != 0 {
					t.Fatal("foreign recovery caused a mutation")
				}
				return
			}
			if r.MPIEnabled() {
				r.probe.mpi.start = func(*mpiAttempt) { t.Fatal("replayed retained claim") }
			}
			x.step(t, "anchor", "Releasing", false)
			x.step(t, "peer", "Releasing", false)
			if x.deletes.Load() != 0 || x.removals != 2 {
				t.Fatal("release before both ranks terminated")
			}
			for _, rank := range []string{"anchor", "peer"} {
				p := x.rank(t, rank)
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
				t.Fatal("missing PBS delete")
			}
			x.f.a.PBSState = "F"
			x.step(t, "peer", "Releasing", false)
			x.now = x.now.Add(haConfirmWindow)
			x.step(t, "anchor", "Released", false)
			status := x.f.obj.Object["status"].(map[string]any)
			var want any
			if x.cfg.AutoMPI {
				want = mpiUnknown
			}
			if status["message"] != want || status["jobID"] != "88.master" || status["deleteClaimed"] != true ||
				status["launchClaimed"] != true || sends.Load() != 1 || x.submits.Load() != 1 ||
				x.deletes.Load() != 1 || x.lists.Load() != 2 || len(queue.wake) != 0 {
				t.Fatalf("invalid handoff evidence %+v", status)
			}
			var pods corev1.PodList
			if err := x.Client.List(t.Context(), &pods); err != nil || len(pods.Items) != 0 {
				t.Fatal("remaining ranks", err)
			}
		})
	}
}

func TestP3E6DefaultOff(t *testing.T) {
	x := probeSetup(t)
	if x.f.r.MPIEnabled() || x.f.r.probe != nil {
		t.Fatal("probe enabled by default")
	}
	for _, rank := range []string{"anchor", "peer"} {
		x.step(t, rank, "Pending", false)
	}
	if x.submits.Load() != 0 || x.deletes.Load() != 0 || x.pbsReads != 0 || x.podLists != 0 || x.nodeLists != 0 {
		t.Fatal("unclaimed group caused external work")
	}
	x.configure(t)
	if x.f.r.MPIEnabled() {
		t.Fatal("ordinary placement enabled MPI")
	}
}
