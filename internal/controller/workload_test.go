package controller

import (
	"context"
	"pbs-next-controller/internal/pbs"
	ctrl "sigs.k8s.io/controller-runtime"
	"testing"
)

func TestWorkloadGate(t *testing.T) {
	for _, kind := range []string{"", "pbs", "k8s"} {
		t.Run("type="+kind, func(t *testing.T) {
			x := newRerunFixture(t)
			x.r.WorkloadTypeEnabled = true
			x.f.job.WorkloadType = kind
			x.f.job.Worker = "worker02"
			x.f.job.VNode = "k8s-worker02"
			_, err := x.r.Reconcile(t.Context(), ctrl.Request{NamespacedName: x.key})
			want := kind == pbs.WorkloadK8s
			if (err == nil) != want || hasGate(x.pod()) == want || x.f.calls != 0 {
				t.Fatalf("kind=%q err=%v gate=%v", kind, err, hasGate(x.pod()))
			}
		})
	}
}
func TestWorkloadRerunIdentity(t *testing.T) {
	x := newRerunFixture(t)
	x.r.WorkloadTypeEnabled = true
	a := x.f.job
	a.WorkloadType = pbs.WorkloadK8s
	if !x.r.matchesPlaceholder(x.pod(), a) {
		t.Fatal("valid placeholder rejected")
	}
	for _, change := range []func(*pbs.AllocationResult){
		func(a *pbs.AllocationResult) { a.Owner = "other" },
		func(a *pbs.AllocationResult) { a.SleepInfinity = false },
		func(a *pbs.AllocationResult) { a.WorkloadType = "pbs" },
		func(a *pbs.AllocationResult) { a.Name = "other" },
		func(a *pbs.AllocationResult) { a.JobID = "99.master" },
	} {
		invalid := a
		change(&invalid)
		if x.r.matchesPlaceholder(x.pod(), invalid) || x.r.validWorkload(x.pod(), invalid) {
			t.Fatalf("accepted %+v", invalid)
		}
	}
}

type workloadJobs struct {
	pbs.JobClient
	job     pbs.Job
	deleted bool
}

func (j *workloadJobs) ListJobs(context.Context) ([]pbs.Job, error) { return []pbs.Job{j.job}, nil }
func (j *workloadJobs) DeleteJob(_ context.Context, id pbs.JobID) (pbs.DeleteResult, error) {
	j.deleted = true
	return pbs.DeleteRequested, nil
}

func TestWorkloadRecoveryAndRelease(t *testing.T) {
	for _, kind := range []string{"pbs", "k8s"} {
		t.Run(kind, func(t *testing.T) {
			x := newRerunFixture(t)
			x.r.WorkloadTypeEnabled = true
			x.f.job.WorkloadType = kind
			jobs := &workloadJobs{job: pbs.Job{ID: x.f.job.JobID, Name: x.f.job.Name}}
			x.r.Jobs = jobs
			p := x.pod()
			delete(p.Annotations, JobIDKey)
			id, err := x.r.recoverSubmission(t.Context(), p)
			want := kind == "k8s"
			if (err == nil) != want || (id == jobs.job.ID) != want {
				t.Fatalf("recovery id=%s err=%v", id, err)
			}
			_, err = x.r.releaseAllocation(t.Context(), x.pod(), jobs.job.ID)
			if (err == nil) != want || jobs.deleted != want {
				t.Fatalf("release deleted=%v err=%v", jobs.deleted, err)
			}
		})
	}
}
