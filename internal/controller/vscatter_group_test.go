package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type scatterPods struct {
	client.Reader
	pods   corev1.PodList
	reads  int
	second func(*corev1.PodList) error
}

func (s *scatterPods) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if len(opts) > 0 {
		return fmt.Errorf("filtered snapshot")
	}
	s.reads++
	out := list.(*corev1.PodList)
	if s.reads == 2 && s.second != nil {
		s.pods.DeepCopyInto(out)
		return s.second(out)
	}
	// Share memory to catch accidental changes to input, and to benchmark
	// planning separately from transport / decoding.
	*out = s.pods
	return nil
}

func scatterSetup(t testing.TB, pinned bool) (*scatterFixture, *scatterPods) {
	t.Helper()
	f := newScatterFixture(t)
	f.r.WorkloadTypeEnabled = true
	f.p.ResourceVersion = "10"
	f.p.Status.Phase = corev1.PodPending
	f.p.Annotations[scatterGroupKey] = string(f.obj.GetUID())
	if pinned {
		if err := f.store(t); err != nil {
			t.Fatal(err)
		}
	} else {
		f.p.Annotations = map[string]string{scatterGroupKey: string(f.obj.GetUID())}
		f.obj.Object["status"] = map[string]any{"phase": "Pending"}
		if err := f.r.Status().Update(t.Context(), f.obj); err != nil {
			t.Fatal(err)
		}
	}
	f.reload(t)
	peer := f.p.DeepCopy()
	peer.Name = "peer"
	peer.UID = "peer-uid"
	peer.ResourceVersion = "11"
	peer.Annotations = map[string]string{scatterGroupKey: string(f.obj.GetUID())}
	s := &scatterPods{Reader: f.r.Reader}
	s.pods.Items = []corev1.Pod{*peer, *f.p}
	f.r.Reader = s
	return f, s
}

type scatterJobs struct {
	pbs.JobClient
	calls int
	send  func() (pbs.JobID, error)
}

func (j *scatterJobs) SubmitVScatter(_ context.Context, q pbs.JobRequest, count int) (pbs.JobID, error) {
	j.calls++
	if j.calls > 1 {
		panic("duplicate group submit")
	}
	if count != 2 || q.Name != "pn-eba579ded3c9495ba4428e2c1dcedf65" || q.NCPUs != 1 || q.WorkloadType != "k8s" || !q.HoldUntilReleased || q.Queue != "workq" {
		panic("wrong group request")
	}
	return j.send()
}

func scatterPending(t *testing.T) (*scatterFixture, *scatterJobs, *scatterPods) {
	t.Helper()
	f, s := scatterSetup(t, false)
	j := &scatterJobs{send: func() (pbs.JobID, error) { return "88.master", nil }}
	f.r.Jobs = j
	h := NewHAReadiness(&fakeHAProbe{host: "master"})
	f.r.HA = h
	now := time.Now()
	h.now = func() time.Time { return now }
	if _, err := h.Check(t.Context()); !errors.Is(err, errHAUncertain) {
		t.Fatal(err)
	}
	now = now.Add(haStableWindow)
	return f, j, s
}

func TestP3C4SubmitClaim(t *testing.T) {
	for _, which := range []string{"ok", "timeout", "invalid_id", "lost_status"} {
		t.Run(which, func(t *testing.T) {
			f, j, _ := scatterPending(t)
			ctx := t.Context()
			stale := f.obj.DeepCopy()
			j.send = func() (pbs.JobID, error) {
				f.reload(t)
				if f.obj.Object["status"].(map[string]any)["phase"] != "Submitting" {
					t.Fatal("no durable claim")
				}
				if _, err := f.r.submitScatterOnce(ctx, stale); err == nil {
					t.Fatal("stale concurrent claim")
				}
				switch which {
				case "timeout":
					return "", context.DeadlineExceeded
				case "invalid_id":
					return "", nil
				case "lost_status":
					changed := f.obj.DeepCopy()
					changed.SetLabels(map[string]string{"changed": "true"})
					if err := f.r.Update(ctx, changed); err != nil {
						t.Fatal(err)
					}
				}
				return "88.master", nil
			}
			id, err := f.r.submitScatterOnce(ctx, stale)
			f.reload(t)
			st := f.obj.Object["status"].(map[string]any)
			if which == "ok" {
				if err != nil || id != "88.master" || st["jobID"] != "88.master" || st["phase"] != "Submitted" {
					t.Fatal(id, st, err)
				}
			} else if !errors.Is(err, pbs.ErrUncertain) || st["phase"] != "Submitting" || (which == "lost_status" && id != "88.master") {
				t.Fatal(id, st, err)
			}
			if _, err := f.r.submitScatterOnce(ctx, f.obj); err == nil || j.calls != 1 {
				t.Fatal("replay", j.calls, err)
			}
		})
	}
}

func TestP3C4SubmitFailClosed(t *testing.T) {
	for _, which := range []string{"ha", "lifecycle", "disabled", "intent", "missing", "prior_job", "extra", "duplicate_uid", "duplicate_name", "wrong_anchor"} {
		t.Run(which, func(t *testing.T) {
			f, j, s := scatterPending(t)
			refs := f.obj.Object["spec"].(map[string]any)["members"].([]any)
			switch which {
			case "ha":
				f.r.HA = NewHAReadiness(&fakeHAProbe{host: "master"})
			case "lifecycle":
				f.r.Jobs = lifecycleTenantClient{j}
			case "disabled":
				f.r.WorkloadTypeEnabled = false
			case "intent":
				s.pods.Items[0].Annotations[IntentKey] = "other"
			case "missing":
				s.pods.Items = s.pods.Items[:1]
			case "prior_job":
				f.obj.Object["status"].(map[string]any)["jobID"] = "88.master"
			case "extra":
				p := s.pods.Items[0]
				p.Name = "extra"
				s.pods.Items = append(s.pods.Items, p)
			case "duplicate_uid":
				refs[1].(map[string]any)["uid"] = string(f.p.UID)
			case "duplicate_name":
				refs[1].(map[string]any)["name"] = f.p.Name
			case "wrong_anchor":
				refs[0], refs[1] = refs[1], refs[0]
			}
			if _, err := f.r.submitScatterOnce(t.Context(), f.obj); err == nil || j.calls != 0 {
				t.Fatal("sent", j.calls, err)
			}
			f.reload(t)
			if f.obj.Object["status"].(map[string]any)["phase"] != "Pending" {
				t.Fatal("status changed")
			}
		})
	}
}

func TestP3C4OrderedPlan(t *testing.T) {
	f, s := scatterSetup(t, true)
	s.pods.Items = append(s.pods.Items, *syncPod("ordinary", "worker01", "7"))
	targets, err := f.r.planScatterGates(t.Context(), f.obj, f.a, f.v, f.n)
	if err != nil || len(targets) != 2 || targets[0].name != f.p.Name || targets[0].worker != "worker02" ||
		targets[1].worker != "worker01" || targets[1].uid != "peer-uid" || targets[1].nodeUID != "id-worker01" || targets[1].version != "11" {
		t.Fatal(targets, err)
	}
	if f.writes != 1 || s.reads != 2 || !hasGate(&s.pods.Items[0]) || !hasGate(f.p) {
		t.Fatal("unexpected reads or writes")
	}
}

func TestP3C4NoPartialPlan(t *testing.T) {
	for _, which := range []string{"busy_second", "new_daemon", "pending_release", "ungated", "replaced", "different_group", "unknown_peer", "wrong_cpu", "resize", "peer_status",
		"drift", "list_error", "paginated", "cordon", "changed_node", "session", "unconfirmed", "extra_pbs_cpu", "missing_rank"} {
		t.Run(which, func(t *testing.T) {
			f, s := scatterSetup(t, true)
			peer := &s.pods.Items[0]
			switch which {
			case "busy_second":
				s.pods.Items = append(s.pods.Items, *syncPod("busy", "worker01", "7001m"))
			case "new_daemon":
				s.pods.Items = append(s.pods.Items, *syncPod("ordinary", "worker01", "7"))
				s.second = func(p *corev1.PodList) error {
					p.Items = append(p.Items, *syncPod("daemon", "worker01", "250m"))
					return nil
				}
			case "pending_release":
				now := metav1.Now()
				peer.DeletionTimestamp = &now
			case "ungated":
				peer.Spec.SchedulingGates = nil
			case "replaced":
				peer.UID = "new-uid"
			case "different_group":
				peer.Annotations[scatterGroupKey] = "another"
			case "unknown_peer":
				other := syncPod("unconfirmed", "", "1")
				other.Namespace = Namespace
				other.Labels = map[string]string{Managed: "true"}
				s.pods.Items = append(s.pods.Items, *other)
			case "resize":
				peer.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main"}}
			case "peer_status":
				ordinary := syncPod("ordinary", "worker01", "7")
				ordinary.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main", AllocatedResources: syncPod("higher", "", "8").Spec.Containers[0].Resources.Requests}}
				s.pods.Items = append(s.pods.Items, *ordinary)
			case "wrong_cpu":
				peer.Spec.Containers = syncPod("peer", "", "500m").Spec.Containers
			case "drift":
				s.second = func(p *corev1.PodList) error { p.Items[0].ResourceVersion = "12"; return nil }
			case "list_error":
				s.second = func(*corev1.PodList) error { return context.DeadlineExceeded }
			case "paginated":
				s.pods.Continue = "more"
			case "cordon":
				f.n["worker01"].Spec.Unschedulable = true
			case "changed_node":
				f.n["worker01"].UID = "replacement"
			case "session":
				f.a.SessionID++
			case "unconfirmed":
				f.obj.Object["status"].(map[string]any)["phase"] = "Submitted"
			case "extra_pbs_cpu":
				v := f.v["k8s-worker01"]
				v.AssignedNCPUs++
				f.v[v.Name] = v
			case "missing_rank":
				s.pods.Items = s.pods.Items[1:]
			}
			if result, err := f.r.planScatterGates(t.Context(), f.obj, f.a, f.v, f.n); err == nil || result != nil || f.writes != 1 || s.reads > 2 {
				t.Fatal(result, err, s.reads, f.writes)
			}
		})
	}
}

func BenchmarkP3C4Plan(b *testing.B) {
	f, s := scatterSetup(b, true)
	s.pods.Items = append(s.pods.Items, *syncPod("daemon", "worker01", "250m"))
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := f.r.planScatterGates(ctx, f.obj, f.a, f.v, f.n); err != nil {
			b.Fatal(err)
		}
	}
	if s.reads != 2*b.N || f.writes != 1 {
		b.Fatal(s.reads, f.writes)
	}
}

// The supervisor must persist intent and the accepted Job ID on the anchor
// before pinning. Simulate that boundary without triggering Pod reconciliation.
func TestP3C4SubmitPinPlan(t *testing.T) {
	f, j, s := scatterPending(t)
	ctx := t.Context()
	id, err := f.r.submitScatterOnce(ctx, f.obj)
	if err != nil || id != f.a.Request.JobID || j.calls != 1 || s.reads != 1 {
		t.Fatal(id, err, j.calls, s.reads)
	}
	f.reload(t)
	f.p.Annotations[IntentKey] = string(f.p.UID)
	f.p.Annotations[JobIDKey] = string(id)
	f.p.ResourceVersion = "12"
	s.pods.Items[1] = *f.p
	if err := f.store(t); err != nil {
		t.Fatal(err)
	}
	f.reload(t)
	targets, err := f.r.planScatterGates(ctx, f.obj, f.a, f.v, f.n)
	if err != nil || len(targets) != 2 || targets[0].version != "12" || j.calls != 1 || f.writes != 3 || s.reads != 3 {
		t.Fatal(targets, err, j.calls, f.writes, s.reads)
	}
	for i := range s.pods.Items {
		if !hasGate(&s.pods.Items[i]) {
			t.Fatal("unexpected gate change")
		}
	}
}
