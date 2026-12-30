package main

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type hybridReader struct {
	client.Reader
	node corev1.Node
}

func (r *hybridReader) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	r.node.DeepCopyInto(obj.(*corev1.Node))
	return nil
}

func hybridFixture() *hybridReader {
	r := new(hybridReader)
	r.node.Name, r.node.UID = "worker03", "uid-03"
	r.node.Labels = map[string]string{corev1.LabelHostname: r.node.Name}
	r.node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	return r
}

func TestB33NodeFilter(t *testing.T) {
	a := &hybridFixture().node
	b := a.DeepCopy()
	b.ResourceVersion = "100"
	if !hybridReady(a) || hybridChanged(a, b) {
		t.Fatal("heartbeat triggered update")
	}
	b.Spec.Unschedulable = true
	if !hybridChanged(a, b) || hybridReady(b) {
		t.Fatal("cordon ignored")
	}
	b.Spec.Unschedulable = false
	b.Status.Conditions[0].Status = corev1.ConditionUnknown
	if !hybridChanged(a, b) || hybridReady(b) {
		t.Fatal("unknown node accepted")
	}
	b = a.DeepCopy()
	b.UID = "new"
	if !hybridChanged(a, b) {
		t.Fatal("node replacement ignored")
	}
}

func TestB33HybridReconcile(t *testing.T) {
	const closed = `{"hybrid_vnodes":["hybrid-worker03"],"k8s_enabled_vnodes":[]}`
	const open = `{"hybrid_vnodes":["hybrid-worker03"],"k8s_enabled_vnodes":["hybrid-worker03"]}`
	r := hybridFixture()
	state := map[string]string{hybridGuard: open, hybridSync: open}
	var writes []string
	w := &hybridWatch{node: "worker03", host: "hybrid-worker03", reader: r}
	w.active = func(context.Context) (string, error) { return "master", nil }
	w.local, w.probe, w.apply = "master", w.active, true
	w.command = func(_ context.Context, op string, data []byte) ([]byte, error) {
		hook := strings.Fields(op)[2]
		if _, ok := state[hook]; !ok {
			t.Fatal(op)
		}
		if data != nil {
			writes = append(writes, hook)
			state[hook] = strings.TrimSpace(string(data))
		}
		return []byte(state[hook]), nil
	}
	check := func(want string, order ...string) {
		t.Helper()
		writes = nil
		if err := w.reconcile(context.Background()); err != nil || !reflect.DeepEqual(order, writes) ||
			state[hybridGuard] != want || state[hybridSync] != want {
			t.Fatalf("state=%v writes=%v err=%v", state, writes, err)
		}
	}
	check(open)
	r.node.Spec.Unschedulable = true
	check(closed, hybridGuard, hybridSync)
	check(closed)
	r.node.Spec.Unschedulable = false
	check(open, hybridSync, hybridGuard)
	state[hybridGuard] = closed
	check(open, hybridGuard)
	writes = nil
	r.node.Spec.Unschedulable = true
	w.active = func(context.Context) (string, error) { return "", errors.New("HA uncertain") }
	if w.reconcile(context.Background()) == nil || len(writes) != 0 {
		t.Fatal("unsafe write")
	}
}

func TestB33RefuseForeignPolicy(t *testing.T) {
	for _, raw := range []string{
		`{"hybrid_vnodes":["h"]}`,
		`{"hybrid_vnodes":["h"],"k8s_enabled_vnodes":null}`,
		`{"hybrid_vnodes":["h"],"k8s_enabled_vnodes":[],"other":true}`,
		`{"hybrid_vnodes":["h","b"],"k8s_enabled_vnodes":[]}`,
		`{"hybrid_vnodes":["h"],"k8s_enabled_vnodes":["b"]}`,
	} {
		if _, err := parseHybridPolicy([]byte(raw), "h"); err == nil {
			t.Fatal(raw)
		}
	}
}

func TestB33cLocalAuthority(t *testing.T) {
	const master, second = "pbs-next-master", "pbs-next-second"
	const closed = `{"hybrid_vnodes":["hybrid-worker03"],"k8s_enabled_vnodes":[]}`
	const open = `{"hybrid_vnodes":["hybrid-worker03"],"k8s_enabled_vnodes":["hybrid-worker03"]}`
	for _, tc := range []struct {
		name, local, active string
		apply, wantErr      bool
		writes              int
	}{
		{"standby", second, master, true, false, 0},
		{"reverse", master, second, true, false, 0},
		{"observe", master, master, false, false, 0},
		{"empty", master, "", true, true, 0},
		{"probe_failure", master, master, true, true, 0},
		{"stable", master, master, true, false, 0},
		{"local_master", master, master, true, false, 2},
		{"local_second", second, second, true, false, 2},
		{"foreign", master, master, true, true, 0},
		{"switch", master, master, true, true, 0},
		{"replaced", master, master, true, true, 0},
		{"partial", master, master, true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := hybridFixture()
			r.node.Spec.Unschedulable = true
			w := &hybridWatch{node: r.node.Name, host: "hybrid-worker03", local: tc.local,
				reader: r, apply: tc.apply}
			state := map[string]string{hybridGuard: open, hybridSync: open}
			if tc.name == "stable" {
				state[hybridGuard], state[hybridSync] = closed, closed
			}
			if tc.name == "foreign" {
				state[hybridSync] = `{"hybrid_vnodes":["elsewhere"]}`
			}
			var reads, checks int
			var writes []string
			w.probe = func(context.Context) (string, error) {
				if tc.name == "probe_failure" {
					return "", errors.New("probe failed")
				}
				return tc.active, nil
			}
			w.active = func(context.Context) (string, error) {
				checks++
				if tc.name == "switch" || (tc.name == "partial" && len(writes) > 0) {
					return second, nil
				}
				if tc.name == "replaced" {
					r.node.UID = "new"
				}
				return tc.active, nil
			}
			w.command = func(_ context.Context, op string, data []byte) ([]byte, error) {
				h := strings.Fields(op)[2]
				if _, ok := state[h]; !ok || tc.local != tc.active {
					t.Fatalf("unexpected qmgr: %s", op)
				}
				if data != nil {
					if !tc.apply || strings.TrimSpace(string(data)) != closed {
						t.Fatalf("unsafe import %s", op)
					}
					writes = append(writes, h)
					state[h] = closed
				} else {
					reads++
				}
				return []byte(state[h]), nil
			}
			err := w.reconcile(context.Background())
			if (err != nil) != tc.wantErr || len(writes) != tc.writes {
				t.Fatalf("err=%v writes=%v reads=%d", err, writes, reads)
			}
			if tc.writes > 0 && writes[0] != hybridGuard {
				t.Fatal("guard must close first")
			}
			if (tc.name == "observe" || tc.name == "stable") && (checks != 0 || reads != 2) {
				t.Fatalf("unnecessary calls: checks=%d reads=%d", checks, reads)
			}
		})
	}
}

func TestB33cHybridMode(t *testing.T) {
	for _, value := range []string{"", "observe", "apply", "typo"} {
		got, err := hybridMode(value)
		if got != (value == "apply") || (err != nil) != (value == "typo") {
			t.Fatalf("mode=%q apply=%t err=%v", value, got, err)
		}
	}
	if (hybridRunnable{}).NeedLeaderElection() || !leaderOnly(nil).NeedLeaderElection() {
		t.Fatal("unexpected runnable scope")
	}
	n := &hybridFixture().node
	b := n.DeepCopy()
	b.Annotations = map[string]string{"unrelated": "1"}
	if hybridChanged(n, b) {
		t.Fatal("unrelated metadata caused wakeup")
	}
	b.Annotations[hybridRecheck] = "1"
	if !hybridChanged(n, b) {
		t.Fatal("explicit recheck ignored")
	}
}
