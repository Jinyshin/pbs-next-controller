package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"pbs-next-controller/internal/pbs"
)

func nodes(total, assigned string) call {
	return call{"pbsnodes", []string{"-av", "-F", "json"}, fmt.Sprintf(`{"nodes":{"master":{"state":"free"},"k8s-worker02":{"Mom":"master","state":"free","resources_available":{"k8s_cpu":%s},"resources_assigned":{%s}}}}`, total, assigned), nil}
}

func TestNodes(t *testing.T) {
	for _, tc := range []struct {
		assigned string
		want     int
	}{{"", 0}, {`"k8s_cpu":6`, 6}} {
		c := scripted(t, nodes(`"6"`, tc.assigned))
		got, err := c.ListNodes(context.Background())
		if err != nil || len(got) != 1 {
			t.Fatalf("%+v: %v", got, err)
		}
		want := pbs.VNode{Name: "k8s-worker02", Worker: "worker02", State: "free", Mom: "master", AvailableK8sCPU: 6, AssignedK8sCPU: tc.want}
		if got[0] != want {
			t.Fatalf("got %+v, want %+v", got[0], want)
		}
	}
	for _, fromTo := range [][2]string{
		{`"k8s_cpu":6`, `"other":6`}, {`"k8s-worker02"`, `"unmanaged"`}, {`"free"`, `"down"`}, {`"k8s_cpu":6`, `"k8s_cpu":null`},
	} {
		fixture := nodes("6", "")
		fixture.reply = strings.ReplaceAll(fixture.reply, fromTo[0], fromTo[1])
		c := scripted(t, fixture)
		if _, err := c.ListNodes(context.Background()); !errors.Is(err, pbs.ErrProtocol) {
			t.Fatalf("%v: %v", fromTo, err)
		}
	}
}

func TestUpdateNode(t *testing.T) {
	before := nodes("6", `"k8s_cpu":2`)
	qmgr := call{"qmgr", []string{"-c", "set node k8s-worker02 resources_available.k8s_cpu=5"}, "", nil}
	for _, tc := range []struct {
		name, vnode string
		target      int
		calls       []call
		kind        error
		success     bool
	}{
		{"unknown", "other", 5, nil, nil, false},
		{"qmgr syntax", "k8s-worker02;delete node master", 5, nil, nil, false},
		{"negative", "k8s-worker02", -1, nil, nil, false},
		{"below assignment", "k8s-worker02", 1, []call{before}, nil, false},
		{"already set", "k8s-worker02", 6, []call{before}, nil, true},
		{"update", "k8s-worker02", 5, []call{before, qmgr, nodes("5", `"k8s_cpu":2`)}, nil, true},
		{"mismatch", "k8s-worker02", 5, []call{before, qmgr, before}, pbs.ErrUncertain, false},
		{"read failure", "k8s-worker02", 5, []call{before, qmgr, {"pbsnodes", before.args, "", context.DeadlineExceeded}}, pbs.ErrUncertain, false},
		{"timeout with observation", "k8s-worker02", 5, []call{before, {"qmgr", qmgr.args, "", context.DeadlineExceeded}, nodes("5", "")}, pbs.ErrUncertain, false},
		{"unauthorized", "k8s-worker02", 5, []call{before, {"qmgr", qmgr.args, "", pbs.ErrPermission}}, pbs.ErrPermission, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := scripted(t, tc.calls...)
			v, err := c.UpdateNode(context.Background(), pbs.NodeUpdate{VNode: tc.vnode, K8sCPU: tc.target})
			if tc.success != (err == nil) || tc.kind != nil && !errors.Is(err, tc.kind) {
				t.Fatalf("%+v, %v", v, err)
			}
			if tc.success && (v.AvailableK8sCPU != tc.target || v.AssignedK8sCPU != 2) {
				t.Fatal(v)
			}
		})
	}
}
func TestMapping(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{`{"node01":"worker1","node02":"worker2"}`, true},
		{`{"node":"w1","node":"w2"}`, false}, {`{"node1":"worker","node2":"worker"}`, false},
		{`{"node; qmgr":"worker"}`, false}, {`{"node":""}`, false}, {`{"node":" "}`, false}, {`{}`, false},
		{`{"node":"worker"}{}`, false}, {`{"node":null}`, false},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "map.json")
			if err := os.WriteFile(file, []byte(tc.raw), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := NewClient("/mock/bin", file)
			if tc.valid != (err == nil) {
				t.Fatal(err)
			}
		})
	}
}

func TestListNodesWithOfflineSibling(t *testing.T) {
	for _, tc := range []struct {
		state, assigned string
		want            int
		invalid         bool
	}{
		{"offline", "", 0, false},
		{"offline", `"k8s_cpu":0`, 0, false},
		{"down, offline", "", 0, false},
		{"offline,job-busy", `"k8s_cpu":2`, 2, false},
		{"offline", `"k8s_cpu":"invalid"`, 0, true},
		{"not-offline", "", 0, true},
	} {
		t.Run(tc.state+tc.assigned, func(t *testing.T) {
			f := nodes("8", "")
			f.reply = strings.Replace(f.reply, `"master":{"state":"free"}`, fmt.Sprintf(`"k8s-worker01":{"Mom":"master","state":%q,"resources_available":{"k8s_cpu":8},"resources_assigned":{%s}}`, tc.state, tc.assigned), 1)
			c := scripted(t, f)
			c.workers["k8s-worker01"] = "worker01"
			got, err := c.ListNodes(context.Background())
			if tc.invalid {
				if !errors.Is(err, pbs.ErrProtocol) {
					t.Fatalf("expected protocol error, got %v", err)
				}
				return
			}
			if err != nil || len(got) != 2 || !got[0].IsOffline() || got[0].AssignedK8sCPU != tc.want || got[1].IsOffline() || got[1].Worker != "worker02" {
				t.Fatalf("nodes=%+v err=%v", got, err)
			}
		})
	}
}

func TestUpdateNodeRefusesOffline(t *testing.T) {
	f := nodes("8", "")
	f.reply = strings.ReplaceAll(f.reply, `"free"`, `"offline"`)
	c := scripted(t, f) // Only pbsnodes is expected. A qmgr call fails the test.
	_, err := c.UpdateNode(context.Background(), pbs.NodeUpdate{VNode: "k8s-worker02", K8sCPU: 4})
	if !errors.Is(err, pbs.ErrVNodeOffline) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLiveSyncUpdate(t *testing.T) {
	snapshot := pbs.VNode{Name: "k8s-worker02", Worker: "worker02", Mom: "master", State: "free", AvailableK8sCPU: 8, AssignedK8sCPU: 8}
	before := nodes("8", `"k8s_cpu":8`)
	write := call{"qmgr", []string{"-c", "set node k8s-worker02 resources_available.k8s_cpu=7"}, "", nil}
	for _, tc := range []struct {
		name      string
		calls     []call
		uncertain bool
	}{
		{"below assigned", []call{before, write, nodes("7", `"k8s_cpu":8`)}, false},
		{"changed before write", []call{nodes("8", `"k8s_cpu":6`)}, true},
		{"changed during write", []call{before, write, nodes("7", `"k8s_cpu":6`)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := scripted(t, tc.calls...)
			got, err := c.UpdateNode(t.Context(), pbs.NodeUpdate{VNode: snapshot.Name, K8sCPU: 7, Expected: &snapshot})
			if tc.uncertain {
				if !errors.Is(err, pbs.ErrUncertain) {
					t.Fatalf("expected uncertainty, got %v", err)
				}
			} else if err != nil || got.AvailableK8sCPU != 7 || got.AssignedK8sCPU != 8 {
				t.Fatalf("%v %v", got, err)
			}
		})
	}
}
