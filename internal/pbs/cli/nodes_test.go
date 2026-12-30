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
	return call{"pbsnodes", []string{"-av", "-F", "json"}, fmt.Sprintf(`{"nodes":{"master":{"state":"free"},"k8s-worker02":{"Mom":"master","state":"free","resources_available":{"ncpus":%s},"resources_assigned":{%s}}}}`, total, assigned), nil}
}

func TestNodes(t *testing.T) {
	for _, tc := range []struct {
		assigned string
		want     int
	}{{"", 0}, {`"ncpus":6`, 6}} {
		c := scripted(t, nodes(`"6"`, tc.assigned))
		got, err := c.ListNodes(context.Background())
		if err != nil || len(got) != 1 {
			t.Fatalf("%+v: %v", got, err)
		}
		want := pbs.VNode{Name: "k8s-worker02", Worker: "worker02", State: "free", Mom: "master", AvailableNCPUs: 6, AssignedNCPUs: tc.want}
		if got[0] != want {
			t.Fatalf("got %+v, want %+v", got[0], want)
		}
	}
	for _, fromTo := range [][2]string{
		{`"ncpus":6`, `"other":6`}, {`"k8s-worker02"`, `"unmanaged"`}, {`"ncpus":6`, `"ncpus":null`},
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
	before := nodes("6", `"ncpus":2`)
	qmgr := call{"qmgr", []string{"-c", "set node k8s-worker02 resources_available.ncpus=5"}, "", nil}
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
		{"update", "k8s-worker02", 5, []call{before, qmgr, nodes("5", `"ncpus":2`)}, nil, true},
		{"mismatch", "k8s-worker02", 5, []call{before, qmgr, before}, pbs.ErrUncertain, false},
		{"read failure", "k8s-worker02", 5, []call{before, qmgr, {"pbsnodes", before.args, "", context.DeadlineExceeded}}, pbs.ErrUncertain, false},
		{"timeout with observation", "k8s-worker02", 5, []call{before, {"qmgr", qmgr.args, "", context.DeadlineExceeded}, nodes("5", "")}, pbs.ErrUncertain, false},
		{"unauthorized", "k8s-worker02", 5, []call{before, {"qmgr", qmgr.args, "", pbs.ErrPermission}}, pbs.ErrPermission, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := scripted(t, tc.calls...)
			v, err := c.UpdateNode(context.Background(), pbs.NodeUpdate{VNode: tc.vnode, NCPUs: tc.target})
			if tc.success != (err == nil) || tc.kind != nil && !errors.Is(err, tc.kind) {
				t.Fatalf("%+v, %v", v, err)
			}
			if tc.success && (v.AvailableNCPUs != tc.target || v.AssignedNCPUs != 2) {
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
		{"offline", `"ncpus":0`, 0, false},
		{"down, offline", "", 0, false},
		{"offline,job-busy", `"ncpus":2`, 2, false},
		{"offline", `"ncpus":"invalid"`, 0, true},
		{"not-offline", "", 0, true},
	} {
		t.Run(tc.state+tc.assigned, func(t *testing.T) {
			f := nodes("8", "")
			f.reply = strings.Replace(f.reply, `"master":{"state":"free"}`, fmt.Sprintf(`"k8s-worker01":{"Mom":"master","state":%q,"resources_available":{"ncpus":8},"resources_assigned":{%s}}`, tc.state, tc.assigned), 1)
			c := scripted(t, f)
			c.workers["k8s-worker01"] = "worker01"
			got, err := c.ListNodes(context.Background())
			if tc.invalid {
				if !errors.Is(err, pbs.ErrProtocol) {
					t.Fatalf("expected protocol error, got %v", err)
				}
				return
			}
			if err != nil || len(got) != 2 || !got[0].IsOffline() || got[0].AssignedNCPUs != tc.want || got[1].IsOffline() || got[1].Worker != "worker02" {
				t.Fatalf("nodes=%+v err=%v", got, err)
			}
		})
	}
}

func TestUpdateNodeRefusesOffline(t *testing.T) {
	f := nodes("8", "")
	f.reply = strings.ReplaceAll(f.reply, `"free"`, `"offline"`)
	c := scripted(t, f) // Only pbsnodes is expected. A qmgr call fails the test.
	_, err := c.UpdateNode(context.Background(), pbs.NodeUpdate{VNode: "k8s-worker02", NCPUs: 4})
	if !errors.Is(err, pbs.ErrVNodeOffline) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestUpdateNodeRefusesBelowAssigned(t *testing.T) {
	c := scripted(t, nodes("8", `"ncpus":8`))
	_, err := c.UpdateNode(t.Context(), pbs.NodeUpdate{
		VNode: "k8s-worker02",
		NCPUs: 7,
	})
	if err == nil {
		t.Fatal("capacity below assigned CPUs must be rejected")
	}
}

func TestTargetVNodeIgnoresUnavailableSibling(t *testing.T) {
	c := scripted(t, nodes("8", `"ncpus":8`))
	c.workers["k8s-worker01"] = "worker01"

	node, err := c.GetVNode(t.Context(), "k8s-worker02")
	if err != nil || !node.IsHealthy() || node.AssignedNCPUs != 8 {
		t.Fatalf("node=%+v err=%v", node, err)
	}
}

func TestB2WorkloadTypes(t *testing.T) {
	for _, v := range []string{`"k8s"`, `["k8s"]`, `"pbs,k8s"`, `["pbs","k8s"]`, `"pbs"`, `null`, `[]`, `123`, `["k8s",null]`} {
		fixture := nodes("8", `"ncpus":0`)
		fixture.reply = strings.Replace(fixture.reply, `"ncpus":8`, `"ncpus":8,"workload_type":`+v, 1)
		got, err := scripted(t, fixture).ListNodes(t.Context())
		if err != nil || len(got) != 1 || got[0].K8sOnly != (v == `"k8s"` || v == `["k8s"]`) {
			t.Fatal(v, got, err)
		}
	}
}

func TestB2RecheckBeforeWrite(t *testing.T) {
	for _, v := range []string{`"ncpus":8`, `"ncpus":8,"workload_type":"pbs,k8s"`, `"ncpus":8,"workload_type":"k8s"`} {
		fixture := nodes("8", `"ncpus":1`)
		if !strings.HasSuffix(v, `"k8s"`) {
			fixture = nodes("8", `"ncpus":0`)
		}
		fixture.reply = strings.Replace(fixture.reply, `"ncpus":8`, v, 1)
		_, err := scripted(t, fixture).UpdateNode(t.Context(), pbs.NodeUpdate{VNode: "k8s-worker02", NCPUs: 5, RequireIdleK8sOnly: true})
		if err == nil {
			t.Fatal("unsafe write permitted", v)
		}
	}
}
