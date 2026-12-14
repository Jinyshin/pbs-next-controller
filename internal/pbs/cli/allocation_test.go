package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"pbs-next-controller/internal/pbs"
)

type call struct {
	program string
	args    []string
	reply   string
	err     error
}

func scripted(t *testing.T, calls ...call) *Client {
	t.Helper()
	pos := 0
	t.Cleanup(func() {
		if pos != len(calls) {
			t.Errorf("executed %d of %d expected calls", pos, len(calls))
		}
	})
	return &Client{binDir: "/mock/bin", workers: map[string]string{"k8s-worker02": "worker02"}, run: func(ctx context.Context, cmd string, args ...string) ([]byte, error) {
		t.Helper()
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("no command deadline")
		}
		if pos >= len(calls) {
			t.Fatalf("unexpected call: %s %q", cmd, args)
		}
		next := calls[pos]
		pos++
		if cmd != filepath.Join("/mock/bin", next.program) || !reflect.DeepEqual(args, next.args) {
			t.Fatalf("unexpected call: %s %q", cmd, args)
		}
		return []byte(next.reply), next.err
	}}
}

func TestAllocation(t *testing.T) {
	const full pbs.JobID = "10.pbs-next-master"
	raw := "(k8s-worker02:k8s_cpu=6:mem=1gb:ncpus=1)"
	for _, tc := range []struct{ state, exec, status string }{
		{"R", raw, "allocated"}, {"Q", raw, "pending"}, {"H", "", "pending"}, {"W", "", "pending"},
		{"R", "", "pending"}, {"E", raw, "releasing"}, {"F", raw, "inactive"}, {"S", raw, ""},
		{"R", "(k8s-worker02:ncpus=1)+(" + raw + ")", ""}, {"R", "(k8s-worker02:ncpus=1+k8s-worker02:k8s_cpu=6)", ""},
		{"R", "(unknown:k8s_cpu=6:ncpus=1)", ""}, {"R", "(k8s-worker02:ncpus=2:ncpus=1:k8s_cpu=6)", ""},
		{"R", "(k8s-worker02:ncpus=1)", ""}, {"R", "(k8s-worker02:ncpus=1:k8s_cpu=0)", ""},
		{"R", "(k8s-worker02:ncpus=1:k8s_cpu=1.5)", ""}, {"R", "malformed", ""},
	} {
		t.Run(tc.state+tc.exec, func(t *testing.T) {
			job := map[string]string{"job_state": tc.state, "exec_host": "pbs-next-master/0"}
			if tc.exec != "" {
				job["exec_vnode"] = tc.exec
			}
			payload, _ := json.Marshal(map[string]any{"Jobs": map[string]any{"3.other": map[string]string{"job_state": "R", "exec_vnode": raw}, string(full): job}})
			c := scripted(t, call{"qstat", []string{"-x", "-f", "-F", "json", string(full)}, string(payload), nil})
			got, err := c.GetAllocation(context.Background(), full)
			if (err != nil) != (tc.status == "") || got.Status != tc.status {
				t.Fatalf("%+v, %v", got, err)
			}
			if tc.status != "" && (got.JobID != full || got.PBSState != tc.state) {
				t.Fatalf("lost id/state: %+v", got)
			}
			if tc.status == "allocated" {
				if got.NCPUs != 1 || got.K8sCPU != 6 || got.Worker != "worker02" || got.VNode != "k8s-worker02" || got.RawExecVNode != raw {
					t.Fatal(got)
				}
			} else if got.VNode != "" || got.Worker != "" || got.RawExecVNode != "" {
				t.Fatal(got)
			}
		})
	}
	c := scripted(t)
	if _, err := c.GetAllocation(context.Background(), "10"); err == nil {
		t.Fatal("accepted short ID")
	}
	c = scripted(t, call{"qstat", []string{"-x", "-f", "-F", "json", string(full)}, `{"Jobs":{"other":{"job_state":"Q"}}}`, nil})
	if _, err := c.GetAllocation(context.Background(), full); !errors.Is(err, pbs.ErrProtocol) {
		t.Fatal(err)
	}
}

func TestCommandExit(t *testing.T) {
	for _, tc := range []struct {
		tool, msg string
		kind      error
	}{{"qstat", "Unknown Job Id 3.test", pbs.ErrNotFound}, {"qmgr", "Unauthorized Request", pbs.ErrPermission}, {"qstat", "server unavailable", nil}} {
		t.Run(tc.msg, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.tool)
			if err := os.WriteFile(path, []byte("#!/bin/sh\necho '"+tc.msg+"' >&2\nexit 153\n"), 0700); err != nil {
				t.Fatal(err)
			}
			_, err := runCommand(context.Background(), path)
			if err == nil || (tc.kind != nil && !errors.Is(err, tc.kind)) || (tc.kind == nil && errors.Is(err, pbs.ErrNotFound)) {
				t.Fatal(err)
			}
		})
	}
}
