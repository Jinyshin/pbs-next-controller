package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"pbs-next-controller/internal/pbs"
)

// Unexpected adapter calls panic via the embedded nil interfaces.
type jobStub struct {
	pbs.JobClient
	request pbs.JobRequest
	err     error
}

func (s *jobStub) SubmitJob(ctx context.Context, req pbs.JobRequest) (pbs.JobID, error) {
	s.request = req
	return "12.master", s.err
}

type nodeStub struct {
	LocalClient
	change pbs.NodeUpdate
}

func (s *nodeStub) UpdateNode(ctx context.Context, change pbs.NodeUpdate) (pbs.VNode, error) {
	s.change = change
	return pbs.VNode{Name: change.VNode, AvailableK8sCPU: change.K8sCPU}, nil
}

func TestSubmit(t *testing.T) {
	args := strings.Fields("jobs submit --name demo --queue workq --k8s-cpu 6 --sleep-seconds 900 --walltime-seconds 1200")
	jobs := &jobStub{}
	clients := Clients{Jobs: func() (pbs.JobClient, error) { return jobs, nil }}
	var out, diag bytes.Buffer
	if code := Run(context.Background(), args, &out, &diag, clients); code != 0 {
		t.Fatalf("exit %d, stderr %q", code, diag.String())
	}
	want := pbs.JobRequest{Name: "demo", Queue: "workq", K8sCPU: 6, SleepSeconds: 900, WalltimeSeconds: 1200}
	if jobs.request != want || out.String() != "{\"jobId\":\"12.master\"}\n" || diag.Len() != 0 {
		t.Fatalf("request %+v, stdout %q, stderr %q", jobs.request, out.String(), diag.String())
	}
	jobs.err = errors.New("outcome uncertain")
	out.Reset()
	if code := Run(context.Background(), args, &out, &diag, clients); code != 1 || out.Len() != 0 || !strings.Contains(diag.String(), "outcome uncertain") {
		t.Fatalf("failed submit: exit %d, stdout %q, stderr %q", code, out.String(), diag.String())
	}
}

func TestSetCPUExplicitZero(t *testing.T) {
	nodes := &nodeStub{}
	clients := Clients{Local: func() (LocalClient, error) { return nodes, nil }}
	var out, diag bytes.Buffer
	code := Run(context.Background(), strings.Fields("nodes set-cpu --vnode k8s-worker01 --k8s-cpu 0"), &out, &diag, clients)
	if code != 0 || nodes.change != (pbs.NodeUpdate{VNode: "k8s-worker01", K8sCPU: 0}) || !json.Valid(out.Bytes()) {
		t.Fatalf("exit %d, change %+v, stdout %q, stderr %q", code, nodes.change, out.String(), diag.String())
	}
}

func TestInvalidInputDoesNotOpenClients(t *testing.T) {
	for _, line := range []string{"", "jobs", "unknown group", "jobs delete --id 7", "jobs get", "jobs list extra", "jobs submit --name demo", "nodes set-cpu --vnode k8s-worker02", "nodes list --wrong"} {
		t.Run(line, func(t *testing.T) {
			var out, diag bytes.Buffer
			code := Run(context.Background(), strings.Fields(line), &out, &diag, Clients{})
			if code != 2 || out.Len() != 0 || diag.Len() == 0 {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out.String(), diag.String())
			}
		})
	}
}

func TestHelpWithoutClients(t *testing.T) {
	for _, line := range []string{"--help", "jobs submit -h", "jobs list --help"} {
		var out, diag bytes.Buffer
		if code := Run(context.Background(), strings.Fields(line), &out, &diag, Clients{}); code != 0 || out.Len() == 0 || diag.Len() != 0 {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", line, code, out.String(), diag.String())
		}
	}
}

func (s *jobStub) GetJob(_ context.Context, id pbs.JobID) (pbs.Job, error) {
	return pbs.Job{ID: id}, nil
}

func (s *jobStub) ListJobs(context.Context) ([]pbs.Job, error) {
	return []pbs.Job{}, nil
}

func (s *jobStub) DeleteJob(_ context.Context, id pbs.JobID) (pbs.DeleteResult, error) {
	if id != "15.master" {
		return "", errors.New("incorrect ID")
	}
	return pbs.DeleteRequested, nil
}

func (s *nodeStub) GetAllocation(_ context.Context, id pbs.JobID) (pbs.AllocationResult, error) {
	return pbs.AllocationResult{JobID: id, PBSState: "Q", Status: "pending"}, nil
}

func (s *nodeStub) ListNodes(context.Context) ([]pbs.VNode, error) {
	return []pbs.VNode{}, nil
}

func TestReadAndDeleteRouting(t *testing.T) {
	jobs := Clients{Jobs: func() (pbs.JobClient, error) { return &jobStub{}, nil }}
	local := Clients{Local: func() (LocalClient, error) { return &nodeStub{}, nil }}
	for _, tc := range []struct {
		args    string
		clients Clients
		want    string
	}{
		{"jobs get --id 15.master", jobs, `"jobId":"15.master"`},
		{"jobs list", jobs, "[]"},
		{"jobs delete --id 15.master", jobs, `{"jobId":"15.master","status":"requested"}`},
		{"jobs allocation --id 15.master", local, `{"jobId":"15.master","pbsState":"Q","status":"pending"}`},
		{"nodes list", local, "[]"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			var out, diag bytes.Buffer
			if code := Run(context.Background(), strings.Fields(tc.args), &out, &diag, tc.clients); code != 0 || !strings.Contains(out.String(), tc.want) || !json.Valid(out.Bytes()) || diag.Len() != 0 {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out.String(), diag.String())
			}
		})
	}
}
