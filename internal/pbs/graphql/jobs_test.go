package graphql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"pbs-next-controller/internal/pbs"
)

func exampleRequest() pbs.JobRequest {
	return pbs.JobRequest{Name: "pbs-next-demo", Queue: "workq", NCPUs: 6, SleepSeconds: 900, WalltimeSeconds: 1200}
}

func TestSubmitUsesBoundVariables(t *testing.T) {
	req := exampleRequest()
	req.Name = "test \"quoted\""
	const wantJSON = `{"input":{"name":"test \"quoted\"","queue":{"name":"workq"},"remoteCommand":"/bin/sleep","commandArgs":["900"],"resourcesRequested":{"taskCount":{"min":1,"max":1},"jobPlacement":5,"tasksResources":[{"index":"0","slots":6,"customResources":[]}],"jobResources":{"index":"","wallClockTime":1200}}}}`
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		wire := readRequest(t, r)
		var want map[string]any
		if err := json.Unmarshal([]byte(wantJSON), &want); err != nil {
			t.Error(err)
		}
		if wire.OperationName != "SubmitJob" || !strings.Contains(wire.Query, "createJob(input: $input)") || strings.Contains(wire.Query, req.Name) || !reflect.DeepEqual(wire.Variables, want) {
			t.Errorf("unexpected submit request: %+v", wire)
		}
		fmt.Fprint(w, `{"data":{"createJob":{"node":{"jobId":"2719.pbs","status":{"state":0}},"error":null}}}`)
	})
	id, err := c.SubmitJob(context.Background(), req)
	if id != "2719.pbs" || err != nil {
		t.Fatalf("id=%s err=%v", id, err)
	}
}

func TestSubmitPayloadError(t *testing.T) {
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"createJob":{"error":{"errorCode":15007,"errorMessage":"Permission denied"}}}}`)
	})
	_, err := c.SubmitJob(context.Background(), exampleRequest())
	if !errors.Is(err, pbs.ErrPermission) || !strings.Contains(err.Error(), "15007") {
		t.Fatal(err)
	}
}

func TestGetJob(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fields string
		state0 bool
		kind   error
	}{
		{"state zero", `"node":{"jobId":"23.pbs","status":{"state":0}}`, true, nil},
		{"state null", `"node":{"jobId":"23.pbs","status":{"state":null}}`, false, nil},
		{"null node", `"node":null`, false, pbs.ErrProtocol},
		{"wrong ID", `"node":{"jobId":"11.pbs"}`, false, pbs.ErrProtocol},
		{"not found", `"error":{"errorCode":"15001","errorMessage":"Unknown Job Id"}`, false, pbs.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				wire := readRequest(t, r)
				if wire.OperationName != "GetJob" || wire.Variables["id"] != "23.pbs" {
					t.Error(wire)
				}
				fmt.Fprintf(w, `{"data":{"job":{%s}}}`, tc.fields)
			})
			job, err := c.GetJob(context.Background(), "23.pbs")
			if !errors.Is(err, tc.kind) {
				t.Fatal(err)
			}
			if tc.kind == nil && (job.ID != "23.pbs" || (job.StateCode != nil) != tc.state0 || (tc.state0 && *job.StateCode != 0)) {
				t.Fatalf("job=%+v", job)
			}
		})
	}
}

func TestListJobs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pages []string
		ids   []pbs.JobID
		kind  error
	}{
		{"empty", []string{`{"edges":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}`}, []pbs.JobID{}, nil},
		{"two pages", []string{`{"edges":[{"node":{"jobId":"1.pbs"}}],"pageInfo":{"hasNextPage":true,"endCursor":"MQA="}}`, `{"edges":[{"node":{"jobId":"2.pbs"}}],"pageInfo":{"hasNextPage":false}}`}, []pbs.JobID{"1.pbs", "2.pbs"}, nil},
		{"repeated cursor", []string{`{"edges":[],"pageInfo":{"hasNextPage":true,"endCursor":"MQA="}}`, `{"edges":[],"pageInfo":{"hasNextPage":true,"endCursor":"MQA="}}`}, nil, pbs.ErrProtocol},
		{"missing cursor", []string{`{"edges":[],"pageInfo":{"hasNextPage":true}}`}, nil, pbs.ErrProtocol},
		{"null edge list", []string{`{"edges":null,"pageInfo":{"hasNextPage":false}}`}, nil, pbs.ErrProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var index atomic.Int32
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				wire := readRequest(t, r)
				i := int(index.Add(1)) - 1
				if i >= len(tc.pages) {
					t.Error("unexpected page request")
					w.WriteHeader(400)
					return
				}
				from, ok := wire.Variables["from"]
				if wire.OperationName != "ListJobs" || wire.Variables["count"] != float64(50) || (i == 0 && ok) || (i > 0 && from != "MQA=") {
					t.Error(wire)
				}
				fmt.Fprintf(w, `{"data":{"jobs":%s}}`, tc.pages[i])
			})
			out, err := c.ListJobs(context.Background())
			if !errors.Is(err, tc.kind) || int(index.Load()) != len(tc.pages) {
				t.Fatalf("pages=%d err=%v", index.Load(), err)
			}
			if tc.kind == nil {
				if out == nil || len(out) != len(tc.ids) {
					t.Fatal(out)
				}
				for i := range out {
					if out[i].ID != tc.ids[i] {
						t.Fatal(out)
					}
				}
			}
		})
	}
}

func TestDeleteOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fields string
		result pbs.DeleteResult
		kind   error
	}{
		{"requested", `"node":{"jobId":"23.pbs"}`, pbs.DeleteRequested, nil},
		{"already finished", `"error":{"jobId":"23.pbs","errorCode":15139,"errorMessage":"Job has finished"}`, pbs.DeleteAlreadyFinished, nil},
		{"permission error", `"error":{"jobId":"23.pbs","errorCode":"15007","errorMessage":"denied"}`, "", pbs.ErrPermission},
		{"missing", `"error":{"errorCode":15001,"errorMessage":"unknown job"}`, "", pbs.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				wire := readRequest(t, r)
				if wire.OperationName != "DeleteJob" || wire.Variables["id"] != "23.pbs" {
					t.Error(wire)
				}
				fmt.Fprintf(w, `{"data":{"deleteJob":{%s}}}`, tc.fields)
			})
			result, err := c.DeleteJob(context.Background(), "23.pbs")
			if result != tc.result || !errors.Is(err, tc.kind) {
				t.Fatalf("result=%s error=%v", result, err)
			}
		})
	}
}

func TestSubmitRejectionBoundary(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		rejected bool
	}{
		{"unauthorized", 401, "", true},
		{"forbidden", 403, "", true},
		{"PBS permission", 200, `{"data":{"createJob":{"error":{"errorCode":15007}}}}`, true},
		{"bad execution user", 200, `{"data":{"createJob":{"node":null,"error":{"errorCode":15023,"errorMessage":"Bad UID for job execution"}}}}`, true},
		{"bad execution user with node", 200, `{"data":{"createJob":{"node":{"jobId":"10.pbs"},"error":{"errorCode":15023}}}}`, false},
		{"bad execution user with ID", 200, `{"data":{"createJob":{"error":{"jobId":"10.pbs","errorCode":"15023"}}}}`, false},
		{"partial result", 200, `{"data":{"createJob":{"node":{"jobId":"1.pbs"},"error":{"errorCode":15007}}}}`, false},
		{"field permission", 200, `{"data":null,"errors":[{"path":["createJob","node"],"extensions":{"code":"FORBIDDEN"}}]}`, false},
		{"gateway", 502, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			})
			_, err := c.SubmitJob(t.Context(), exampleRequest())
			if err == nil || errors.Is(err, pbs.ErrNotStarted) || errors.Is(err, pbs.ErrSubmitRejected) != tc.rejected ||
				errors.Is(err, pbs.ErrUncertain) == tc.rejected {
				t.Fatalf("unexpected submit outcome: %v", err)
			}
		})
	}
}

func TestDeletePermissionBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, body        string
		denied, uncertain bool
	}{
		{"this job", `"node":null,"error":{"jobId":"314.master","errorCode":"15007"}`, true, false},
		{"other job", `"error":{"jobId":"3.master","errorCode":15007}`, false, true},
		{"no id", `"error":{"errorCode":15007}`, false, false},
		{"partial result", `"node":{"jobId":"314.master"},"error":{"jobId":"314.master","errorCode":15007}`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writes atomic.Int32
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				req := readRequest(t, r)
				if req.OperationName == "GetJob" {
					fmt.Fprint(w, `{"data":{"job":{"node":{"jobId":"314.master"}}}}`)
					return
				}
				if req.OperationName != "DeleteJob" || req.Variables["id"] != "314.master" {
					t.Error("unexpected delete")
				}
				writes.Add(1)
				fmt.Fprintf(w, `{"data":{"deleteJob":{%s}}}`, tc.body)
			})
			result, err := c.DeleteJob(t.Context(), "314.master")
			if err == nil || result != "" || writes.Load() != 1 || errors.Is(err, pbs.ErrDeleteDenied) != tc.denied ||
				errors.Is(err, pbs.ErrUncertain) != tc.uncertain || (tc.denied && !errors.Is(err, pbs.ErrPermission)) {
				t.Fatalf("unexpected delete: result=%q err=%v writes=%d", result, err, writes.Load())
			}
		})
	}
}
