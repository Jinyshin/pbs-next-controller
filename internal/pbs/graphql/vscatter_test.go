package graphql

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"

	"pbs-next-controller/internal/pbs"
)

func scatterRequest() pbs.JobRequest {
	return pbs.JobRequest{Name: "pn-eba579ded3c9495ba4428e2c1dcedf65", Queue: "workq", WorkloadType: pbs.WorkloadK8s, NCPUs: 3, HoldUntilReleased: true}
}

func TestP3C4GroupWire(t *testing.T) {
	const expected = `{"input":{"name":"pn-eba579ded3c9495ba4428e2c1dcedf65","queue":{"name":"workq"},"remoteCommand":"/bin/sleep","commandArgs":["infinity"],"keepFiles":true,"privateJobDir":true,"rerunnable":false,"resourcesRequested":{"taskCount":{"min":2,"max":2},"jobPlacement":5,"tasksResources":[{"index":"0","slots":3,"customResources":[{"name":"workload_type","value":"k8s"}]},{"index":"1","slots":3,"customResources":[{"name":"workload_type","value":"k8s"}]}]}}}`
	var want map[string]any
	if err := json.Unmarshal([]byte(expected), &want); err != nil {
		t.Fatal(err)
	}
	for name, reply := range map[string]string{
		"ok":        `{"data":{"createJob":{"node":{"jobId":"378.master","status":{"state":0}}}}}`,
		"partial":   `{"data":{"createJob":{"node":{"jobId":"378.master"},"error":{"errorCode":15023}}}}`,
		"truncated": `{"data":`,
		"missing":   `{"data":{"createJob":{}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				wire := readRequest(t, r)
				if wire.OperationName != "SubmitJob" || wire.Query != submitQuery || !reflect.DeepEqual(wire.Variables, want) {
					t.Errorf("unexpected group request: %v", wire.Variables)
				}
				fmt.Fprint(w, reply)
			})
			id, err := c.SubmitVScatter(t.Context(), scatterRequest(), 2)
			if calls.Load() != 1 {
				t.Fatalf("calls=%d", calls.Load())
			}
			if name == "ok" {
				if err != nil || id != "378.master" {
					t.Fatal(id, err)
				}
			} else if id != "" || !errors.Is(err, pbs.ErrUncertain) {
				t.Fatal(id, err)
			}
		})
	}
}

func TestP3C4InvalidGroupNoHTTP(t *testing.T) {
	c := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected mutation") })
	for _, n := range []int{-1, 0, 1, pbs.MaxVScatterChunks + 1, math.MaxInt} {
		if _, err := c.SubmitVScatter(t.Context(), scatterRequest(), n); !errors.Is(err, pbs.ErrNotStarted) {
			t.Fatal(n, err)
		}
	}
	for _, bad := range []func(*pbs.JobRequest){
		func(q *pbs.JobRequest) { q.NCPUs = math.MaxInt32 },
		func(q *pbs.JobRequest) { q.NCPUs = 0 },
		func(q *pbs.JobRequest) { q.Queue = "other" },
		func(q *pbs.JobRequest) { q.WorkloadType = "" },
		func(q *pbs.JobRequest) { q.Name = "pn-short" },
		func(q *pbs.JobRequest) { q.HoldUntilReleased = false; q.SleepSeconds = 1; q.WalltimeSeconds = 10 },
	} {
		q := scatterRequest()
		bad(&q)
		if _, err := c.SubmitVScatter(t.Context(), q, 2); !errors.Is(err, pbs.ErrNotStarted) {
			t.Fatal(q, err)
		}
	}
}

func TestP3C6B2EveryTask(t *testing.T) {
	for _, n := range []int{1, 2, 3, 12, pbs.MaxVScatterChunks} {
		req := scatterRequest()
		req.WalltimeSeconds = 120
		r := buildTaskInput(req, n)["resourcesRequested"].(map[string]any)
		tasks := r["tasksResources"].([]map[string]any)
		if len(tasks) != n {
			t.Fatalf("tasks=%d, want %d", len(tasks), n)
		}
		for i, task := range tasks {
			cr := task["customResources"].([]map[string]string)
			if task["index"] != fmt.Sprint(i) || task["slots"] != 3 || len(cr) != 1 || len(cr[0]) != 2 ||
				cr[0]["name"] != "workload_type" || cr[0]["value"] != "k8s" {
				t.Fatalf("task %d of %d: %v", i, n, task)
			}
		}
	}
}
