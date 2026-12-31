package cli

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"pbs-next-controller/internal/pbs"
)

// Synthetic controller placeholder using the exec_vnode shape from job 378.
// The native sleep-16 probe itself must not pass placeholder validation.
const scatterReply = `{"Jobs":{"88.master":{
	"Job_Name":"pn-poduid","Job_Owner":"pbsworks@master","job_state":"R",
	"Resource_List":{"select":"2:ncpus=1:workload_type=k8s","place":"vscatter","ncpus":2},
	"run_count":1,"session_id":"123","exec_host":"master/0+master/1",
	"executable":"<jsdl-hpcpa:Executable>/bin/sleep</jsdl-hpcpa:Executable>",
	"argument_list":"<jsdl-hpcpa:Argument>infinity</jsdl-hpcpa:Argument>",
	"exec_vnode":"` + p3c2Job378 + `"}}}`

func scatterCall(reply string) call {
	return call{"qstat", []string{"-x", "-f", "-F", "json", "88.master"}, reply, nil}
}

func scatterRequest() pbs.VScatterRequest {
	return pbs.VScatterRequest{JobID: "88.master", Name: "pn-poduid", Owner: "pbsworks", Chunks: 2, CPUsPerChunk: 1}
}

func TestP3C3OneRead(t *testing.T) {
	req := scatterRequest()
	for _, state := range []string{"Q", "H", "W", "R", "E", "F"} {
		t.Run(state, func(t *testing.T) {
			raw := strings.Replace(scatterReply, `"R"`, `"`+state+`"`, 1)
			if state == "F" {
				raw = `{"Jobs":{"88.master":{"Job_Name":"pn-poduid","Job_Owner":"pbsworks@second","job_state":"F"}}}`
			}
			c := scripted(t, scatterCall(raw))
			c.workers = p3c2Workers()
			got, err := c.GetVScatterAllocation(t.Context(), req)
			want := pbs.VScatterAllocation{Request: req, PBSState: state}
			if state == "R" {
				want.SessionID = 123
				want.Placements = []pbs.VScatterChunk{
					{VNode: "k8s-worker01", Worker: "worker01", NCPUs: 1},
					{VNode: "k8s-worker02", Worker: "worker02", NCPUs: 1},
				}
			}
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
	c := scripted(t, scatterCall(scatterReply))
	c.workers = p3c2Workers()
	if _, err := c.GetAllocation(t.Context(), req.JobID); !errors.Is(err, pbs.ErrProtocol) {
		t.Fatalf("single-Pod reader must reject vscatter: %v", err)
	}
}

func TestP3C3RejectRead(t *testing.T) {
	for _, tc := range []struct{ name, from, to string }{
		{"wrong_id", "88.master", "89.master"},
		{"wrong_owner", "pbsworks@master", "bob@master"},
		{"wrong_name", "pn-poduid", "other"},
		{"bad_state", `"R"`, `"S"`},
		{"wrong_place", `"vscatter"`, `"scatter"`},
		{"implicit_type", ":workload_type=k8s", ""},
		{"wrong_type", "workload_type=k8s", "workload_type=pbs"},
		{"wrong_shape", "2:ncpus=1", "1:ncpus=2"},
		{"wrong_total", `"ncpus":2`, `"ncpus":1`},
		{"rerun", `"run_count":1`, `"run_count":2`},
		{"no_session", `"123"`, "null"},
		{"command", "/bin/sleep", "/usr/bin/sleep"},
		{"duration", "infinity", "16"},
		{"extra_argument", "</jsdl-hpcpa:Argument>", "</jsdl-hpcpa:Argument><Argument>x</Argument>"},
		{"no_placement", p3c2Job378, ""},
		{"second_invalid", "k8s-worker02", "k8s-unknown"},
		{"bad_json", "{", "["},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(scatterReply, tc.from, tc.to, 1)
			c := scripted(t, scatterCall(raw))
			c.workers = p3c2Workers()
			got, err := c.GetVScatterAllocation(t.Context(), scatterRequest())
			if !errors.Is(err, pbs.ErrProtocol) || !reflect.DeepEqual(got, pbs.VScatterAllocation{}) {
				t.Fatalf("%+v %v", got, err)
			}
		})
	}
	c := scripted(t)
	c.workers = p3c2Workers()
	req := scatterRequest()
	req.Chunks = 1
	if _, err := c.GetVScatterAllocation(t.Context(), req); err == nil {
		t.Fatal("invalid request reached qstat")
	}
	failed := scatterCall("")
	failed.err = pbs.ErrNotFound
	c = scripted(t, failed)
	c.workers = p3c2Workers()
	if _, err := c.GetVScatterAllocation(t.Context(), scatterRequest()); !errors.Is(err, pbs.ErrNotFound) {
		t.Fatal(err)
	}
}

func BenchmarkP3C3MockRead(b *testing.B) {
	body := []byte(scatterReply)
	c := Client{workers: p3c2Workers(), run: func(context.Context, string, ...string) ([]byte, error) { return body, nil }}
	req := scatterRequest()
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		got, err := c.GetVScatterAllocation(ctx, req)
		if err != nil || len(got.Placements) != 2 {
			b.Fatal(err)
		}
	}
}

func TestP3C6B2Select(t *testing.T) {
	const compact = "2:ncpus=1:workload_type=k8s"
	const one = "1:ncpus=1:workload_type=k8s"
	const other = "1:workload_type=k8s:ncpus=1"
	for _, tc := range []struct {
		name, selectValue, nodes string
		valid                    bool
	}{
		{"compact", compact, "2", true}, {"compact_reordered", "2:workload_type=k8s:ncpus=1", "2", true},
		{"explicit", one + "+" + one, "2", true}, {"explicit_reordered", other + "+" + one, `"2"`, true},
		{"job379", one + "+1:ncpus=1", "2", false}, {"missing_first", "1:ncpus=1+" + one, "2", false},
		{"mixed", one + "+1:ncpus=1:workload_type=pbs", "2", false},
		{"wrong_count", one + "+" + one, "3", false}, {"short", one, "2", false},
		{"extra", one + "+" + one + "+" + one, "2", false}, {"duplicate_key", one + "+" + one + ":workload_type=k8s", "2", false},
		{"wrong_cpu", one + "+1:ncpus=2:workload_type=k8s", "2", false},
		{"host", one + "+" + one + ":host=worker01", "2", false}, {"trailing", one + "+" + one + "+", "2", false},
		{"leading_zero", one + "+0" + one, "2", false}, {"empty", one + "++" + one, "2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, state := range []string{"Q", "R", "F"} {
				body := strings.Replace(scatterReply, compact, tc.selectValue, 1)
				body = strings.Replace(body, `"ncpus":2`, `"ncpus":2,"nodect":`+tc.nodes, 1)
				body = strings.Replace(body, `"R"`, `"`+state+`"`, 1)
				client := scripted(t, scatterCall(body))
				client.workers = p3c2Workers()
				got, err := client.GetVScatterAllocation(t.Context(), scatterRequest())
				if tc.valid {
					if err != nil || got.PBSState != state {
						t.Fatal(state, got, err)
					}
				} else if !errors.Is(err, pbs.ErrProtocol) || !reflect.DeepEqual(got, pbs.VScatterAllocation{}) {
					t.Fatal(state, got, err)
				}
			}
		})
	}
}
func BenchmarkP3C6B2Select(b *testing.B) {
	for _, v := range []struct{ name, s string }{
		{"compact", "2:ncpus=1:workload_type=k8s"},
		{"expanded", "1:ncpus=1:workload_type=k8s+1:ncpus=1:workload_type=k8s"},
	} {
		b.Run(v.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !matchesScatterSelect(v.s, 2, 1) {
					b.Fatal(v.s)
				}
			}
		})
	}
}
