package cli

import (
	"strings"
	"testing"
)

func TestP3C5History(t *testing.T) {
	raw := strings.Replace(scatterReply, `"R"`, `"F"`, 1)
	for _, tc := range []struct {
		name, from, to string
		valid          bool
	}{
		{"finished", "<jsdl-hpcpa:Executable>/bin/sleep</jsdl-hpcpa:Executable>", "", true},
		{"wrong_cpu", "ncpus=1:workload_type", "ncpus=2:workload_type", false},
		{"command", "/bin/sleep", "/bin/other", false},
		{"rerun", `"run_count":1`, `"run_count":2`, false},
		{"session", `"session_id":"123"`, `"session_id":0`, false},
		{"duplicate", "worker02", "worker01", false},
		{"owner", "pbsworks@master", "other@master", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := scripted(t, scatterCall(strings.Replace(raw, tc.from, tc.to, 1)))
			c.workers = p3c2Workers()
			a, err := c.GetVScatterAllocation(t.Context(), scatterRequest())
			if tc.valid != (err == nil) || (err == nil && (a.SessionID != 123 || len(a.Placements) != 2 || a.PBSState != "F")) {
				t.Fatal(a, err)
			}
		})
	}
}
