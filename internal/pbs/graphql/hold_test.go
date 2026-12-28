package graphql

import (
	"testing"

	"pbs-next-controller/internal/pbs"
)

func TestHoldUntilReleased(t *testing.T) {
	req := pbs.JobRequest{
		Name:              "hold-test",
		Queue:             "workq",
		NCPUs:             2,
		HoldUntilReleased: true,
	}

	if err := req.Validate(); err != nil {
		t.Fatal(err)
	}

	input := buildSubmitInput(req)

	if input["rerunnable"] != true {
		t.Fatal("placeholder must support qrerun")
	}
	args := input["commandArgs"].([]string)

	if len(args) != 1 || args[0] != "infinity" {
		t.Fatalf("unexpected command arguments: %v", args)
	}

	resources := input["resourcesRequested"].(map[string]any)

	if resources["jobPlacement"] != 5 {
		t.Fatalf("expected VScatter (5), got %v", resources["jobPlacement"])
	}
	if _, exists := resources["jobPlacementRescGroupName"]; exists {
		t.Fatal("placeholder must omit the placement group")
	}
	if _, exists := resources["jobResources"]; exists {
		t.Fatal("jobResources must be omitted when walltime is unset")
	}

}

func TestHoldRejectsFiniteSleep(t *testing.T) {
	req := pbs.JobRequest{
		Name:              "invalid-hold",
		Queue:             "workq",
		NCPUs:             2,
		SleepSeconds:      3600,
		HoldUntilReleased: true,
	}

	if req.Validate() == nil {
		t.Fatal("expected conflicting sleep configuration error")
	}
}

func TestWorkloadResources(t *testing.T) {
	req := pbs.JobRequest{Name: "pn-test", Queue: "workq", NCPUs: 4, HoldUntilReleased: true}
	for i, kind := range []string{"", pbs.WorkloadK8s} {
		req.WorkloadType = kind
		if err := req.Validate(); err != nil {
			t.Fatal(err)
		}
		res := buildSubmitInput(req)["resourcesRequested"].(map[string]any)
		custom := res["tasksResources"].([]map[string]any)[0]["customResources"].([]map[string]string)
		if res["tasksResources"].([]map[string]any)[0]["slots"] != 4 {
			t.Fatal("expected ncpus=4")
		}
		if len(custom) != i || (i == 1 && (custom[0]["name"] != "workload_type" || custom[0]["value"] != "k8s")) {
			t.Fatal(custom)
		}
	}
	req.WorkloadType = "pbs"
	if req.Validate() == nil {
		t.Fatal("unexpected type accepted")
	}
}

func TestPlaceholderOutputPolicy(t *testing.T) {
	for _, typ := range []string{"", pbs.WorkloadK8s} {
		for _, hold := range []bool{false, true} {
			req := exampleRequest()
			req.WorkloadType = typ
			if hold {
				req.HoldUntilReleased = true
				req.SleepSeconds = 0
				req.WalltimeSeconds = 0
			}
			if err := req.Validate(); err != nil {
				t.Fatal(err)
			}
			input := buildSubmitInput(req)
			for _, key := range []string{"keepFiles", "privateJobDir"} {
				value, present := input[key]
				if present != hold || (hold && value != true) {
					t.Errorf("hold=%t type=%q: %s=%v (present=%t)", hold, typ, key, value, present)
				}
			}
			for _, key := range []string{"outputPath", "errorPath", "stageOut"} {
				if _, ok := input[key]; ok {
					t.Errorf("unexpected %s in submission", key)
				}
			}
		}
	}
}
