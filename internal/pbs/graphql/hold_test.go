package graphql

import (
	"testing"

	"pbs-next-controller/internal/pbs"
)

func TestHoldUntilReleased(t *testing.T) {
	req := pbs.JobRequest{
		Name:              "hold-test",
		Queue:             "workq",
		K8sCPU:            2,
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
		K8sCPU:            2,
		SleepSeconds:      3600,
		HoldUntilReleased: true,
	}

	if req.Validate() == nil {
		t.Fatal("expected conflicting sleep configuration error")
	}
}
