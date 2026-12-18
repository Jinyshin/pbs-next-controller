//go:build pbsnext_fault_injection

package graphql

import (
	"encoding/json"
	"log"
	"os"
	"sync/atomic"

	"pbs-next-controller/internal/pbs"
)

var t07Injected atomic.Bool

func t07DropResponse(body, data []byte) bool {
	target := os.Getenv("PBS_NEXT_T07_JOB_NAME")
	if target == "" {
		return false
	}

	var request struct {
		OperationName string
		Variables     struct {
			Input struct {
				Name string
			}
		}
	}

	if json.Unmarshal(body, &request) != nil ||
		request.OperationName != "SubmitJob" ||
		request.Variables.Input.Name != target {
		return false
	}

	var response struct {
		CreateJob struct {
			Node struct {
				JobID pbs.JobID `json:"jobId"`
			}
			Error json.RawMessage
		}
	}

	if json.Unmarshal(data, &response) != nil {
		return false
	}

	if len(response.CreateJob.Error) != 0 &&
		string(response.CreateJob.Error) != "null" {
		return false
	}

	id := response.CreateJob.Node.JobID
	if id.Validate() != nil {
		return false
	}

	if !t07Injected.CompareAndSwap(false, true) {
		return false
	}

	log.Printf("[FAULT-T07] Dropped successful submit response: name=%s jobID=%s",
		target, id)

	return true
}
