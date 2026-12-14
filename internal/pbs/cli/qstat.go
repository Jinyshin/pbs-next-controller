package cli

import (
	"context"
	"encoding/json"
	"fmt"

	"pbs-next-controller/internal/pbs"
)

func (c *Client) GetAllocation(ctx context.Context, id pbs.JobID) (pbs.AllocationResult, error) {
	var result pbs.AllocationResult
	if err := id.Validate(); err != nil {
		return result, err
	}
	out, err := c.command(ctx, "qstat", "-x", "-f", "-F", "json", string(id))
	if err != nil {
		return result, err
	}
	var response struct {
		Jobs map[string]struct {
			State     string `json:"job_state"`
			ExecVNode string `json:"exec_vnode"`
		}
	}
	if err := json.Unmarshal(out, &response); err != nil {
		return result, fmt.Errorf("%w: qstat JSON: %v", pbs.ErrProtocol, err)
	}
	job, ok := response.Jobs[string(id)]
	if !ok {
		return result, fmt.Errorf("%w: qstat response missing Jobs[%q]", pbs.ErrProtocol, id)
	}
	result.JobID = id
	result.PBSState = job.State
	switch job.State {
	case "Q", "H", "W":
		result.Status = "pending"
	case "E":
		result.Status = "releasing"
	case "F":
		result.Status = "inactive"
	case "R":
		if job.ExecVNode == "" {
			result.Status = "pending"
			break
		}
		vnode, ncpu, cpu, err := parseExecVNode(job.ExecVNode)
		if err != nil {
			return pbs.AllocationResult{}, fmt.Errorf("%w: qstat job %s: %v", pbs.ErrProtocol, id, err)
		}
		worker, ok := c.workers[vnode]
		if !ok {
			return pbs.AllocationResult{}, fmt.Errorf("qstat job %s: unmapped vnode %q", id, vnode)
		}
		result.Status = "allocated"
		result.RawExecVNode = job.ExecVNode
		result.VNode, result.Worker = vnode, worker
		result.NCPUs, result.K8sCPU = ncpu, cpu
	default:
		return pbs.AllocationResult{}, fmt.Errorf("%w: unsupported job_state %q for %s", pbs.ErrProtocol, job.State, id)
	}
	return result, nil
}
