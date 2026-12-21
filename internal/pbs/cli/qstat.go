package cli

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"strings"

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
			State      string          `json:"job_state"`
			Name       string          `json:"Job_Name"`
			Owner      string          `json:"Job_Owner"`
			RunCount   json.RawMessage `json:"run_count"`
			Rerunnable json.RawMessage `json:"Rerunable"`
			Executable string          `json:"executable"`
			Arguments  string          `json:"argument_list"`
			Resources  struct {
				Select string `json:"select"`
			} `json:"Resource_List"`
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
	result.Name = job.Name
	result.WorkloadType = explicitWorkload(job.Resources.Select)
	result.Owner, _, _ = strings.Cut(job.Owner, "@")
	result.RunCount, _ = quantity(job.RunCount)
	result.Rerunnable = string(job.Rerunnable) == "true" || strings.EqualFold(string(job.Rerunnable), `"True"`)
	var exe, arg string
	result.SleepInfinity = xml.Unmarshal([]byte(job.Executable), &exe) == nil && exe == "/bin/sleep" &&
		xml.Unmarshal([]byte(job.Arguments), &arg) == nil && arg == "infinity"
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

// RerunJob never forces or retries a request: PBS may have acted before a timeout.
func (c *Client) RerunJob(ctx context.Context, id pbs.JobID) error {
	if err := id.Validate(); err != nil {
		return err
	}
	_, err := c.command(ctx, "qrerun", string(id))
	return err
}

// Controller submissions always request one explicit chunk. Queue defaults
// in schedselect do not prove this was a Controller submission.
func explicitWorkload(selectSpec string) string {
	if strings.Contains(selectSpec, "+") {
		return ""
	}
	fields := strings.Split(selectSpec, ":")
	if fields[0] != "1" {
		return ""
	}
	var kind string
	for _, field := range fields[1:] {
		if v, ok := strings.CutPrefix(field, "workload_type="); ok {
			if kind != "" || v == "" {
				return ""
			}
			kind = v
		}
	}
	return kind
}
