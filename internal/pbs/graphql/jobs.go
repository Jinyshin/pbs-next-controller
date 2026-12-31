package graphql

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"pbs-next-controller/internal/pbs"
)

var _ pbs.JobClient = (*Client)(nil)

func (c *Client) SubmitJob(ctx context.Context, req pbs.JobRequest) (pbs.JobID, error) {
	if err := req.Validate(); err != nil {
		return "", fmt.Errorf("%w: %w", pbs.ErrNotStarted, err)
	}
	return c.submitInput(ctx, req, buildSubmitInput(req))
}

func (c *Client) submitInput(ctx context.Context, req pbs.JobRequest, input map[string]any) (pbs.JobID, error) {
	var data struct{ CreateJob payload }
	var tokenUsed string
	if err := c.execute(ctx, "SubmitJob", submitQuery, map[string]any{"input": input}, &data, &tokenUsed); err != nil {
		return "", submitError(req, err)
	}
	if e := data.CreateJob.Error; e != nil {
		err := e.asError("SubmitJob", tokenUsed)
		// An ID or result node can indicate partial success. Never replay it.
		if e.JobID != "" || data.CreateJob.Node != nil {
			return "", submitError(req, fmt.Errorf("%w: %w", pbs.ErrUncertain, err))
		}
		// PBSE_BADUSER is a server refusal only for a submit payload with no
		// returned Job. Preserve uncertainty on partial results above.
		if e.ErrorCode.String() == "15023" {
			return "", fmt.Errorf("%w: %w", pbs.ErrSubmitRejected, pbs.ErrBadUser)
		}
		if errors.Is(err, pbs.ErrPermission) {
			return "", fmt.Errorf("%w: %w", pbs.ErrSubmitRejected, err)
		}
		return "", err
	}
	job, err := data.CreateJob.Node.job("")
	if err != nil {
		return "", submitError(req, fmt.Errorf("%w: SubmitJob: %w", pbs.ErrUncertain, err))
	}
	return job.ID, nil
}

// PBS GraphQL uses 5 for VScatter to keep the Pod's chunk on one vnode.
const jobPlacementVScatter = 5

func buildSubmitInput(req pbs.JobRequest) map[string]any {
	return buildTaskInput(req, 1)
}

func buildTaskInput(req pbs.JobRequest, chunks int) map[string]any {
	sleepArg := strconv.Itoa(req.SleepSeconds)
	if req.HoldUntilReleased {
		sleepArg = "infinity"
	}

	custom := []map[string]string{}
	if req.WorkloadType != "" {
		custom = append(custom, map[string]string{"name": "workload_type", "value": req.WorkloadType})
	}
	// PBS applies customResources only to the named task index. A single
	// entry for task 0 leaves later chunks without a workload type (job 379).
	// Reuse the immutable resource values, not the per-index map.
	tasks := make([]map[string]any, chunks)
	for i := range tasks {
		tasks[i] = map[string]any{
			"index":           strconv.Itoa(i),
			"slots":           req.NCPUs,
			"customResources": custom,
		}
	}
	input := map[string]any{
		"name":          req.Name,
		"queue":         map[string]string{"name": req.Queue},
		"remoteCommand": "/bin/sleep",
		"commandArgs":   []string{sleepArg},
		"resourcesRequested": map[string]any{
			"taskCount":      map[string]int{"min": chunks, "max": chunks},
			"jobPlacement":   jobPlacementVScatter,
			"tasksResources": tasks,
		},
	}

	if req.HoldUntilReleased {
		input["rerunnable"] = chunks == 1
		// Keep placeholder stdout/stderr in the private job directory. PBS
		// removes it at exit without copying files back to the submit host.
		input["keepFiles"] = true
		input["privateJobDir"] = true
	}
	if req.WalltimeSeconds > 0 {
		resources := input["resourcesRequested"].(map[string]any)
		resources["jobResources"] = map[string]any{
			"index":         "",
			"wallClockTime": req.WalltimeSeconds,
		}
	}

	return input
}

func submitError(req pbs.JobRequest, err error) error {
	if errors.Is(err, pbs.ErrUncertain) {
		return fmt.Errorf("check Job name %q, owner and submission time before retry: %w", req.Name, err)
	}
	return err
}

func (c *Client) GetJob(ctx context.Context, id pbs.JobID) (pbs.Job, error) {
	if err := id.Validate(); err != nil {
		return pbs.Job{}, err
	}
	var data struct{ Job payload }
	var tokenUsed string
	if err := c.execute(ctx, "GetJob", getQuery, map[string]any{"id": id}, &data, &tokenUsed); err != nil {
		return pbs.Job{}, err
	}
	if e := data.Job.Error; e != nil {
		return pbs.Job{}, e.asError("GetJob", tokenUsed)
	}
	job, err := data.Job.Node.job(id)
	if err != nil {
		return pbs.Job{}, fmt.Errorf("GetJob: %w", err)
	}
	return job, nil
}

func (c *Client) ListJobs(ctx context.Context) ([]pbs.Job, error) {
	jobs := []pbs.Job{}
	vars := map[string]any{"count": 50}
	seen := map[string]bool{}
	for {
		var data struct{ Jobs jobsPage }
		if err := c.Execute(ctx, "ListJobs", listQuery, vars, &data); err != nil {
			return nil, err
		}
		page := data.Jobs
		if page.Edges == nil || page.PageInfo.HasNextPage == nil {
			return nil, fmt.Errorf("ListJobs: %w: missing edges or hasNextPage", pbs.ErrProtocol)
		}
		for _, edge := range page.Edges {
			job, err := edge.Node.job("")
			if err != nil {
				return nil, fmt.Errorf("ListJobs: %w", err)
			}
			jobs = append(jobs, job)
		}
		if !*page.PageInfo.HasNextPage {
			return jobs, nil
		}
		cursor := page.PageInfo.EndCursor
		if strings.TrimSpace(cursor) == "" || seen[cursor] {
			return nil, fmt.Errorf("ListJobs: %w: missing or repeated page cursor", pbs.ErrProtocol)
		}
		seen[cursor] = true
		vars["from"] = cursor
	}
}

func (c *Client) DeleteJob(ctx context.Context, id pbs.JobID) (pbs.DeleteResult, error) {
	if err := id.Validate(); err != nil {
		return "", err
	}
	result, err := c.requestDelete(ctx, id)
	if !errors.Is(err, pbs.ErrUncertain) {
		return result, err
	}
	if ctx.Err() != nil {
		return "", fmt.Errorf("%w; recheck Job %s after cancellation", err, id)
	}
	job, readErr := c.GetJob(ctx, id)
	if readErr != nil {
		return "", fmt.Errorf("%w; recheck of Job %s failed: %v", err, id, readErr)
	}
	state := "unknown"
	if job.StateCode != nil {
		state = strconv.Itoa(*job.StateCode)
	}
	return "", fmt.Errorf("%w; rechecked Job %s, state=%s", err, id, state)
}

// requestDelete sends exactly one mutation. The caller can inspect the Job if
// the response does not confirm what happened.
func (c *Client) requestDelete(ctx context.Context, id pbs.JobID) (pbs.DeleteResult, error) {
	var data struct{ DeleteJob payload }
	var tokenUsed string
	if err := c.execute(ctx, "DeleteJob", deleteQuery, map[string]any{"id": id}, &data, &tokenUsed); err != nil {
		return "", err
	}
	if e := data.DeleteJob.Error; e != nil {
		if e.JobID != "" && e.JobID != id {
			return "", fmt.Errorf("DeleteJob: %w: %w: error references another Job: %v", pbs.ErrUncertain, pbs.ErrProtocol, e.asError("DeleteJob", tokenUsed))
		}
		// Only a direct refusal for this exact Job is actionable. A result
		// plus an error may come from a mutation that already took effect.
		if e.ErrorCode.String() == "15007" && e.JobID == id {
			if data.DeleteJob.Node != nil {
				return "", fmt.Errorf("%w: delete response includes both a result and a refusal", pbs.ErrUncertain)
			}
			return "", fmt.Errorf("%w: %w", pbs.ErrDeleteDenied, pbs.ErrPermission)
		}
		if e.ErrorCode.String() == "15139" && strings.EqualFold(strings.TrimSpace(e.ErrorMessage), "Job has finished") {
			return pbs.DeleteAlreadyFinished, nil
		}
		return "", e.asError("DeleteJob", tokenUsed)
	}
	if _, err := data.DeleteJob.Node.job(id); err != nil {
		return "", fmt.Errorf("DeleteJob: %w: %w", pbs.ErrUncertain, err)
	}
	return pbs.DeleteRequested, nil
}
