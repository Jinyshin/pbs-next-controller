package cli

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"math"
	"strconv"
	"strings"

	"pbs-next-controller/internal/pbs"
)

var _ pbs.VScatterReader = (*Client)(nil)

type scatterJob struct {
	State     string `json:"job_state"`
	Name      string `json:"Job_Name"`
	Owner     string `json:"Job_Owner"`
	Resources struct {
		Select string          `json:"select"`
		Place  string          `json:"place"`
		CPUs   json.RawMessage `json:"ncpus"`
		Nodes  json.RawMessage `json:"nodect"`
	} `json:"Resource_List"`
	RunCount   json.RawMessage `json:"run_count"`
	Session    json.RawMessage `json:"session_id"`
	Executable string          `json:"executable"`
	Arguments  string          `json:"argument_list"`
	ExecVNode  string          `json:"exec_vnode"`
}

// GetVScatterAllocation issues one bounded qstat for the entire group.
// GetAllocation remains the only reader used by the single-Pod reconciler.
func (c *Client) GetVScatterAllocation(ctx context.Context, req pbs.VScatterRequest) (pbs.VScatterAllocation, error) {
	var zero pbs.VScatterAllocation
	if req.JobID.Validate() != nil || !nodeName.MatchString(req.Name) || req.Owner == "" ||
		strings.ContainsAny(req.Owner, "@ \t\r\n") || req.Chunks < 2 || req.Chunks > pbs.MaxVScatterChunks || req.Chunks > len(c.workers) ||
		req.CPUsPerChunk < 1 || req.CPUsPerChunk > math.MaxInt/req.Chunks {
		return zero, fmt.Errorf("invalid vscatter request")
	}
	out, err := c.command(ctx, "qstat", "-x", "-f", "-F", "json", string(req.JobID))
	if err != nil {
		return zero, err
	}
	var reply struct{ Jobs map[string]scatterJob }
	if err := json.Unmarshal(out, &reply); err != nil {
		return zero, fmt.Errorf("%w: vscatter qstat JSON: %v", pbs.ErrProtocol, err)
	}
	job, ok := reply.Jobs[string(req.JobID)]
	owner, host, split := strings.Cut(job.Owner, "@")
	if !ok || len(reply.Jobs) != 1 || job.Name != req.Name || owner != req.Owner || !split || !nodeName.MatchString(host) {
		return zero, fmt.Errorf("%w: vscatter job identity mismatch for %s", pbs.ErrProtocol, req.JobID)
	}
	a := pbs.VScatterAllocation{Request: req, PBSState: job.State}
	// Sparse history is observable but never enough to release a group.
	if job.State == "F" && len(job.RunCount) == 0 && len(job.Session) == 0 && job.ExecVNode == "" {
		return a, nil
	}
	// History can omit the original command or the entire request. Reject
	// contradictory retained fields even when the placement still matches.
	if job.State == "F" {
		if ((job.Resources.Select != "" || job.Resources.Place != "" || len(job.Resources.CPUs) > 0 || len(job.Resources.Nodes) > 0) && !job.matchesShape(req)) ||
			(job.Executable != "" && !scatterXML(job.Executable, "Executable", "/bin/sleep")) ||
			(job.Arguments != "" && !scatterXML(job.Arguments, "Argument", "infinity")) {
			return zero, fmt.Errorf("%w: conflicting finished group %s", pbs.ErrProtocol, req.JobID)
		}
	} else if !job.matchesRequest(req) {
		return zero, fmt.Errorf("%w: vscatter placeholder mismatch for %s", pbs.ErrProtocol, req.JobID)
	}
	switch job.State {
	case "Q", "W", "H", "E":
		return a, nil
	case "R", "F":
		runs, runErr := quantity(job.RunCount)
		session, sessionErr := quantity(job.Session)
		if runErr != nil || runs != 1 || sessionErr != nil || session <= 0 {
			return zero, fmt.Errorf("%w: unconfirmed first vscatter session for %s", pbs.ErrProtocol, req.JobID)
		}
		placements, err := parseVScatterCPU(job.ExecVNode, req.Chunks, req.CPUsPerChunk, c.workers)
		if err != nil {
			return zero, fmt.Errorf("%w: vscatter %s: %v", pbs.ErrProtocol, req.JobID, err)
		}
		a.SessionID, a.Placements = session, placements
		return a, nil
	default:
		return zero, fmt.Errorf("%w: unsupported vscatter state %q", pbs.ErrProtocol, job.State)
	}
}

func (j *scatterJob) matchesRequest(req pbs.VScatterRequest) bool {
	return j.matchesShape(req) && scatterXML(j.Executable, "Executable", "/bin/sleep") && scatterXML(j.Arguments, "Argument", "infinity")
}

func (j *scatterJob) matchesShape(req pbs.VScatterRequest) bool {
	total, err := quantity(j.Resources.CPUs)
	if err != nil || total != req.Chunks*req.CPUsPerChunk || j.Resources.Place != "vscatter" {
		return false
	}
	if len(j.Resources.Nodes) > 0 {
		nodes, err := quantity(j.Resources.Nodes)
		if err != nil || nodes != req.Chunks {
			return false
		}
	}
	return matchesScatterSelect(j.Resources.Select, req.Chunks, req.CPUsPerChunk)
}

// Accept PBS's compact repeat count or one explicit entry per task. Check
// each chunk independently. Never infer a missing type from another chunk,
// a queue default, or the total CPU count.
func matchesScatterSelect(raw string, chunks, cpus int) bool {
	if chunks < 2 || chunks > pbs.MaxVScatterChunks || cpus < 1 {
		return false
	}
	cpu := strconv.Itoa(cpus)
	first := "ncpus=" + cpu + ":workload_type=k8s"
	last := "workload_type=k8s:ncpus=" + cpu
	if count, fields, ok := strings.Cut(raw, ":"); ok && count == strconv.Itoa(chunks) {
		return fields == first || fields == last
	}
	for i := 0; i < chunks; i++ {
		part, rest, more := strings.Cut(raw, "+")
		fields, one := strings.CutPrefix(part, "1:")
		if more != (i+1 < chunks) || !one || (fields != first && fields != last) {
			return false
		}
		raw = rest
	}
	return true
}

// Require exactly one text element. xml.Unmarshal alone permits trailing XML.
func scatterXML(raw, element, want string) bool {
	d := xml.NewDecoder(strings.NewReader(raw))
	token, err := d.Token()
	start, ok := token.(xml.StartElement)
	if err != nil || !ok || start.Name.Local != element {
		return false
	}
	token, err = d.Token()
	data, ok := token.(xml.CharData)
	if err != nil || !ok || string(data) != want {
		return false
	}
	token, err = d.Token()
	end, ok := token.(xml.EndElement)
	return err == nil && ok && end.Name == start.Name && d.InputOffset() == int64(len(raw))
}
