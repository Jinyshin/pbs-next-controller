package graphql

import (
	"context"
	"fmt"
	"math"
	"strings"

	"pbs-next-controller/internal/pbs"
)

var _ pbs.VScatterSubmitter = (*Client)(nil)

// SubmitVScatter sends a single homogeneous task request. NCPUs is per task.
// Never trust the mutation response as placement evidence. In particular,
// check the server's actual select and exec_vnode with GetVScatterAllocation.
func (c *Client) SubmitVScatter(ctx context.Context, req pbs.JobRequest, chunks int) (pbs.JobID, error) {
	suffix, ok := strings.CutPrefix(req.Name, "pn-")
	if req.Validate() != nil || !ok || len(suffix) != 32 || strings.Trim(suffix, "0123456789abcdef") != "" ||
		req.Queue != "workq" || req.WorkloadType != pbs.WorkloadK8s || !req.HoldUntilReleased ||
		chunks < 2 || chunks > pbs.MaxVScatterChunks || req.NCPUs > math.MaxInt32/chunks || req.WalltimeSeconds > math.MaxInt32 {
		return "", fmt.Errorf("%w: invalid vscatter placeholder", pbs.ErrNotStarted)
	}
	return c.submitInput(ctx, req, buildTaskInput(req, chunks))
}
