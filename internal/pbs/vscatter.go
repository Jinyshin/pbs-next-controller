package pbs

import "context"

// MaxVScatterChunks matches the Allocation schema limit.
const MaxVScatterChunks = 1024

// VScatterRequest is the expected identity and shape from the submitting
// controller. Never derive it from the qstat response being checked.
type VScatterRequest struct {
	JobID                JobID
	Name, Owner          string
	Chunks, CPUsPerChunk int
}

type VScatterChunk struct {
	VNode, Worker string
	NCPUs         int
}

// VScatterAllocation cannot be used as a single-Pod AllocationResult.
// Only R can authorize launch. F may include verified first-session
// history for cleanup. Sparse history has no placement or session.
type VScatterAllocation struct {
	Request    VScatterRequest
	PBSState   string
	SessionID  int
	Placements []VScatterChunk
}

type VScatterReader interface {
	GetVScatterAllocation(context.Context, VScatterRequest) (VScatterAllocation, error)
}

// VScatterSubmitter is intentionally separate from JobClient. A group must
// never fall back to submitting an individual Job per member.
type VScatterSubmitter interface {
	SubmitVScatter(ctx context.Context, req JobRequest, chunks int) (JobID, error)
}
