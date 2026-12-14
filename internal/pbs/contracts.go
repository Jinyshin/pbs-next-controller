// Package pbs defines the PBS operations used by the CLI and future controllers.
package pbs

import "context"

type JobClient interface {
	SubmitJob(context.Context, JobRequest) (JobID, error)
	GetJob(context.Context, JobID) (Job, error)
	ListJobs(context.Context) ([]Job, error)
	DeleteJob(context.Context, JobID) (DeleteResult, error)
}

type AllocationReader interface {
	GetAllocation(context.Context, JobID) (AllocationResult, error)
}

type NodeAdmin interface {
	ListNodes(context.Context) ([]VNode, error)
	UpdateNode(context.Context, NodeUpdate) (VNode, error)
}
