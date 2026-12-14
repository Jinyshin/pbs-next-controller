package graphql

import (
	"encoding/json"
	"fmt"
	"strings"

	"pbs-next-controller/internal/pbs"
)

// The wire representation keeps the PBS field names and nesting local to this adapter.
type jobNode struct {
	JobID         pbs.JobID
	Name          string
	Owner         string
	Status        struct{ State *int }
	RemoteCommand string
	CommandArgs   []string
}

func (n *jobNode) job(expected pbs.JobID) (pbs.Job, error) {
	if n == nil {
		return pbs.Job{}, fmt.Errorf("%w: missing Job node", pbs.ErrProtocol)
	}
	if err := n.JobID.Validate(); err != nil {
		return pbs.Job{}, fmt.Errorf("%w: response Job ID: %w", pbs.ErrProtocol, err)
	}
	if expected != "" && n.JobID != expected {
		return pbs.Job{}, fmt.Errorf("%w: got Job ID %q, expected %q", pbs.ErrProtocol, n.JobID, expected)
	}
	return pbs.Job{ID: n.JobID, Name: n.Name, Owner: n.Owner, StateCode: n.Status.State, RemoteCommand: n.RemoteCommand, CommandArgs: n.CommandArgs}, nil
}

type payloadError struct {
	ErrorCode    json.Number
	ErrorMessage string
	JobID        pbs.JobID
}

func (e *payloadError) asError(operation, token string) error {
	err := fmt.Errorf("%s PBS payload: code=%s jobId=%q message=%s", operation, e.ErrorCode, strings.ReplaceAll(string(e.JobID), token, "[redacted]"), strings.ReplaceAll(e.ErrorMessage, token, "[redacted]"))
	switch e.ErrorCode.String() {
	case "15001":
		return fmt.Errorf("%w: %w", err, pbs.ErrNotFound)
	case "15007":
		return fmt.Errorf("%w: %w", err, pbs.ErrPermission)
	default:
		return err
	}
}

type payload struct {
	Node  *jobNode
	Error *payloadError
}

type jobsPage struct {
	Edges    []struct{ Node *jobNode }
	PageInfo struct {
		HasNextPage *bool
		EndCursor   string
	}
}
