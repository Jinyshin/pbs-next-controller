package pbs

import (
	"errors"
	"regexp"
	"strings"
)

type JobID string

var jobIDPattern = regexp.MustCompile(`^[0-9]+\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*$`)

func (id JobID) Validate() error {
	if !jobIDPattern.MatchString(string(id)) {
		return errors.New("expected full PBS job ID in number.server format")
	}
	return nil
}

const WorkloadK8s = "k8s"

type JobRequest struct {
	WorkloadType                         string
	Name, Queue                          string
	NCPUs, SleepSeconds, WalltimeSeconds int
	HoldUntilReleased                    bool
}

func (r JobRequest) Validate() error {
	if strings.TrimSpace(r.Name) == "" || strings.TrimSpace(r.Queue) == "" {
		return errors.New("job name and queue are required")
	}
	if r.WorkloadType != "" && r.WorkloadType != WorkloadK8s {
		return errors.New("invalid placeholder workload type")
	}
	if r.NCPUs <= 0 {
		return errors.New("ncpus must be positive")
	}

	if r.HoldUntilReleased {
		if r.SleepSeconds != 0 || r.WalltimeSeconds < 0 {
			return errors.New("invalid hold-until-released request")
		}
	} else if r.SleepSeconds <= 0 || r.WalltimeSeconds <= 0 {
		return errors.New("sleep-seconds and walltime-seconds must be positive")
	}
	return nil
}

type Job struct {
	ID            JobID    `json:"jobId"`
	Name          string   `json:"name"`
	Owner         string   `json:"owner"`
	StateCode     *int     `json:"stateCode"`
	RemoteCommand string   `json:"remoteCommand"`
	CommandArgs   []string `json:"commandArgs"`
}

type DeleteResult string

const (
	DeleteRequested       DeleteResult = "requested"
	DeleteAlreadyFinished DeleteResult = "already_finished"
)

type AllocationResult struct {
	WorkloadType  string `json:"workloadType,omitempty"`
	RunCount      int    `json:"runCount,omitempty"`
	Rerunnable    bool   `json:"rerunnable,omitempty"`
	Name          string `json:"-"`
	Owner         string `json:"-"`
	SleepInfinity bool   `json:"-"`
	JobID         JobID  `json:"jobId"`
	PBSState      string `json:"pbsState"`
	Status        string `json:"status"`
	VNode         string `json:"vnode,omitempty"`
	Worker        string `json:"worker,omitempty"`
	NCPUs         int    `json:"ncpus,omitempty"`

	RawExecVNode string `json:"rawExecVNode,omitempty"`
}

type VNode struct {
	K8sOnly        bool   `json:"-"`
	Name           string `json:"name"`
	Worker         string `json:"worker"`
	Mom            string `json:"mom"`
	State          string `json:"state"`
	AvailableNCPUs int    `json:"availableNcpus"`
	AssignedNCPUs  int    `json:"assignedNcpus"`
}

// IsOffline also handles combined PBS states such as "offline,job-busy".
func (v VNode) IsOffline() bool {
	for state := range strings.SplitSeq(v.State, ",") {
		if strings.TrimSpace(state) == "offline" {
			return true
		}
	}
	return false
}

type NodeUpdate struct {
	RequireIdleK8sOnly bool `json:"-"`
	VNode              string
	NCPUs              int
}

// IsHealthy reports whether an existing allocation can be used.
func (v VNode) IsHealthy() bool {
	for _, state := range strings.Split(v.State, ",") {
		switch strings.TrimSpace(strings.ToLower(state)) {
		case "free", "job-busy", "job-exclusive", "resv-exclusive", "sharing", "busy":
		default:
			return false
		}
	}
	return true
}
