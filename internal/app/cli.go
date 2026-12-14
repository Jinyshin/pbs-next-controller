// Package app connects the demonstration CLI to the PBS adapter contracts.
package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"pbs-next-controller/internal/pbs"
)

type LocalClient interface {
	pbs.AllocationReader
	pbs.NodeAdmin
}

// Clients opens only the adapter needed for the selected command.
type Clients struct {
	Jobs  func() (pbs.JobClient, error)
	Local func() (LocalClient, error)
}

const usage = `Usage: pbs-next-controller <command> [flags]

  jobs submit      --name NAME --queue QUEUE --k8s-cpu N --sleep-seconds S --walltime-seconds S
  jobs get         --id FULL_JOB_ID
  jobs list
  jobs allocation  --id FULL_JOB_ID
  jobs delete      --id FULL_JOB_ID
  nodes list
  nodes set-cpu    --vnode NAME --k8s-cpu TOTAL
`

type command struct {
	name   string
	job    pbs.JobRequest
	id     pbs.JobID
	change pbs.NodeUpdate
}

func parse(args []string, help io.Writer) (command, error) {
	var cmd command
	if len(args) < 2 {
		return cmd, errors.New("expected a command and subcommand")
	}
	cmd.name = strings.Join(args[:2], " ")
	flags := flag.NewFlagSet(cmd.name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.Usage = func() {}
	var id string
	switch cmd.name {
	case "jobs submit":
		flags.StringVar(&cmd.job.Name, "name", "", "PBS job name (required)")
		flags.StringVar(&cmd.job.Queue, "queue", "", "PBS queue (required)")
		flags.IntVar(&cmd.job.K8sCPU, "k8s-cpu", 0, "positive logical CPU request")
		flags.IntVar(&cmd.job.SleepSeconds, "sleep-seconds", 0, "positive placeholder duration in seconds")
		flags.IntVar(&cmd.job.WalltimeSeconds, "walltime-seconds", 0, "positive PBS walltime in seconds")
	case "jobs get", "jobs delete", "jobs allocation":
		flags.StringVar(&id, "id", "", "full PBS job ID (required)")
	case "nodes set-cpu":
		flags.StringVar(&cmd.change.VNode, "vnode", "", "managed vnode (required)")
		flags.IntVar(&cmd.change.K8sCPU, "k8s-cpu", -1, "nonnegative logical CPU total (required)")
	case "jobs list", "nodes list":
	default:
		return cmd, fmt.Errorf("unknown command %q", cmd.name)
	}
	if err := flags.Parse(args[2:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(help, "Usage: pbs-next-controller %s\n", cmd.name)
			flags.SetOutput(help)
			flags.PrintDefaults()
		}
		return cmd, err
	}
	if flags.NArg() != 0 {
		return cmd, errors.New("unexpected positional arguments")
	}
	switch cmd.name {
	case "jobs submit":
		return cmd, cmd.job.Validate()
	case "jobs get", "jobs delete", "jobs allocation":
		cmd.id = pbs.JobID(id)
		return cmd, cmd.id.Validate()
	case "nodes set-cpu":
		if cmd.change.VNode == "" || cmd.change.K8sCPU < 0 {
			return cmd, errors.New("--vnode and nonnegative --k8s-cpu are required")
		}
	}
	return cmd, nil
}

func (cmd command) execute(ctx context.Context, clients Clients) (any, error) {
	switch cmd.name {
	case "jobs submit", "jobs get", "jobs list", "jobs delete":
		jobs, err := clients.Jobs()
		if err != nil {
			return nil, err
		}
		switch cmd.name {
		case "jobs submit":
			id, err := jobs.SubmitJob(ctx, cmd.job)
			return map[string]pbs.JobID{"jobId": id}, err
		case "jobs get":
			return jobs.GetJob(ctx, cmd.id)
		case "jobs list":
			return jobs.ListJobs(ctx)
		case "jobs delete":
			status, err := jobs.DeleteJob(ctx, cmd.id)
			return struct {
				ID     pbs.JobID        `json:"jobId"`
				Status pbs.DeleteResult `json:"status"`
			}{cmd.id, status}, err
		}
	case "jobs allocation", "nodes list", "nodes set-cpu":
		local, err := clients.Local()
		if err != nil {
			return nil, err
		}
		switch cmd.name {
		case "jobs allocation":
			return local.GetAllocation(ctx, cmd.id)
		case "nodes list":
			return local.ListNodes(ctx)
		case "nodes set-cpu":
			return local.UpdateNode(ctx, cmd.change)
		}
	}
	return nil, fmt.Errorf("unknown command %q", cmd.name)
}

// Run writes one JSON value on success. Usage errors return 2, execution errors 1.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, clients Clients) int {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h" || args[0] == "help") {
		fmt.Fprint(stdout, usage)
		return 0
	}
	cmd, err := parse(args, stdout)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		fmt.Fprint(stderr, usage)
		return 2
	}
	result, err := cmd.execute(ctx, clients)
	if err == nil {
		err = json.NewEncoder(stdout).Encode(result)
	}
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", cmd.name, err)
		return 1
	}
	return 0
}
