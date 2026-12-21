package cli

import (
	"context"
	"errors"
	"pbs-next-controller/internal/pbs"
	"testing"
)

func TestRerunMetadata(t *testing.T) {
	c := scripted(t, call{"qstat", []string{"-x", "-f", "-F", "json", "82.master"}, `{"Jobs":{"82.master":{"Job_Name":"pn-abc","Job_Owner":"pbsworks@master","job_state":"R","exec_vnode":"(k8s-worker02:ncpus=1:k8s_cpu=8)","Rerunable":"True","run_count":2,"executable":"<jsdl-hpcpa:Executable>/bin/sleep</jsdl-hpcpa:Executable>","argument_list":"<jsdl-hpcpa:Argument>infinity</jsdl-hpcpa:Argument>"}}}`, nil})
	a, err := c.GetAllocation(t.Context(), "82.master")
	if err != nil || a.RunCount != 2 || !a.Rerunnable || !a.SleepInfinity || a.Name != "pn-abc" || a.Owner != "pbsworks" {
		t.Fatalf("%+v %v", a, err)
	}
}
func TestRerunCommand(t *testing.T) {
	c := scripted(t, call{"qrerun", []string{"82.master"}, "", context.DeadlineExceeded})
	if c.RerunJob(t.Context(), pbs.JobID("-W force")) == nil {
		t.Fatal("invalid ID accepted")
	}
	if err := c.RerunJob(t.Context(), "82.master"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestRerunCommandBoundary(t *testing.T) {
	if _, err := runCommand(t.Context(), t.TempDir()+"/absent"); !errors.Is(err, pbs.ErrNotStarted) {
		t.Fatal(err)
	}
	if _, err := runCommand(t.Context(), "/bin/sh", "-c", "echo 'permission denied' >&2; exit 1"); errors.Is(err, pbs.ErrNotStarted) || !errors.Is(err, pbs.ErrPermission) {
		t.Fatal(err)
	}
	if _, err := runCommand(t.Context(), "/bin/false"); err == nil || errors.Is(err, pbs.ErrNotStarted) {
		t.Fatal(err)
	}
}
