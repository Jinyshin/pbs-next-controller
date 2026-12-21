package cli

import "testing"

func TestExplicitWorkload(t *testing.T) {
	for _, spec := range []string{"", "1:ncpus=1", "2:workload_type=k8s", "1:workload_type=k8s+1:ncpus=1", "1:workload_type=k8s:workload_type=pbs"} {
		if explicitWorkload(spec) != "" {
			t.Fatal(spec)
		}
	}
}
func TestHybridAllocation(t *testing.T) {
	c := scripted(t, call{"qstat", []string{"-x", "-f", "-F", "json", "231.master"}, `{"Jobs":{"231.master":{"job_state":"R","Resource_List":{"select":"1:ncpus=1:k8s_cpu=2:workload_type=k8s"},"exec_vnode":"(hybrid-worker03:ncpus=1:k8s_cpu=2)"}}}`, nil})
	var err error
	c.workers, err = readMapping("../../../examples/vnodes-hybrid.json")
	if err != nil {
		t.Fatal(err)
	}
	a, err := c.GetAllocation(t.Context(), "231.master")
	if err != nil || a.WorkloadType != "k8s" || a.VNode != "hybrid-worker03" || a.Worker != "worker03" || a.K8sCPU != 2 {
		t.Fatalf("%+v %v", a, err)
	}
}
