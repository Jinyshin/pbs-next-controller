package cli

import (
	"math"
	"reflect"
	"testing"

	"pbs-next-controller/internal/pbs"
)

// Job 378 had exec_host=pbs-next-master/0+pbs-next-master/1.
const p3c2Job378 = "(k8s-worker01:ncpus=1)+(k8s-worker02:ncpus=1)"

func p3c2Workers() map[string]string {
	return map[string]string{"k8s-worker01": "worker01", "k8s-worker02": "worker02"}
}

func TestP3C2VScatter(t *testing.T) {
	workers := p3c2Workers()
	first := pbs.VScatterChunk{VNode: "k8s-worker01", Worker: "worker01", NCPUs: 1}
	second := pbs.VScatterChunk{VNode: "k8s-worker02", Worker: "worker02", NCPUs: 1}
	for _, tc := range []struct {
		name string
		raw  string
		want []pbs.VScatterChunk
	}{
		{"job378", p3c2Job378, []pbs.VScatterChunk{first, second}},
		{"preserve_order", "(k8s-worker02:ncpus=1)+(k8s-worker01:ncpus=1)", []pbs.VScatterChunk{second, first}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseVScatterCPU(tc.raw, 2, 1, workers)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %#v, %v, want %#v", got, err, tc.want)
			}
		})
	}
	got, err := parseVScatterCPU("(a:ncpus=12)+(c:ncpus=12)+(b:ncpus=12)", 3, 12,
		map[string]string{"a": "x", "b": "y", "c": "z"})
	want := []pbs.VScatterChunk{{VNode: "a", Worker: "x", NCPUs: 12}, {VNode: "c", Worker: "z", NCPUs: 12}, {VNode: "b", Worker: "y", NCPUs: 12}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, %v, want %#v", got, err, want)
	}
}

func TestP3C2RejectWholePlacement(t *testing.T) {
	const one = "(k8s-worker01:ncpus=1)"
	const two = "(k8s-worker02:ncpus=1)"
	const prefix = one + "+"
	workers := p3c2Workers()
	for _, tc := range []struct {
		name, raw    string
		chunks, cpus int
	}{
		{"empty", "", 2, 1},
		{"single", one, 1, 1},
		{"missing", one, 2, 1},
		{"extra", p3c2Job378 + "+" + one, 2, 1},
		{"shape", p3c2Job378, 2, 2},
		{"zero_count", p3c2Job378, 0, 1},
		{"huge_count", p3c2Job378, math.MaxInt, 1},
		{"zero_cpu", p3c2Job378, 2, 0},
		{"overflow", p3c2Job378, 2, math.MaxInt},
		{"duplicate", prefix + one, 2, 1},
		{"mixed", prefix + "(k8s-worker02:ncpus=2)", 2, 1},
		{"same_total_wrong_shape", "(k8s-worker01:ncpus=1)+(k8s-worker02:ncpus=3)", 2, 2},
		{"unmapped_hybrid", prefix + "(hybrid-worker03:ncpus=1)", 2, 1},
		{"host", "pbs-next-master/0+pbs-next-master/1", 2, 1},
		{"trailing", prefix, 2, 1},
		{"leading", "+" + two, 2, 1},
		{"truncated", prefix + two[:len(two)-1], 2, 1},
		{"ungrouped", prefix + "k8s-worker02:ncpus=1", 2, 1},
		{"nested", "(" + p3c2Job378 + ")", 2, 1},
		{"single_group", "(k8s-worker01:ncpus=1+k8s-worker02:ncpus=1)", 2, 1},
		{"missing_cpu", prefix + "(k8s-worker02)", 2, 1},
		{"duplicate_cpu", prefix + "(k8s-worker02:ncpus=1:ncpus=1)", 2, 1},
		{"extra_resource", prefix + "(k8s-worker02:ncpus=1:mem=1gb)", 2, 1},
		{"leading_zero", prefix + "(k8s-worker02:ncpus=01)", 2, 1},
		{"negative", prefix + "(k8s-worker02:ncpus=-1)", 2, 1},
		{"oversized", prefix + "(k8s-worker02:ncpus=18446744073709551616)", 2, 1},
		{"whitespace", prefix + " " + two, 2, 1},
		{"suffix", p3c2Job378 + "\n", 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseVScatterCPU(tc.raw, tc.chunks, tc.cpus, workers)
			if err == nil || got != nil {
				t.Fatalf("expected rejection with no partial result, got %#v, %v", got, err)
			}
		})
	}
	for _, bad := range []string{"", "worker01", "worker/02"} {
		m := p3c2Workers()
		m["k8s-worker02"] = bad
		if got, err := parseVScatterCPU(p3c2Job378, 2, 1, m); err == nil || got != nil {
			t.Fatalf("accepted invalid or duplicate worker %q", bad)
		}
	}
}

func BenchmarkP3C2Job378(b *testing.B) {
	workers := p3c2Workers()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := parseVScatterCPU(p3c2Job378, 2, 1, workers)
		if err != nil || len(got) != 2 {
			b.Fatal(got, err)
		}
	}
}

// Check the existing single-Pod path separately from the opt-in parser.
func TestP3C2SingleVNodeContract(t *testing.T) {
	vnode, cpu, err := parseExecVNode("(k8s-worker01:ncpus=2)")
	if err != nil || vnode != "k8s-worker01" || cpu != 2 {
		t.Fatalf("single vnode changed: %q %d %v", vnode, cpu, err)
	}
	if _, _, err := parseExecVNode(p3c2Job378); err == nil {
		t.Fatal("single-Pod parser accepted two vnodes")
	}
}
