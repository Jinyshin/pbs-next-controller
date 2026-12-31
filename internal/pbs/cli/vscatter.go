package cli

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"pbs-next-controller/internal/pbs"
)

// parseVScatterCPU checks a homogeneous, multi-chunk placement against the
// requested shape and the eligible vnode-to-worker mapping. The caller must
// independently verify job identity, workload_type, place and node readiness.
// exec_host can repeat when several vnodes share a MoM. Never use it for
// worker selection or fall back to the first chunk on a partial match.
func parseVScatterCPU(raw string, chunks, cpusPerChunk int, eligible map[string]string) ([]pbs.VScatterChunk, error) {
	if chunks < 2 || chunks > len(eligible) || cpusPerChunk < 1 || cpusPerChunk > math.MaxInt/chunks {
		return nil, fmt.Errorf("invalid vscatter shape %d x %d for %d eligible vnodes", chunks, cpusPerChunk, len(eligible))
	}
	if strings.Count(raw, "+") != chunks-1 {
		return nil, fmt.Errorf("expected %d vscatter chunks", chunks)
	}

	wantCPU := strconv.Itoa(cpusPerChunk)
	result := make([]pbs.VScatterChunk, 0, chunks)
	seen := make(map[string]struct{}, chunks)
	for i := 0; i < chunks; i++ {
		part, rest, _ := strings.Cut(raw, "+")
		raw = rest
		if len(part) < 3 || part[0] != '(' || part[len(part)-1] != ')' {
			return nil, fmt.Errorf("invalid vscatter delimiters at chunk %d", i+1)
		}
		vnode, cpu, ok := strings.Cut(part[1:len(part)-1], ":ncpus=")
		if !ok || cpu != wantCPU || !nodeName.MatchString(vnode) {
			return nil, fmt.Errorf("expected one vnode with ncpus=%s at chunk %d", wantCPU, i+1)
		}
		worker := eligible[vnode]
		if !nodeName.MatchString(worker) {
			return nil, fmt.Errorf("no eligible worker at chunk %d", i+1)
		}
		// This also rejects a repeated vnode, including a non-adjacent one.
		if _, exists := seen[worker]; exists {
			return nil, fmt.Errorf("repeated vscatter worker at chunk %d", i+1)
		}
		seen[worker] = struct{}{}
		result = append(result, pbs.VScatterChunk{VNode: vnode, Worker: worker, NCPUs: cpusPerChunk})
	}
	return result, nil
}
