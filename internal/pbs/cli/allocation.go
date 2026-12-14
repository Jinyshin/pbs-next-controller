package cli

import (
	"fmt"
	"strconv"
	"strings"
)

func parseExecVNode(raw string) (string, int, int, error) {
	if !strings.HasPrefix(raw, "(") || !strings.HasSuffix(raw, ")") || strings.ContainsAny(raw[1:len(raw)-1], "+()") {
		return "", 0, 0, fmt.Errorf("expected one parenthesized vnode chunk: %q", raw)
	}
	fields := strings.Split(raw[1:len(raw)-1], ":")
	if !nodeName.MatchString(fields[0]) {
		return "", 0, 0, fmt.Errorf("invalid vnode name %q", fields[0])
	}
	cpus := map[string]int{}
	for _, field := range fields[1:] {
		key, value, ok := strings.Cut(field, "=")
		if !ok || key == "" || value == "" {
			return "", 0, 0, fmt.Errorf("invalid resource assignment %q", field)
		}
		if key != "ncpus" && key != "k8s_cpu" {
			continue
		}
		if _, ok := cpus[key]; ok {
			return "", 0, 0, fmt.Errorf("duplicate %s", key)
		}
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			return "", 0, 0, fmt.Errorf("invalid %s %q", key, value)
		}
		cpus[key] = n
	}
	if cpus["ncpus"] == 0 || cpus["k8s_cpu"] == 0 {
		return "", 0, 0, fmt.Errorf("exec_vnode missing ncpus or k8s_cpu")
	}
	return fields[0], cpus["ncpus"], cpus["k8s_cpu"], nil
}
