package cli

import (
	"fmt"
	"strconv"
	"strings"
)

func parseExecVNode(raw string) (string, int, error) {
	if len(raw) < 3 ||
		!strings.HasPrefix(raw, "(") ||
		!strings.HasSuffix(raw, ")") ||
		strings.ContainsAny(raw[1:len(raw)-1], "+()") {
		return "", 0, fmt.Errorf("expected one parenthesized vnode chunk: %q", raw)
	}

	fields := strings.Split(raw[1:len(raw)-1], ":")
	if !nodeName.MatchString(fields[0]) {
		return "", 0, fmt.Errorf("invalid vnode name %q", fields[0])
	}

	var cpu int

	for _, field := range fields[1:] {
		key, value, ok := strings.Cut(field, "=")
		if !ok || key == "" || value == "" {
			return "", 0, fmt.Errorf("invalid resource assignment %q", field)
		}

		if key != "ncpus" {
			continue
		}

		if cpu != 0 {
			return "", 0, fmt.Errorf("duplicate ncpus")
		}

		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			return "", 0, fmt.Errorf("invalid ncpus %q", value)
		}

		cpu = n
	}

	if cpu == 0 {
		return "", 0, fmt.Errorf("exec_vnode missing ncpus")
	}

	return fields[0], cpu, nil
}
