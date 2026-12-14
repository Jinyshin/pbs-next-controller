package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

var nodeName = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._-]*$")

func readMapping(path string) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open vnode map: %w", err)
	}
	defer file.Close()
	// Read the object one pair at a time so duplicate vnode names are visible.
	d := json.NewDecoder(file)
	open, err := d.Token()
	if err != nil || open != json.Delim('{') {
		return nil, fmt.Errorf("vnode map must be a JSON object")
	}
	workers := map[string]string{}
	seen := map[string]bool{}
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, fmt.Errorf("read vnode map key: %w", err)
		}
		vnode, ok := token.(string)
		if !ok || !nodeName.MatchString(vnode) {
			return nil, fmt.Errorf("invalid vnode name %q", vnode)
		}
		var worker string
		if err = d.Decode(&worker); err != nil {
			return nil, fmt.Errorf("read worker for %q: %w", vnode, err)
		}
		if strings.TrimSpace(worker) == "" || worker != strings.TrimSpace(worker) {
			return nil, fmt.Errorf("invalid worker for vnode %q", vnode)
		}
		if _, ok := workers[vnode]; ok || seen[worker] {
			return nil, fmt.Errorf("duplicate vnode or worker in mapping %q -> %q", vnode, worker)
		}
		workers[vnode] = worker
		seen[worker] = true
	}
	if _, err = d.Token(); err != nil {
		return nil, fmt.Errorf("read vnode map: %w", err)
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected data after vnode map")
	}
	if len(workers) == 0 {
		return nil, fmt.Errorf("empty vnode map")
	}
	return workers, nil
}
