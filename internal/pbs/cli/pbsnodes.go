package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"pbs-next-controller/internal/pbs"
)

func (c *Client) readNodes(ctx context.Context) (map[string]json.RawMessage, error) {
	out, err := c.command(ctx, "pbsnodes", "-av", "-F", "json")
	if err != nil {
		return nil, err
	}

	var response struct {
		Nodes map[string]json.RawMessage `json:"nodes"`
	}

	if err := json.Unmarshal(out, &response); err != nil {
		return nil, fmt.Errorf("%w: pbsnodes JSON: %v", pbs.ErrProtocol, err)
	}

	return response.Nodes, nil
}

func (c *Client) GetVNode(ctx context.Context, name string) (pbs.VNode, error) {
	worker, ok := c.workers[name]
	if !ok {
		return pbs.VNode{}, fmt.Errorf("unmanaged vnode %q", name)
	}

	nodes, err := c.readNodes(ctx)
	if err != nil {
		return pbs.VNode{}, err
	}

	raw, ok := nodes[name]
	if !ok {
		return pbs.VNode{}, fmt.Errorf("%w: missing vnode %q", pbs.ErrProtocol, name)
	}

	node, err := parseNode(name, worker, raw)
	if err != nil {
		return pbs.VNode{}, fmt.Errorf("%w: vnode %q: %v", pbs.ErrProtocol, name, err)
	}

	return node, nil
}

func (c *Client) ListNodes(ctx context.Context) ([]pbs.VNode, error) {
	rawNodes, err := c.readNodes(ctx)
	if err != nil {
		return nil, err
	}

	nodes := make([]pbs.VNode, 0, len(c.workers))

	for name, worker := range c.workers {
		raw, ok := rawNodes[name]
		if !ok {
			return nil, fmt.Errorf("%w: missing managed vnode %q", pbs.ErrProtocol, name)
		}

		node, err := parseNode(name, worker, raw)
		if err != nil {
			return nil, fmt.Errorf("%w: vnode %q: %v", pbs.ErrProtocol, name, err)
		}

		nodes = append(nodes, node)
	}

	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].Name < nodes[j].Name
	})

	return nodes, nil
}

func parseNode(name, worker string, raw json.RawMessage) (pbs.VNode, error) {
	var data struct {
		Mom       string
		State     string
		Available map[string]json.RawMessage `json:"resources_available"`
		Assigned  map[string]json.RawMessage `json:"resources_assigned"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return pbs.VNode{}, err
	}
	if data.Mom == "" || data.State == "" {
		return pbs.VNode{}, fmt.Errorf("missing Mom or state")
	}
	total, err := quantity(data.Available["ncpus"])
	if err != nil {
		return pbs.VNode{}, fmt.Errorf("resources_available.ncpus: %w", err)
	}
	node := pbs.VNode{Name: name, Worker: worker, Mom: data.Mom, State: data.State, AvailableNCPUs: total}
	// Only an explicit singleton workload type permits idle capacity updates.
	rawType := data.Available["workload_type"]
	var single string
	var types []string
	node.K8sOnly = (json.Unmarshal(rawType, &single) == nil && single == "k8s") ||
		(json.Unmarshal(rawType, &types) == nil && len(types) == 1 && types[0] == "k8s")
	// Missing offline counts default to zero. The tracker skips offline vnodes.
	if raw, exists := data.Assigned["ncpus"]; exists {
		node.AssignedNCPUs, err = quantity(raw)
		if err != nil {
			return pbs.VNode{}, fmt.Errorf("resources_assigned.ncpus: %w", err)
		}
	} else if !node.IsOffline() {
		for _, state := range strings.Split(data.State, ",") {
			switch strings.TrimSpace(state) {
			case "free", "job-busy", "job-exclusive", "resv-exclusive", "sharing", "busy", "down", "state-unknown", "unknown", "stale", "offline_by_mom":
			default:
				return pbs.VNode{}, fmt.Errorf("resources_assigned.ncpus missing in state %q", data.State)
			}
		}
	}
	return node, nil
}

// PBS versions can encode custom resources as either JSON numbers or strings.
func quantity(raw json.RawMessage) (int, error) {
	if len(raw) == 0 {
		return 0, fmt.Errorf("missing value")
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return 0, err
	}
	value, err := strconv.Atoi(number.String())
	if err != nil || value < 0 {
		return 0, fmt.Errorf("expected non-negative integer, got %s", raw)
	}
	return value, nil
}
