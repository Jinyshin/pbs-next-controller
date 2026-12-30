package cli

import (
	"context"
	"errors"
	"fmt"
	"os"

	"pbs-next-controller/internal/pbs"
)

func (c *Client) readNode(ctx context.Context, name string) (pbs.VNode, error) {
	nodes, err := c.ListNodes(ctx)
	if err != nil {
		return pbs.VNode{}, err
	}
	for _, node := range nodes {
		if node.Name == name {
			return node, nil
		}
	}
	return pbs.VNode{}, fmt.Errorf("managed vnode %q missing", name)
}

func (c *Client) UpdateNode(ctx context.Context, change pbs.NodeUpdate) (pbs.VNode, error) {
	var empty pbs.VNode
	if !nodeName.MatchString(change.VNode) || c.workers[change.VNode] == "" {
		return empty, fmt.Errorf("invalid or unmanaged vnode %q", change.VNode)
	}
	if change.NCPUs < 0 {
		return empty, fmt.Errorf("negative ncpus total")
	}
	before, err := c.readNode(ctx, change.VNode)
	if err != nil {
		return empty, err
	}
	if before.IsOffline() {
		return empty, fmt.Errorf("%w: %s", pbs.ErrVNodeOffline, change.VNode)
	}
	if change.RequireIdleK8sOnly && (!before.K8sOnly || before.State != "free" || before.AssignedNCPUs != 0) {
		return empty, fmt.Errorf("refusing idle sync: %s is no longer free and dedicated to k8s", change.VNode)
	}
	if change.NCPUs < before.AssignedNCPUs {
		return empty, fmt.Errorf("requested total %d is below assigned ncpus %d", change.NCPUs, before.AssignedNCPUs)
	}
	if before.AvailableNCPUs == change.NCPUs {
		return before, nil
	}
	// The vnode and integer are validated above. qmgr interprets the -c argument itself.
	command := fmt.Sprintf("set node %s resources_available.ncpus=%d", change.VNode, change.NCPUs)
	_, writeErr := c.command(ctx, "qmgr", "-c", command)
	var pathErr *os.PathError
	if errors.Is(writeErr, pbs.ErrPermission) || errors.As(writeErr, &pathErr) {
		return empty, writeErr
	}
	after, readErr := c.readNode(ctx, change.VNode)
	if readErr != nil {
		return empty, errors.Join(pbs.ErrUncertain, writeErr, fmt.Errorf("read vnode %s after qmgr: %w", change.VNode, readErr))
	}
	if writeErr != nil || after.AvailableNCPUs != change.NCPUs {
		return empty, errors.Join(pbs.ErrUncertain, writeErr, fmt.Errorf("vnode %s after qmgr: requested total %d, observed total %d, assigned %d", change.VNode, change.NCPUs, after.AvailableNCPUs, after.AssignedNCPUs))
	}
	if change.RequireIdleK8sOnly && (!after.K8sOnly || after.AssignedNCPUs != 0 || after.State != "free") {
		return empty, fmt.Errorf("%w: %s changed workload type or idle state during sync", pbs.ErrUncertain, change.VNode)
	}
	if after.IsOffline() || after.AssignedNCPUs > change.NCPUs {
		return empty, fmt.Errorf("%w: vnode %s changed during update", pbs.ErrUncertain, change.VNode)
	}
	return after, nil
}
