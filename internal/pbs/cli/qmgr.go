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
	if change.K8sCPU < 0 {
		return empty, fmt.Errorf("negative k8s_cpu total")
	}
	before, err := c.readNode(ctx, change.VNode)
	if err != nil {
		return empty, err
	}
	if before.IsOffline() {
		return empty, fmt.Errorf("%w: %s", pbs.ErrVNodeOffline, change.VNode)
	}
	if change.Expected != nil && *change.Expected != before {
		return empty, fmt.Errorf("%w: vnode %s changed before update", pbs.ErrUncertain, change.VNode)
	}
	if change.K8sCPU < before.AssignedK8sCPU && change.Expected == nil {
		return empty, fmt.Errorf("requested total %d is below assigned k8s_cpu %d", change.K8sCPU, before.AssignedK8sCPU)
	}
	if before.AvailableK8sCPU == change.K8sCPU {
		return before, nil
	}
	// The vnode and integer are validated above. qmgr interprets the -c argument itself.
	command := fmt.Sprintf("set node %s resources_available.k8s_cpu=%d", change.VNode, change.K8sCPU)
	_, writeErr := c.command(ctx, "qmgr", "-c", command)
	var pathErr *os.PathError
	if errors.Is(writeErr, pbs.ErrPermission) || errors.As(writeErr, &pathErr) {
		return empty, writeErr
	}
	after, readErr := c.readNode(ctx, change.VNode)
	if readErr != nil {
		return empty, errors.Join(pbs.ErrUncertain, writeErr, fmt.Errorf("read vnode %s after qmgr: %w", change.VNode, readErr))
	}
	if writeErr != nil || after.AvailableK8sCPU != change.K8sCPU {
		return empty, errors.Join(pbs.ErrUncertain, writeErr, fmt.Errorf("vnode %s after qmgr: requested total %d, observed total %d, assigned %d", change.VNode, change.K8sCPU, after.AvailableK8sCPU, after.AssignedK8sCPU))
	}
	if change.Expected != nil && (after.IsOffline() || after.AssignedK8sCPU != before.AssignedK8sCPU) {
		return empty, fmt.Errorf("%w: vnode %s changed during update", pbs.ErrUncertain, change.VNode)
	}
	return after, nil
}
