package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	resourcehelper "k8s.io/component-helpers/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type syncMode int

const (
	preview syncMode = iota
	applyIdle
)

func TrackResources(
	ctx context.Context,
	kube kubernetes.Interface,
	admin pbs.NodeAdmin,
	reader pbs.AllocationReader,
	apply bool,
) error {

	// Keep the standalone --apply-idle command conservative.
	mode := preview
	if apply {
		mode = applyIdle
	}
	return (ResourceSync{Kube: kube, Admin: admin, Reader: reader}).track(ctx, mode)
}

func (s ResourceSync) track(ctx context.Context, mode syncMode) error {
	var active string
	checkHA := func() error {
		if s.HA == nil {
			return ctx.Err()
		}
		host, err := s.HA.Check(ctx)
		if err == nil && active != "" && host != active {
			return errHAUncertain
		}
		active = host
		return err
	}
	if err := checkHA(); err != nil {
		return err
	}
	vnodes, err := s.Admin.ListNodes(ctx)
	if err != nil {
		return err
	}

	if len(vnodes) == 0 {
		return fmt.Errorf("no managed PBS vnodes")
	}
	var pods *corev1.PodList
	if mode == preview && s.PreviewCache != nil {
		pods = &corev1.PodList{}
		err = s.PreviewCache.List(ctx, pods)
	} else {
		if s.Kube == nil {
			return errors.New("direct Kubernetes client required for live inventory")
		}
		pods, err = s.Kube.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	}
	if err != nil {
		return err
	}

	if mode == applyIdle {
		for _, vnode := range vnodes {
			if vnode.AssignedNCPUs != 0 {
				return fmt.Errorf(
					"refusing sync: active PBS allocation on %s",
					vnode.Name)
			}
		}

		for _, pod := range pods.Items {
			if !terminal(&pod) &&
				(pod.Labels[Managed] == "true" ||
					pod.Annotations[IntentKey] != "") {
				return fmt.Errorf(
					"refusing sync: active managed Pod %s",
					pod.Name)
			}
		}
	}

	byWorker := make(map[string][]*corev1.Pod)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName != "" && !terminal(pod) {
			byWorker[pod.Spec.NodeName] = append(byWorker[pod.Spec.NodeName], pod)
		}
	}
	var failures error
	changes := []pbs.NodeUpdate{}

	var table strings.Builder
	if mode == preview && s.report != nil {
		// PBS can return the same nodes in a different order.
		vnodes = append([]pbs.VNode(nil), vnodes...)
		sort.Slice(vnodes, func(i, j int) bool { return vnodes[i].Name < vnodes[j].Name })
	}
	fmt.Fprintf(&table, "%-12s %10s %10s %10s %10s %10s %10s %10s\n",
		"NODE", "ALLOC(m)", "NORMAL(m)", "MANAGED(m)",
		"PBS_TOTAL", "PBS_USED", "K8S_CAP", "PBS_FREE")

	for _, vnode := range vnodes {
		if !vnode.IsHealthy() {
			fmt.Fprintf(&table, "[SYNC] Skipping offline vnode %s\n", vnode.Name)
			continue
		}

		var node *corev1.Node
		if mode == preview && s.PreviewCache != nil {
			node = &corev1.Node{}
			err = s.PreviewCache.Get(ctx, client.ObjectKey{Name: vnode.Worker}, node)
		} else {
			node, err = s.Kube.CoreV1().Nodes().Get(ctx, vnode.Worker, metav1.GetOptions{})
		}
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("%s: %w", vnode.Worker, err))
			continue
		}
		allocatable := node.Status.Allocatable.Cpu().MilliValue()
		normalCPU, managedCPU, err := s.requests(ctx, vnode, byWorker[node.Name])
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("%s: %w", node.Name, err))
			continue
		}

		target := int(max(int64(0),
			allocatable-normalCPU) / 1000)

		ready := false

		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady {
				ready = condition.Status == corev1.ConditionTrue
			}
		}

		if !ready || node.Spec.Unschedulable {
			target = 0
		}

		free := max(0, vnode.AvailableNCPUs-vnode.AssignedNCPUs)

		fmt.Fprintf(&table,
			"%-12s %10d %10d %10d %10d %10d %10d %10d\n",
			node.Name,
			allocatable,
			normalCPU,
			managedCPU,
			vnode.AvailableNCPUs,
			vnode.AssignedNCPUs,
			target,
			free,
		)

		if target != vnode.AvailableNCPUs {
			if mode == applyIdle && !vnode.K8sOnly {
				fmt.Fprintf(&table, "[SYNC] Preserving PBS ncpus on %s: workload_type is not exclusively k8s\n", vnode.Name)
				continue
			}
			change := pbs.NodeUpdate{VNode: vnode.Name, NCPUs: target, RequireIdleK8sOnly: true}
			changes = append(changes, change)
		}

		if target < vnode.AssignedNCPUs {
			fmt.Fprintf(&table,
				"WARNING: %s target below PBS assigned CPU\n",
				node.Name,
			)
		}
	}

	if mode != preview || s.report == nil || failures != nil || s.report.changedOrDue(table.String(), time.Now()) {
		fmt.Print(table.String())
	}

	if mode == preview || (mode == applyIdle && failures != nil) {
		return failures
	}
	for _, change := range changes {
		if err := checkHA(); err != nil {
			return errors.Join(failures, err)
		}
		result, err := s.Admin.UpdateNode(ctx, change)
		if errors.Is(err, pbs.ErrVNodeOffline) {
			fmt.Printf("[SYNC] Skipping newly offline vnode %s\n", change.VNode)
			continue
		}
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("%s: %w", change.VNode, err))
			continue
		}
		fmt.Printf(
			"[SYNC] %s ncpus=%d\n",
			result.Name,
			result.AvailableNCPUs,
		)
	}
	return errors.Join(failures, checkHA())
}

// Never double-count a managed Pod or treat an uncertain allocation as unmanaged.
func (s ResourceSync) requests(ctx context.Context, vnode pbs.VNode, pods []*corev1.Pod) (normal, managed int64, err error) {
	for _, pod := range pods {
		requests := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{UseStatusResources: true})
		cpu := requests.Cpu().MilliValue()
		id := pbs.JobID(pod.Annotations[JobIDKey])
		if !isPBSNamespace(pod.Namespace) ||
			(pod.Labels[Managed] != "true" && pod.Annotations[IntentKey] == "" && id == "") {
			normal += cpu
			continue
		}
		if pod.Labels[Managed] != "true" || pod.UID == "" || pod.Annotations[IntentKey] != string(pod.UID) ||
			pod.Annotations[WorkerKey] != vnode.Worker || id == "" || hasGate(pod) {
			return 0, 0, fmt.Errorf("incomplete PBS identity for %s/%s", pod.Namespace, pod.Name)
		}
		allocation, err := s.Reader.GetAllocation(ctx, id)
		if err != nil {
			return 0, 0, fmt.Errorf("allocation %s: %w", id, err)
		}
		if allocation.JobID != id || allocation.Status != "allocated" || allocation.Worker != vnode.Worker ||
			allocation.VNode != vnode.Name || int64(allocation.NCPUs) != (cpu+999)/1000 {
			return 0, 0, fmt.Errorf("inconsistent PBS allocation %s", id)
		}
		managed += cpu
	}
	if managed > int64(vnode.AssignedNCPUs)*1000 {
		return 0, 0, fmt.Errorf("managed requests exceed PBS assignment")
	}
	return normal, managed, nil
}
