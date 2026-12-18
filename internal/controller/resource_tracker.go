package controller

import (
	"context"
	"errors"
	"fmt"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	resourcehelper "k8s.io/component-helpers/resource"
)

func TrackResources(
	ctx context.Context,
	kube kubernetes.Interface,
	admin pbs.NodeAdmin,
	reader pbs.AllocationReader,
	apply bool,
) error {

	vnodes, err := admin.ListNodes(ctx)
	if err != nil {
		return err
	}

	// 모든 Namespace의 Pod 조회
	pods, err := kube.CoreV1().Pods("").
		List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}

	if apply {
		for _, vnode := range vnodes {
			if vnode.AssignedK8sCPU != 0 {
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

	changes := []pbs.NodeUpdate{}

	fmt.Printf("%-12s %10s %10s %10s %10s %10s %10s %10s\n",
		"NODE", "ALLOC(m)", "NORMAL(m)", "MANAGED(m)",
		"PBS_TOTAL", "PBS_USED", "TARGET", "FREE")

	for _, vnode := range vnodes {
		if vnode.IsOffline() {
			fmt.Printf("[SYNC] Skipping offline vnode %s\n", vnode.Name)
			continue
		}

		node, err := kube.CoreV1().Nodes().
			Get(ctx, vnode.Worker, metav1.GetOptions{})

		if err != nil {
			return err
		}

		allocatable := node.Status.Allocatable.Cpu().MilliValue()

		var normalCPU int64
		var managedCPU int64

		for _, pod := range pods.Items {

			// 다른 노드 및 종료된 Pod 제외
			if pod.Spec.NodeName != node.Name ||
				terminal(&pod) {
				continue
			}

			requests := resourcehelper.PodRequests(
				&pod,
				resourcehelper.PodResourcesOptions{
					UseStatusResources: true,
				},
			)

			cpu := requests.Cpu().MilliValue()

			// 실제 PBS 할당이 유효한지 확인
			managed := false

			if pod.Labels[Managed] == "true" &&
				pod.Annotations[IntentKey] == string(pod.UID) &&
				pod.Annotations[WorkerKey] == node.Name &&
				pod.Annotations[JobIDKey] != "" {

				id := pbs.JobID(
					pod.Annotations[JobIDKey])

				allocation, err := reader.GetAllocation(ctx, id)

				if err == nil &&
					allocation.JobID == id &&
					allocation.Status == "allocated" &&
					allocation.Worker == node.Name &&
					int64(allocation.K8sCPU)*1000 == cpu {
					managed = true
				}
			}

			if managed {
				managedCPU += cpu
			} else {
				normalCPU += cpu
			}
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

		free := max(0, target-vnode.AssignedK8sCPU)

		fmt.Printf(
			"%-12s %10d %10d %10d %10d %10d %10d %10d\n",
			node.Name,
			allocatable,
			normalCPU,
			managedCPU,
			vnode.AvailableK8sCPU,
			vnode.AssignedK8sCPU,
			target,
			free,
		)

		if target != vnode.AvailableK8sCPU {
			changes = append(changes, pbs.NodeUpdate{
				VNode:  vnode.Name,
				K8sCPU: target,
			})
		}

		if target < vnode.AssignedK8sCPU {
			fmt.Printf(
				"WARNING: %s target below PBS assigned CPU\n",
				node.Name,
			)
		}
	}

	if apply {
		for _, change := range changes {
			result, err := admin.UpdateNode(ctx, change)
			if errors.Is(err, pbs.ErrVNodeOffline) {
				fmt.Printf("[SYNC] Skipping newly offline vnode %s\n", change.VNode)
				continue
			}
			if err != nil {
				return err
			}

			fmt.Printf(
				"[SYNC] %s k8s_cpu=%d\n",
				result.Name,
				result.AvailableK8sCPU,
			)
		}
	}

	return nil
}
