package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	resourcehelper "k8s.io/component-helpers/resource"
)

func podCPUMilli(pod *corev1.Pod) int64 {
	requests := resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{UseStatusResources: true})
	return requests.Cpu().MilliValue()
}

// Retain a fresh reader for callers that only need a CPU projection.
func (r *PodReconciler) projectedCPUMilli(ctx context.Context, worker string, incoming *corev1.Pod) (int64, error) {
	var pods corev1.PodList
	if err := r.Reader.List(ctx, &pods); err != nil {
		return 0, err
	}
	return gateSnapshotCPU(&pods, worker, incoming), nil
}

// Gate가 해제됐지만 아직 바인딩되지 않은 관리 Pod도 포함한다.
// PBS 할당량을 따로 더하면 같은 Pod를 두 번 계산하게 된다.
func gateSnapshotCPU(pods *corev1.PodList, worker string, incoming *corev1.Pod) int64 {
	total := podCPUMilli(incoming)
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.UID == incoming.UID || terminal(p) {
			continue
		}
		target := p.Spec.NodeName
		if target == "" && isPBSNamespace(p.Namespace) && p.Labels[Managed] == "true" && !hasGate(p) {
			target = p.Annotations[WorkerKey]
		}
		if target == worker {
			total += podCPUMilli(p)
		}
	}
	return total
}
