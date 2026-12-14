package translator

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
)

func RequestedCPU(pod *corev1.Pod) (int, error) {
	if len(pod.Spec.InitContainers) != 0 {
		return 0, fmt.Errorf("init containers are not supported")
	}

	if pod.Spec.Resources != nil {
		return 0, fmt.Errorf("pod-level resources not supported")
	}

	if !pod.Spec.Overhead.Cpu().IsZero() {
		return 0, fmt.Errorf("CPU overhead not supported")
	}

	var total int64

	for _, container := range pod.Spec.Containers {
		cpu, exists := container.Resources.Requests[corev1.ResourceCPU]

		if !exists {
			return 0, fmt.Errorf(
				"container %s has no CPU request",
				container.Name,
			)
		}

		milliCPU := cpu.MilliValue()

		if milliCPU <= 0 || milliCPU%1000 != 0 {
			return 0, fmt.Errorf(
				"container %s requires positive integer CPU",
				container.Name,
			)
		}

		limit, exists := container.Resources.Limits[corev1.ResourceCPU]
		if !exists {
			return 0, fmt.Errorf(
				"container %s has no CPU limit",
				container.Name,
			)
		}

		if limit.Cmp(cpu) != 0 {
			return 0, fmt.Errorf(
				"container %s CPU request and limit must match",
				container.Name,
			)
		}

		total += milliCPU
	}

	if total <= 0 {
		return 0, fmt.Errorf("invalid CPU request")
	}

	return int(total / 1000), nil
}
