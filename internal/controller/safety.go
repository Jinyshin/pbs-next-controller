package controller

import (
	"context"
	"errors"
	"fmt"

	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/translator"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

var errAllocationLost = errors.New("PBS allocation lost")

func (r *PodReconciler) checkActiveAllocation(
	ctx context.Context,
	pod *corev1.Pod,
) error {

	id := pbs.JobID(pod.Annotations[JobIDKey])
	worker := pod.Annotations[WorkerKey]

	if id == "" || worker == "" ||
		pod.Annotations[IntentKey] != string(pod.UID) {
		return fmt.Errorf(
			"Pod %s has invalid allocation metadata", pod.Name)
	}

	cpu, err := translator.RequestedCPU(pod)
	if err != nil {
		return err
	}

	allocation, err := r.readHAAllocation(ctx, pod, id, cpu, worker, false)

	if errors.Is(err, pbs.ErrNotFound) {
		return fmt.Errorf("%w: job %s", errAllocationLost, id)
	}

	if err != nil {
		return fmt.Errorf("cannot verify PBS job %s: %w", id, err)
	}

	if allocation.Status == "allocated" && !r.validWorkload(pod, allocation) {
		return fmt.Errorf("cannot confirm active placeholder identity for %s", id)
	}
	if allocation.Status != "allocated" ||
		allocation.JobID != id ||
		allocation.K8sCPU != cpu ||
		allocation.Worker != worker {
		return fmt.Errorf("%w: job %s", errAllocationLost, id)
	}

	if pod.Spec.NodeName != "" &&
		pod.Spec.NodeName != worker {
		return fmt.Errorf("%w: worker mismatch", errAllocationLost)
	}

	node := &corev1.Node{}

	if err := r.Reader.Get(ctx,
		client.ObjectKey{Name: worker}, node,
	); err != nil {
		return err
	}

	ready := false

	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			ready = condition.Status == corev1.ConditionTrue
		}
	}

	if !ready {
		return fmt.Errorf("worker %s is not ready", worker)
	}

	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)

	if err := r.Reader.Get(ctx, client.ObjectKey{
		Namespace: pod.Namespace,
		Name:      "pod-" + string(pod.UID),
	}, obj); err != nil {
		return err
	}

	nodeUID, _, err := unstructured.NestedString(
		obj.Object, "status", "nodeUID",
	)
	if err != nil {
		return err
	}

	if nodeUID == "" || nodeUID != string(node.UID) {
		return fmt.Errorf("worker UID mismatch")
	}

	return nil
}

// An empty worker requires cluster-wide verification for submission and Gate release.
func (r *PodReconciler) checkActiveAllocations(
	ctx context.Context, worker string,
) error {

	pods := &corev1.PodList{}

	for _, namespace := range []string{Namespace, UserNamespace} {
		namespacePods := &corev1.PodList{}

		if err := r.Reader.List(
			ctx, namespacePods, client.InNamespace(namespace),
		); err != nil {
			return err
		}

		pods.Items = append(pods.Items, namespacePods.Items...)
	}

	for _, pod := range pods.Items {
		if pod.Labels[Managed] != "true" &&
			!controllerutil.ContainsFinalizer(&pod, Finalizer) {
			continue
		}

		// Skip only allocations clearly attributed to a different worker.
		// Missing or conflicting placement metadata still requires verification.
		if assigned := pod.Annotations[WorkerKey]; worker != "" && assigned != "" &&
			assigned != worker && (pod.Spec.NodeName == "" || pod.Spec.NodeName == assigned) {
			continue
		}

		if terminal(&pod) {
			if controllerutil.ContainsFinalizer(&pod, Finalizer) {
				return fmt.Errorf(
					"Pod %s release not confirmed", pod.Name)
			}
			continue
		}

		if hasGate(&pod) {
			if pod.Annotations[IntentKey] != "" &&
				pod.Annotations[JobIDKey] == "" {
				return fmt.Errorf(
					"Pod %s submission uncertain", pod.Name)
			}
			continue
		}

		if err := r.checkActiveAllocation(ctx, &pod); err != nil {
			return err
		}
	}

	return nil
}
