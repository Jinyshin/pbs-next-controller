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

	if allocation.Status != "allocated" ||
		allocation.JobID != id ||
		allocation.NCPUs != cpu ||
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

// Submission checks ambiguous allocations; Gate release checks the target worker.
func (r *PodReconciler) checkActiveAllocations(
	ctx context.Context, worker string,
) error {

	pods := &corev1.PodList{}

	// A single fresh cluster-wide list includes newly registered namespaces
	// and allocations whose token disappeared. Do not filter by labels on
	// the API request: finalizer-bearing Pods can require recovery.
	if err := r.Reader.List(ctx, pods); err != nil {
		return err
	}

	return r.visitActivePods(worker, pods, false, func(p *corev1.Pod) error {
		return r.checkActiveAllocation(ctx, p)
	})
}

// Apply identical recovery, uncertainty and placement rules to both Gate reads.
// The visitor checks PBS on the first read and compares versions on the last.
func (r *PodReconciler) visitActivePods(worker string, pods *corev1.PodList, gateRead bool, visit func(*corev1.Pod) error) error {
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !r.managedPod(pod) {
			continue
		}

		// Skip only allocations clearly attributed to a different worker.
		// Missing or conflicting placement metadata still requires verification.
		if assigned := pod.Annotations[WorkerKey]; assigned != "" &&
			(worker == "" || assigned != worker) &&
			pod.Annotations[IntentKey] == string(pod.UID) &&
			pbs.JobID(pod.Annotations[JobIDKey]).Validate() == nil &&
			(pod.Spec.NodeName == "" || pod.Spec.NodeName == assigned) {
			continue
		}

		if terminal(pod) {
			if !controllerutil.ContainsFinalizer(pod, Finalizer) {
				continue
			}
			if !gateRead || worker == "" {
				return fmt.Errorf(
					"Pod %s release not confirmed", pod.Name)
			}
			if err := visit(pod); err != nil {
				return err
			}
			continue
		}

		if hasGate(pod) {
			// Another UID can enter PBS while this one is still gated. Its
			// unknown placement continues to block gate release on any worker.
			if pod.Annotations[IntentKey] != "" &&
				pod.Annotations[JobIDKey] == "" &&
				(worker != "" || pod.Spec.NodeName != "" || pod.Annotations[IntentKey] != string(pod.UID)) {
				return fmt.Errorf(
					"Pod %s submission uncertain", pod.Name)
			}
			continue
		}

		if err := visit(pod); err != nil {
			return err
		}
	}

	return nil
}

// Keep only local peer identities between the two reads, never a cross-reconcile cache.
type gatePeerVersions map[string]string

func (r *PodReconciler) verifyGatePeers(ctx context.Context, worker string, pods *corev1.PodList, hold *gateHold) (gatePeerVersions, error) {
	verified := make(gatePeerVersions)
	err := r.visitActivePods(worker, pods, true, func(p *corev1.Pod) error {
		id := string(p.UID)
		if id == "" || p.ResourceVersion == "" || verified[id] != "" {
			return fmt.Errorf("ambiguous active peer %s", p.Name)
		}
		if terminal(p) {
			if !r.reserveTerminatingPeer(ctx, hold, p) {
				return fmt.Errorf("Pod %s release not confirmed", p.Name)
			}
		} else if err := r.checkActiveAllocation(ctx, p); err != nil {
			return err
		}
		verified[id] = p.ResourceVersion
		return nil
	})
	return verified, err
}

// Consume the per-attempt set. New, changed, duplicated or missing peers defer release.
func (r *PodReconciler) confirmGatePeers(worker string, pods *corev1.PodList, verified gatePeerVersions) error {
	err := r.visitActivePods(worker, pods, true, func(p *corev1.Pod) error {
		id := string(p.UID)
		if rv, ok := verified[id]; !ok || rv == "" || rv != p.ResourceVersion {
			return fmt.Errorf("active peer %s changed during gate checks", p.Name)
		}
		delete(verified, id)
		return nil
	})
	if err != nil {
		return err
	}
	if len(verified) != 0 {
		return errors.New("active peer disappeared during gate checks")
	}
	return nil
}
