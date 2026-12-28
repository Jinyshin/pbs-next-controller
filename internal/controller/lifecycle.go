package controller

import (
	"context"
	"errors"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const ReleaseKey = "pbs-next.io/release-requested"

// A deleting Pod can be stuck in Pending forever if it never bound.
func pendingCancellation(p *corev1.Pod) bool {
	return p.DeletionTimestamp != nil && p.Spec.NodeName == "" &&
		p.Status.Phase == corev1.PodPending && p.Status.StartTime == nil &&
		p.Status.HostIP == "" && p.Status.PodIP == "" &&
		len(p.Status.ContainerStatuses) == 0 && len(p.Status.InitContainerStatuses) == 0 &&
		len(p.Status.EphemeralContainerStatuses) == 0 && p.Annotations[WorkerKey] != "" &&
		p.Spec.NodeSelector["kubernetes.io/hostname"] == p.Annotations[WorkerKey]
}

func (r *PodReconciler) releaseAllocation(
	ctx context.Context,
	pod *corev1.Pod,
	id pbs.JobID,
) (ctrl.Result, error) {

	wait := ctrl.Result{RequeueAfter: 3 * time.Second}
	logger := ctrl.LoggerFrom(ctx)

	// 배치된 Pod는 실제 종료 상태 및 Node 상태 확인
	if pod.Spec.NodeName != "" {
		if !terminal(pod) {
			return wait, nil
		}

		node := &corev1.Node{}

		if err := r.Reader.Get(ctx,
			client.ObjectKey{Name: pod.Spec.NodeName},
			node,
		); err != nil {
			return wait, nil
		}

		ready := false

		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady {
				ready = condition.Status == corev1.ConditionTrue
			}
		}

		if !ready {
			logger.Info("Release blocked: node not ready")
			return wait, nil
		}

		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(allocationGVK)

		if err := r.Reader.Get(ctx, client.ObjectKey{
			Namespace: pod.Namespace,
			Name:      "pod-" + string(pod.UID),
		}, obj); err != nil {
			return ctrl.Result{}, err
		}

		nodeUID, _, err := unstructured.NestedString(
			obj.Object, "status", "nodeUID",
		)
		if err != nil {
			return ctrl.Result{}, err
		}

		if nodeUID == "" || nodeUID != string(node.UID) {
			logger.Info("Release blocked: node UID mismatch")
			return wait, nil
		}
	}

	// PBS Job 상태를 먼저 조회
	allocation, err := r.readHAAllocation(ctx, pod, id, 0, "", true)

	if errors.Is(err, errHAUncertain) {
		logger.Info("PBS release confirmation pending", "reason", err.Error())
		return wait, nil
	}

	finished := errors.Is(err, pbs.ErrNotFound)

	if err != nil && !finished {
		return ctrl.Result{}, err
	}

	if err == nil {
		finished = allocation.JobID == id &&
			allocation.PBSState == "F"
	}

	// Re-read from the API after the PBS lookup. A concurrent bind, a
	// replacement Pod or a new status must be evaluated from scratch.
	if !terminal(pod) && !hasGate(pod) && pod.DeletionTimestamp != nil {
		current := &corev1.Pod{}
		if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if current.UID != pod.UID || current.ResourceVersion != pod.ResourceVersion ||
			!pendingCancellation(current) {
			return wait, nil
		}
	}

	// 실제 종료가 확인된 경우에만 Finalizer 제거
	if finished {
		if err := r.recordAllocation(
			ctx, pod, "Released",
			map[string]interface{}{
				"jobID":   string(id),
				"message": "PBS release confirmed",
			},
		); err != nil {
			return ctrl.Result{}, err
		}

		before := pod.DeepCopy()

		pod.Annotations[DeleteKey] = "confirmed"
		controllerutil.RemoveFinalizer(pod, Finalizer)

		if err := r.save(ctx, before, pod); err != nil {
			return ctrl.Result{}, err
		}

		logger.Info("PBS allocation released", "jobID", id)

		return ctrl.Result{}, nil
	}

	if err := r.recordAllocation(
		ctx, pod, "Releasing",
		map[string]interface{}{
			"jobID": string(id),
		},
	); err != nil {
		return ctrl.Result{}, err
	}

	if allocation.PBSState == "E" ||
		pod.Annotations[ReleaseKey] != "" {
		return wait, nil
	}

	// Keep the original tenant and finalizer. A different leader can have
	// the same username but a different PBS request host.
	jobClient, err := r.jobsFor(pod.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	result, err := jobClient.DeleteJob(ctx, id)
	if errors.Is(err, pbs.ErrUncertain) {
		return ctrl.Result{}, err
	}
	if errors.Is(err, pbs.ErrDeleteDenied) {
		const reason = "PBS 15007: delete denied; check Job_Owner and request host"
		logger.Info(reason, "jobID", id, "owner", allocation.Owner)
		if err := r.recordAllocation(ctx, pod, "Releasing", map[string]any{"message": reason}); err != nil {
			return ctrl.Result{}, err
		}
		// Back off without delaying discovery of a manual owner cancellation
		// for minutes. Re-read HA and placeholder identity before each retry.
		return ctrl.Result{RequeueAfter: 20 * time.Second}, nil
	}
	if errors.Is(err, pbs.ErrNotFound) || (err == nil && result == pbs.DeleteAlreadyFinished) {
		// A negative delete response is not an accepted deletion. Wait for
		// independent qstat/HA confirmation before releasing the finalizer.
		return wait, r.recordAllocation(ctx, pod, "Releasing", map[string]any{
			"message": "PBS deletion not acknowledged; verifying job state",
		})
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if result != pbs.DeleteRequested {
		return ctrl.Result{}, pbs.ErrProtocol
	}

	before := pod.DeepCopy()
	pod.Annotations[ReleaseKey] = "requested"

	if err := r.save(ctx, before, pod); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("PBS deletion requested", "jobID", id)

	return wait, r.recordAllocation(ctx, pod, "Releasing", map[string]any{"message": "PBS deletion requested"})
}
