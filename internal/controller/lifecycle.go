package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const ReleaseKey = "pbs-next.io/release-requested"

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

	if !r.validWorkload(pod, allocation) {
		return ctrl.Result{}, fmt.Errorf("cannot confirm placeholder before deleting %s", id)
	}
	_, err = r.tenantFor(pod.Namespace).Jobs.DeleteJob(ctx, id)

	if err != nil && !errors.Is(err, pbs.ErrNotFound) {
		return ctrl.Result{}, err
	}

	before := pod.DeepCopy()
	pod.Annotations[ReleaseKey] = "requested"

	if err := r.save(ctx, before, pod); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("PBS deletion requested", "jobID", id)

	return wait, nil
}
