package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/translator"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	Namespace     = "pbs-next"
	UserNamespace = "pbs-next-user"
	GateName      = "pbs-next.io/allocation"
	Managed       = "pbs-next.io/managed"
	Finalizer     = "pbs-next.io/placeholder"

	IntentKey = "pbs-next.io/submit-intent"
	JobIDKey  = "pbs-next.io/job-id"
	WorkerKey = "pbs-next.io/worker"
	DeleteKey = "pbs-next.io/delete-status"
)

type PodReconciler struct {
	HA            *HAReadiness
	SyncLock      *sync.Mutex
	SyncResources func(context.Context) error
	client.Client
	Reader     client.Reader
	Jobs       pbs.JobClient
	Allocation pbs.AllocationReader
}

func hasGate(pod *corev1.Pod) bool {
	for _, gate := range pod.Spec.SchedulingGates {
		if gate.Name == GateName {
			return true
		}
	}
	return false
}

func terminal(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded ||
		pod.Status.Phase == corev1.PodFailed
}

func (r *PodReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (ctrl.Result, error) {

	logger := ctrl.LoggerFrom(ctx)
	wait := ctrl.Result{RequeueAfter: 3 * time.Second}

	if req.Namespace != Namespace && req.Namespace != UserNamespace {
		return ctrl.Result{}, nil
	}

	if r.SyncLock != nil {
		r.SyncLock.Lock()
		defer r.SyncLock.Unlock()
	}

	pod := &corev1.Pod{}

	if err := r.Reader.Get(
		ctx, req.NamespacedName, pod,
	); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if pod.Labels[Managed] != "true" &&
		!controllerutil.ContainsFinalizer(pod, Finalizer) {
		return ctrl.Result{}, nil
	}

	if pod.Annotations[DeleteKey] != "" {
		return ctrl.Result{}, nil
	}

	id := pbs.JobID(pod.Annotations[JobIDKey])
	intent := pod.Annotations[IntentKey]

	if r.HA != nil {
		if _, err := r.HA.Check(ctx); err != nil {
			logger.Info("PBS HA degraded; reconciliation paused", "reason", err.Error())

			if intent == string(pod.UID) {
				if err := r.recordAllocation(ctx, pod, "Uncertain",
					map[string]interface{}{
						"message": "PBS temporarily unavailable; allocation retained",
					}); err != nil {
					return ctrl.Result{}, err
				}
			}

			return wait, nil
		}
	}

	if id == "" && intent == string(pod.UID) {
		recoveredID, err := r.recoverSubmission(ctx, pod)
		if err != nil {
			return ctrl.Result{}, err
		}

		if recoveredID == "" {
			if err := r.recordAllocation(
				ctx, pod, "Uncertain",
				map[string]interface{}{
					"message": "PBS submission outcome unknown",
				},
			); err != nil {
				return ctrl.Result{}, err
			}

			logger.Info("Waiting for PBS submission recovery")
			return wait, nil
		}

		if err := r.recordAllocation(
			ctx, pod, "Submitted",
			map[string]interface{}{
				"jobID":   string(recoveredID),
				"message": "Job ID recovered",
			},
		); err != nil {
			return ctrl.Result{}, err
		}

		before := pod.DeepCopy()
		pod.Annotations[JobIDKey] = string(recoveredID)

		if err := r.save(ctx, before, pod); err != nil {
			return ctrl.Result{}, err
		}

		logger.Info("PBS Job recovered",
			"jobID", recoveredID)

		return wait, nil
	}

	// 1. Pod 종료 또는 안전하게 취소 가능한 경우
	if terminal(pod) || pod.DeletionTimestamp != nil {

		if !terminal(pod) &&
			(pod.Spec.NodeName != "" || !hasGate(pod)) {
			return wait, nil
		}

		if id == "" {
			if intent != "" {
				return ctrl.Result{}, fmt.Errorf(
					"submission result uncertain; manual verification required")
			}
			return ctrl.Result{}, nil
		}

		if intent != string(pod.UID) {
			return ctrl.Result{}, fmt.Errorf("Pod UID mismatch")
		}

		return r.releaseAllocation(ctx, pod, id)
	}

	// 이미 승인된 Pod는 재제출하지 않음
	if !hasGate(pod) {
		if err := r.checkActiveAllocation(ctx, pod); err != nil {
			if errors.Is(err, errAllocationLost) {
				logger.Error(err, "ACTIVE ALLOCATION LOST")
			} else {
				logger.Info("PBS allocation verification pending", "reason", err.Error())
				if id != "" && intent == string(pod.UID) {
					if err := r.recordAllocation(ctx, pod, "Uncertain",
						map[string]interface{}{
							"message": "PBS allocation verification pending; Pod retained",
						}); err != nil {
						return ctrl.Result{}, err
					}
				}
			}

			if errors.Is(err, errAllocationLost) {
				if err := r.recordAllocation(
					ctx, pod, "Uncertain",
					map[string]interface{}{
						"message": "PBS allocation lost; terminating Pod",
					},
				); err != nil {
					return ctrl.Result{}, err
				}

				uid := pod.UID

				if err := r.Delete(
					ctx, pod,
					client.Preconditions{UID: &uid},
				); err != nil && !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}

				logger.Info("Pod termination requested after allocation loss")
			}
		} else if pod.Status.Phase == corev1.PodRunning {
			if err := r.recordAllocation(
				ctx, pod, "Running",
				map[string]interface{}{
					"jobID":   string(id),
					"message": "",
				},
			); err != nil {
				return ctrl.Result{}, err
			}
		}
		return wait, nil
	}

	if pod.Spec.NodeName != "" {
		return wait, nil
	}

	if pod.Labels[Managed] != "true" {
		return ctrl.Result{}, nil
	}

	// PoC에서는 기존 배치 조건이 없는 Pod만 지원
	if pod.Spec.Affinity != nil ||
		len(pod.Spec.NodeSelector) != 0 {
		return ctrl.Result{}, fmt.Errorf(
			"existing scheduling constraints not supported")
	}

	cpu, err := translator.RequestedCPU(pod)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Allow workload lifetime to follow the Pod.
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return ctrl.Result{}, fmt.Errorf("restartPolicy must be Never")
	}

	if err := r.checkActiveAllocations(ctx); err != nil {
		logger.Error(err, "PBS admission blocked")
		return wait, nil
	}

	// 2. 실제 PBS Job 제출
	if id == "" {

		// 이전 제출 결과가 불확실하면 자동 재제출 금지
		if intent != "" {
			logger.Info("Submission requires verification")
			return ctrl.Result{}, nil
		}

		// Sync before recording submission intent. Capacity shortages belong in the PBS queue.
		if r.SyncResources != nil {
			if err := r.SyncResources(ctx); err != nil {
				logger.Error(err, "Resource sync failed; submission deferred")
				return wait, nil
			}
		}
		before := pod.DeepCopy()

		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}

		pod.Annotations[IntentKey] = string(pod.UID)
		controllerutil.AddFinalizer(pod, Finalizer)

		if err := r.save(ctx, before, pod); err != nil {
			return ctrl.Result{}, err
		}

		if err := r.recordAllocation(
			ctx, pod, "Submitting", nil,
		); err != nil {
			return ctrl.Result{}, err
		}

		request := pbs.JobRequest{
			Name: "pn-" + strings.ReplaceAll(
				string(pod.UID), "-", ""),
			Queue:             "workq",
			K8sCPU:            cpu,
			HoldUntilReleased: true,
		}

		id, err = r.Jobs.SubmitJob(ctx, request)
		if err != nil {
			if errors.Is(err, pbs.ErrActiveServerUnavailable) {
				// GraphQL 요청을 전송하기 전에 실패한 경우만
				// submit intent를 제거하고 다시 시도한다.
				previous := pod.DeepCopy()
				delete(pod.Annotations, IntentKey)

				if patchErr := r.save(ctx, previous, pod); patchErr != nil {
					return ctrl.Result{}, patchErr
				}

				logger.Info("Waiting for active PBS server")
				return wait, nil
			}

			logger.Error(err, "PBS submit failed or uncertain")
			return ctrl.Result{}, nil
		}

		if err := r.recordAllocation(
			ctx, pod, "Submitted",
			map[string]interface{}{
				"jobID": string(id),
			},
		); err != nil {
			return ctrl.Result{}, err
		}

		logger.Info("PBS Job submitted",
			"jobID", id, "cpu", cpu)

		// API에서 최신 Pod를 다시 조회
		current := &corev1.Pod{}

		if err := r.Reader.Get(
			ctx, req.NamespacedName, current,
		); err != nil {
			logger.Error(err, "Job ID recording failed", "jobID", id)
			return ctrl.Result{}, err
		}

		if current.UID != pod.UID ||
			current.Annotations[IntentKey] != string(pod.UID) {
			return ctrl.Result{}, fmt.Errorf(
				"Pod changed during submission; inspect PBS job %s", id)
		}

		before = current.DeepCopy()
		current.Annotations[JobIDKey] = string(id)

		if err := r.save(ctx, before, current); err != nil {
			logger.Error(err, "Job ID recording failed", "jobID", id)
			return ctrl.Result{}, err
		}

		return wait, nil
	}

	if intent != string(pod.UID) {
		return ctrl.Result{}, fmt.Errorf("Pod UID mismatch")
	}

	// 3. PBS Scheduler의 할당 결과 확인
	allocation, err := r.Allocation.GetAllocation(ctx, id)
	if err != nil {
		return ctrl.Result{}, err
	}

	if allocation.Status == "pending" {
		logger.Info("Waiting for PBS allocation", "jobID", id)
		return wait, nil
	}

	if allocation.Status != "allocated" ||
		allocation.JobID != id ||
		allocation.K8sCPU != cpu ||
		allocation.Worker == "" {
		return ctrl.Result{}, fmt.Errorf(
			"invalid or inactive PBS allocation for %s", id)
	}

	// 4. 실제 Kubernetes Node 확인
	node := &corev1.Node{}

	if err := r.Reader.Get(ctx,
		client.ObjectKey{Name: allocation.Worker}, node,
	); err != nil {
		if apierrors.IsNotFound(err) {
			return wait, nil
		}
		return ctrl.Result{}, err
	}

	ready := false

	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			ready = condition.Status == corev1.ConditionTrue
		}
	}

	if !ready || node.Spec.Unschedulable {
		return wait, nil
	}

	if node.Labels["kubernetes.io/hostname"] != allocation.Worker {
		return ctrl.Result{}, fmt.Errorf("node hostname mismatch")
	}

	if err := r.checkActiveAllocations(ctx); err != nil {
		logger.Error(err, "Gate release blocked")
		return wait, nil
	}

	requestedMilli, err := r.projectedCPUMilli(ctx, node.Name, pod)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list pods before gate release: %w", err)
	}
	allocatableMilli := node.Status.Allocatable.Cpu().MilliValue()
	if requestedMilli > allocatableMilli {
		logger.Info("Gate release deferred: insufficient CPU", "worker", node.Name, "requestedMilliCPU", requestedMilli, "allocatableMilliCPU", allocatableMilli)
		return wait, nil
	}

	// 5. 배치 조건 추가 및 자신의 Gate만 제거
	before := pod.DeepCopy()

	pod.Spec.Tolerations = append(
		pod.Spec.Tolerations,
		corev1.Toleration{
			Key:      "pbs-next.io/dedicated",
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		},
	)

	if err := r.recordAllocation(
		ctx, pod, "Allocated",
		map[string]interface{}{
			"jobID":   string(id),
			"vnode":   allocation.VNode,
			"worker":  allocation.Worker,
			"nodeUID": string(node.UID),
		},
	); err != nil {
		return ctrl.Result{}, err
	}

	pod.Spec.NodeSelector = map[string]string{
		"kubernetes.io/hostname": allocation.Worker,
	}

	gates := []corev1.PodSchedulingGate{}

	for _, gate := range pod.Spec.SchedulingGates {
		if gate.Name != GateName {
			gates = append(gates, gate)
		}
	}

	pod.Spec.SchedulingGates = gates
	pod.Annotations[WorkerKey] = allocation.Worker

	if err := r.save(ctx, before, pod); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("Pod scheduling approved",
		"jobID", id, "worker", allocation.Worker)

	return ctrl.Result{}, nil
}

func (r *PodReconciler) save(
	ctx context.Context,
	before, after *corev1.Pod,
) error {
	return r.Patch(ctx, after,
		client.MergeFromWithOptions(
			before,
			client.MergeFromWithOptimisticLock{},
		),
	)
}

func (r *PodReconciler) SetupWithManager(
	mgr ctrl.Manager,
) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		Complete(r)
}
