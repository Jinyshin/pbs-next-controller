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
	WorkloadTypeEnabled bool
	retryClock          func() time.Time
	HA                  *HAReadiness
	SyncLock            *sync.Mutex
	SyncResources       func(context.Context) error
	SyncWorker          func(context.Context, string) error
	Rerun               rerunClient
	PlaceholderOwner    string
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

	// A pending rerun must not delay deletion, finalization or an unrelated submission.
	var retry retryState
	if id != "" && hasGate(pod) && !terminal(pod) && pod.DeletionTimestamp == nil && intent == string(pod.UID) {
		var err error
		retry, err = readRetry(pod, id)
		if err != nil {
			return ctrl.Result{}, err
		}
		if retry.inFlight() {
			if left := retry.NextPoll.Sub(r.retryNow()); left > 0 {
				return ctrl.Result{RequeueAfter: left}, nil
			}
		}
	}

	if r.HA != nil {
		if _, err := r.HA.Check(ctx); err != nil {
			logger.Info("PBS HA degraded; reconciliation paused", "reason", err.Error())
			if retry.inFlight() {
				return r.waitForRerun(ctx, pod, retry, "PBS HA unavailable", false)
			}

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

	// 2. 실제 PBS Job 제출
	if id == "" {
		if err := r.checkActiveAllocations(ctx, ""); err != nil {
			logger.Error(err, "PBS admission blocked")
			return wait, nil
		}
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

		if r.WorkloadTypeEnabled {
			request.WorkloadType = pbs.WorkloadK8s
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
	if err == nil && allocation.Status == "allocated" && !r.validWorkload(pod, allocation) {
		return ctrl.Result{}, fmt.Errorf("cannot confirm placeholder identity for %s", id)
	}
	if retry.inFlight() {
		if err != nil {
			return r.waitForRerun(ctx, pod, retry, "PBS job lookup failed", false)
		}
		if allocation.JobID != id {
			return r.waitForRerun(ctx, pod, retry, "PBS job ID mismatch", true)
		}
		switch allocation.PBSState {
		case "Q":
			if !retry.Queued || !retry.NextPoll.IsZero() {
				if err := r.resolveRerun(ctx, pod, &retry, allocation); err != nil {
					return ctrl.Result{}, err
				}
			}
			return wait, nil
		case "H", "F":
			return r.waitForRerun(ctx, pod, retry, "unexpected PBS state "+allocation.PBSState, true)
		}
		if allocation.RunCount <= retry.Sent || allocation.K8sCPU != cpu || allocation.Worker == "" || !r.matchesPlaceholder(pod, allocation) {
			return r.waitForRerun(ctx, pod, retry, "new PBS execution not confirmed", false)
		}
		if err := r.resolveRerun(ctx, pod, &retry, allocation); err != nil {
			return ctrl.Result{}, err
		}
	}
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

	// An old R response after qrerun must never open the Gate.
	if retry.Run > allocation.RunCount {
		logger.Info("Waiting for current PBS run_count", "jobID", id)
		return wait, nil
	}
	if retry.Sent > 0 {
		if allocation.RunCount <= retry.Sent {
			logger.Info("Waiting for confirmed new PBS execution", "jobID", id, "previousRun", retry.Sent)
			return wait, nil
		}
		if !r.matchesPlaceholder(pod, allocation) {
			return wait, fmt.Errorf("unexpected placeholder after rerun: %s", id)
		}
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

	requestedMilli, err := r.projectedCPUMilli(ctx, node.Name, pod)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list pods before gate release: %w", err)
	}
	allocatableMilli := node.Status.Allocatable.Cpu().MilliValue()
	if requestedMilli > allocatableMilli {
		logger.Info("Gate release deferred: insufficient CPU", "worker", node.Name, "requestedMilliCPU", requestedMilli, "allocatableMilliCPU", allocatableMilli)
		if r.Rerun != nil && r.SyncWorker != nil {
			if err := r.checkActiveAllocations(ctx, node.Name); err != nil {
				logger.Error(err, "Reservation recovery blocked", "worker", node.Name)
				return wait, nil
			}
			return wait, r.handleCPUConflict(ctx, pod, node, allocation, retry)
		}
		return wait, nil
	}

	if err := r.checkActiveAllocations(ctx, ""); err != nil {
		logger.Error(err, "Gate release blocked")
		return wait, nil
	}

	if retry.Sent > 0 {
		if err := r.verifyRetryJob(ctx, pod, allocation); err != nil {
			return wait, err
		}
	}
	// Allocation checks can take several PBS calls. Refresh CPU requests before opening the Gate.
	requestedMilli, err = r.projectedCPUMilli(ctx, node.Name, pod)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("refresh pods before gate release: %w", err)
	}
	if requestedMilli > allocatableMilli {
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
	delete(pod.Annotations, retryKey)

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

// A workload label selects the sharing group. Also bind it to this Pod
// before opening the gate, accepting recovery or modifying a live job.
func (r *PodReconciler) validWorkload(p *corev1.Pod, a pbs.AllocationResult) bool {
	if !r.WorkloadTypeEnabled {
		return true
	}
	return p.Annotations[JobIDKey] == string(a.JobID) && r.matchesIdentity(p, a)
}

func (r *PodReconciler) matchesIdentity(p *corev1.Pod, a pbs.AllocationResult) bool {
	return (!r.WorkloadTypeEnabled || a.WorkloadType == pbs.WorkloadK8s) &&
		p.UID != "" && p.Annotations[IntentKey] == string(p.UID) && a.JobID.Validate() == nil &&
		a.Name == "pn-"+strings.ReplaceAll(string(p.UID), "-", "") && a.SleepInfinity &&
		(a.Owner != "" && a.Owner == r.PlaceholderOwner) && (a.PBSState != "R" || a.NCPUs == 1)
}
