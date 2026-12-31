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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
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
	probe               *scatterProbe
	WorkloadTypeEnabled bool
	HA                  *HAReadiness
	SyncLock            *sync.Mutex
	PlaceholderOwner    string
	Tenants             map[string]Tenant
	DynamicTenants      *DynamicTenantSource
	client.Client
	Reader     client.Reader
	Jobs       pbs.JobClient
	Allocation pbs.AllocationReader
	VNodes     interface {
		GetVNode(context.Context, string) (pbs.VNode, error)
	}
}

func hasGate(pod *corev1.Pod) bool {
	for _, gate := range pod.Spec.SchedulingGates {
		if gate.Name == GateName {
			return true
		}
	}
	return false
}

// A tenant may request a hold but cannot authorize a group. The allocation
// UID is unknown at CREATE. Until a trusted patch replaces the extra gate
// with membership, a fresh Pod must not trigger single-Pod submission.
const scatterPendingGate = "pbs-next.io/group-pending"

func scatterPendingPod(p *corev1.Pod) bool {
	for _, gate := range p.Spec.SchedulingGates {
		if gate.Name == scatterPendingGate {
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

	if !r.managedNamespace(req.Namespace) {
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

	// The group owns submission and cleanup. Even an incomplete marker
	// must never cause a per-member submission or a shared Job deletion.
	if r.probe != nil && r.probe.member(pod) {
		return r.reconcileProbe(ctx, pod)
	}
	if _, group := pod.Annotations[scatterGroupKey]; group {
		return ctrl.Result{}, nil
	}

	if pod.Annotations[DeleteKey] != "" {
		return ctrl.Result{}, nil
	}

	id := pbs.JobID(pod.Annotations[JobIDKey])
	intent := pod.Annotations[IntentKey]
	// Never shadow an existing submission, recovery or release receipt.
	if id == "" && intent == "" && scatterPendingPod(pod) {
		return ctrl.Result{}, nil
	}

	// An unprovisioned or temporarily unavailable tenant stays gated with
	// no submit intent or PBS calls. Only waiting Pods retry; no user scan.
	// Never short-circuit recovery or finalizer handling on a token failure.
	if id == "" && intent == "" && hasGate(pod) && pod.Spec.NodeName == "" &&
		pod.DeletionTimestamp == nil && !terminal(pod) {
		if err := r.tenantReady(ctx, pod.Namespace); err != nil {
			logger.V(1).Info("Waiting for PBS tenant credential", "namespace", pod.Namespace, "reason", err.Error())
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}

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
			(pod.Spec.NodeName != "" || (!hasGate(pod) && !pendingCancellation(pod))) {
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

	if pod.Annotations["pbs-next.io/rerun"] != "" {
		logger.Info("Legacy rerun record requires verification")
		return wait, nil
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

		jobs, err := r.submitJobsFor(pod.Namespace)
		if err != nil {
			return ctrl.Result{}, err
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
			ctx, pod, "Submitting", map[string]any{"message": ""},
		); err != nil {
			return ctrl.Result{}, errors.Join(err, r.clearUnsent(ctx, pod))
		}

		request := pbs.JobRequest{
			Name: "pn-" + strings.ReplaceAll(
				string(pod.UID), "-", ""),
			Queue:             "workq",
			NCPUs:             cpu,
			HoldUntilReleased: true,
		}

		if r.WorkloadTypeEnabled {
			request.WorkloadType = pbs.WorkloadK8s
		}
		id, err = jobs.SubmitJob(ctx, request)
		if err != nil {
			// Only explicit proof of non-acceptance allows another submission.
			if id == "" && !errors.Is(err, pbs.ErrUncertain) &&
				(errors.Is(err, pbs.ErrNotStarted) || errors.Is(err, pbs.ErrActiveServerUnavailable) ||
					errors.Is(err, pbs.ErrSubmitRejected)) {
				message := "PBS request not sent"
				badUser := errors.Is(err, pbs.ErrBadUser)
				if badUser {
					message = pbs.ErrBadUser.Error()
				} else if errors.Is(err, pbs.ErrSubmitRejected) {
					message = "PBS rejected submission"
				}
				logger.Info(message)
				statusErr := r.recordAllocation(ctx, pod, "Failed", map[string]any{"message": message})
				if cleanupErr := errors.Join(statusErr, r.clearUnsent(ctx, pod)); cleanupErr != nil {
					return ctrl.Result{}, cleanupErr
				}
				// A corrected execution identity needs a new reconciliation
				// (e.g. a Pod update), not a PBS submit every three seconds.
				if badUser {
					return ctrl.Result{}, nil
				}
				return wait, nil
			}

			logger.Error(err, "PBS submission outcome unknown")
			if err := r.recordAllocation(ctx, pod, "Uncertain", map[string]any{
				"message": "PBS submission outcome unknown",
			}); err != nil {
				return ctrl.Result{}, err
			}
			return wait, nil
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

	// PBS Job cancellation must also clean up a gated Pod.
	if errors.Is(err, pbs.ErrNotFound) ||
		(err == nil && allocation.JobID == id && allocation.PBSState == "F") {

		confirmed, confirmErr := r.readHAAllocation(ctx, pod, id, 0, "", true)

		if errors.Is(confirmErr, pbs.ErrNotFound) ||
			(confirmErr == nil && confirmed.JobID == id && confirmed.PBSState == "F") {

			uid := pod.UID
			if err := r.Delete(ctx, pod, client.Preconditions{UID: &uid}); err != nil &&
				!apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}

			logger.Info("Gated Pod termination requested after PBS job finished", "jobID", id)
		}

		return wait, nil
	}

	if err == nil && allocation.PBSState == "E" {
		return wait, nil
	}
	if err == nil && allocation.Status == "allocated" && !r.validWorkload(pod, allocation) {
		return ctrl.Result{}, fmt.Errorf("cannot confirm placeholder identity for %s", id)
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
		allocation.PBSState != "R" || allocation.NCPUs != cpu ||
		allocation.Worker == "" || allocation.VNode == "" {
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

	// Share one direct, unfiltered list for the early CPU and active allocation checks.
	var initial corev1.PodList
	if err := r.Reader.List(ctx, &initial); err != nil {
		return ctrl.Result{}, fmt.Errorf("list pods before gate release: %w", err)
	}
	requestedMilli := gateSnapshotCPU(&initial, node.Name, pod)
	allocatableMilli := node.Status.Allocatable.Cpu().MilliValue()
	if requestedMilli > allocatableMilli {
		logger.Info("Gate release deferred: insufficient CPU", "worker", node.Name, "requestedMilliCPU", requestedMilli, "allocatableMilliCPU", allocatableMilli)
		return wait, nil
	}

	// A terminating peer can use only spare capacity, never an early release.
	hold := gateHold{node: node, incoming: pod, job: &allocation, spare: allocatableMilli - requestedMilli}
	verified, err := r.verifyGatePeers(ctx, node.Name, &initial, &hold)
	if err != nil {
		logger.Error(err, "Gate release blocked")
		return wait, nil
	}

	if r.VNodes != nil {
		vnode, err := r.VNodes.GetVNode(ctx, allocation.VNode)
		if err != nil {
			logger.Info("PBS vnode verification pending", "reason", err.Error())
			return wait, nil
		}

		if !hold.fitsVNode(vnode) || !vnode.IsHealthy() ||
			vnode.Name != allocation.VNode ||
			vnode.Worker != allocation.Worker ||
			vnode.AssignedNCPUs < allocation.NCPUs {
			logger.Info("Gate release deferred: PBS vnode unavailable",
				"vnode", vnode.Name, "state", vnode.State)
			return wait, nil
		}
	}

	// Allocation checks can take several PBS calls. Refresh CPU requests before opening the Gate.
	var latest corev1.PodList
	if err := r.Reader.List(ctx, &latest); err != nil {
		return ctrl.Result{}, fmt.Errorf("refresh pods before gate release: %w", err)
	}
	if gateSnapshotCPU(&latest, node.Name, pod) > allocatableMilli-hold.milli {
		return wait, nil
	}
	if err := r.confirmGatePeers(node.Name, &latest, verified); err != nil {
		logger.V(1).Info("Gate release deferred after peer refresh", "reason", err.Error())
		return wait, nil
	}

	if hold.milli != 0 && (r.VNodes == nil || !hold.stillPending(r.HA)) {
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

	if hold.milli != 0 {
		logger.Info("Gate counted terminal peer CPU", "jobID", id, "peerJobID", hold.peerID, "milliCPU", hold.milli)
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
	if r.DynamicTenants != nil && (r.DynamicTenants.Client == nil || r.DynamicTenants.Ready == nil) {
		return fmt.Errorf("dynamic tenant source must configure Client and Ready")
	}
	builder := ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		WithEventFilter(r.podEventFilter())
	if r.MPIEnabled() {
		builder.WatchesRawSource(r.probe.mpi)
	}
	return builder.Complete(r)
}

// Watch all namespaces using the existing read-only inventory permission,
// but enqueue only managed workloads. Keep finalizer-bearing Pods visible
// even when their label or credential disappears.
func (r *PodReconciler) podEventFilter() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return r.managedPod(e.Object) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return r.managedPod(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return r.managedPod(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return (r.managedPod(e.ObjectOld) || r.managedPod(e.ObjectNew)) && shouldReconcileUpdate(e)
		},
	}
}

// Always bind the placeholder to this Pod. Only the sharing group is optional.
func (r *PodReconciler) validWorkload(p *corev1.Pod, a pbs.AllocationResult) bool {
	return p.Annotations[JobIDKey] == string(a.JobID) && r.matchesIdentity(p, a)
}

func (r *PodReconciler) matchesIdentity(p *corev1.Pod, a pbs.AllocationResult) bool {
	return (!r.WorkloadTypeEnabled || a.WorkloadType == pbs.WorkloadK8s) &&
		p.UID != "" && p.Annotations[IntentKey] == string(p.UID) && a.JobID.Validate() == nil &&
		r.matchesOwnerAndName(p, a) && a.SleepInfinity && !incompleteRunning(a)
}

func (r *PodReconciler) matchesOwnerAndName(p *corev1.Pod, a pbs.AllocationResult) bool {
	return a.Owner != "" && a.Owner == r.tenantOwner(p.Namespace) &&
		a.Name == "pn-"+strings.ReplaceAll(string(p.UID), "-", "")
}
