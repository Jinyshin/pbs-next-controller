package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

// clearUnsent is called only by the reconcile that can prove it did not
// create a Job. A later reconcile cannot infer this from an empty PBS list.
func (r *PodReconciler) clearUnsent(ctx context.Context, submitted *corev1.Pod) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		p := &corev1.Pod{}
		if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(submitted), p); err != nil {
			return client.IgnoreNotFound(err)
		}
		if p.UID != submitted.UID || p.Annotations[IntentKey] != string(submitted.UID) ||
			p.Annotations[JobIDKey] != "" || p.Spec.NodeName != "" || !hasGate(p) {
			return fmt.Errorf("Pod changed before clearing unsent PBS submission")
		}
		before := p.DeepCopy()
		delete(p.Annotations, IntentKey)
		controllerutil.RemoveFinalizer(p, Finalizer)
		return r.save(ctx, before, p)
	})
}

// Intent writes and rollbacks would otherwise enqueue an immediate retry
// on every token failure. Let Reconcile decide whether to schedule a retry.
func shouldReconcileUpdate(e event.UpdateEvent) bool {
	old, oldOK := e.ObjectOld.(*corev1.Pod)
	p, ok := e.ObjectNew.(*corev1.Pod)
	return !oldOK || !ok || old.UID != p.UID || p.DeletionTimestamp != nil || terminal(p) ||
		!hasGate(old) || !hasGate(p) || p.Spec.NodeName != "" ||
		p.Annotations[JobIDKey] != "" || old.Annotations[JobIDKey] != "" ||
		old.Annotations[IntentKey] == p.Annotations[IntentKey]
}
