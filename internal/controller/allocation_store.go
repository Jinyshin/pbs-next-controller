package controller

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"pbs-next-controller/internal/translator"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var allocationGVK = schema.GroupVersionKind{
	Group:   "pbs-next.io",
	Version: "v1alpha1",
	Kind:    "Allocation",
}

func (r *PodReconciler) recordAllocation(
	ctx context.Context,
	pod *corev1.Pod,
	phase string,
	fields map[string]interface{},
) error {
	cpu, err := translator.RequestedCPU(pod)
	if err != nil {
		return err
	}

	name := "pod-" + string(pod.UID)

	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)

	key := client.ObjectKey{
		Namespace: pod.Namespace,
		Name:      name,
	}

	err = r.Reader.Get(ctx, key, obj)

	if apierrors.IsNotFound(err) {
		obj.SetNamespace(pod.Namespace)
		obj.SetName(name)

		obj.Object["spec"] = map[string]interface{}{
			"podName": pod.Name,
			"podUID":  string(pod.UID),
			"cpu":     int64(cpu),
		}

		if err := r.Create(ctx, obj); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	uid, _, err := unstructured.NestedString(
		obj.Object, "spec", "podUID",
	)
	if err != nil || uid != string(pod.UID) {
		return fmt.Errorf("allocation UID mismatch")
	}

	storedCPU, _, err := unstructured.NestedInt64(
		obj.Object, "spec", "cpu",
	)
	if err != nil || storedCPU != int64(cpu) {
		return fmt.Errorf("allocation CPU mismatch")
	}

	before := obj.DeepCopy()

	status, _, err := unstructured.NestedMap(
		obj.Object, "status",
	)
	if err != nil {
		return err
	}

	if status == nil {
		status = map[string]interface{}{}
	}

	status["phase"] = phase

	for key, value := range fields {
		status[key] = value
	}

	previous, _, _ := unstructured.NestedMap(
		before.Object, "status",
	)

	if reflect.DeepEqual(previous, status) {
		return nil
	}

	status["updatedAt"] = time.Now().UTC().
		Format(time.RFC3339)

	obj.Object["status"] = status

	return r.Status().Patch(
		ctx,
		obj,
		client.MergeFromWithOptions(
			before,
			client.MergeFromWithOptimisticLock{},
		),
	)
}
