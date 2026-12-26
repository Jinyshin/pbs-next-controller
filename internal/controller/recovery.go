package controller

import (
	"context"
	"fmt"
	"strings"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (r *PodReconciler) recoverSubmission(
	ctx context.Context,
	pod *corev1.Pod,
) (pbs.JobID, error) {

	expectedName := "pn-" +
		strings.ReplaceAll(string(pod.UID), "-", "")

	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(allocationGVK)

	var storedID string

	err := r.Reader.Get(ctx, client.ObjectKey{
		Namespace: pod.Namespace,
		Name:      "pod-" + string(pod.UID),
	}, obj)

	if err == nil {
		uid, _, err := unstructured.NestedString(
			obj.Object, "spec", "podUID",
		)
		if err != nil || uid != string(pod.UID) {
			return "", fmt.Errorf("allocation UID mismatch")
		}

		storedID, _, err = unstructured.NestedString(
			obj.Object, "status", "jobID",
		)
		if err != nil {
			return "", err
		}
	} else if !apierrors.IsNotFound(err) {
		return "", err
	}

	jobs, err := r.tenantFor(pod.Namespace).Jobs.ListJobs(ctx)
	if err != nil {
		return "", err
	}

	var matches []pbs.Job

	for _, job := range jobs {
		if job.Name == expectedName {
			matches = append(matches, job)
		}
	}

	if len(matches) == 0 {
		return "", nil
	}

	if len(matches) > 1 {
		return "", fmt.Errorf(
			"multiple PBS jobs match Pod UID %s", pod.UID,
		)
	}

	id := matches[0].ID

	if err := id.Validate(); err != nil {
		return "", err
	}

	if storedID != "" && storedID != string(id) {
		return "", fmt.Errorf(
			"CRD job ID and PBS job ID mismatch",
		)
	}

	if r.WorkloadTypeEnabled {
		a, err := r.Allocation.GetAllocation(ctx, id)
		if err != nil {
			return "", err
		}
		if a.JobID != id || !r.matchesIdentity(pod, a) {
			return "", fmt.Errorf("cannot confirm recovered placeholder identity for %s", id)
		}
	}
	return id, nil
}
