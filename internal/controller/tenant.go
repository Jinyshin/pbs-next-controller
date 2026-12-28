package controller

import (
	"context"
	"fmt"
	"strings"

	"pbs-next-controller/internal/config"
	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// Tenant binds an administrator-controlled namespace to a PBS identity.
type Tenant struct {
	Owner string
	Jobs  pbs.JobClient
}

// DynamicTenantSource resolves only the identity needed by an individual
// workload. Client must return an identity-scoped client even if the credential
// is temporarily unavailable. Readiness is tested separately for new submits;
// removing a token cannot remove an active Pod from the safety checks.
type DynamicTenantSource struct {
	Client func(user string) pbs.JobClient
	Ready  func(context.Context, string) error
	// SubmitClient may enforce a stricter grant than cleanup/read access.
	SubmitClient func(user string) pbs.JobClient
}

func (r *PodReconciler) tenantOwner(namespace string) string {
	if tenant, ok := r.Tenants[namespace]; ok {
		return tenant.Owner
	}
	if namespace == Namespace || namespace == UserNamespace {
		return r.PlaceholderOwner
	}
	if r.DynamicTenants != nil {
		if user, ok := config.TenantUsername(namespace); ok {
			return user
		}
	}
	return ""
}

func (r *PodReconciler) tenantFor(namespace string) Tenant {
	if tenant, ok := r.Tenants[namespace]; ok {
		return tenant
	}
	if namespace == Namespace || namespace == UserNamespace {
		return Tenant{Owner: r.PlaceholderOwner, Jobs: r.Jobs}
	}
	if r.DynamicTenants != nil && r.DynamicTenants.Client != nil {
		if user, ok := config.TenantUsername(namespace); ok {
			return Tenant{Owner: user, Jobs: r.DynamicTenants.Client(user)}
		}
	}
	return Tenant{}
}

func (r *PodReconciler) jobsFor(namespace string) (pbs.JobClient, error) {
	tenant := r.tenantFor(namespace)
	if tenant.Owner == "" || tenant.Jobs == nil {
		return nil, fmt.Errorf("PBS identity or client unavailable for namespace %s", namespace)
	}
	if r.DynamicTenants != nil && r.DynamicTenants.SubmitClient != nil &&
		namespace != Namespace && namespace != UserNamespace {
		if _, static := r.Tenants[namespace]; !static {
			return lifecycleTenantClient{tenant.Jobs}, nil
		}
	}
	return tenant.Jobs, nil
}

// A draining-capable credential is never exposed through a submit operation.
type lifecycleTenantClient struct{ pbs.JobClient }

func (c lifecycleTenantClient) SubmitJob(context.Context, pbs.JobRequest) (pbs.JobID, error) {
	return "", fmt.Errorf("%w: submission requires enabled tenant grant", pbs.ErrNotStarted)
}

// Only submission uses the enabled grant; recovery and release can still use
// the same owner's credential while the administrator drains a tenant.
func (r *PodReconciler) submitJobsFor(namespace string) (pbs.JobClient, error) {
	if namespace != Namespace && namespace != UserNamespace && r.DynamicTenants != nil &&
		r.DynamicTenants.SubmitClient != nil {
		if _, static := r.Tenants[namespace]; !static {
			if user, ok := config.TenantUsername(namespace); ok {
				if jobs := r.DynamicTenants.SubmitClient(user); jobs != nil {
					return jobs, nil
				}
				return nil, fmt.Errorf("PBS tenant submission client unavailable")
			}
		}
	}
	return r.jobsFor(namespace)
}

// Identity scope must never depend on the availability of a JWT file. A Pod
// with a live reservation must remain visible after token revocation/expiry.
func (r *PodReconciler) managedNamespace(namespace string) bool {
	if namespace == Namespace || namespace == UserNamespace {
		return true
	}
	if tenant, ok := r.Tenants[namespace]; ok {
		return tenant.Owner != "" && tenant.Jobs != nil
	}
	_, ok := config.TenantUsername(namespace)
	return r.DynamicTenants != nil && ok
}

func (r *PodReconciler) tenantReady(ctx context.Context, namespace string) error {
	if namespace == Namespace || namespace == UserNamespace {
		return nil
	}
	if _, ok := r.Tenants[namespace]; ok {
		return nil
	}
	user, ok := config.TenantUsername(namespace)
	if !ok || r.DynamicTenants == nil || r.DynamicTenants.Ready == nil {
		return fmt.Errorf("PBS tenant credential source unavailable")
	}
	return r.DynamicTenants.Ready(ctx, user)
}

func (r *PodReconciler) managedPod(obj client.Object) bool {
	pod, ok := obj.(*corev1.Pod)
	return ok && pod != nil && r.managedNamespace(pod.Namespace) &&
		(pod.Labels[Managed] == "true" || controllerutil.ContainsFinalizer(pod, Finalizer))
}

func isPBSNamespace(namespace string) bool {
	return namespace == Namespace ||
		strings.HasPrefix(namespace, Namespace+"-")
}
