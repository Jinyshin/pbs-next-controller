package controller

import (
	"pbs-next-controller/internal/pbs"
	"sort"
	"strings"
)

// Tenant binds an administrator-configured namespace to a PBS identity.
type Tenant struct {
	Owner string
	Jobs  pbs.JobClient
}

func (r *PodReconciler) tenantFor(namespace string) Tenant {
	if tenant, ok := r.Tenants[namespace]; ok {
		return tenant
	}

	if namespace != Namespace && namespace != UserNamespace {
		return Tenant{}
	}

	// Existing namespaces retain their service-account behaviour.
	return Tenant{
		Owner: r.PlaceholderOwner,
		Jobs:  r.Jobs,
	}
}

func (r *PodReconciler) managedNamespace(namespace string) bool {
	if namespace == Namespace || namespace == UserNamespace {
		return true
	}

	tenant, ok := r.Tenants[namespace]
	return ok && tenant.Owner != "" && tenant.Jobs != nil
}

func (r *PodReconciler) managedNamespaces() []string {
	names := []string{Namespace, UserNamespace}
	for namespace := range r.Tenants {
		if namespace != Namespace && namespace != UserNamespace &&
			r.managedNamespace(namespace) {
			names = append(names, namespace)
		}
	}
	sort.Strings(names)
	return names
}

func isPBSNamespace(namespace string) bool {
	return namespace == Namespace ||
		strings.HasPrefix(namespace, Namespace+"-")
}
