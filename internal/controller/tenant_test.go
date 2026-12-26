package controller

import (
	"testing"

	"pbs-next-controller/internal/pbs"
)

type tenantTestClient struct {
	pbs.JobClient
}

func TestTenantRouting(t *testing.T) {
	legacy := &tenantTestClient{}
	rocky := &tenantTestClient{}

	r := &PodReconciler{
		Jobs:             legacy,
		PlaceholderOwner: "pbsworks",
		Tenants: map[string]Tenant{
			"pbs-next-rocky": {
				Owner: "rocky",
				Jobs:  rocky,
			},
		},
	}

	got := r.tenantFor("pbs-next-rocky")
	if got.Owner != "rocky" || got.Jobs != rocky {
		t.Fatal("rocky identity mismatch")
	}

	got = r.tenantFor(Namespace)
	if got.Owner != "pbsworks" || got.Jobs != legacy {
		t.Fatal("legacy identity mismatch")
	}
}
