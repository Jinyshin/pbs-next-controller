package config

import (
	"context"
	"errors"
	corev1 "k8s.io/api/core/v1"
	"testing"
)

func TestTenantHAHosts(t *testing.T) {
	const want = "pbs-next-master,pbs-next-second"
	for _, pair := range [][2]string{
		{"https://pbs-next-master:8080/graphql", "https://pbs-next-second:8080/graphql"},
		{"https://PBS-NEXT-SECOND.:8080/graphql", "https://pbs-next-master:8080/graphql"},
	} {
		if got, err := TenantHAHosts(pair[0], pair[1]); err != nil || got != want {
			t.Fatalf("unexpected HA pair %q %v", got, err)
		}
	}
	for _, pair := range [][2]string{
		{"https://pbs-next-master:8080/graphql", "https://pbs-next-master:8081/graphql"},
		{"https://192.0.2.10/graphql", "https://pbs-next-second/graphql"},
		{"http://pbs-next-master/graphql", "https://pbs-next-second/graphql"},
		{"https://user@pbs-next-master/graphql", "https://pbs-next-second/graphql"},
		{"https://localhost/graphql", "https://pbs-next-second/graphql"},
	} {
		if _, err := TenantHAHosts(pair[0], pair[1]); err == nil {
			t.Fatalf("invalid HA pair accepted %v", pair)
		}
	}
	if got, err := TenantHAHosts("https://single/graphql", ""); err != nil || got != "" {
		t.Fatal("single server incorrectly required HA attestation", err)
	}
}

func TestJITHARequiresAttestationOnlyForFreshSubmission(t *testing.T) {
	j, c, calls := jitFixture(t)
	j.haHosts = "pbs-next-master,pbs-next-second"
	if token, err := j.Token(t.Context(), "alice", true); err == nil || token != "" || *calls != 0 {
		t.Fatal("unapproved HA submission issued token", err)
	}
	// Recovery and delete must still reach PBS with the original identity,
	// even if the host-trust attestation is interrupted or absent.
	if _, err := j.Token(t.Context(), "alice", false); err != nil || *calls != 1 {
		t.Fatal("existing allocation cleanup blocked", err)
	}
	grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["haHosts"] = "pbs-next-master,other" })
	if _, err := j.Token(t.Context(), "alice", true); err == nil || *calls != 1 {
		t.Fatal("incorrect HA pair accepted")
	}
	grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["haHosts"] = j.haHosts })
	if _, err := j.Token(t.Context(), "alice", true); err != nil || *calls != 1 {
		t.Fatal("verified HA pair did not reuse token", err)
	}
	grantChange(t, c, func(cm *corev1.ConfigMap) { delete(cm.Data, "haHosts") })
	if _, err := j.Token(t.Context(), "alice", true); err == nil || *calls != 1 {
		t.Fatal("cached token bypassed removed attestation")
	}
	if _, err := j.Token(t.Context(), "alice", false); err != nil {
		t.Fatal("cleanup blocked after attestation removal", err)
	}
	// The grant cannot manufacture a valid credential if native issuance fails.
	j.cache = make(map[tenantGrant]cachedTenantJWT)
	j.issue = func(context.Context, string) (string, error) { return "", errors.New("offline") }
	if _, err := j.Token(t.Context(), "alice", false); err == nil {
		t.Fatal("offline signer bypass")
	}
}

func TestJITFlatUID(t *testing.T) {
	j, c, mints := jitFixture(t)
	j.haHosts = "master,second"
	grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["flatuidHosts"] = j.haHosts })
	check := func(submit, ok bool) {
		t.Helper()
		token, err := j.Token(t.Context(), "alice", submit)
		if (err == nil) != ok || (token != "") != ok {
			t.Fatalf("submit=%v want=%v got %v", submit, ok, err)
		}
	}
	check(true, false)
	host := "master"
	j.flatServer = func(context.Context) (string, error) { return host, nil }
	check(true, true)
	host = "second"
	check(true, true)
	host = "other"
	check(true, false)
	j.flatServer = func(context.Context) (string, error) { return "", errors.New("qstat failed") }
	check(true, false)
	check(false, true)
	j.flatServer = func(context.Context) (string, error) { return "master", nil }
	grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["haHosts"] = j.haHosts })
	check(true, false)
	grantChange(t, c, func(cm *corev1.ConfigMap) { delete(cm.Data, "haHosts"); cm.Data["flatuidHosts"] = "master,other" })
	check(true, false)
	grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["flatuidHosts"] = j.haHosts; cm.Data["state"] = "draining" })
	check(true, false)
	check(false, true)
	if *mints != 1 {
		t.Fatal(*mints)
	}
}
