package config

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type noListReader struct{ client.Reader }

func (r noListReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("JIT must never list identities")
}

func jitFixture(t *testing.T) (*TenantJIT, client.Client, *int) {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "alice", Namespace: TenantGrantNamespace},
		Data: map[string]string{"user": "alice", "uid": "2001", "gid": "2001", "namespaceUID": "namespace-alice", "state": "enabled"}}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "pbs-next-alice", UID: "namespace-alice"},
		Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, ns).Build()
	calls := 0
	j := &TenantJIT{reader: noListReader{c}, cache: make(map[tenantGrant]cachedTenantJWT),
		identity: func(name string) (string, string, error) {
			if name != "alice" {
				t.Fatal("unexpected user", name)
			}
			return "2001", "2001", nil
		},
		now: func() time.Time { return time.Unix(2000000000, 0) },
	}
	j.issue = func(ctx context.Context, name string) (string, error) {
		calls++
		if name != "alice" {
			t.Fatal("wrong identity", name)
		}
		return jwtFixture(t, name, "hpcgentoken", j.now().Add(jitLifetime).Unix()), nil
	}
	return j, c, &calls
}

func grantChange(t *testing.T, c client.Client, mutate func(*corev1.ConfigMap)) {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: TenantGrantNamespace, Name: "alice"}, cm); err != nil {
		t.Fatal(err)
	}
	mutate(cm)
	if err := c.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
}

func TestJITOnDemandAndRotation(t *testing.T) {
	j, c, calls := jitFixture(t)
	if _, err := j.Token(t.Context(), "bob", true); err == nil || *calls != 0 {
		t.Fatal("missing grant minted token", err)
	}
	first, err := j.Token(t.Context(), "alice", true)
	if err != nil || *calls != 1 {
		t.Fatal("first use", err)
	}
	for i := 0; i < 12; i++ {
		got, err := j.Token(t.Context(), "alice", true)
		if err != nil || got != first || *calls != 1 {
			t.Fatal("duplicate mint", err)
		}
	}
	start := j.now()
	j.now = func() time.Time { return start.Add(jitLifetime - jitRenewBefore) }
	if got, err := j.Token(t.Context(), "alice", true); err != nil || got == first || *calls != 2 {
		t.Fatal("expiry not renewed", err)
	}
	grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["state"] = "draining" })
	if token, err := j.Token(t.Context(), "alice", true); err == nil || token != "" || *calls != 2 {
		t.Fatal("drained submit permitted")
	}
	if _, err := j.Token(t.Context(), "alice", false); err != nil || *calls != 2 {
		t.Fatal("cleanup blocked while draining", err)
	}
	// A fresh HA peer with no cached token can recover while draining.
	peer := &TenantJIT{reader: j.reader, identity: j.identity, issue: j.issue, now: j.now, cache: make(map[tenantGrant]cachedTenantJWT)}
	if _, err := peer.Token(t.Context(), "alice", false); err != nil || *calls != 3 {
		t.Fatal("peer cleanup cannot mint", err)
	}
	if _, err := peer.Token(t.Context(), "alice", true); err == nil {
		t.Fatal("peer bypassed draining")
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: TenantGrantNamespace, Name: "alice"}}
	if err := c.Delete(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	if token, err := peer.Token(t.Context(), "alice", false); err == nil || token != "" || *calls != 3 {
		t.Fatal("deleted grant accepted")
	}
}

func TestJITRejectsIdentityMismatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *TenantJIT, client.Client)
	}{
		{"wrong namespace uid", func(t *testing.T, j *TenantJIT, c client.Client) {
			grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["namespaceUID"] = "different" })
		}},
		{"wrong account", func(t *testing.T, j *TenantJIT, c client.Client) {
			grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["user"] = "root" })
		}},
		{"system account", func(t *testing.T, j *TenantJIT, c client.Client) {
			grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["uid"] = "0" })
		}},
		{"changed NSS", func(t *testing.T, j *TenantJIT, c client.Client) {
			j.identity = func(string) (string, string, error) { return "2002", "2001", nil }
		}},
		{"missing NSS", func(t *testing.T, j *TenantJIT, c client.Client) {
			j.identity = func(string) (string, string, error) { return "", "", errors.New("not found") }
		}},
		{"recreated namespace", func(t *testing.T, j *TenantJIT, c client.Client) {
			ns := &corev1.Namespace{}
			if err := c.Get(t.Context(), client.ObjectKey{Name: "pbs-next-alice"}, ns); err != nil {
				t.Fatal(err)
			}
			if err := c.Delete(t.Context(), ns); err != nil {
				t.Fatal(err)
			}
			other := ns.DeepCopy()
			other.ResourceVersion = ""
			other.UID = types.UID("new-namespace")
			if err := c.Create(t.Context(), other); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j, c, calls := jitFixture(t)
			tc.change(t, j, c)
			if v, err := j.Token(t.Context(), "alice", true); err == nil || v != "" || *calls != 0 {
				t.Fatal("unauthorized mint", err)
			}
		})
	}
}

func TestJITRechecksDuringMint(t *testing.T) {
	j, c, calls := jitFixture(t)
	issue := j.issue
	j.issue = func(ctx context.Context, name string) (string, error) {
		grantChange(t, c, func(cm *corev1.ConfigMap) { cm.Data["state"] = "draining" })
		return issue(ctx, name)
	}
	if v, err := j.Token(t.Context(), "alice", true); err == nil || v != "" || *calls != 1 || len(j.cache) != 0 {
		t.Fatal("grant change during mint ignored")
	}
}

func TestJITIssuerFailureAndWrongSubject(t *testing.T) {
	j, _, _ := jitFixture(t)
	for _, tc := range []struct {
		token string
		err   error
	}{
		{"SECRET-TOKEN", errors.New("raw credential SECRET-TOKEN")},
		{jwtFixture(t, "bob", "hpcgentoken", j.now().Add(jitLifetime).Unix()), nil},
		{jwtFixture(t, "alice", "other", j.now().Add(jitLifetime).Unix()), nil},
		{jwtFixture(t, "alice", "hpcgentoken", j.now().Unix()+1), nil},
	} {
		j.issue = func(context.Context, string) (string, error) { return tc.token, tc.err }
		if v, err := j.Token(t.Context(), "alice", true); err == nil || v != "" || strings.Contains(err.Error(), tc.token) || len(j.cache) != 0 {
			t.Fatal("invalid credential accepted or leaked")
		}
	}
}

func TestJITConcurrentFirstUse(t *testing.T) {
	j, _, calls := jitFixture(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := j.Token(t.Context(), "alice", true); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if *calls != 1 {
		t.Fatalf("minted %d tokens", *calls)
	}
}

func TestJITCacheBound(t *testing.T) {
	j, _, _ := jitFixture(t)
	for i := range jitCacheLimit {
		j.cache[tenantGrant{user: "old", namespaceUID: time.Unix(int64(i), 0).String()}] = cachedTenantJWT{used: j.now().Add(-time.Hour)}
	}
	if _, err := j.Token(t.Context(), "alice", true); err != nil || len(j.cache) != jitCacheLimit {
		t.Fatal("cache unbounded", err)
	}
}

func TestJITCommandFixedUserFlags(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "hpcgentoken")
	body := `#!/bin/sh
test "$#" = 8 && test "$1" = "-u" && test "$2" = "alice" &&
test "$3" = "-t" && test "$4" = "u" && test "$5" = "-e" &&
test "$6" = "3600" && test "$7" = "-k" && test "$8" = "/private/certs" || exit 9
printf 'fixture-token\n'
`
	if err := os.WriteFile(bin, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	if got, err := issueTenantJWT(t.Context(), bin, "/private/certs", "", "alice"); err != nil || got != "fixture-token" {
		t.Fatal("wrong signer arguments", err)
	}
	if _, err := issueTenantJWT(t.Context(), bin, "/private/certs", "", "-a"); err == nil {
		t.Fatal("unsafe username accepted")
	}
	if _, err := issueTenantJWT(t.Context(), bin, "/private/certs", filepath.Join(t.TempDir(), "not-mounted"), "alice"); err == nil {
		t.Fatal("unmounted signer accepted")
	}
}

func TestJITCacheDoesNotBypassNSSChange(t *testing.T) {
	j, _, calls := jitFixture(t)
	if _, err := j.Token(t.Context(), "alice", true); err != nil {
		t.Fatal(err)
	}
	j.identity = func(string) (string, string, error) { return "2002", "2001", nil }
	if token, err := j.Token(t.Context(), "alice", false); err == nil || token != "" || *calls != 1 {
		t.Fatal("cached credential bypassed identity check", err)
	}
}

func TestJITOutputBound(t *testing.T) {
	var out limitedTokenOutput
	if _, err := out.Write(make([]byte, maxTenantTokenBytes)); err != nil {
		t.Fatal(err)
	}
	if n, err := out.Write([]byte("x")); n != 0 || err == nil {
		t.Fatal("oversized output accepted")
	}
}
