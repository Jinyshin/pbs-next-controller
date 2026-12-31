package config

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func jwtFixture(t *testing.T, subject, issuer string, exp int64) string {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"sub": subject, "iss": issuer, "exp": exp})
	if err != nil {
		t.Fatal(err)
	}
	encode := base64.RawURLEncoding.EncodeToString
	// Unsigned fixture: local claims checking is not signature authentication.
	return encode([]byte(`{"alg":"RS256"}`)) + "." + encode(payload) + "." + encode([]byte("signature fixture"))
}

func TestTenantFileOnDemand(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	uid := uint32(os.Geteuid())
	now := time.Unix(2000000000, 0)
	alice := filepath.Join(dir, "alice.jwt")
	bob := filepath.Join(dir, "bob.jwt")
	write := func(path, contents string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path+".new", []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		// Set the exact fixture permissions even when the test inherits umask 077.
		if err := os.Chmod(path+".new", mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
	}
	first := jwtFixture(t, "alice", "hpcgentoken", now.Unix()+120)
	write(alice, first+"\n", 0600)
	write(bob, "malformed credential", 0600)
	if token, err := readTenantToken(dir, "alice", uid, now); err != nil || token != first {
		t.Fatal("Alice credential unavailable", err)
	}
	second := jwtFixture(t, "alice", "hpcgentoken", now.Unix()+240)
	write(alice, second, 0600)
	if token, err := readTenantToken(dir, "alice", uid, now); err != nil || token != second {
		t.Fatal("rotation not observed", err)
	}
	if _, err := readTenantToken(dir, "bob", uid, now); err == nil {
		t.Fatal("malformed unrelated token accepted")
	}
	for _, tc := range []struct {
		name, value string
		mode        os.FileMode
	}{
		{"wrong subject", jwtFixture(t, "bob", "hpcgentoken", now.Unix()+60), 0600},
		{"wrong issuer", jwtFixture(t, "alice", "other", now.Unix()+60), 0600},
		{"expired", jwtFixture(t, "alice", "hpcgentoken", now.Unix()), 0600},
		{"missing expiry", jwtFixture(t, "alice", "hpcgentoken", 0), 0600},
		{"invalid format", "credential", 0600},
		{"public mode", second, 0644},
		{"too large", strings.Repeat("x", maxTenantTokenBytes+1), 0600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write(alice, tc.value, tc.mode)
			if token, err := readTenantToken(dir, "alice", uid, now); err == nil || token != "" || strings.Contains(err.Error(), tc.value) {
				// Missing expiry and malformed tokens must fail closed without exposing content.
				t.Fatal("unsafe credential handling")
			}
		})
	}
	if err := os.Remove(alice); err != nil {
		t.Fatal(err)
	}
	if _, err := readTenantToken(dir, "alice", uid, now); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("deleted credential accepted or wrong error", err)
	}
	if err := os.Symlink(bob, alice); err != nil {
		t.Fatal(err)
	}
	if _, err := readTenantToken(dir, "alice", uid, now); err == nil {
		t.Fatal("symlink accepted")
	}
	if err := os.Remove(alice); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(alice, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readTenantToken(dir, "alice", uid, now); err == nil {
		t.Fatal("FIFO accepted")
	}
	if _, err := readTenantToken(dir, "../alice", uid, now); err == nil {
		t.Fatal("invalid user accepted")
	}
	if _, err := readTenantToken(dir, "root", uid, now); err == nil {
		t.Fatal("root tenant accepted")
	}
}

func TestTenantUsername(t *testing.T) {
	for _, ns := range []string{"pbs-next-alice", "pbs-next-chanmin", "pbs-next-user-1"} {
		user, ok := TenantUsername(ns)
		if !ok || "pbs-next-"+user != ns {
			t.Fatalf("valid personal namespace not recognized: %s", ns)
		}
	}
	for _, ns := range []string{"", "pbs-next", "pbs-next-user", "pbs-next-root", "default", "pbs-next-../alice", "pbs-next-ALICE", "pbs-next-"} {
		if _, ok := TenantUsername(ns); ok {
			t.Fatalf("reserved or invalid namespace: %s", ns)
		}
	}
}
