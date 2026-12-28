package graphql

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"pbs-next-controller/internal/pbs"
)

func TestTokenReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token.jwt")

	write := func(token string) {
		t.Helper()
		if err := os.WriteFile(path+".tmp", []byte(token), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			t.Fatal(err)
		}
	}

	received := make(chan string, 4)

	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			received <- r.Header.Get("Authorization")
			w.Write([]byte(`{"data":{"ok":true}}`))
		},
	))
	defer server.Close()

	write("first-token")

	c := &Client{
		endpoint: server.URL,
		token:    "initial-token",
		http:     server.Client(),
	}

	if err := c.SetTokenFile(path); err != nil {
		t.Fatal(err)
	}

	for _, token := range []string{"first-token", "second-token"} {
		write(token)

		var result map[string]bool
		if err := c.Execute(
			context.Background(), "ListJobs",
			"query { ok }", nil, &result,
		); err != nil {
			t.Fatal(err)
		}

		if got := <-received; got != "Bearer "+token {
			t.Fatal("unexpected authorization header")
		}
	}

	write("invalid token")

	var result map[string]bool
	if err := c.Execute(
		context.Background(), "ListJobs",
		"query { ok }", nil, &result,
	); err == nil {
		t.Fatal("invalid token must be rejected")
	}

	select {
	case <-received:
		t.Fatal("invalid token must not be sent")
	default:
	}
}

func TestMissingTokenIsPreSend(t *testing.T) {
	c := testClient(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected HTTP request") })
	path := filepath.Join(t.TempDir(), "test.jwt")
	if err := os.WriteFile(path, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.SetTokenFile(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SubmitJob(t.Context(), exampleRequest()); !errors.Is(err, pbs.ErrNotStarted) || !errors.Is(err, os.ErrNotExist) || errors.Is(err, pbs.ErrUncertain) {
		t.Fatalf("unexpected outcome: %v", err)
	}
}

// Derived clients share only transport and routing, never credentials.
func TestScopedTokenSource(t *testing.T) {
	seen := make(chan string, 8)
	base := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("Authorization")
		w.Write([]byte(`{"data":{"ok":true}}`))
	})
	var lookups, routes int
	base.resolveEndpoint = func(context.Context) (string, error) {
		routes++
		return base.endpoint, nil
	}
	aliceToken := "alice-token-1"
	alice := base.WithTokenSource(func(context.Context) (string, error) {
		lookups++
		return aliceToken, nil
	})
	bob := base.WithTokenSource(func(context.Context) (string, error) {
		lookups++
		return "bob-token", nil
	})
	if lookups != 0 || alice.http != base.http || bob.http != base.http {
		t.Fatal("eager credential read or unshared connection pool")
	}
	for _, c := range []*Client{base, alice, bob} {
		var result map[string]bool
		if err := c.Execute(t.Context(), "ListJobs", "query { ok }", nil, &result); err != nil {
			t.Fatal(err)
		}
	}
	aliceToken = "alice-token-2"
	var result map[string]bool
	if err := alice.Execute(t.Context(), "ListJobs", "query { ok }", nil, &result); err != nil {
		t.Fatal(err)
	}
	bad := base.WithTokenSource(func(context.Context) (string, error) { return "", os.ErrNotExist })
	if _, err := bad.SubmitJob(t.Context(), exampleRequest()); !errors.Is(err, pbs.ErrNotStarted) || errors.Is(err, pbs.ErrUncertain) {
		t.Fatalf("unexpected pre-send result: %v", err)
	}
	if _, err := base.WithTokenSource(nil).SubmitJob(t.Context(), exampleRequest()); !errors.Is(err, pbs.ErrNotStarted) {
		t.Fatal("nil source fell back to base")
	}
	want := []string{"Bearer " + testToken, "Bearer alice-token-1", "Bearer bob-token", "Bearer alice-token-2"}
	var got []string
	for range want {
		select {
		case v := <-seen:
			got = append(got, v)
		default:
			t.Fatal("missing request")
		}
	}
	if len(seen) != 0 || !reflect.DeepEqual(got, want) || lookups != 3 || routes != 4 {
		t.Fatal("incorrect identity routing or lookup count")
	}
}

func TestScopedTokenPayloadRedaction(t *testing.T) {
	const rotated = "rotated-token-not-for-logs"
	base := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+rotated {
			t.Error("wrong credential")
		}
		w.Write([]byte(`{"data":{"createJob":{"error":{"errorCode":15007,"errorMessage":"denied rotated-token-not-for-logs"}}}}`))
	})
	scoped := base.WithTokenSource(func(context.Context) (string, error) { return rotated, nil })
	_, err := scoped.SubmitJob(t.Context(), exampleRequest())
	if !errors.Is(err, pbs.ErrPermission) || strings.Contains(err.Error(), rotated) || !strings.Contains(err.Error(), "[redacted]") {
		t.Fatal("rotated token was not redacted")
	}
}
