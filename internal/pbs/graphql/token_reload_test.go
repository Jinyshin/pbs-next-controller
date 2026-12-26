package graphql

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
