package graphql

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"
)

type testHAReader struct {
	host string
}

func (r *testHAReader) ActiveServer(context.Context) (string, error) {
	return r.host, nil
}

func TestFailoverTLS(t *testing.T) {
	newServer := func(name string) *httptest.Server {
		return httptest.NewTLSServer(http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"data":{"active":%q}}`, name)
			},
		))
	}

	primary := newServer("primary")
	defer primary.Close()

	secondary := newServer("secondary")
	defer secondary.Close()

	ca := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: primary.Certificate().Raw,
	})

	primaryURL, err := url.Parse(primary.URL)
	if err != nil {
		t.Fatal(err)
	}

	secondaryURL, err := url.Parse(secondary.URL)
	if err != nil {
		t.Fatal(err)
	}

	secondaryURL.Host = net.JoinHostPort("localhost", secondaryURL.Port())

	reader := &testHAReader{
		host: primaryURL.Hostname(),
	}

	if len(primary.Certificate().DNSNames) == 0 {
		t.Fatal("missing test certificate DNS name")
	}

	serviceName := primary.Certificate().DNSNames[0]

	c, err := NewFailoverClient(
		primary.URL,
		secondaryURL.String(),
		"test-token",
		ca,
		5*time.Second,
		reader,
		serviceName,
	)
	if err != nil {
		t.Fatal(err)
	}

	query := func(want string) {
		t.Helper()

		var result struct {
			Active string `json:"active"`
		}

		err := c.Execute(
			context.Background(),
			"ListJobs",
			"query { active }",
			nil,
			&result,
		)

		if err != nil {
			t.Fatal(err)
		}

		if result.Active != want {
			t.Fatalf("expected %s, got %s", want, result.Active)
		}
	}

	// Primary
	query("primary")

	// Failover
	reader.host = "localhost"
	query("secondary")

	// Failback
	reader.host = primaryURL.Hostname()
	query("primary")

	// 미등록 서버 차단
	reader.host = "unknown-server"

	err = c.Execute(
		context.Background(),
		"SubmitJob",
		"mutation { submitJob }",
		nil,
		nil,
	)

	if !errors.Is(err, pbs.ErrActiveServerUnavailable) {
		t.Fatalf("expected active server error, got %v", err)
	}

	// 잘못된 TLS 인증 이름 차단
	reader.host = "localhost"

	invalid, err := NewFailoverClient(
		primary.URL,
		secondaryURL.String(),
		"test-token",
		ca,
		5*time.Second,
		reader,
		"invalid-service.example.invalid",
	)
	if err != nil {
		t.Fatal(err)
	}

	err = invalid.Execute(
		context.Background(),
		"ListJobs",
		"query { active }",
		nil,
		nil,
	)

	var hostnameErr x509.HostnameError

	if !errors.As(err, &hostnameErr) {
		t.Fatalf("expected TLS hostname error, got %v", err)
	}
}
