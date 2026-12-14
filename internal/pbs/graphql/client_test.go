package graphql

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"
)

const testToken = "local-test-credential"

type request struct {
	OperationName string
	Query         string
	Variables     map[string]any
}

func testClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, err := NewClient(server.URL, testToken, ca, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.http.CloseIdleConnections)
	return client
}

func readRequest(t *testing.T, r *http.Request) request {
	t.Helper()
	if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "Bearer "+testToken {
		t.Error("unexpected HTTP method or GraphQL headers")
	}
	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		t.Error(err)
	}
	return req
}

func TestTransportErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		kind   error
	}{
		{"401", 401, "private response body", pbs.ErrPermission},
		{"403", 403, "private response body", pbs.ErrPermission},
		{"invalid JSON", 200, "invalid", pbs.ErrProtocol},
		{"no data", 200, `{"data":null}`, pbs.ErrProtocol},
		{"GraphQL errors with data", 200, `{"data":{"job":{"node":{"jobId":"23.pbs"}}},"errors":[{"message":"forbidden local-test-credential","extensions":{"code":"FORBIDDEN"}}]}`, pbs.ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(tc.status); fmt.Fprint(w, tc.body) })
			_, err := c.GetJob(context.Background(), "23.pbs")
			if !errors.Is(err, tc.kind) || !strings.Contains(err.Error(), "GetJob") {
				t.Fatalf("error = %v", err)
			}
			if strings.Contains(err.Error(), testToken) || strings.Contains(err.Error(), "private response body") {
				t.Fatal("sensitive error output")
			}
		})
	}
}

func TestSubmitLostResponseSentOnce(t *testing.T) {
	var count atomic.Int32
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		w.Header().Set("Content-Length", "15")
		fmt.Fprint(w, "{")
	})
	_, err := c.SubmitJob(context.Background(), exampleRequest())
	if !errors.Is(err, pbs.ErrUncertain) || count.Load() != 1 {
		t.Fatalf("submit error=%v, attempts=%d", err, count.Load())
	}
}

func TestTLSAndRedirect(t *testing.T) {
	var attempts atomic.Int32
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	})
	_, err := c.SubmitJob(context.Background(), exampleRequest())
	if err == nil || attempts.Load() != 1 {
		t.Fatalf("redirect error=%v, attempts=%d", err, attempts.Load())
	}
	if _, err := NewClient("http://localhost", testToken, nil, time.Second); err == nil {
		t.Fatal("accepted plaintext URL")
	}
	if _, err := NewClient("https://localhost", testToken, nil, time.Second); err == nil {
		t.Fatal("accepted missing CA")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.ListJobs(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error=%v", err)
	}
}

func TestDeleteRechecksAfterUncertainResponse(t *testing.T) {
	var calls atomic.Int32
	c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		req := readRequest(t, r)
		switch calls.Add(1) {
		case 1:
			if req.OperationName != "DeleteJob" {
				t.Error(req.OperationName)
			}
			w.WriteHeader(502)
		case 2:
			if req.OperationName != "GetJob" || req.Variables["id"] != "23.pbs" {
				t.Error(req)
			}
			fmt.Fprint(w, `{"data":{"job":{"node":{"jobId":"23.pbs","status":{"state":7}}}}}`)
		default:
			t.Error("additional mutation or read")
		}
	})
	_, err := c.DeleteJob(context.Background(), "23.pbs")
	if !errors.Is(err, pbs.ErrUncertain) || !strings.Contains(err.Error(), "state=7") || calls.Load() != 2 {
		t.Fatalf("error=%v, calls=%d", err, calls.Load())
	}
}

func TestDeleteGraphQLErrorReadback(t *testing.T) {
	for _, tc := range []struct {
		name, response  string
		recheck, denied bool
	}{
		{"result unavailable", `{"data":null,"errors":[{"message":"result unavailable","path":["deleteJob","node"]}]}`, true, false},
		{"execution error at root", `{"data":null,"errors":[{"message":"execution failed","path":["deleteJob"]}]}`, true, false},
		{"result field forbidden", `{"data":null,"errors":[{"message":"denied","path":["deleteJob","node"],"extensions":{"code":"FORBIDDEN"}}]}`, true, true},
		{"mutation forbidden", `{"data":null,"errors":[{"message":"denied","path":["deleteJob"],"extensions":{"code":"FORBIDDEN"}}]}`, false, true},
		{"request validation", `{"errors":[{"message":"invalid variable"}]}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			c := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				req := readRequest(t, r)
				if req.Variables["id"] != "23.pbs" {
					t.Errorf("unexpected job ID: %v", req.Variables)
				}
				switch calls.Add(1) {
				case 1:
					if req.OperationName != "DeleteJob" {
						t.Error(req.OperationName)
					}
					fmt.Fprint(w, tc.response)
				case 2:
					if req.OperationName != "GetJob" {
						t.Error(req.OperationName)
					}
					fmt.Fprint(w, `{"data":{"job":{"node":{"jobId":"23.pbs","status":{"state":7}}}}}`)
				default:
					t.Error("unexpected extra request")
				}
			})
			result, err := c.DeleteJob(context.Background(), "23.pbs")
			wantCalls := int32(1)
			if tc.recheck {
				wantCalls++
			}
			if result != "" || err == nil || errors.Is(err, pbs.ErrUncertain) != tc.recheck ||
				errors.Is(err, pbs.ErrPermission) != tc.denied || calls.Load() != wantCalls ||
				(tc.recheck && !strings.Contains(err.Error(), "state=7")) {
				t.Fatalf("result=%q err=%v calls=%d", result, err, calls.Load())
			}
		})
	}
}
