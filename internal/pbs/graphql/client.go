// Package graphql implements PBS Job operations over the GraphQL Web API.
package graphql

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"pbs-next-controller/internal/pbs"
)

type Client struct {
	endpoint        string
	resolveEndpoint func(context.Context) (string, error)
	token           string
	tokenFile       string
	tokenSource     func(context.Context) (string, error)
	http            *http.Client
}

func NewClient(endpoint, token string, caPEM []byte, timeout time.Duration) (*Client, error) {
	return newClient(endpoint, token, caPEM, timeout, "")
}

func newClient(endpoint, token string, caPEM []byte, timeout time.Duration, tlsServerName string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("PBS GraphQL endpoint must be an HTTPS URL without credentials, query or fragment")
	}
	token = strings.TrimSpace(token)
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return nil, errors.New("invalid PBS bearer token")
	}
	if timeout <= 0 {
		return nil, errors.New("PBS HTTP timeout must be positive")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("invalid PBS CA certificate")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{
		RootCAs:            roots,
		MinVersion:         tls.VersionTLS12,
		ServerName:         strings.TrimSpace(tlsServerName),
		InsecureSkipVerify: false,
	}
	return &Client{endpoint: endpoint, token: token, http: &http.Client{
		Transport: transport, Timeout: timeout,
		// Never resend a mutation or forward PBS credentials to a redirect target.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// SetTokenFile must be called before the client is used concurrently.
func (c *Client) SetTokenFile(path string) error {
	if path == "" {
		return errors.New("empty PBS token file path")
	}
	if _, err := readTokenFile(path); err != nil {
		return err
	}
	c.tokenFile = path
	return nil
}

func readTokenFile(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read PBS token file: %w", err)
	}

	token := strings.TrimSpace(string(raw))
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return "", errors.New("invalid PBS token file")
	}

	return token, nil
}

// WithTokenSource creates an identity-scoped client without loading a token.
// The HTTP connection pool and active-server resolver are shared; credentials
// are not. Callers must bind the source to one trusted PBS identity.
func (c *Client) WithTokenSource(source func(context.Context) (string, error)) *Client {
	scoped := *c
	scoped.token = ""
	scoped.tokenFile = ""
	scoped.tokenSource = source
	return &scoped
}

func (c *Client) currentToken(ctx context.Context) (string, error) {
	if c.tokenSource != nil {
		token, err := c.tokenSource(ctx)
		if err != nil {
			return "", err
		}
		if token == "" || strings.ContainsAny(token, " \r\n\t") {
			return "", errors.New("invalid PBS token from source")
		}
		return token, nil
	}
	if c.tokenFile == "" {
		if c.token == "" {
			return "", errors.New("no PBS credential configured")
		}
		return c.token, nil
	}
	return readTokenFile(c.tokenFile)
}

type envelope struct {
	Data   json.RawMessage
	Errors []struct {
		Message    string
		Path       []any
		Extensions struct{ Code string }
	}
}

func (c *Client) Execute(ctx context.Context, operationName, query string, variables any, result any) error {
	return c.execute(ctx, operationName, query, variables, result, nil)
}

// tokenUsed is request-local and enables redaction of decoded PBS payload
// errors with the exact credential sent, including after token rotation.
func (c *Client) execute(ctx context.Context, operationName, query string, variables any, result any, tokenUsed *string) error {
	body, err := json.Marshal(map[string]any{"operationName": operationName, "query": query, "variables": variables})
	if err != nil {
		return fmt.Errorf("%w: %s encode request: %w", pbs.ErrNotStarted, operationName, err)
	}
	// A missing or invalid credential must be a pre-send failure. Do not
	// query PBS HA state or construct a mutation with another identity.
	token, err := c.currentToken(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", pbs.ErrNotStarted, err)
	}
	endpoint := c.endpoint
	if c.resolveEndpoint != nil {
		endpoint, err = c.resolveEndpoint(ctx)
		if err != nil {
			return fmt.Errorf("%w: %w", pbs.ErrActiveServerUnavailable, err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%w: %s build request: %w", pbs.ErrNotStarted, operationName, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	if tokenUsed != nil {
		*tokenUsed = token
	}
	mutation := operationName == "SubmitJob" || operationName == "DeleteJob"
	var sent atomic.Bool
	if mutation {
		trace := &httptrace.ClientTrace{WroteHeaders: func() { sent.Store(true) }}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	}
	uncertain := func(err error) error {
		if mutation {
			return fmt.Errorf("%w: %w", pbs.ErrUncertain, err)
		}
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		err = fmt.Errorf("%s HTTP transport: %w", operationName, err)
		if sent.Load() {
			return uncertain(err)
		}
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err := fmt.Errorf("%s HTTP status %d", operationName, resp.StatusCode)
		switch {
		case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
			if operationName == "SubmitJob" {
				return fmt.Errorf("%w: %w: %w", pbs.ErrSubmitRejected, err, pbs.ErrPermission)
			}
			return fmt.Errorf("%w: %w", err, pbs.ErrPermission)
		case resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout:
			return uncertain(err)
		default:
			return err
		}
	}
	// Pages contain at most 50 Jobs. Bound the bytes retained on a broken response.
	const limit = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return uncertain(fmt.Errorf("%s read response: %w", operationName, err))
	}
	if len(raw) > limit {
		return uncertain(fmt.Errorf("%s: %w: response exceeds %d bytes", operationName, pbs.ErrProtocol, limit))
	}
	var out envelope
	if err := json.Unmarshal(raw, &out); err != nil {
		return uncertain(fmt.Errorf("%s decode GraphQL envelope: %w: %w", operationName, pbs.ErrProtocol, err))
	}
	if len(out.Errors) > 0 {
		var msgs []string
		var denied, deleteExecutionError bool
		for _, e := range out.Errors {
			msgs = append(msgs, strings.ReplaceAll(e.Message, token, "[redacted]"))
			authError := e.Extensions.Code == "UNAUTHENTICATED" || e.Extensions.Code == "FORBIDDEN"
			denied = denied || authError
			// A result-field error can propagate to data:null after PBS accepted the delete.
			// Denial at the mutation root itself is a permission failure.
			if operationName == "DeleteJob" && len(e.Path) > 0 && e.Path[0] == "deleteJob" && (!authError || len(e.Path) > 1) {
				deleteExecutionError = true
			}
		}
		err := fmt.Errorf("%s GraphQL errors: %s", operationName, strings.Join(msgs, "; "))
		if denied {
			err = fmt.Errorf("%w: %w", err, pbs.ErrPermission)
		}
		// Even an authorization error on a result field can occur after
		// createJob ran. Only explicit refusals permit replay.
		if operationName == "SubmitJob" {
			return uncertain(err)
		}
		if deleteExecutionError || (!denied && len(out.Data) > 0 && string(out.Data) != "null") {
			return uncertain(err)
		}
		return err
	}
	if len(out.Data) == 0 || string(out.Data) == "null" {
		return uncertain(fmt.Errorf("%s: %w: missing data", operationName, pbs.ErrProtocol))
	}
	if t07DropResponse(body, out.Data) {
		return uncertain(fmt.Errorf(
			"%s read response: %w",
			operationName, io.ErrUnexpectedEOF,
		))
	}

	if err := json.Unmarshal(out.Data, result); err != nil {
		return uncertain(fmt.Errorf("%s decode GraphQL data: %w: %w", operationName, pbs.ErrProtocol, err))
	}
	return nil
}
