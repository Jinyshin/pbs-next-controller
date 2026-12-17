package graphql

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"strings"
	"sync"
	"time"
)

type ActiveServerReader interface {
	ActiveServer(context.Context) (string, error)
}

func NewFailoverClient(
	primary, secondary, token string,
	caPEM []byte,
	timeout time.Duration,
	reader ActiveServerReader,
	tlsServerName string,
) (*Client, error) {
	c, err := newClient(primary, token, caPEM, timeout, tlsServerName)
	if err != nil {
		return nil, err
	}

	// Secondary가 설정되지 않으면 기존 단일 서버 방식 사용
	if secondary == "" {
		return c, nil
	}

	if reader == nil {
		return nil, fmt.Errorf("active server reader is required")
	}

	endpoints := make(map[string]string)

	for _, endpoint := range []string{primary, secondary} {
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "https" ||
			u.Hostname() == "" || u.User != nil ||
			u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("invalid GraphQL endpoint")
		}

		host := strings.ToLower(
			strings.TrimSuffix(u.Hostname(), "."),
		)

		endpoints[host] = endpoint
	}

	if len(endpoints) != 2 {
		return nil, fmt.Errorf("primary and secondary must be distinct")
	}

	var mu sync.Mutex
	var previous string

	c.resolveEndpoint = func(ctx context.Context) (string, error) {
		host, err := reader.ActiveServer(ctx)
		if err != nil {
			return "", err
		}

		endpoint, ok := endpoints[host]
		if !ok {
			return "", fmt.Errorf("unknown PBS active server: %s", host)
		}

		mu.Lock()
		if previous != endpoint {
			log.Printf("[PBS-HA] Active GraphQL endpoint: %s", endpoint)
			previous = endpoint
		}
		mu.Unlock()

		return endpoint, nil
	}

	return c, nil
}
