package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"pbs-next-controller/internal/pbs"
)

type fakeHAProbe struct {
	host  string
	state string
}

func (p *fakeHAProbe) ActiveServer(context.Context) (string, error) {
	return p.host, nil
}

func (p *fakeHAProbe) ListNodes(context.Context) ([]pbs.VNode, error) {
	return []pbs.VNode{
		{Name: "worker01", State: p.state},
	}, nil
}

func TestHAReadinessAndConfirmation(t *testing.T) {
	ctx := context.Background()

	probe := &fakeHAProbe{
		host:  "primary",
		state: "free",
	}

	h := NewHAReadiness(probe)
	now := time.Now()
	h.now = func() time.Time { return now }

	if _, err := h.Check(ctx); !errors.Is(err, errHAUncertain) {
		t.Fatalf("expected startup stability wait: %v", err)
	}

	now = now.Add(haStableWindow)

	if _, err := h.Check(ctx); err != nil {
		t.Fatal(err)
	}

	if h.confirm("job", "primary", "missing") {
		t.Fatal("single missing observation must not confirm loss")
	}

	now = now.Add(haConfirmWindow)

	if _, err := h.Check(ctx); err != nil {
		t.Fatal(err)
	}

	if !h.confirm("job", "primary", "missing") {
		t.Fatal("repeated missing observation should confirm")
	}

	probe.host = "secondary"

	if _, err := h.Check(ctx); !errors.Is(err, errHAUncertain) {
		t.Fatalf("expected stability wait after failover: %v", err)
	}

	probe.state = "state-unknown,down"

	now = now.Add(haStableWindow)
	if host, err := h.Check(ctx); err != nil || host != "secondary" {
		t.Fatalf("worker failure must not block server readiness: %s %v", host, err)
	}
}
