package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"pbs-next-controller/internal/pbs"

	corev1 "k8s.io/api/core/v1"
)

var errHAUncertain = errors.New("PBS HA state uncertain")

const (
	haStableWindow  = 30 * time.Second
	haConfirmWindow = 25 * time.Second
	haMaxGap        = 30 * time.Second
)

type haProbe interface {
	ActiveServer(context.Context) (string, error)
	ListNodes(context.Context) ([]pbs.VNode, error)
}

type haObservation struct {
	fingerprint string
	firstSeen   time.Time
	lastSeen    time.Time
}

type HAReadiness struct {
	backoff      pbsBackoff
	probe        haProbe
	mu           sync.Mutex
	host         string
	since        time.Time
	last         time.Time
	observations map[string]haObservation
	now          func() time.Time
}

func NewHAReadiness(probe haProbe) *HAReadiness {
	return &HAReadiness{
		probe:        probe,
		observations: make(map[string]haObservation),
		now:          time.Now,
	}
}

func (h *HAReadiness) Check(ctx context.Context) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if delay := h.backoff.remaining(h.now()); delay > 0 {
		return "", fmt.Errorf(
			"%w: reconnect backoff (%s remaining)",
			errHAUncertain, delay.Round(time.Millisecond),
		)
	}

	fail := func(err error) (string, error) {
		delay := h.backoff.fail(h.now())
		h.host = ""
		h.since = time.Time{}
		h.last = time.Time{}
		clear(h.observations)
		return "", fmt.Errorf(
			"%w: %v; retry after %s",
			errHAUncertain, err, delay,
		)
	}

	host, err := h.probe.ActiveServer(ctx)
	if err != nil {
		return fail(err)
	}

	nodes, err := h.probe.ListNodes(ctx)
	if err != nil {
		return fail(err)
	}

	if len(nodes) == 0 {
		return fail(errors.New("no managed PBS vnodes"))
	}

	for _, node := range nodes {
		state := strings.ToLower(node.State)

		if state == "" ||
			strings.Contains(state, "unknown") ||
			strings.Contains(state, "down") ||
			strings.Contains(state, "offline") ||
			strings.Contains(state, "stale") {
			return fail(fmt.Errorf(
				"vnode %s is not ready: %s",
				node.Name, node.State,
			))
		}
	}

	after, err := h.probe.ActiveServer(ctx)
	if err != nil {
		return fail(err)
	}

	if host == "" || host != after {
		return fail(errors.New("active server changed during inspection"))
	}

	h.backoff.reset()

	now := h.now()

	if h.host != host || now.Sub(h.last) > haMaxGap {
		h.host = host
		h.since = now
		clear(h.observations)
	}

	h.last = now

	if now.Sub(h.since) < haStableWindow {
		return "", fmt.Errorf(
			"%w: waiting for server %s stability",
			errHAUncertain, host,
		)
	}

	return host, nil
}

func (h *HAReadiness) forget(key string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.observations, key)
}

func (h *HAReadiness) confirm(key, host, fingerprint string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	now := h.now()

	if h.host != host ||
		now.Sub(h.since) < haStableWindow ||
		now.Sub(h.last) > haMaxGap {
		return false
	}

	obs, ok := h.observations[key]

	if !ok || obs.fingerprint != fingerprint ||
		now.Sub(obs.lastSeen) > haMaxGap {
		h.observations[key] = haObservation{
			fingerprint: fingerprint,
			firstSeen:   now,
			lastSeen:    now,
		}
		return false
	}

	if now.Sub(obs.firstSeen) >= haConfirmWindow {
		delete(h.observations, key)
		return true
	}

	obs.lastSeen = now
	h.observations[key] = obs
	return false
}

func (r *PodReconciler) readHAAllocation(
	ctx context.Context,
	pod *corev1.Pod,
	id pbs.JobID,
	cpu int,
	worker string,
	release bool,
) (pbs.AllocationResult, error) {

	if r.HA == nil {
		return r.Allocation.GetAllocation(ctx, id)
	}

	key := string(pod.UID) + "/active"
	if release {
		key = string(pod.UID) + "/release"
	}

	uncertain := func(err error) (pbs.AllocationResult, error) {
		r.HA.forget(key)
		return pbs.AllocationResult{}, fmt.Errorf(
			"%w: %v", errHAUncertain, err,
		)
	}

	host, err := r.HA.Check(ctx)
	if err != nil {
		return uncertain(err)
	}

	allocation, readErr := r.Allocation.GetAllocation(ctx, id)

	after, err := r.HA.Check(ctx)
	if err != nil {
		return uncertain(err)
	}

	if host != after {
		return uncertain(errors.New("active server changed"))
	}

	missing := errors.Is(readErr, pbs.ErrNotFound)

	if readErr != nil && !missing {
		return uncertain(readErr)
	}

	suspect := missing

	if readErr == nil {
		if release {
			if allocation.JobID != id {
				return uncertain(errors.New("PBS job ID mismatch"))
			}
			suspect = allocation.PBSState == "F"
		} else {
			suspect = allocation.Status != "allocated" ||
				allocation.JobID != id ||
				allocation.K8sCPU != cpu ||
				allocation.Worker != worker
		}
	}

	if !suspect {
		r.HA.forget(key)
		return allocation, nil
	}

	// GraphQL 응답이 정상인지 확인하고 NotFound를 교차 검증
	jobs, err := r.Jobs.ListJobs(ctx)
	if err != nil {
		return uncertain(err)
	}

	if missing {
		expectedName := "pn-" +
			strings.ReplaceAll(string(pod.UID), "-", "")

		for _, job := range jobs {
			if job.ID == id || job.Name == expectedName {
				return uncertain(errors.New(
					"qstat and GraphQL job information disagree",
				))
			}
		}
	}

	after, err = r.HA.Check(ctx)
	if err != nil {
		return uncertain(err)
	}

	if host != after {
		return uncertain(errors.New("active server changed"))
	}

	fingerprint := fmt.Sprintf(
		"%t/%s/%s/%s/%d/%s",
		missing,
		allocation.JobID,
		allocation.PBSState,
		allocation.Status,
		allocation.K8sCPU,
		allocation.Worker,
	)

	if !r.HA.confirm(key, host, fingerprint) {
		return pbs.AllocationResult{}, fmt.Errorf(
			"%w: waiting for allocation confirmation: %s",
			errHAUncertain, id,
		)
	}

	return allocation, readErr
}
