package controller

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"k8s.io/client-go/kubernetes"
	"pbs-next-controller/internal/pbs"
)

// ResourceSync runs under the leader's shared reconcile lock.
type ResourceSync struct {
	Kube   kubernetes.Interface
	Admin  pbs.NodeAdmin
	Reader pbs.AllocationReader
	HA     *HAReadiness
}

func (s ResourceSync) Sync(ctx context.Context) error {
	return s.syncLive(ctx, "")
}

// SyncWorker limits recovery writes to a single managed worker.
func (s ResourceSync) SyncWorker(ctx context.Context, worker string) error {
	if worker == "" {
		return fmt.Errorf("missing recovery worker")
	}
	return s.syncLive(ctx, worker)
}

func (s ResourceSync) syncLive(ctx context.Context, worker string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return s.track(ctx, applyLive, worker)
}

func (s ResourceSync) Run(
	ctx context.Context,
	lock *sync.Mutex,
	interval time.Duration,
) error {

	var backoff pbsBackoff

	syncOnce := func() bool {
		lock.Lock()
		defer lock.Unlock()

		if ctx.Err() != nil {
			return true
		}

		err := s.Sync(ctx)
		if err != nil {
			log.Printf("[RESOURCE-SYNC] Skipped or failed: %v", err)
			return false
		}

		return true
	}

	log.Printf("Resource Sync Started: interval=%s", interval)

	for {
		if ctx.Err() != nil {
			return nil
		}

		delay := interval

		if syncOnce() {
			backoff.reset()
		} else {
			retry := backoff.fail(time.Now())

			if retry > delay {
				delay = retry
			}

			log.Printf("[RESOURCE-SYNC] Retry after %s", delay)
		}

		timer := time.NewTimer(delay)

		select {
		case <-ctx.Done():
			timer.Stop()
			return nil

		case <-timer.C:
		}
	}
}
