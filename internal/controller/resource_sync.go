package controller

import (
	"context"
	"log"
	"sync"
	"time"

	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"pbs-next-controller/internal/pbs"
)

// ResourceSync runs under the leader's shared reconcile lock.
type ResourceSync struct {
	// Only the read-only preview may use eventually consistent inventory.
	PreviewCache client.Reader
	report       *previewReport
	Kube         kubernetes.Interface
	Admin        pbs.NodeAdmin
	Reader       pbs.AllocationReader
	HA           *HAReadiness
}

// Each Run owns its report. Identical snapshots still get a periodic heartbeat.
type previewReport struct {
	last string
	at   time.Time
}

func (r *previewReport) changedOrDue(table string, now time.Time) bool {
	if table == r.last && now.Sub(r.at) < 5*time.Minute {
		return false
	}
	r.last, r.at = table, now
	return true
}

func (s ResourceSync) Sync(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return s.track(ctx, preview)
}

func (s ResourceSync) Run(
	ctx context.Context,
	lock *sync.Mutex,
	interval time.Duration,
) error {

	var backoff pbsBackoff
	s.report = &previewReport{}

	syncOnce := func() bool {
		lock.Lock()
		defer lock.Unlock()

		if ctx.Err() != nil {
			return true
		}

		err := s.Sync(ctx)
		if err != nil {
			*s.report = previewReport{} // Print the first healthy snapshot after recovery.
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
