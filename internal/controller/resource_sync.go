package controller

import (
	"context"
	"log"
	"sync"
	"time"

	"k8s.io/client-go/kubernetes"
	"pbs-next-controller/internal/pbs"
)

func RunIdleResourceSync(
	ctx context.Context,
	kube kubernetes.Interface,
	jobs pbs.JobClient,
	admin pbs.NodeAdmin,
	reader pbs.AllocationReader,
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

		cycleCtx, cancel := context.WithTimeout(
			ctx, 30*time.Second)
		defer cancel()

		activeJobs, err := jobs.ListJobs(cycleCtx)
		if err != nil {
			log.Printf("[RESOURCE-SYNC] Job query failed: %v", err)
			return false
		}

		if len(activeJobs) != 0 {
			log.Println("[RESOURCE-SYNC] Skipped: active PBS jobs")
			return true
		}

		err = TrackResources(
			cycleCtx,
			kube,
			admin,
			reader,
			true,
		)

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
