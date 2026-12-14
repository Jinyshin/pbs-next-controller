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

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	syncOnce := func() {
		lock.Lock()
		defer lock.Unlock()

		if ctx.Err() != nil {
			return
		}

		cycleCtx, cancel := context.WithTimeout(
			ctx, 30*time.Second)
		defer cancel()

		activeJobs, err := jobs.ListJobs(cycleCtx)
		if err != nil {
			log.Printf("[RESOURCE-SYNC] Job query failed: %v", err)
			return
		}

		if len(activeJobs) != 0 {
			log.Println("[RESOURCE-SYNC] Skipped: active PBS jobs")
			return
		}

		err = TrackResources(
			cycleCtx,
			kube,
			admin,
			reader,
			true,
		)

		if err != nil {
			log.Printf(
				"[RESOURCE-SYNC] Skipped or failed: %v", err)
		}
	}

	log.Printf("Resource Sync Started: interval=%s", interval)

	syncOnce()

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-ticker.C:
			syncOnce()
		}
	}
}
