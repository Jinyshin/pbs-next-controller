package main

import (
	"context"
	"flag"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"pbs-next-controller/internal/config"
	"pbs-next-controller/internal/controller"
	"pbs-next-controller/internal/pbs/cli"
	"pbs-next-controller/internal/pbs/graphql"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

type leaderOnlyRunnable struct {
	manager.RunnableFunc
}

func (leaderOnlyRunnable) NeedLeaderElection() bool {
	return true
}

func leaderOnly(fn manager.RunnableFunc) leaderOnlyRunnable {
	return leaderOnlyRunnable{RunnableFunc: fn}
}

var _ manager.LeaderElectionRunnable = leaderOnlyRunnable{}

func main() {
	interval := flag.Duration(
		"resource-sync-interval",
		0,
		"Resource sync interval; 0 disables periodic and pre-submit sync")
	owner := flag.String("placeholder-owner", "pbsworks", "Expected PBS placeholder owner for workload validation and automatic rerun. An empty value disables automatic rerun and is invalid when PBS_WORKLOAD_TYPE_ENABLED is true.")
	flag.Parse()
	var workloadEnabled bool
	if raw, ok := os.LookupEnv("PBS_WORKLOAD_TYPE_ENABLED"); ok {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			log.Fatal("invalid PBS_WORKLOAD_TYPE_ENABLED")
		}
		workloadEnabled = enabled
	}
	if workloadEnabled && *owner == "" {
		log.Fatal("workload validation requires a PBS placeholder owner")
	}

	if *interval < 0 {
		log.Fatal("resource-sync-interval cannot be negative")
	}

	var syncLock sync.Mutex

	leaseDuration := 45 * time.Second
	renewDeadline := 20 * time.Second
	retryPeriod := 5 * time.Second

	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	// Kubernetes 객체 타입 등록
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		log.Fatal(err)
	}

	kubeConfig, err := ctrl.GetConfig()
	if err != nil {
		log.Fatal(err)
	}

	// 기존 PBS GraphQL Client 재사용
	cfg, err := config.LoadGraphQL()
	if err != nil {
		log.Fatal(err)
	}

	// 기존 PBS CLI Client 재사용
	binDir, mappingFile := config.LocalPaths()

	local, err := cli.NewClient(binDir, mappingFile)
	if err != nil {
		log.Fatal(err)
	}

	jobs, err := graphql.NewFailoverClient(
		cfg.Endpoint,
		cfg.SecondaryEndpoint,
		cfg.Token,
		cfg.CA,
		15*time.Second,
		local,
		cfg.TLSServerName,
	)

	if err != nil {
		log.Fatal(err)
	}

	// Kubernetes Controller Manager
	mgr, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Scheme:                        scheme,
		LeaderElection:                true,
		LeaderElectionID:              "pbs-next-controller-leader",
		LeaderElectionNamespace:       controller.Namespace,
		LeaderElectionResourceLock:    "leases",
		LeaderElectionReleaseOnCancel: false,
		LeaseDuration:                 &leaseDuration,
		RenewDeadline:                 &renewDeadline,
		RetryPeriod:                   &retryPeriod,
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{
				controller.Namespace:     {},
				controller.UserNamespace: {},
			},
		},
		Metrics: metricsserver.Options{
			BindAddress: "0",
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	reconciler := &controller.PodReconciler{
		WorkloadTypeEnabled: workloadEnabled,
		PlaceholderOwner:    *owner,
		SyncLock:            &syncLock,
		Client:              mgr.GetClient(),
		Reader:              mgr.GetAPIReader(),
		Jobs:                jobs,
		Allocation:          local,
	}

	if cfg.SecondaryEndpoint != "" {
		reconciler.HA = controller.NewHAReadiness(local)
	}

	if err := reconciler.SetupWithManager(mgr); err != nil {
		log.Fatal(err)
	}

	if *interval > 0 {
		kube, err := kubernetes.NewForConfig(kubeConfig)
		if err != nil {
			log.Fatal(err)
		}

		resources := controller.ResourceSync{Kube: kube, Admin: local, Reader: local, HA: reconciler.HA}
		reconciler.SyncResources = resources.Sync
		if *owner != "" {
			reconciler.SyncWorker = resources.SyncWorker
			reconciler.Rerun = local
		}
		err = mgr.Add(leaderOnly(
			func(ctx context.Context) error {
				return resources.Run(ctx, &syncLock, *interval)
			},
		))

		if err != nil {
			log.Fatal(err)
		}
	}

	log.Println("PBS NEXT Kubernetes Controller Started")

	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Fatal(err)
	}
}
