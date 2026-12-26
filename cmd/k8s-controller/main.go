package main

import (
	"context"
	"flag"
	"log"
	"os"
	"path/filepath"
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
		"Read-only resource inventory interval; 0 disables inventory")
	owner := flag.String("placeholder-owner", "pbsworks", "Expected PBS placeholder owner for workload validation.")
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

	if err := jobs.SetTokenFile(os.Getenv("PBS_TOKEN_FILE")); err != nil {
		log.Fatal(err)
	}

	tokens, err := config.LoadTenantTokens()
	if err != nil {
		log.Fatal(err)
	}

	if len(tokens) > 0 && !workloadEnabled {
		log.Fatal("tenant mode requires workload identity validation")
	}

	tenants := make(map[string]controller.Tenant)
	namespaces := map[string]cache.Config{
		controller.Namespace:     {},
		controller.UserNamespace: {},
	}

	for user, token := range tokens {
		namespace := "pbs-next-" + user

		tenantJobs, err := graphql.NewFailoverClient(
			cfg.Endpoint,
			cfg.SecondaryEndpoint,
			token,
			cfg.CA,
			15*time.Second,
			local,
			cfg.TLSServerName,
		)
		if err != nil {
			log.Fatalf("initialize PBS client for %s: %v", user, err)
		}

		if err := tenantJobs.SetTokenFile(
			filepath.Join(config.TenantDir, user+".jwt"),
		); err != nil {
			log.Fatalf("configure PBS token file for %s: %v", user, err)
		}

		tenants[namespace] = controller.Tenant{
			Owner: user,
			Jobs:  tenantJobs,
		}

		namespaces[namespace] = cache.Config{}
		log.Printf("Registered tenant: namespace=%s owner=%s", namespace, user)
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
			DefaultNamespaces: namespaces,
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
		Tenants:             tenants,
		SyncLock:            &syncLock,
		Client:              mgr.GetClient(),
		Reader:              mgr.GetAPIReader(),
		Jobs:                jobs,
		Allocation:          local,
		VNodes:              local,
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
