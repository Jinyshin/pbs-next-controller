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
	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/pbs/cli"
	"pbs-next-controller/internal/pbs/graphql"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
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
	if *owner == "" {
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

	// Build identity-scoped clients only when a Pod needs PBS. No startup
	// file enumeration, per-user informer, or tenant transport allocation.
	tenants := &controller.DynamicTenantSource{
		Client: func(user string) pbs.JobClient {
			return jobs.WithTokenSource(func(ctx context.Context) (string, error) {
				if err := ctx.Err(); err != nil {
					return "", err
				}
				return config.ReadTenantToken(user)
			})
		},
		Ready: func(ctx context.Context, user string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			_, err := config.ReadTenantToken(user)
			return err
		},
	}
	log.Print("Dynamic tenant routing enabled")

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
			// Existing inventory RBAC permits cluster-wide read/watch.
			// Namespace-scoped write permissions remain unchanged.
			DefaultTransform: cache.TransformStripManagedFields(),
		},
		Metrics: metricsserver.Options{
			BindAddress: "0",
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// Opt in only after the site has provisioned the admin-only grants and
	// RBAC on both peers. File-based mode remains unchanged until then.
	if raw, ok := os.LookupEnv("PBS_TENANT_JIT_ENABLED"); ok {
		enabled, err := strconv.ParseBool(raw)
		if err != nil {
			log.Fatal("invalid PBS_TENANT_JIT_ENABLED")
		}
		if enabled {
			if !workloadEnabled {
				log.Fatal("JIT tenant authentication requires workload identity validation")
			}
			haHosts, err := config.TenantHAHosts(cfg.Endpoint, cfg.SecondaryEndpoint)
			if err != nil {
				log.Fatal(err)
			}
			provider, err := config.NewTenantJIT(mgr.GetAPIReader(), binDir,
				os.Getenv("PBS_TENANT_JIT_KEY_DIR"), os.Getenv("PBS_TENANT_JIT_REQUIRED_MOUNT"), haHosts, local.FlatUIDServer)
			if err != nil {
				log.Fatal(err)
			}
			scoped := func(user string, submit bool) pbs.JobClient {
				return jobs.WithTokenSource(func(ctx context.Context) (string, error) {
					return provider.Token(ctx, user, submit)
				})
			}
			tenants = &controller.DynamicTenantSource{
				Client:       func(user string) pbs.JobClient { return scoped(user, false) },
				SubmitClient: func(user string) pbs.JobClient { return scoped(user, true) },
				Ready: func(ctx context.Context, user string) error {
					_, err := provider.Token(ctx, user, true)
					return err
				},
			}
			log.Print("JIT tenant authentication enabled")
		}
	}

	reconciler := &controller.PodReconciler{
		WorkloadTypeEnabled: workloadEnabled,
		PlaceholderOwner:    *owner,
		DynamicTenants:      tenants,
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

	if raw, ok := os.LookupEnv("PBS_VSCATTER_PROBE"); ok {
		if err := reconciler.ConfigureScatterProbe(raw); err != nil {
			log.Fatal(err)
		}
		if reconciler.MPIEnabled() {
			log.Print("VScatter fixed MPI pair enabled for one pinned group")
		} else {
			log.Print("VScatter placement probe enabled for one pinned group; no MPI launcher")
		}
	}

	if err := reconciler.SetupWithManager(mgr); err != nil {
		log.Fatal(err)
	}

	if err := setupHybridWatch(mgr, reconciler.HA, local.ActiveServer, binDir, reconciler.WorkloadTypeEnabled); err != nil {
		log.Fatal(err)
	}

	if *interval > 0 {
		resources := controller.ResourceSync{
			PreviewCache: mgr.GetCache(), Admin: local, Reader: local, HA: reconciler.HA,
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
