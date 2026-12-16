package main

import (
	"context"
	"flag"
	"log"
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

func main() {
	interval := flag.Duration(
		"resource-sync-interval",
		0,
		"Idle resource sync interval; 0 disables it")
	flag.Parse()

	if *interval < 0 {
		log.Fatal("resource-sync-interval cannot be negative")
	}

	var syncLock sync.Mutex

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

	jobs, err := graphql.NewClient(
		cfg.Endpoint,
		cfg.Token,
		cfg.CA,
		15*time.Second,
	)
	if err != nil {
		log.Fatal(err)
	}

	// 기존 PBS CLI Client 재사용
	binDir, mappingFile := config.LocalPaths()

	local, err := cli.NewClient(binDir, mappingFile)
	if err != nil {
		log.Fatal(err)
	}

	// Kubernetes Controller Manager
	mgr, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Scheme: scheme,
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
		SyncLock:   &syncLock,
		Client:     mgr.GetClient(),
		Reader:     mgr.GetAPIReader(),
		Jobs:       jobs,
		Allocation: local,
	}

	if err := reconciler.SetupWithManager(mgr); err != nil {
		log.Fatal(err)
	}

	if *interval > 0 {
		kube, err := kubernetes.NewForConfig(kubeConfig)
		if err != nil {
			log.Fatal(err)
		}

		err = mgr.Add(manager.RunnableFunc(
			func(ctx context.Context) error {
				return controller.RunIdleResourceSync(
					ctx,
					kube,
					jobs,
					local,
					local,
					&syncLock,
					*interval,
				)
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
