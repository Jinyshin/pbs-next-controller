package main

import (
	"context"
	"flag"
	"log"
	"time"

	"pbs-next-controller/internal/config"
	"pbs-next-controller/internal/controller"
	"pbs-next-controller/internal/pbs/cli"
	"pbs-next-controller/internal/pbs/graphql"

	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
)

func main() {
	apply := flag.Bool("apply-idle", false,
		"Update PBS vnode capacity in an idle test environment")

	flag.Parse()

	ctx, cancel := context.WithTimeout(
		context.Background(), 60*time.Second)
	defer cancel()

	kubeConfig, err := ctrl.GetConfig()
	if err != nil {
		log.Fatal(err)
	}

	kube, err := kubernetes.NewForConfig(kubeConfig)
	if err != nil {
		log.Fatal(err)
	}

	binDir, mappingFile := config.LocalPaths()

	local, err := cli.NewClient(binDir, mappingFile)
	if err != nil {
		log.Fatal(err)
	}

	if *apply {
		cfg, err := config.LoadGraphQL()
		if err != nil {
			log.Fatal(err)
		}

		jobs, err := graphql.NewClient(
			cfg.Endpoint, cfg.Token, cfg.CA,
			15*time.Second,
		)
		if err != nil {
			log.Fatal(err)
		}

		activeJobs, err := jobs.ListJobs(ctx)
		if err != nil {
			log.Fatal(err)
		}

		if len(activeJobs) != 0 {
			log.Fatal("refusing sync: PBS has active jobs")
		}

		log.Println("PBS idle check passed")
	}

	if err := controller.TrackResources(
		ctx, kube, local, local, *apply,
	); err != nil {
		log.Fatal(err)
	}
}
