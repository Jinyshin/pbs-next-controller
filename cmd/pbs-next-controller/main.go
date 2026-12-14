package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"pbs-next-controller/internal/app"
	"pbs-next-controller/internal/config"
	"pbs-next-controller/internal/pbs"
	"pbs-next-controller/internal/pbs/cli"
	"pbs-next-controller/internal/pbs/graphql"
)

func main() {
	os.Exit(run())
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	return app.Run(ctx, os.Args[1:], os.Stdout, os.Stderr, app.Clients{
		Jobs: func() (pbs.JobClient, error) {
			cfg, err := config.LoadGraphQL()
			if err != nil {
				return nil, err
			}
			return graphql.NewClient(cfg.Endpoint, cfg.Token, cfg.CA, 15*time.Second)
		},
		Local: func() (app.LocalClient, error) {
			binDir, mappingFile := config.LocalPaths()
			return cli.NewClient(binDir, mappingFile)
		},
	})
}
