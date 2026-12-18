// Package config loads only the settings needed by the selected command.
package config

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

type GraphQL struct {
	Endpoint          string
	SecondaryEndpoint string
	TLSServerName     string

	Token string
	CA    []byte
}

func setting(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func LoadGraphQL() (GraphQL, error) {
	tokenFile := os.Getenv("PBS_TOKEN_FILE")
	if tokenFile == "" {
		return GraphQL{}, errors.New("PBS_TOKEN_FILE must point to a readable JWT file")
	}
	raw, err := os.ReadFile(tokenFile)
	if err != nil {
		return GraphQL{}, fmt.Errorf("read PBS_TOKEN_FILE: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return GraphQL{}, errors.New("PBS_TOKEN_FILE must contain one nonempty token")
	}
	ca, err := os.ReadFile(setting("PBS_CA_FILE", "/var/spool/pbs/certs/ca.cert.pem"))
	if err != nil {
		return GraphQL{}, fmt.Errorf("read PBS_CA_FILE: %w", err)
	}
	return GraphQL{
		Endpoint:          setting("PBS_GRAPHQL_URL", "https://pbs-next-master:8080/graphql"),
		SecondaryEndpoint: os.Getenv("PBS_GRAPHQL_SECONDARY_URL"),
		TLSServerName:     os.Getenv("PBS_GRAPHQL_TLS_SERVER_NAME"),
		Token:             token, CA: ca,
	}, nil
}

func LocalPaths() (binDir, mappingFile string) {
	return setting("PBS_BIN_DIR", "/opt/pbs/bin"), setting("PBS_VNODE_MAP_FILE", "examples/vnodes.json")
}
