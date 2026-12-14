package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGraphQLFiles(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	ca := filepath.Join(dir, "ca")
	for path, content := range map[string]string{token: "offline-fixture\n", ca: "fixture CA"} {
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PBS_TOKEN_FILE", token)
	t.Setenv("PBS_CA_FILE", ca)
	t.Setenv("PBS_GRAPHQL_URL", "https://test.invalid/graphql")
	cfg, err := LoadGraphQL()
	if err != nil || cfg.Token != "offline-fixture" || string(cfg.CA) != "fixture CA" || cfg.Endpoint != "https://test.invalid/graphql" {
		t.Fatal("failed loading GraphQL configuration", err)
	}
	if err := os.WriteFile(token, []byte("offline-fixture\nsecond"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = LoadGraphQL(); err == nil || strings.Contains(err.Error(), "offline-fixture") {
		t.Fatal("expected redacted token format error")
	}
}
