package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"k8s.io/apimachinery/pkg/util/validation"
)

const TenantDir = "/etc/pbs-next/tenants"

func privateFile(info os.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == 0 && info.Mode().Perm()&0077 == 0
}

func LoadTenantTokens() (map[string]string, error) {
	tokens := make(map[string]string)

	dir, err := os.Lstat(TenantDir)
	if os.IsNotExist(err) {
		return tokens, nil
	}
	if err != nil {
		return nil, err
	}

	if !dir.IsDir() || !privateFile(dir) {
		return nil, fmt.Errorf("tenant directory must be root-owned and private")
	}

	entries, err := os.ReadDir(TenantDir)
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".jwt") {
			continue
		}

		user := strings.TrimSuffix(entry.Name(), ".jwt")
		namespace := "pbs-next-" + user

		if user == "" || user == "root" || user == "user" ||
			len(validation.IsDNS1123Label(namespace)) != 0 {
			return nil, fmt.Errorf("invalid tenant username: %q", user)
		}

		info, err := entry.Info()
		if err != nil {
			return nil, err
		}

		if !info.Mode().IsRegular() || !privateFile(info) {
			return nil, fmt.Errorf("invalid token file permissions for %s", user)
		}

		raw, err := os.ReadFile(filepath.Join(TenantDir, entry.Name()))
		if err != nil {
			return nil, err
		}

		token := strings.TrimSpace(string(raw))
		if token == "" || strings.ContainsAny(token, " \r\n\t") {
			return nil, fmt.Errorf("invalid token for %s", user)
		}

		tokens[user] = token
	}

	return tokens, nil
}
