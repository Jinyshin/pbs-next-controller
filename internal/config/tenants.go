package config

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

const TenantDir = "/etc/pbs-next/tenants"
const maxTenantTokenBytes = 64 * 1024

func validTenantUser(user string) bool {
	return user != "" && user != "root" && user != "user" &&
		len(validation.IsDNS1123Label(user)) == 0 &&
		len(validation.IsDNS1123Label("pbs-next-"+user)) == 0
}

func privateFile(info os.FileInfo, owner uint32) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == owner && info.Mode().Perm()&0077 == 0
}

func privateTenantDir(dir string, owner uint32) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || !privateFile(info, owner) {
		return fmt.Errorf("tenant directory must be root-owned and private")
	}
	return nil
}

// TenantUsername recognizes the existing administrator-controlled personal
// namespace naming scheme. It does not establish authorization or prove that
// the user exists; the private credential source still decides that.
func TenantUsername(namespace string) (string, bool) {
	user, ok := strings.CutPrefix(namespace, "pbs-next-")
	if !ok || !validTenantUser(user) {
		return "", false
	}
	return user, true
}

// ReadTenantToken reads only the requested user's currently installed credential.
// Files are atomically replaceable. Never fall back to another user's token.
func ReadTenantToken(user string) (string, error) {
	return readTenantToken(TenantDir, user, 0, time.Now())
}

func readTenantToken(dir, user string, owner uint32, now time.Time) (string, error) {
	if !validTenantUser(user) {
		return "", fmt.Errorf("invalid tenant username")
	}
	if err := privateTenantDir(dir, owner); err != nil {
		return "", err
	}
	// A root-owned private directory is the trust boundary. Also reject
	// symlinks, FIFOs/devices, and unexpectedly shared token files.
	f, err := os.OpenFile(filepath.Join(dir, user+".jwt"),
		os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", fmt.Errorf("open tenant token for %s: %w", user, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || !privateFile(info, owner) {
		return "", fmt.Errorf("tenant token must be a private root-owned regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxTenantTokenBytes+1))
	if err != nil {
		return "", err
	}
	if len(raw) > maxTenantTokenBytes {
		return "", fmt.Errorf("tenant token exceeds size limit")
	}
	token := strings.TrimSpace(string(raw))
	if err := ValidateTenantClaims(token, user, now); err != nil {
		return "", err
	}
	return token, nil
}

// These checks catch misplaced, malformed, and expired files before sending a
// mutation. They do not authenticate a JWT: PBS verifies its signature and
// authorizes the request. This provider is for the existing hpcgentoken format.
func ValidateTenantClaims(token, user string, now time.Time) error {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || strings.ContainsAny(token, " \r\n\t") {
		return fmt.Errorf("invalid tenant JWT format")
	}
	var payload []byte
	for i, part := range parts {
		b, err := base64.RawURLEncoding.Strict().DecodeString(part)
		if err != nil || len(b) == 0 {
			return fmt.Errorf("invalid tenant JWT encoding")
		}
		if i == 1 {
			payload = b
		}
	}
	var claims struct {
		Subject string `json:"sub"`
		Issuer  string `json:"iss"`
		Expires int64  `json:"exp"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return fmt.Errorf("invalid tenant JWT claims")
	}
	if claims.Subject != user || claims.Issuer != "hpcgentoken" {
		return fmt.Errorf("tenant JWT subject or issuer mismatch")
	}
	if claims.Expires <= now.Unix() {
		return fmt.Errorf("tenant JWT expired or missing expiry")
	}
	return nil
}
