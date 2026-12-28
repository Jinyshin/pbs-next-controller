package config

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Administrator-only control namespace, deliberately outside the managed
// Pod namespace prefix. No tenant receives write access here.
const TenantGrantNamespace = "pbs-tenant-authz"

const (
	jitLifetime    = time.Hour
	jitRenewBefore = 5 * time.Minute
	jitCacheLimit  = 256
)

type tenantGrant struct {
	user, namespaceUID, uid, gid, state, haHosts, flatHosts string
}

type cachedTenantJWT struct {
	token string
	used  time.Time
}

// TenantJIT issues a standard-user PBS token only for a live, admin-approved
// personal namespace and matching NSS identity. Tokens stay in bounded process
// memory; either HA peer can obtain its own token without a shared token file.
type TenantJIT struct {
	reader     client.Reader
	flatServer func(context.Context) (string, error)
	haHosts    string
	identity   func(string) (string, string, error)
	issue      func(context.Context, string) (string, error)
	now        func() time.Time
	mu         sync.Mutex
	cache      map[tenantGrant]cachedTenantJWT
}

func NewTenantJIT(reader client.Reader, binDir, keyDir, requiredMount, haHosts string, flatServer func(context.Context) (string, error)) (*TenantJIT, error) {
	if reader == nil || os.Geteuid() != 0 || !filepath.IsAbs(binDir) || !filepath.IsAbs(keyDir) ||
		(requiredMount != "" && !filepath.IsAbs(requiredMount)) {
		return nil, errors.New("JIT PBS authentication requires root, an API reader and absolute signing paths")
	}
	return &TenantJIT{
		reader: reader, flatServer: flatServer, haHosts: haHosts, identity: nssIdentity, now: time.Now,
		cache: make(map[tenantGrant]cachedTenantJWT),
		issue: func(ctx context.Context, user string) (string, error) {
			return issueTenantJWT(ctx, filepath.Join(binDir, "hpcgentoken"), keyDir, requiredMount, user)
		},
	}, nil
}

func validUIDGID(uid, gid string) bool {
	u, ue := strconv.ParseUint(uid, 10, 32)
	g, ge := strconv.ParseUint(gid, 10, 32)
	return ue == nil && ge == nil && strconv.FormatUint(u, 10) == uid &&
		strconv.FormatUint(g, 10) == gid && u >= 1000 && u != 65534 &&
		u < 4294967295 && g > 0 && g != 65534 && g < 4294967295
}

func nssIdentity(name string) (string, string, error) {
	u, err := user.Lookup(name)
	if err != nil || u.Username != name || !validUIDGID(u.Uid, u.Gid) {
		return "", "", errors.New("PBS tenant has no eligible local NSS account")
	}
	reverse, err := user.LookupId(u.Uid)
	if err != nil || reverse.Username != name || reverse.Gid != u.Gid {
		return "", "", errors.New("PBS tenant NSS account is ambiguous")
	}
	return u.Uid, u.Gid, nil
}

func (j *TenantJIT) authorize(ctx context.Context, user string, submit bool) (tenantGrant, error) {
	if !validTenantUser(user) || user == "nobody" {
		return tenantGrant{}, errors.New("invalid JIT tenant identity")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	// Live, individual GETs, never a cached namespace/role list or Pod-provided owner.
	cm := &corev1.ConfigMap{}
	if err := j.reader.Get(ctx, client.ObjectKey{Namespace: TenantGrantNamespace, Name: user}, cm); err != nil {
		return tenantGrant{}, errors.New("PBS tenant authorization record unavailable")
	}
	grant := tenantGrant{user: cm.Data["user"], namespaceUID: cm.Data["namespaceUID"],
		uid: cm.Data["uid"], gid: cm.Data["gid"], state: cm.Data["state"], haHosts: cm.Data["haHosts"], flatHosts: cm.Data["flatuidHosts"]}
	if cm.DeletionTimestamp != nil || grant.user != user ||
		grant.namespaceUID == "" || !validUIDGID(grant.uid, grant.gid) ||
		(grant.state != "enabled" && grant.state != "draining") ||
		(submit && grant.state != "enabled") {
		return tenantGrant{}, errors.New("PBS tenant grant invalid or not enabled")
	}
	ns := &corev1.Namespace{}
	if err := j.reader.Get(ctx, client.ObjectKey{Name: "pbs-next-" + user}, ns); err != nil {
		return tenantGrant{}, errors.New("PBS tenant namespace unavailable")
	}
	if string(ns.UID) != grant.namespaceUID ||
		(ns.Status.Phase != corev1.NamespaceActive && ns.Status.Phase != corev1.NamespaceTerminating) ||
		(submit && (ns.Status.Phase != corev1.NamespaceActive || ns.DeletionTimestamp != nil)) {
		return tenantGrant{}, errors.New("PBS tenant namespace identity or state mismatch")
	}
	uid, gid, err := j.identity(user)
	if err != nil || uid != grant.uid || gid != grant.gid {
		return tenantGrant{}, errors.New("PBS tenant UID/GID does not match local account")
	}
	// Separate grant fields ensure older controllers cannot mistake flatuid
	// approval for a verified host trust matrix. Keep cleanup available.
	if submit {
		if _, flat := cm.Data["flatuidHosts"]; flat {
			_, mixed := cm.Data["haHosts"]
			if mixed || j.haHosts == "" || grant.flatHosts != j.haHosts || j.flatServer == nil {
				return tenantGrant{}, errors.New("invalid PBS flatuid HA grant")
			}
			host, err := j.flatServer(ctx)
			a, b, ok := strings.Cut(j.haHosts, ",")
			if err != nil || !ok || host == "" || (host != a && host != b) {
				return tenantGrant{}, errors.New("PBS flatuid not confirmed on approved active server")
			}
		} else if j.haHosts != "" && grant.haHosts != j.haHosts {
			return tenantGrant{}, errors.New("PBS tenant HA host authorization is not approved")
		}
	}
	if err := ctx.Err(); err != nil {
		return tenantGrant{}, err
	}
	return grant, nil
}

// Token is called on demand, including before each network mutation. Draining
// grants allow recovery and deletion but never a fresh submission. Removing
// the grant entirely is a hard stop, including on a new leader.
func (j *TenantJIT) Token(ctx context.Context, user string, submit bool) (string, error) {
	// With the current single reconcile worker this is uncontended. Serialize
	// authorization and minting so a waiting caller cannot use a stale grant.
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	grant, err := j.authorize(ctx, user, submit)
	if err != nil {
		return "", err
	}
	// State is re-authorized above; enabled->draining may reuse the same JWT.
	key := grant
	key.state = ""
	key.haHosts = ""
	key.flatHosts = ""
	now := j.now()
	if v, ok := j.cache[key]; ok {
		if ValidateTenantClaims(v.token, user, now.Add(jitRenewBefore)) == nil {
			v.used = now
			j.cache[key] = v
			return v.token, nil
		}
		delete(j.cache, key)
	}

	token, err := j.issue(ctx, user)
	if err != nil {
		return "", errors.New("PBS user token issuance failed")
	}
	if len(token) > maxTenantTokenBytes ||
		ValidateTenantClaims(token, user, j.now().Add(jitRenewBefore)) != nil {
		return "", errors.New("issued PBS token did not match the tenant or expiry")
	}
	// Issuance may take seconds. Recheck authorization before returning it.
	after, err := j.authorize(ctx, user, submit)
	if err != nil || after != grant {
		return "", errors.New("PBS tenant authorization changed during issuance")
	}
	if len(j.cache) >= jitCacheLimit {
		var oldest tenantGrant
		first := true
		for k, v := range j.cache {
			if first || v.used.Before(j.cache[oldest].used) {
				oldest, first = k, false
			}
		}
		delete(j.cache, oldest)
	}
	j.cache[key] = cachedTenantJWT{token: token, used: j.now()}
	return token, nil
}

type limitedTokenOutput struct{ buf bytes.Buffer }

func (w *limitedTokenOutput) Write(p []byte) (int, error) {
	if len(p) > maxTenantTokenBytes-w.buf.Len() {
		return 0, errors.New("oversized PBS token output")
	}
	return w.buf.Write(p)
}

func issueTenantJWT(ctx context.Context, bin, keys, requiredMount, name string) (string, error) {
	if !validTenantUser(name) || name == "nobody" {
		return "", errors.New("invalid PBS user")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if requiredMount != "" {
		if err := exec.CommandContext(ctx, "/usr/bin/mountpoint", "-q", requiredMount).Run(); err != nil {
			return "", errors.New("PBS signing mount unavailable")
		}
	}
	// Root-configured absolute executable and directory; no shell, no user
	// flags, no manager/operator token, no token in argv or logs.
	cmd := exec.CommandContext(ctx, bin, "-u", name, "-t", "u", "-e",
		strconv.Itoa(int(jitLifetime/time.Second)), "-k", keys)
	cmd.WaitDelay = 2 * time.Second
	var out limitedTokenOutput
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		return "", errors.New("hpcgentoken failed")
	}
	return strings.TrimSpace(out.buf.String()), nil
}
