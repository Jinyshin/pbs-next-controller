package config

import (
	"errors"
	"net"
	"net/url"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// TenantHAHosts produces the canonical attestation for the co-located PBS
// server/controller HA topology. The site must verify that the actual request
// host names match these endpoint names. No trust is inferred from DNS alone.
func TenantHAHosts(primary, secondary string) (string, error) {
	if secondary == "" {
		return "", nil
	}
	hosts := make([]string, 0, 2)
	for _, endpoint := range []string{primary, secondary} {
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "https" || u.User != nil {
			return "", errors.New("invalid PBS HA endpoint for tenant authorization")
		}
		host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
		if len(validation.IsDNS1123Subdomain(host)) != 0 || host == "localhost" ||
			net.ParseIP(host) != nil {
			return "", errors.New("JIT HA requires canonical PBS host names, not IP addresses")
		}
		hosts = append(hosts, host)
	}
	if hosts[0] == hosts[1] {
		return "", errors.New("JIT HA requires two distinct PBS host names")
	}
	sort.Strings(hosts)
	return strings.Join(hosts, ","), nil
}
