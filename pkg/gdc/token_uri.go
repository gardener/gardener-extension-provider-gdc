// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gdc

import (
	"fmt"
	"net"
	"net/url"
	"strings"
	"unicode"

	"k8s.io/apimachinery/pkg/util/sets"

	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
)

// ValidateTokenURIForCloudProfile validates that rawURI is a safe HTTPS token
// exchange endpoint whose host is authorized by the target CloudProfile's OrgConfig.
//
// When orgConfig.AllowedTokenURIHosts is configured, the token_uri host must match
// one of the explicit hostnames, IP addresses, or "*.<domain>" wildcard entries.
// Otherwise, allowed hosts and organization domain suffixes are derived from
// orgConfig.GlobalManagementAPI and orgConfig.Zones[*].ManagementAPI, supporting
// both zonal endpoints (e.g. service-accounts.<org>.<zone>.<domain>) and un-zoned
// global endpoints (e.g. service-accounts.<org>.<domain>).
func ValidateTokenURIForCloudProfile(rawURI string, orgConfig *apisgdc.OrgConfig) error {
	host, err := parseAndValidateTokenURIHost(rawURI)
	if err != nil {
		return err
	}
	if orgConfig == nil {
		return fmt.Errorf("cloud profile orgConfig is required to validate service account token_uri")
	}

	if len(orgConfig.AllowedTokenURIHosts) > 0 {
		if matchesAllowedTokenURIHosts(host, orgConfig.AllowedTokenURIHosts) {
			return nil
		}
		return fmt.Errorf("service account token_uri host %q is not allowed by CloudProfile orgConfig.allowedTokenURIHosts", host)
	}

	allowedExactHosts, allowedIPs, allowedSuffixes := deriveAllowedTokenDomains(orgConfig)
	if len(allowedExactHosts) == 0 && len(allowedIPs) == 0 && len(allowedSuffixes) == 0 {
		return fmt.Errorf("cloud profile orgConfig does not configure any valid management API endpoints or allowedTokenURIHosts to authorize service account token_uri")
	}

	if hostIP := net.ParseIP(host); hostIP != nil {
		for _, allowedIP := range allowedIPs {
			if allowedIP.Equal(hostIP) {
				return nil
			}
		}
		return fmt.Errorf("service account token_uri host %q is not within the endpoints configured in CloudProfile orgConfig", host)
	}

	if allowedExactHosts.Has(host) {
		return nil
	}
	for suffix := range allowedSuffixes {
		if matchesDomainSuffix(host, suffix) {
			return nil
		}
	}

	return fmt.Errorf("service account token_uri host %q is not within the organization domains configured in CloudProfile orgConfig", host)
}

func parseAndValidateTokenURIHost(rawURI string) (string, error) {
	if rawURI == "" {
		return "", fmt.Errorf("service account token_uri must be specified")
	}
	if strings.ContainsFunc(rawURI, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return "", fmt.Errorf("service account token_uri must not contain whitespace or control characters")
	}
	parsed, err := url.Parse(rawURI)
	if err != nil {
		return "", fmt.Errorf("invalid service account token_uri")
	}
	if parsed.Scheme != "https" {
		return "", fmt.Errorf("service account token_uri must use https scheme")
	}
	host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if parsed.Host == "" || host == "" {
		return "", fmt.Errorf("service account token_uri must specify a host")
	}
	if parsed.User != nil || parsed.Fragment != "" {
		return "", fmt.Errorf("service account token_uri must not contain userinfo or fragment")
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return "", fmt.Errorf("service account token_uri must not target localhost")
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
			return "", fmt.Errorf("service account token_uri must not target loopback, link-local, or unspecified IP addresses")
		}
	}
	return host, nil
}

func matchesAllowedTokenURIHosts(host string, allowlist []string) bool {
	hostIP := net.ParseIP(host)
	for _, rawEntry := range allowlist {
		entry := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(rawEntry), "."))
		if entry == "" {
			continue
		}
		if strings.HasPrefix(entry, "*.") {
			if hostIP != nil {
				continue
			}
			domain := strings.TrimPrefix(entry, "*.")
			if strings.Count(domain, ".") < 1 {
				continue
			}
			if matchesDomainSuffix(host, domain) {
				return true
			}
			continue
		}
		if entryIP := net.ParseIP(entry); entryIP != nil {
			if hostIP != nil && entryIP.Equal(hostIP) {
				return true
			}
			continue
		}
		if host == entry {
			return true
		}
	}
	return false
}

func matchesDomainSuffix(host, domain string) bool {
	suffix := "." + domain
	return strings.HasSuffix(host, suffix) && len(host) > len(suffix)
}

func deriveAllowedTokenDomains(orgConfig *apisgdc.OrgConfig) (sets.Set[string], []net.IP, sets.Set[string]) {
	allowedExactHosts := sets.New[string]()
	allowedSuffixes := sets.New[string]()
	var allowedIPs []net.IP

	zoneNames := sets.New[string]()
	endpoints := make([]string, 0, 1+len(orgConfig.Zones))
	if orgConfig.GlobalManagementAPI != "" {
		endpoints = append(endpoints, orgConfig.GlobalManagementAPI)
	}
	for _, z := range orgConfig.Zones {
		if z == nil {
			continue
		}
		if z.Name != "" {
			zoneNames.Insert(strings.ToLower(z.Name))
		}
		if z.ManagementAPI != "" {
			endpoints = append(endpoints, z.ManagementAPI)
		}
	}

	orgName := strings.ToLower(orgConfig.OrgName)
	for _, rawEndpoint := range endpoints {
		parsed, err := url.Parse(rawEndpoint)
		if err != nil || parsed.Scheme == "" {
			continue
		}
		h := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
		if h == "" {
			continue
		}
		if ip := net.ParseIP(h); ip != nil {
			allowedIPs = append(allowedIPs, ip)
			continue
		}
		allowedExactHosts.Insert(h)

		labels := strings.Split(h, ".")
		if len(labels) < 3 {
			continue
		}
		base := labels[1:]
		if len(base) >= 3 && base[0] == "apiserver" {
			base = base[1:]
		}
		if len(base) >= 2 {
			allowedSuffixes.Insert(strings.Join(base, "."))
		}

		// Also allow the un-zoned organization domain when a configured zone label
		// appears after the organization label (e.g. org1.zone-a.example.com -> org1.example.com),
		// supporting global service-account authentication endpoints while keeping the org boundary.
		if len(base) >= 4 || (orgName != "" && base[0] == orgName && len(base) >= 3) {
			for idx := 1; idx < len(base)-1; idx++ {
				if zoneNames.Has(base[idx]) {
					globalBase := make([]string, 0, len(base)-1)
					globalBase = append(globalBase, base[:idx]...)
					globalBase = append(globalBase, base[idx+1:]...)
					allowedSuffixes.Insert(strings.Join(globalBase, "."))
					break
				}
			}
		}
	}

	return allowedExactHosts, allowedIPs, allowedSuffixes
}
