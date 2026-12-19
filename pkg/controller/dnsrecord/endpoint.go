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

package dnsrecord

import (
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"unicode"

	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
)

// validateOrgClusterConfig validates that orgClusterCfg contains a safe HTTPS
// orgClusterURL and, if set, a base64-encoded PEM CA certificate bundle.
func validateOrgClusterConfig(cfg *gdcclient.OrgClusterConfig) error {
	if cfg == nil {
		return fmt.Errorf("org cluster config must not be nil")
	}
	if err := validateEndpointURL("orgClusterURL", cfg.OrgClusterURL); err != nil {
		return err
	}
	if err := validateCAData(cfg.CAData); err != nil {
		return err
	}
	return nil
}

// validateEndpointURL validates that rawURL is an HTTPS URL with a valid host,
// no userinfo, fragment, whitespace, or control characters, and does not target
// localhost or loopback, link-local, or unspecified IP addresses.
func validateEndpointURL(fieldName, rawURL string) error {
	if rawURL == "" {
		return fmt.Errorf("%s must not be empty", fieldName)
	}
	if strings.ContainsFunc(rawURL, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return fmt.Errorf("%s must not contain whitespace or control characters", fieldName)
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid %s", fieldName)
	}
	if parsed.Scheme != "https" {
		return fmt.Errorf("%s must use https scheme", fieldName)
	}
	host := parsed.Hostname()
	if parsed.Host == "" || host == "" {
		return fmt.Errorf("%s must specify a host", fieldName)
	}
	if parsed.User != nil || parsed.Fragment != "" {
		return fmt.Errorf("%s must not contain userinfo or fragment", fieldName)
	}

	lowerHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if lowerHost == "" || lowerHost == "localhost" || strings.HasSuffix(lowerHost, ".localhost") {
		return fmt.Errorf("%s must not target localhost", fieldName)
	}

	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.Zone() != "" {
			return fmt.Errorf("%s must not target a zoned link-local IP address", fieldName)
		}
		unmapped := addr.Unmap()
		if unmapped.IsLoopback() || unmapped.IsLinkLocalUnicast() || unmapped.IsLinkLocalMulticast() || unmapped.IsInterfaceLocalMulticast() || unmapped.IsUnspecified() {
			return fmt.Errorf("%s must not target loopback, link-local, or unspecified IP addresses", fieldName)
		}
	}

	return nil
}

// validateCAData verifies that caData, when set, is base64 containing at least
// one valid PEM-encoded X.509 certificate. Empty caData keeps selecting the
// system trust store.
func validateCAData(caData string) error {
	if caData == "" {
		return nil
	}
	decoded, err := base64.StdEncoding.DecodeString(caData)
	if err != nil {
		return fmt.Errorf("caData must be valid base64: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(decoded) {
		return fmt.Errorf("caData does not contain a valid PEM certificate")
	}
	return nil
}
