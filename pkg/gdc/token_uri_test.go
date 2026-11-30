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
	"testing"

	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
)

func TestValidateTokenURIForCloudProfile(t *testing.T) {
	multiZoneOrgConfig := &apisgdc.OrgConfig{
		OrgName:             "org1",
		GlobalManagementAPI: "https://global-api.org1.us-west6-a.staging.example.com",
		Zones: []*apisgdc.ZoneEndpoints{
			{
				Name:              "us-west6-a",
				ManagementAPI:     "https://management-kube.apiserver.org1.us-west6-a.staging.example.com",
				InfrastructureAPI: "https://infra-kube.apiserver.org1.us-west6-a.staging.example.com",
			},
			{
				Name:              "us-west6-b",
				ManagementAPI:     "https://management-kube.apiserver.org1.us-west6-b.staging.example.com",
				InfrastructureAPI: "https://infra-kube.apiserver.org1.us-west6-b.staging.example.com",
			},
		},
	}

	explicitAllowlistOrgConfig := &apisgdc.OrgConfig{
		OrgName:              "org1",
		GlobalManagementAPI:  "https://global-api.org1.zone-a.example.com",
		AllowedTokenURIHosts: []string{"sts.custom-auth.example.net", "*.auth.example.org", "10.200.0.10"},
	}

	tests := []struct {
		name      string
		tokenURI  string
		orgConfig *apisgdc.OrgConfig
		wantValid bool
	}{
		{
			name:      "zonal service-accounts token_uri in primary zone",
			tokenURI:  "https://service-accounts.org1.us-west6-a.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: true,
		},
		{
			name:      "zonal service-identity token_uri in secondary zone",
			tokenURI:  "https://service-identity.org1.us-west6-b.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: true,
		},
		{
			name:      "global un-zoned service-accounts token_uri for same org",
			tokenURI:  "https://service-accounts.org1.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: true,
		},
		{
			name:      "zonal sts token_uri with port",
			tokenURI:  "https://sts.org1.us-west6-a.staging.example.com:8443/v1/token",
			orgConfig: multiZoneOrgConfig,
			wantValid: true,
		},
		{
			name:      "rejects different org under same root domain",
			tokenURI:  "https://service-accounts.org2.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects lookalike suffix without dot boundary",
			tokenURI:  "https://evil-org1.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects arbitrary external host",
			tokenURI:  "https://attacker.example.net/v1/token",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects internal seed kubernetes service",
			tokenURI:  "https://kubernetes.default.svc.cluster.local/api",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects private IP when not configured",
			tokenURI:  "https://10.96.0.1/v1/token",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects http scheme even for valid host",
			tokenURI:  "http://service-accounts.org1.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects localhost",
			tokenURI:  "https://localhost/v1/token",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects localhost with trailing dot",
			tokenURI:  "https://localhost./v1/token",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects loopback IP",
			tokenURI:  "https://127.0.0.1/v1/token",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects link-local metadata IP",
			tokenURI:  "https://169.254.169.254/latest/meta-data",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects userinfo",
			tokenURI:  "https://user:pass@service-accounts.org1.staging.example.com/authenticate",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects fragment",
			tokenURI:  "https://service-accounts.org1.staging.example.com/authenticate#frag",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects empty token_uri",
			tokenURI:  "",
			orgConfig: multiZoneOrgConfig,
			wantValid: false,
		},
		{
			name:      "rejects nil orgConfig",
			tokenURI:  "https://service-accounts.org1.staging.example.com/authenticate",
			orgConfig: nil,
			wantValid: false,
		},
		{
			name:     "fails closed when orgConfig has no valid URL endpoints",
			tokenURI: "https://service-accounts.org1.staging.example.com/authenticate",
			orgConfig: &apisgdc.OrgConfig{
				GlobalManagementAPI: "not-a-url",
				Zones:               []*apisgdc.ZoneEndpoints{{Name: "zone1", ManagementAPI: "also-not-a-url"}},
			},
			wantValid: false,
		},
		{
			name:      "explicit allowlist matches exact host",
			tokenURI:  "https://sts.custom-auth.example.net/v1/token",
			orgConfig: explicitAllowlistOrgConfig,
			wantValid: true,
		},
		{
			name:      "explicit allowlist matches wildcard host",
			tokenURI:  "https://sts.auth.example.org/v1/token",
			orgConfig: explicitAllowlistOrgConfig,
			wantValid: true,
		},
		{
			name:      "explicit allowlist matches IP address",
			tokenURI:  "https://10.200.0.10:8443/v1/token",
			orgConfig: explicitAllowlistOrgConfig,
			wantValid: true,
		},
		{
			name:      "explicit allowlist adds to the derived organization domain",
			tokenURI:  "https://service-accounts.org1.zone-a.example.com/authenticate",
			orgConfig: explicitAllowlistOrgConfig,
			wantValid: true,
		},
		{
			name:      "explicit allowlist does not allow hosts outside the list and the organization domain",
			tokenURI:  "https://sts.other-auth.example.net/v1/token",
			orgConfig: explicitAllowlistOrgConfig,
			wantValid: false,
		},
		{
			name:      "explicit allowlist rejects bare wildcard domain without subdomain",
			tokenURI:  "https://auth.example.org/v1/token",
			orgConfig: explicitAllowlistOrgConfig,
			wantValid: false,
		},
		{
			name:     "simple 3-label custom domain allows sibling host",
			tokenURI: "https://sts.example.com/v1/token",
			orgConfig: &apisgdc.OrgConfig{
				GlobalManagementAPI: "https://global-api.example.com",
			},
			wantValid: true,
		},
		{
			name:     "endpoints without a scheme still derive the organization domain",
			tokenURI: "https://service-accounts.org1.staging.example.com/authenticate",
			orgConfig: &apisgdc.OrgConfig{
				OrgName:             "org1",
				GlobalManagementAPI: "global-api.org1.us-west6-a.staging.example.com",
				Zones:               []*apisgdc.ZoneEndpoints{{Name: "us-west6-a", ManagementAPI: "management-kube.apiserver.org1.us-west6-a.staging.example.com:443"}},
			},
			wantValid: true,
		},
		{
			name:     "endpoint host starting with the organization name allows hosts below it",
			tokenURI: "https://sts.org1.lab.example.com/v1/token",
			orgConfig: &apisgdc.OrgConfig{
				OrgName:             "org1",
				GlobalManagementAPI: "https://org1.lab.example.com",
			},
			wantValid: true,
		},
		{
			name:     "endpoint host starting with the organization name rejects a sibling organization",
			tokenURI: "https://sts.org2.lab.example.com/v1/token",
			orgConfig: &apisgdc.OrgConfig{
				OrgName:             "org1",
				GlobalManagementAPI: "https://org1.lab.example.com",
			},
			wantValid: false,
		},
		{
			name:     "public suffix is not used as organization domain",
			tokenURI: "https://attacker.co.uk/v1/token",
			orgConfig: &apisgdc.OrgConfig{
				GlobalManagementAPI: "https://global-api.co.uk",
			},
			wantValid: false,
		},
		{
			name:     "endpoint below a public suffix still allows its own host",
			tokenURI: "https://global-api.co.uk/v1/token",
			orgConfig: &apisgdc.OrgConfig{
				GlobalManagementAPI: "https://global-api.co.uk",
			},
			wantValid: true,
		},
		{
			name:     "un-zoned domain is not derived when the zone names differ from the zone label",
			tokenURI: "https://service-accounts.org1.staging.example.com/authenticate",
			orgConfig: &apisgdc.OrgConfig{
				OrgName: "org1",
				Zones:   []*apisgdc.ZoneEndpoints{{Name: "zone1", ManagementAPI: "https://management-kube.apiserver.org1.us-west6-a.staging.example.com"}},
			},
			wantValid: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTokenURIForCloudProfile(tt.tokenURI, tt.orgConfig)
			if (err == nil) != tt.wantValid {
				t.Fatalf("ValidateTokenURIForCloudProfile(%q) valid = %v, want %v (err = %v)", tt.tokenURI, err == nil, tt.wantValid, err)
			}
		})
	}
}
