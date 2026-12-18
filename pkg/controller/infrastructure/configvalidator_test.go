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

package infrastructure

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	gdcapis "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc/v1alpha1"
	gdcfake "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc/fake"
)

func TestConfigValidator_Validate(t *testing.T) {
	const (
		shootNS    = "shoot--test--cluster"
		secretName = "cloudprovider"
		project    = "tenant-project-a"
	)

	newScheme := func(t *testing.T) *runtime.Scheme {
		t.Helper()
		s := runtime.NewScheme()
		for _, add := range []func(*runtime.Scheme) error{
			corev1.AddToScheme,
			extensionsv1alpha1.AddToScheme,
			gardencorev1beta1.AddToScheme,
			gdcapis.AddToScheme,
			v1alpha1.AddToScheme,
		} {
			if err := add(s); err != nil {
				t.Fatalf("failed to add to scheme: %v", err)
			}
		}
		return s
	}

	mustJSON := func(t *testing.T, v any) []byte {
		t.Helper()
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("failed to marshal JSON: %v", err)
		}
		return data
	}

	makeCluster := func(t *testing.T, orgCfg *v1alpha1.OrgConfig) *extensionsv1alpha1.Cluster {
		t.Helper()
		cpCfg := &v1alpha1.CloudProfileConfig{OrgConfig: orgCfg}
		cp := &gardencorev1beta1.CloudProfile{
			Spec: gardencorev1beta1.CloudProfileSpec{
				ProviderConfig: &runtime.RawExtension{Raw: mustJSON(t, cpCfg)},
			},
		}
		return &extensionsv1alpha1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: shootNS},
			Spec: extensionsv1alpha1.ClusterSpec{
				CloudProfile: runtime.RawExtension{Raw: mustJSON(t, cp)},
				Seed:         &runtime.RawExtension{Raw: mustJSON(t, &gardencorev1beta1.Seed{})},
				Shoot:        runtime.RawExtension{Raw: mustJSON(t, &gardencorev1beta1.Shoot{})},
			},
		}
	}

	makeSecret := func(t *testing.T, proj, tokenURI string) *corev1.Secret {
		t.Helper()
		sa := map[string]string{
			"project":   proj,
			"token_uri": tokenURI,
		}
		return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: shootNS},
			Data: map[string][]byte{
				"serviceaccount.json": mustJSON(t, sa),
			},
		}
	}

	makeInfra := func(t *testing.T, cfg *v1alpha1.InfrastructureConfig) *extensionsv1alpha1.Infrastructure {
		t.Helper()
		var providerCfg *runtime.RawExtension
		if cfg != nil {
			providerCfg = &runtime.RawExtension{Raw: mustJSON(t, cfg)}
		}
		return &extensionsv1alpha1.Infrastructure{
			ObjectMeta: metav1.ObjectMeta{Name: "my-shoot", Namespace: shootNS},
			Spec: extensionsv1alpha1.InfrastructureSpec{
				DefaultSpec: extensionsv1alpha1.DefaultSpec{
					Type:           "gdch",
					ProviderConfig: providerCfg,
				},
				SecretRef: corev1.SecretReference{
					Name:      secretName,
					Namespace: shootNS,
				},
			},
		}
	}

	defaultOrgConfig := func() *v1alpha1.OrgConfig {
		return &v1alpha1.OrgConfig{
			OrgName:             "org1",
			GlobalManagementAPI: "https://global-api.org1.zone-a.staging.example.com",
			Zones: []*v1alpha1.ZoneEndpoints{
				{
					Name:              "zone-a",
					ManagementAPI:     "https://management-kube.apiserver.org1.zone-a.staging.example.com",
					InfrastructureAPI: "https://infra-kube.apiserver.org1.zone-a.staging.example.com",
				},
				{
					Name:              "zone-b",
					ManagementAPI:     "https://management-kube.apiserver.org1.zone-b.staging.example.com",
					InfrastructureAPI: "https://infra-kube.apiserver.org1.zone-b.staging.example.com",
				},
			},
		}
	}

	tests := []struct {
		name           string
		objects        []client.Object
		infra          *extensionsv1alpha1.Infrastructure
		wantErrType    field.ErrorType
		wantErrContain string
	}{
		{
			name: "valid own-project parentReference without TypeMeta and zonal token_uri",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://service-accounts.org1.zone-a.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{
						Name:      "parent-subnet",
						Namespace: ptr.To(project),
						Type:      v1alpha1.SingleSubnet,
					},
					NodeCIDR: "10.0.0.0/29",
					Zones:    []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "valid default parent namespace and global un-zoned token_uri",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{
						Name: "parent-subnet",
						Type: v1alpha1.SingleSubnet,
					},
					NodeCIDR: "10.0.0.0/29",
					Zones: []v1alpha1.Zone{
						{Name: "zone-a", CIDR: "10.0.0.0/30"},
						{Name: "zone-b", CIDR: "10.0.0.4/30"},
					},
				},
			}),
		},
		{
			name: "valid cross-project parentReference when allowlisted in CloudProfile",
			objects: []client.Object{
				makeCluster(t, func() *v1alpha1.OrgConfig {
					c := defaultOrgConfig()
					c.AllowedParentSubnetProjects = []string{"platform", "shared-net"}
					return c
				}()),
				makeSecret(t, project, "https://service-identity.org1.zone-b.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{
						Name:      "shared-parent",
						Namespace: ptr.To("platform"),
						Type:      v1alpha1.SubnetGroup,
					},
					NodeCIDR: "10.0.0.0/29",
					Zones:    []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "valid legacy parentSubnetProject when allowlisted in CloudProfile",
			objects: []client.Object{
				makeCluster(t, func() *v1alpha1.OrgConfig {
					c := defaultOrgConfig()
					c.AllowedParentSubnetProjects = []string{"shared-net"}
					return c
				}()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentSubnet:        "shared-parent",
					ParentSubnetProject: "shared-net",
					NodeCIDR:            "10.0.0.0/29",
					Zones:               []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "valid cross-project parent subnet when no allowlist is set in CloudProfile",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentSubnet:        "platform-parent",
					ParentSubnetProject: "platform",
					ParentReference: &v1alpha1.SubnetReference{
						Name:      "platform-parent",
						Namespace: ptr.To("platform"),
						Type:      v1alpha1.SingleSubnet,
					},
					NodeCIDR: "10.0.0.0/29",
					Zones:    []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "valid own-project parentReference when the allowlist does not contain it",
			objects: []client.Object{
				makeCluster(t, func() *v1alpha1.OrgConfig {
					c := defaultOrgConfig()
					c.AllowedParentSubnetProjects = []string{"shared-net"}
					return c
				}()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentSubnet:        "parent-subnet",
					ParentSubnetProject: project,
					ParentReference: &v1alpha1.SubnetReference{
						Name:      "parent-subnet",
						Namespace: ptr.To(project),
						Type:      v1alpha1.SingleSubnet,
					},
					NodeCIDR: "10.0.0.0/29",
					Zones:    []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "valid token_uri matching explicit allowedTokenURIHosts",
			objects: []client.Object{
				makeCluster(t, func() *v1alpha1.OrgConfig {
					c := defaultOrgConfig()
					c.AllowedTokenURIHosts = []string{"sts.auth.example.net"}
					return c
				}()),
				makeSecret(t, project, "https://sts.auth.example.net/v1/token"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "rejects foreign parentReference namespace when the allowlist does not contain it",
			objects: []client.Object{
				makeCluster(t, func() *v1alpha1.OrgConfig {
					c := defaultOrgConfig()
					c.AllowedParentSubnetProjects = []string{"shared-net"}
					return c
				}()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{
						Name:      "victim-parent",
						Namespace: ptr.To("victim-project"),
						Type:      v1alpha1.SingleSubnet,
					},
					NodeCIDR: "10.0.0.0/29",
					Zones:    []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeForbidden,
			wantErrContain: `parent subnet project "victim-project" is not allowed`,
		},
		{
			name: "rejects foreign legacy parentSubnetProject when the allowlist does not contain it",
			objects: []client.Object{
				makeCluster(t, func() *v1alpha1.OrgConfig {
					c := defaultOrgConfig()
					c.AllowedParentSubnetProjects = []string{"shared-net"}
					return c
				}()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentSubnet:        "platform-parent",
					ParentSubnetProject: "platform",
					NodeCIDR:            "10.0.0.0/29",
					Zones:               []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeForbidden,
			wantErrContain: `parent subnet project "platform" is not allowed`,
		},
		{
			name: "rejects unsupported zone not in CloudProfile orgConfig",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "unknown-zone", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeNotSupported,
			wantErrContain: "unknown-zone",
		},
		{
			name: "rejects unauthorized external token_uri",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://attacker.example.net/v1/token"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeInvalid,
			wantErrContain: "not within the organization domains configured in CloudProfile orgConfig",
		},
		{
			name: "rejects internal seed kubernetes service token_uri",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://kubernetes.default.svc.cluster.local/api"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeInvalid,
			wantErrContain: "not within the organization domains configured in CloudProfile orgConfig",
		},
		{
			name: "valid service account without token_uri",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, ""),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
		},
		{
			name: "rejects missing providerConfig",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra:          makeInfra(t, nil),
			wantErrType:    field.ErrorTypeRequired,
			wantErrContain: "provider config must be specified",
		},
		{
			name: "returns internal error when Cluster is missing",
			objects: []client.Object{
				makeSecret(t, project, "https://service-accounts.org1.staging.example.com/authenticate"),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeInternal,
			wantErrContain: "could not get cluster",
		},
		{
			name: "returns internal error when cloudprovider secret is missing",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeInternal,
			wantErrContain: "could not get secret",
		},
		{
			name: "rejects cloudprovider secret without a parsable service account",
			objects: []client.Object{
				makeCluster(t, defaultOrgConfig()),
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: shootNS},
					Data:       map[string][]byte{"serviceaccount.json": []byte("not-json")},
				},
			},
			infra: makeInfra(t, &v1alpha1.InfrastructureConfig{
				Networks: v1alpha1.NetworkConfig{
					ParentReference: &v1alpha1.SubnetReference{Name: "parent-subnet"},
					NodeCIDR:        "10.0.0.0/29",
					Zones:           []v1alpha1.Zone{{Name: "zone-a", CIDR: "10.0.0.0/30"}},
				},
			}),
			wantErrType:    field.ErrorTypeInvalid,
			wantErrContain: "invalid service account in secret key",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(tt.objects...).Build()
			validator := NewConfigValidator(gdcfake.NewManager(c), logr.Discard())
			errs := validator.Validate(context.Background(), tt.infra)
			if tt.wantErrContain == "" {
				if len(errs) != 0 {
					t.Fatalf("Validate() returned unexpected errors: %v", errs)
				}
				return
			}
			if len(errs) == 0 {
				t.Fatalf("Validate() returned no errors, want error containing %q", tt.wantErrContain)
			}
			if errs[0].Type != tt.wantErrType {
				t.Errorf("Validate() error type = %q, want %q (err = %v)", errs[0].Type, tt.wantErrType, errs[0])
			}
			if !strings.Contains(errs.ToAggregate().Error(), tt.wantErrContain) {
				t.Errorf("Validate() error = %q, want substring %q", errs.ToAggregate().Error(), tt.wantErrContain)
			}
		})
	}
}
