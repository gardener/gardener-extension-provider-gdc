// Copyright 2025 Google LLC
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

package bastion

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
)

func Test_serviceAccountFromSecret(t *testing.T) {
	orgConfig := &apisgdc.OrgConfig{
		OrgName: "org1",
		Zones: []*apisgdc.ZoneEndpoints{{
			Name:          "zone-a",
			ManagementAPI: "https://management-kube.apiserver.org1.zone-a.example.com",
		}},
	}
	secretRef := corev1.SecretReference{Namespace: "shoot--foo--bar", Name: "cloudprovider"}

	tests := []struct {
		name string
		// tokenURI is the token_uri of the service account in the secret.
		tokenURI string
		// orgConfig is nil on Delete, which does not check the token_uri host.
		orgConfig *apisgdc.OrgConfig
		wantErr   string
	}{
		{name: "host in the organization domain", tokenURI: "https://service-accounts.org1.zone-a.example.com/authenticate", orgConfig: orgConfig},
		{name: "host outside the organization domain", tokenURI: "https://attacker.example.net/v1/token", orgConfig: orgConfig, wantErr: "not within the organization domains"},
		{name: "host outside the organization domain is not checked on Delete", tokenURI: "https://attacker.example.net/v1/token"},
		{name: "service account without token_uri", orgConfig: orgConfig},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			serviceAccountJSON, err := json.Marshal(map[string]string{"project": "project-a", "token_uri": tt.tokenURI})
			if err != nil {
				t.Fatalf("marshal service account: %v", err)
			}
			seedClient := fake.NewClientBuilder().WithObjects(&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: secretRef.Namespace, Name: secretRef.Name},
				Data:       map[string][]byte{"serviceaccount.json": serviceAccountJSON},
			}).Build()

			serviceAccount, err := serviceAccountFromSecret(context.Background(), seedClient, secretRef, tt.orgConfig)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if serviceAccount.Project != "project-a" {
				t.Errorf("project = %q, want %q", serviceAccount.Project, "project-a")
			}
		})
	}
}
