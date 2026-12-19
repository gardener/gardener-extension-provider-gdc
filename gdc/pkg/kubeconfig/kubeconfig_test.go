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

package kubeconfig

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"

	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
)

func TestOrgInfrastuctureCluster(t *testing.T) {
	caData := []byte("fake-ca-data")
	serverURL := "https://server-url"
	saName := "test-service-account"
	keyFilePath := "/var/run/secrets/infra-cluster-serviceaccount/serviceaccount.json"

	orgInfrastructureConfig := &client.OrgClusterConfig{
		OrgClusterURL: serverURL,
		CAData:        base64.StdEncoding.EncodeToString(caData),
	}

	kubeconfigRaw, err := Raw(orgInfrastructureConfig, saName, keyFilePath)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(kubeconfigRaw, "--key-string") {
		t.Errorf("kubeconfig must not pass --key-string on exec argv, got:\n%s", kubeconfigRaw)
	}
	if !strings.Contains(kubeconfigRaw, "--key-file="+keyFilePath) {
		t.Errorf("kubeconfig must pass --key-file=%s on exec argv, got:\n%s", keyFilePath, kubeconfigRaw)
	}

	// Parse to validate the Kubeconfig format
	got, err := clientcmd.Load([]byte(kubeconfigRaw))
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	want := &api.Config{
		AuthInfos: map[string]*api.AuthInfo{
			saName: {
				Exec: &api.ExecConfig{
					APIVersion: "client.authentication.k8s.io/v1beta1",
					Args: []string{
						"--audience=" + serverURL,
						"--key-file=" + keyFilePath,
						"--ca-cert=" + base64.StdEncoding.EncodeToString(caData),
					},
					Command:         "/gdch-sa-auth-plugin",
					InteractiveMode: api.IfAvailableExecInteractiveMode,
				},
				Extensions: map[string]runtime.Object{},
			},
		},
		Clusters: map[string]*api.Cluster{
			"cluster-name": {
				CertificateAuthorityData: caData,
				Extensions:               map[string]runtime.Object{},
				Server:                   serverURL,
			},
		},
		Contexts: map[string]*api.Context{
			fmt.Sprintf("%s@cluster-name", saName): {
				AuthInfo:   saName,
				Cluster:    "cluster-name",
				Extensions: map[string]runtime.Object{},
			},
		},
		CurrentContext: fmt.Sprintf("%s@cluster-name", saName),
		Extensions:     map[string]runtime.Object{},
		Preferences: api.Preferences{
			Extensions: nil,
		},
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("unexpected diff (-want +got):\n%s", diff)
	}
}

func TestRawValidationErrors(t *testing.T) {
	validConfig := &client.OrgClusterConfig{
		OrgClusterURL: "https://server-url",
		CAData:        base64.StdEncoding.EncodeToString([]byte("fake-ca-data")),
	}

	tests := []struct {
		name        string
		config      *client.OrgClusterConfig
		saName      string
		keyFilePath string
	}{
		{
			name:        "nil config",
			config:      nil,
			saName:      "test-sa",
			keyFilePath: "/var/run/secrets/infra-cluster-serviceaccount/serviceaccount.json",
		},
		{
			name:        "empty key file path",
			config:      validConfig,
			saName:      "test-sa",
			keyFilePath: "",
		},
		{
			name:        "whitespace key file path",
			config:      validConfig,
			saName:      "test-sa",
			keyFilePath: "   ",
		},
		{
			name: "invalid base64 caData",
			config: &client.OrgClusterConfig{
				OrgClusterURL: "https://server-url",
				CAData:        "!!!not-base64!!!",
			},
			saName:      "test-sa",
			keyFilePath: "/var/run/secrets/infra-cluster-serviceaccount/serviceaccount.json",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Raw(tc.config, tc.saName, tc.keyFilePath); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
