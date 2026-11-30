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
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	gdcconstants "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/constants"
)

func generateTestCABase64(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate test CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-gdc-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create test CA certificate: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return base64.StdEncoding.EncodeToString(pemBytes)
}

func TestValidateEndpointURL(t *testing.T) {
	tests := []struct {
		name   string
		rawURL string
		valid  bool
	}{
		{name: "valid https host", rawURL: "https://global-api.org.example.com", valid: true},
		{name: "valid https host with port and path", rawURL: "https://sts.org.example.com:8443/v1/token", valid: true},
		{name: "valid https private RFC1918 IP", rawURL: "https://10.200.0.10:443/v1/token", valid: true},
		{name: "empty url", rawURL: "", valid: false},
		{name: "http scheme rejected", rawURL: "http://global-api.org.example.com", valid: false},
		{name: "file scheme rejected", rawURL: "file:///etc/passwd", valid: false},
		{name: "missing host rejected", rawURL: "https:///v1/token", valid: false},
		{name: "userinfo rejected", rawURL: "https://user:pass@global-api.org.example.com", valid: false},
		{name: "fragment rejected", rawURL: "https://global-api.org.example.com#frag", valid: false},
		{name: "whitespace rejected", rawURL: "https://global-api.org.example.com /path", valid: false},
		{name: "newline rejected", rawURL: "https://global-api.org.example.com\n", valid: false},
		{name: "localhost rejected", rawURL: "https://localhost/v1/token", valid: false},
		{name: "localhost trailing dot rejected", rawURL: "https://localhost./v1/token", valid: false},
		{name: "subdomain of localhost rejected", rawURL: "https://api.localhost:8443/v1/token", valid: false},
		{name: "IPv4 loopback rejected", rawURL: "https://127.0.0.1:443", valid: false},
		{name: "IPv4 loopback range rejected", rawURL: "https://127.1.2.3:8443", valid: false},
		{name: "IPv6 loopback rejected", rawURL: "https://[::1]:8443", valid: false},
		{name: "IPv4-mapped IPv6 loopback rejected", rawURL: "https://[::ffff:127.0.0.1]:8443", valid: false},
		{name: "IPv4 link-local metadata rejected", rawURL: "https://169.254.169.254/latest/meta-data", valid: false},
		{name: "IPv4-mapped IPv6 link-local rejected", rawURL: "https://[::ffff:169.254.169.254]/", valid: false},
		{name: "IPv6 link-local rejected", rawURL: "https://[fe80::1]/v1/token", valid: false},
		{name: "IPv6 link-local with zone rejected", rawURL: "https://[fe80::1%25eth0]/v1/token", valid: false},
		{name: "IPv4 unspecified rejected", rawURL: "https://0.0.0.0/v1/token", valid: false},
		{name: "IPv6 unspecified rejected", rawURL: "https://[::]/v1/token", valid: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateEndpointURL("orgClusterURL", tt.rawURL)
			if (err == nil) != tt.valid {
				t.Fatalf("validateEndpointURL(%q): valid=%v, got err=%v", tt.rawURL, tt.valid, err)
			}
		})
	}
}

func TestValidateCAData(t *testing.T) {
	validCA := generateTestCABase64(t)
	rawCA, err := base64.StdEncoding.DecodeString(validCA)
	if err != nil {
		t.Fatalf("decode generated CA: %v", err)
	}
	bundleWithComments := base64.StdEncoding.EncodeToString(append([]byte("# Root CA bundle\n"), rawCA...))
	invalidDERCert := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not-a-der-cert")}))
	privateKeyPEM := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("fake")}))

	tests := []struct {
		name   string
		caData string
		valid  bool
	}{
		{name: "valid single CA", caData: validCA, valid: true},
		{name: "valid CA bundle with comments", caData: bundleWithComments, valid: true},
		{name: "empty selects system trust store", caData: "", valid: true},
		{name: "whitespace only", caData: "   \n", valid: false},
		{name: "invalid base64", caData: "not-valid-base64!!!", valid: false},
		{name: "valid base64 non-PEM", caData: base64.StdEncoding.EncodeToString([]byte("plain text")), valid: false},
		{name: "corrupt PEM certificate", caData: invalidDERCert, valid: false},
		{name: "non-certificate PEM block", caData: privateKeyPEM, valid: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateCAData(tt.caData)
			if (err == nil) != tt.valid {
				t.Fatalf("validateCAData(%q): valid=%v, got err=%v", tt.name, tt.valid, err)
			}
		})
	}
}

func TestGetDNSClientAndProjectTokenURIValidation(t *testing.T) {
	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))

	validCA := generateTestCABase64(t)
	orgClusterCfg := &gdcclient.OrgClusterConfig{
		OrgClusterURL: "https://global-api.org.example.com",
		CAData:        validCA,
	}

	tests := []struct {
		name     string
		tokenURI string
		valid    bool
	}{
		{name: "valid https token_uri", tokenURI: "https://console.org.example.com/v1/token", valid: true},
		{name: "empty token_uri rejected", tokenURI: "", valid: false},
		{name: "http token_uri rejected", tokenURI: "http://console.org.example.com/v1/token", valid: false},
		{name: "localhost token_uri rejected", tokenURI: "https://localhost/v1/token", valid: false},
		{name: "loopback token_uri rejected", tokenURI: "https://127.0.0.1/v1/token", valid: false},
		{name: "link-local token_uri rejected", tokenURI: "https://169.254.169.254/latest/meta-data", valid: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saJSON, err := json.Marshal(map[string]string{
				"project":        "test-project",
				"name":           "dns-sa",
				"private_key_id": "key-1",
				"private_key":    "test-key",
				"token_uri":      tt.tokenURI,
			})
			if err != nil {
				t.Fatalf("marshal service account: %v", err)
			}
			secretRef := corev1.SecretReference{Name: "dns-secret", Namespace: "default"}
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      secretRef.Name,
					Namespace: secretRef.Namespace,
				},
				Data: map[string][]byte{
					gdcconstants.ServiceAccountJSONField: saJSON,
				},
			}
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()

			c, project, err := getDNSClientAndProject(context.Background(), fakeClient, orgClusterCfg, secretRef, scheme)
			if (err == nil) != tt.valid {
				t.Fatalf("getDNSClientAndProject(tokenURI=%q): valid=%v, got err=%v", tt.tokenURI, tt.valid, err)
			}
			if tt.valid {
				if c == nil {
					t.Fatal("expected non-nil kubeclient")
				}
				if project != "test-project" {
					t.Fatalf("project = %q, want %q", project, "test-project")
				}
			}
		})
	}
}
