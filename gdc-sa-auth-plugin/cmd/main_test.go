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

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"golang.org/x/oauth2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/iam/keys"
)

func TestCredentialWriter(t *testing.T) {
	token := "fake-token"
	expiry := time.Now().Add(5 * time.Second)
	mts := &mockTokenSource{
		expiry: expiry,
		token:  token,
	}

	bb := &bytes.Buffer{}
	w := io.Writer(bb)

	cw := &credentialWriter{
		tokenSource: mts,
		writer:      w,
	}

	if err := cw.Write(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ts, err := metav1.Time{Time: expiry}.MarshalJSON()
	if err != nil {
		t.Fatalf("marshal JSON: %s", err)
	}
	expected := fmt.Sprintf(`{
  "kind": "ExecCredential",
  "apiVersion": "client.authentication.k8s.io/v1beta1",
  "spec": {
    "interactive": false
  },
  "status": {
    "expirationTimestamp": %s,
    "token": "fake-token"
  }
}
`, ts)

	if diff := cmp.Diff(expected, bb.String()); diff != "" {
		t.Errorf("unexpected output (-want +got):\n%s", diff)
	}
}

type mockTokenSource struct {
	expiry time.Time
	token  string
}

func (m *mockTokenSource) Token() (*oauth2.Token, error) {
	return &oauth2.Token{
		AccessToken: m.token,
		Expiry:      m.expiry,
	}, nil
}

func TestReadJSONCredentials(t *testing.T) {
	want := &keys.JSONCredentials{
		Type:          "gdch_service_account",
		FormatVersion: "1",
		Project:       "test-project",
		PrivateKeyID:  "test-key-id",
		PrivateKey:    "-----BEGIN PRIVATE KEY-----\nRkFLRQ==\n-----END PRIVATE KEY-----\n",
		Name:          "test-sa",
		TokenURI:      "https://service-accounts.example.com/authenticate",
	}
	rawJSON, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal credentials: %v", err)
	}

	t.Run("reads raw serviceaccount.json from key-file", func(t *testing.T) {
		keyPath := filepath.Join(t.TempDir(), "serviceaccount.json")
		if err := os.WriteFile(keyPath, rawJSON, 0o600); err != nil {
			t.Fatalf("write key file: %v", err)
		}

		got, err := readJSONCredentials(keyPath, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("unexpected credentials (-want +got):\n%s", diff)
		}
	})

	t.Run("reads base64-encoded credentials from key-string", func(t *testing.T) {
		encoded := base64.StdEncoding.EncodeToString(rawJSON)
		got, err := readJSONCredentials("", encoded)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("unexpected credentials (-want +got):\n%s", diff)
		}
	})

	t.Run("returns error for missing key-file", func(t *testing.T) {
		if _, err := readJSONCredentials(filepath.Join(t.TempDir(), "missing.json"), ""); err == nil {
			t.Fatal("expected error for missing key file, got nil")
		}
	})
}
