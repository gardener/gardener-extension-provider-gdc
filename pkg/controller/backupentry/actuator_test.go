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

package backupentry

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	v1beta1helper "github.com/gardener/gardener/pkg/api/core/v1beta1/helper"
	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	objectv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/object/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/util/cert"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/auth"
	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	gdcconstants "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/constants"
	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/s3"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc/storage"
)

const (
	testProject          = "my-namespace"
	testBucketName       = "test-bucket"
	testBucketFQN        = "test-bucket-fqn"
	defaultS3Endpoint    = "gdch/s3"
	defaultRegion        = "org-1"
	serviceAccountName   = "sa"
	credentialSecretName = "object-storage-key-my-secret"
)

// mockClientFactory is a mock implementation of the clientFactory interface for testing.
type mockClientFactory struct {
	// Fields to hold the mock functions
	mockNewS3ClientFn  func(config *s3.Config) (s3.Client, error)
	mockGetOrgClientFn func(gdchConfig *gdcclient.OrgClusterConfig, serviceAccount *auth.ServiceAccount, scheme *runtime.Scheme) (client.Client, error)
}

// NewS3Client calls the mock function.
func (m *mockClientFactory) NewS3Client(config *s3.Config) (s3.Client, error) {
	return m.mockNewS3ClientFn(config)
}

// GetOrgClient calls the mock function.
func (m *mockClientFactory) GetOrgClient(gdchConfig *gdcclient.OrgClusterConfig, serviceAccount *auth.ServiceAccount, scheme *runtime.Scheme) (client.Client, error) {
	return m.mockGetOrgClientFn(gdchConfig, serviceAccount, scheme)
}

func TestActuator_GetETCDSecretData(t *testing.T) {
	a := &actuator{}

	t.Run("strips org API credentials, preserves S3 keys, and does not mutate input", func(t *testing.T) {
		cleanBackupJSON, err := json.Marshal(map[string]any{
			"accessKeyID":                "ak-123",
			"secretAccessKey":            "sk-456",
			"endpoint":                   "https://objectstorage.example",
			"region":                     "zone-a",
			"s3ForcePathStyle":           true,
			"insecureSkipVerify":         false,
			"requestChecksumCalculation": "when_required",
			"responseChecksumValidation": "when_required",
			"trustedCaCert":              "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----",
		})
		if err != nil {
			t.Fatalf("failed to marshal clean backup_secret.json: %v", err)
		}

		input := map[string][]byte{
			gdc.BackupSecretJSONField:                cleanBackupJSON,
			gdc.AccessKeyIDField:                     []byte("ak-123"),
			gdc.SecretAccessKeyField:                 []byte("sk-456"),
			"endpoint":                               []byte("https://objectstorage.example"),
			"region":                                 []byte("zone-a"),
			"requestChecksumCalculation":             []byte("when_required"),
			"responseChecksumValidation":             []byte("when_required"),
			"trustedCaCert":                          []byte("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----"),
			"insecureSkipVerify":                     []byte("false"),
			"s3ForcePathStyle":                       []byte("true"),
			v1beta1constants.DataKeyBackupBucketName: []byte("test-bucket"),
			gdcconstants.ServiceAccountJSONField:     []byte(`{"name":"backup-sa","project":"org-proj","private_key":"secret-key"}`),
			gdcconstants.GDCHConfigJSONField:         []byte(`{"orgClusterURL":"https://management-kube.org.example","caData":"ZmFrZQ=="}`),
		}
		inputSnapshot := make(map[string][]byte, len(input))
		for k, v := range input {
			inputSnapshot[k] = append([]byte(nil), v...)
		}

		got, err := a.GetETCDSecretData(context.Background(), logr.Discard(), nil, input)
		if err != nil {
			t.Fatalf("GetETCDSecretData() unexpected error = %v", err)
		}

		if _, exists := got[gdcconstants.ServiceAccountJSONField]; exists {
			t.Errorf("GetETCDSecretData() must strip %q", gdcconstants.ServiceAccountJSONField)
		}
		if _, exists := got[gdcconstants.GDCHConfigJSONField]; exists {
			t.Errorf("GetETCDSecretData() must strip %q", gdcconstants.GDCHConfigJSONField)
		}

		want := make(map[string][]byte, len(inputSnapshot)-2)
		for k, v := range inputSnapshot {
			if k == gdcconstants.ServiceAccountJSONField || k == gdcconstants.GDCHConfigJSONField {
				continue
			}
			want[k] = v
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("GetETCDSecretData() mismatch (-want +got):\n%s", diff)
		}

		// Verify input map was not mutated in place and byte slices are independent copies.
		if !reflect.DeepEqual(input, inputSnapshot) {
			t.Errorf("GetETCDSecretData() mutated caller's input map")
		}
		got[gdc.AccessKeyIDField][0] = 'X'
		got["extra"] = []byte("mutated")
		if !reflect.DeepEqual(input, inputSnapshot) {
			t.Errorf("mutating returned map/slices affected caller's input map")
		}
	})

	t.Run("strips legacy embedded org credentials inside backup_secret.json", func(t *testing.T) {
		legacyBackupJSON, err := json.Marshal(map[string]any{
			"accessKeyID":                        "ak-123",
			"secretAccessKey":                    "sk-456",
			"endpoint":                           "https://objectstorage.example",
			"region":                             "zone-a",
			"s3ForcePathStyle":                   true,
			"insecureSkipVerify":                 false,
			"requestChecksumCalculation":         "when_required",
			"responseChecksumValidation":         "when_required",
			"trustedCaCert":                      "fake-ca",
			gdcconstants.GDCHConfigJSONField:     []byte(`{"orgClusterURL":"https://management-kube.org.example"}`),
			gdcconstants.ServiceAccountJSONField: []byte(`{"name":"backup-sa","private_key":"secret-key"}`),
		})
		if err != nil {
			t.Fatalf("failed to marshal legacy backup_secret.json: %v", err)
		}

		input := map[string][]byte{
			gdc.BackupSecretJSONField:            append([]byte(nil), legacyBackupJSON...),
			gdc.AccessKeyIDField:                 []byte("ak-123"),
			gdc.SecretAccessKeyField:             []byte("sk-456"),
			gdcconstants.ServiceAccountJSONField: []byte(`{"name":"backup-sa","private_key":"secret-key"}`),
			gdcconstants.GDCHConfigJSONField:     []byte(`{"orgClusterURL":"https://management-kube.org.example"}`),
		}

		got, err := a.GetETCDSecretData(context.Background(), logr.Discard(), nil, input)
		if err != nil {
			t.Fatalf("GetETCDSecretData() unexpected error = %v", err)
		}

		var gotJSON map[string]any
		if err := json.Unmarshal(got[gdc.BackupSecretJSONField], &gotJSON); err != nil {
			t.Fatalf("failed to unmarshal sanitized %s: %v", gdc.BackupSecretJSONField, err)
		}
		if _, exists := gotJSON[gdcconstants.ServiceAccountJSONField]; exists {
			t.Errorf("%s must not contain %q", gdc.BackupSecretJSONField, gdcconstants.ServiceAccountJSONField)
		}
		if _, exists := gotJSON[gdcconstants.GDCHConfigJSONField]; exists {
			t.Errorf("%s must not contain %q", gdc.BackupSecretJSONField, gdcconstants.GDCHConfigJSONField)
		}
		wantJSON := map[string]any{
			"accessKeyID":                "ak-123",
			"secretAccessKey":            "sk-456",
			"endpoint":                   "https://objectstorage.example",
			"region":                     "zone-a",
			"s3ForcePathStyle":           true,
			"insecureSkipVerify":         false,
			"requestChecksumCalculation": "when_required",
			"responseChecksumValidation": "when_required",
			"trustedCaCert":              "fake-ca",
		}
		if diff := cmp.Diff(wantJSON, gotJSON); diff != "" {
			t.Errorf("sanitized %s mismatch (-want +got):\n%s", gdc.BackupSecretJSONField, diff)
		}
		if !reflect.DeepEqual(input[gdc.BackupSecretJSONField], legacyBackupJSON) {
			t.Errorf("GetETCDSecretData() mutated input %s slice", gdc.BackupSecretJSONField)
		}
	})

	t.Run("fails closed on malformed backup_secret.json", func(t *testing.T) {
		input := map[string][]byte{
			gdc.BackupSecretJSONField: []byte("{not-json"),
		}
		_, err := a.GetETCDSecretData(context.Background(), logr.Discard(), nil, input)
		if err == nil || !strings.Contains(err.Error(), gdc.BackupSecretJSONField) {
			t.Fatalf("expected error referencing %q, got %v", gdc.BackupSecretJSONField, err)
		}
	})

	t.Run("handles nil input safely", func(t *testing.T) {
		got, err := a.GetETCDSecretData(context.Background(), logr.Discard(), nil, nil)
		if err != nil {
			t.Fatalf("GetETCDSecretData() unexpected error = %v", err)
		}
		if got == nil || len(got) != 0 {
			t.Errorf("expected empty non-nil map, got %v", got)
		}
	})
}

func TestActuator_Delete(t *testing.T) {
	// Define common objects for all test cases
	baseBackupEntry := &extensionsv1alpha1.BackupEntry{
		ObjectMeta: metav1.ObjectMeta{
			Name: "my-shoot",
		},
		Spec: extensionsv1alpha1.BackupEntrySpec{
			BucketName: testBucketName,
			Region:     defaultRegion,
			SecretRef: corev1.SecretReference{
				Name:      credentialSecretName,
				Namespace: testProject,
			},
		},
	}

	fakeCACert := generateCACertPEM(t)
	credentialSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: credentialSecretName, Namespace: testProject},
		Data: map[string][]byte{
			"serviceaccount.json": []byte(fmt.Sprintf(`{ "Name": "%s", "project":"%s"}`, serviceAccountName, testProject)),
			"gdch-config":         []byte(fmt.Sprintf(`{"orgClusterURL": "https://management-kube.apiserver.gdc1.us-west16-c.s.gpcdemolabs.com", "caData": %q}`, fakeCACert)),
		},
	}
	bucket := newBucket(testBucketName, defaultS3Endpoint, defaultRegion)
	accessKeySecret := newAccessKeySecret()

	testCases := []struct {
		name                  string
		backupEntry           *extensionsv1alpha1.BackupEntry
		initialGardenObjects  []client.Object
		initialMgmtObjects    []client.Object
		s3MockConfig          s3.MockS3ClientConfig
		expectErr             bool
		expectErrContains     string
		expectDeleteCallCount int32
	}{
		{
			name:        "should succeed and delete correct objects",
			backupEntry: baseBackupEntry,
			initialGardenObjects: []client.Object{
				credentialSecret,
			},
			initialMgmtObjects: []client.Object{
				bucket,
				accessKeySecret,
			},
			s3MockConfig: s3.MockS3ClientConfig{
				Buckets: map[string]*s3.MockBucket{
					testBucketFQN: {
						Objects: map[string]*s3.MockObject{
							// This object has the correct prefix and should be deleted
							"my-shoot/object1": {Versions: []*s3.MockObjectVersion{{Data: []byte("a")}}},
							// This one too
							"my-shoot/object2": {Versions: []*s3.MockObjectVersion{{Data: []byte("b")}}},
							// This one has a different prefix and should NOT be deleted
							"another-shoot/object3": {Versions: []*s3.MockObjectVersion{{Data: []byte("c")}}},
						},
					},
				},
			},
			expectErr:             false,
			expectDeleteCallCount: 2, // Expects exactly two calls to DeleteObject
		},
		{
			name:        "should succeed when orgClusterURL has no scheme",
			backupEntry: baseBackupEntry,
			initialGardenObjects: []client.Object{
				func() *corev1.Secret {
					s := credentialSecret.DeepCopy()
					s.Data["gdch-config"] = []byte(fmt.Sprintf(`{"orgClusterURL": "management-kube.apiserver.gdc1.us-west16-c.s.gpcdemolabs.com:443", "caData": %q}`, fakeCACert))
					return s
				}(),
			},
			initialMgmtObjects: []client.Object{bucket, accessKeySecret},
			s3MockConfig: s3.MockS3ClientConfig{
				Buckets: map[string]*s3.MockBucket{
					testBucketFQN: {
						Objects: map[string]*s3.MockObject{"my-shoot/object1": {Versions: []*s3.MockObjectVersion{{Data: []byte("a")}}}},
					},
				},
			},
			expectDeleteCallCount: 1,
		},
		{
			name:                 "should fail if S3 delete operation fails",
			backupEntry:          baseBackupEntry,
			initialGardenObjects: []client.Object{credentialSecret},
			initialMgmtObjects:   []client.Object{bucket, accessKeySecret},
			s3MockConfig: s3.MockS3ClientConfig{
				Buckets: map[string]*s3.MockBucket{
					testBucketFQN: {
						Objects: map[string]*s3.MockObject{"my-shoot/object1": {Versions: []*s3.MockObjectVersion{{Data: []byte("a")}}}},
					},
				},
				// Inject a function to simulate an error
				DeleteObjectFunc: func(input s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error) {
					return nil, fmt.Errorf("mock S3 delete error")
				},
			},
			expectErr:             true,
			expectErrContains:     "mock S3 delete error",
			expectDeleteCallCount: 1,
		},
		{
			name:                 "should succeed if bucket is not found in org cluster",
			backupEntry:          baseBackupEntry,
			initialGardenObjects: []client.Object{credentialSecret},
			initialMgmtObjects: []client.Object{
				// Bucket is missing
				accessKeySecret,
			},
			expectErr: false,
		},
		{
			name:                 "should fail if credential secret is missing",
			backupEntry:          baseBackupEntry,
			initialGardenObjects: []client.Object{
				// Credential secret is missing
			},
			initialMgmtObjects: []client.Object{bucket, accessKeySecret},
			expectErr:          true,
			expectErrContains:  "failed to get service account",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var deleteCallCount int32
			s3MockConfig := tc.s3MockConfig
			originalDeleteFunc := s3MockConfig.DeleteObjectFunc

			// Now, verwrite the DeleteObjectFunc with a wrapper that
			// ALWAYS increments the counter and then calls the original function (if any).
			s3MockConfig.DeleteObjectFunc = func(input s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error) {
				atomic.AddInt32(&deleteCallCount, 1)
				if originalDeleteFunc != nil {
					return originalDeleteFunc(input)
				}
				return &s3.DeleteObjectOutput{}, nil
			}

			testClient := newTestClient(tc.initialGardenObjects...)
			orgClient := newTestClient(tc.initialMgmtObjects...)

			mockFactory := &mockClientFactory{
				mockNewS3ClientFn: func(_ *s3.Config) (s3.Client, error) {
					return s3.CreateMockS3Client(s3MockConfig), nil
				},
				mockGetOrgClientFn: func(_ *gdcclient.OrgClusterConfig, _ *auth.ServiceAccount, _ *runtime.Scheme) (client.Client, error) {
					return orgClient, nil
				},
			}

			a := &actuator{
				client:        testClient,
				decoder:       serializer.NewCodecFactory(runtime.NewScheme(), serializer.EnableStrict).UniversalDecoder(),
				clientFactory: mockFactory,
			}

			err := a.Delete(context.Background(), logr.Logger{}, tc.backupEntry)

			if tc.expectErr {
				if err == nil {
					t.Fatal("Delete() expected error but got none")
				}
				if !strings.Contains(err.Error(), tc.expectErrContains) {
					t.Errorf("Delete() got error = %q, want error containing %q", err.Error(), tc.expectErrContains)
				}
			} else {
				if err != nil {
					t.Fatalf("Delete() expected no error but got: %v", err)
				}
			}

			if atomic.LoadInt32(&deleteCallCount) != tc.expectDeleteCallCount {
				t.Errorf("expected S3 DeleteObject to be called %d time(s), but was called %d time(s)", tc.expectDeleteCallCount, deleteCallCount)
			}
		})
	}

	// BackupEntry deletion must stay scoped to the entry prefix: it must neither scan the whole bucket nor
	// touch delete markers of other prefixes (that cleanup belongs to BackupBucket deletion).
	t.Run("does not sweep bucket-wide delete markers when locked bucket lacks native ExpiredObjectDeleteMarker", func(t *testing.T) {
		lockedBucket := newBucket(testBucketName, defaultS3Endpoint, defaultRegion)
		lockedBucket.Spec.BucketPolicy = &objectv1.BucketPolicy{
			LockingPolicy: &objectv1.LockingPolicy{DefaultObjectRetentionDays: ptr.To(int32(1))},
			LifecyclePolicy: &objectv1.LifecyclePolicy{
				Enable: true,
				LifecycleRules: []*objectv1.LifecycleRule{
					{
						ID:     ptr.To("expire-noncurrent-backup-versions"),
						Status: ptr.To(objectv1.Enabled),
						NoncurrentExpiration: &objectv1.LifecycleNoncurrentExpiration{
							NoncurrentDays: ptr.To(int64(1)),
						},
					},
				},
			},
		}

		mockBucket := &s3.MockBucket{
			Objects: map[string]*s3.MockObject{
				"my-shoot/current": {
					Versions: []*s3.MockObjectVersion{{VersionID: ptr.To("v1"), Data: []byte("live"), IsLatest: true}},
				},
				"old-shoot/expired-marker": {
					Versions: []*s3.MockObjectVersion{{VersionID: ptr.To("dm-old"), IsDeleteMarker: true, IsLatest: true}},
				},
				"recent-shoot/still-recoverable": {
					Versions: []*s3.MockObjectVersion{
						{VersionID: ptr.To("dm-recent"), IsDeleteMarker: true, IsLatest: true},
						{VersionID: ptr.To("v-recent"), Data: []byte("retained"), IsLatest: false},
					},
				},
			},
		}

		sweepCalls := 0
		a := &actuator{
			client:  newTestClient(credentialSecret),
			decoder: serializer.NewCodecFactory(runtime.NewScheme(), serializer.EnableStrict).UniversalDecoder(),
			clientFactory: &mockClientFactory{
				mockNewS3ClientFn: func(_ *s3.Config) (s3.Client, error) {
					return s3.CreateMockS3Client(s3.MockS3ClientConfig{
						Buckets: map[string]*s3.MockBucket{testBucketFQN: mockBucket},
						DeleteExpiredDeleteMarkersFunc: func(context.Context, string, s3.DeleteExpiredDeleteMarkersOptions) (*s3.DeleteExpiredDeleteMarkersResult, error) {
							sweepCalls++
							return &s3.DeleteExpiredDeleteMarkersResult{}, nil
						},
					}), nil
				},
				mockGetOrgClientFn: func(_ *gdcclient.OrgClusterConfig, _ *auth.ServiceAccount, _ *runtime.Scheme) (client.Client, error) {
					return newTestClient(lockedBucket, accessKeySecret), nil
				},
			},
		}

		if err := a.Delete(context.Background(), logr.Logger{}, baseBackupEntry); err != nil {
			t.Fatalf("Delete() failed: %v", err)
		}
		if sweepCalls != 0 {
			t.Errorf("expected no bucket-wide delete marker sweep during BackupEntry deletion, got %d call(s)", sweepCalls)
		}
		if _, exists := mockBucket.Objects["my-shoot/current"]; exists {
			t.Errorf("expected my-shoot/current to be deleted")
		}
		if _, exists := mockBucket.Objects["old-shoot/expired-marker"]; !exists {
			t.Errorf("expected delete marker old-shoot/expired-marker outside the entry prefix to be left untouched")
		}
		if _, exists := mockBucket.Objects["recent-shoot/still-recoverable"]; !exists {
			t.Errorf("expected recent-shoot/still-recoverable (with noncurrent version) to be preserved")
		}
	})

	t.Run("seed get secret forbidden has no Gardener error codes", func(t *testing.T) {
		seedForbiddenErr := apierrors.NewForbidden(
			schema.GroupResource{Group: "", Resource: "secrets"},
			credentialSecretName,
			fmt.Errorf(`User "system:serviceaccount:garden:gardener-extension-provider-gdc" cannot get resource "secrets" in API group "" in the namespace "%s"`, testProject),
		)
		seedClient := interceptor.NewClient(newTestClient(credentialSecret).(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Secret); ok {
					return seedForbiddenErr
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		a := &actuator{
			client:        seedClient,
			decoder:       serializer.NewCodecFactory(runtime.NewScheme(), serializer.EnableStrict).UniversalDecoder(),
			clientFactory: &mockClientFactory{},
		}

		err := a.Delete(context.Background(), logr.Logger{}, baseBackupEntry)
		if err == nil {
			t.Fatal("Delete() expected error, got nil")
		}
		if codes := v1beta1helper.ExtractErrorCodes(err); len(codes) != 0 {
			t.Fatalf("seed RBAC error must not be classified, got codes %v (%v)", codes, err)
		}
	})

	t.Run("GDC orgClient bucket forbidden using Seed backup credentials has no Gardener error codes", func(t *testing.T) {
		gdcForbiddenErr := apierrors.NewForbidden(
			schema.GroupResource{Group: "object.gdc.goog", Resource: "buckets"},
			testBucketName,
			fmt.Errorf(`User "system:serviceaccount:%s:%s" cannot get resource "buckets" in API group "object.gdc.goog" in the namespace "%s"`, testProject, serviceAccountName, testProject),
		)
		orgClient := interceptor.NewClient(newTestClient().(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*objectv1.Bucket); ok {
					return gdcForbiddenErr
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		a := &actuator{
			client:  newTestClient(credentialSecret),
			decoder: serializer.NewCodecFactory(runtime.NewScheme(), serializer.EnableStrict).UniversalDecoder(),
			clientFactory: &mockClientFactory{
				mockGetOrgClientFn: func(_ *gdcclient.OrgClusterConfig, _ *auth.ServiceAccount, _ *runtime.Scheme) (client.Client, error) {
					return orgClient, nil
				},
			},
		}

		err := a.Delete(context.Background(), logr.Logger{}, baseBackupEntry)
		if err == nil {
			t.Fatal("Delete() expected error, got nil")
		}
		if codes := v1beta1helper.ExtractErrorCodes(err); len(codes) != 0 {
			t.Fatalf("BackupEntry error using Seed backup credentials must not be classified, got codes %v (%v)", codes, err)
		}
	})

	t.Run("S3 AccessDenied using Seed backup credentials has no Gardener error codes", func(t *testing.T) {
		a := &actuator{
			client:  newTestClient(credentialSecret),
			decoder: serializer.NewCodecFactory(runtime.NewScheme(), serializer.EnableStrict).UniversalDecoder(),
			clientFactory: &mockClientFactory{
				mockGetOrgClientFn: func(_ *gdcclient.OrgClusterConfig, _ *auth.ServiceAccount, _ *runtime.Scheme) (client.Client, error) {
					return newTestClient(newBucket(testBucketName, defaultS3Endpoint, defaultRegion), accessKeySecret), nil
				},
				mockNewS3ClientFn: func(_ *s3.Config) (s3.Client, error) {
					return s3.CreateMockS3Client(s3.MockS3ClientConfig{
						Buckets: map[string]*s3.MockBucket{
							testBucketFQN: {
								Objects: map[string]*s3.MockObject{
									"my-shoot/data": {
										Versions: []*s3.MockObjectVersion{{VersionID: ptr.To("v1"), Data: []byte("x"), IsLatest: true}},
									},
								},
							},
						},
						DeleteObjectFunc: func(_ s3.DeleteObjectInput) (*s3.DeleteObjectOutput, error) {
							return nil, fmt.Errorf("AccessDenied: Access Denied")
						},
					}), nil
				},
			},
		}

		err := a.Delete(context.Background(), logr.Logger{}, baseBackupEntry)
		if err == nil {
			t.Fatal("Delete() expected error, got nil")
		}
		if codes := v1beta1helper.ExtractErrorCodes(err); len(codes) != 0 {
			t.Fatalf("BackupEntry S3 error using Seed backup credentials must not be classified, got codes %v (%v)", codes, err)
		}
	})

	t.Run("uses the access key issued for the bucket's storage class", func(t *testing.T) {
		nearlineBucket := newBucket(testBucketName, defaultS3Endpoint, defaultRegion)
		nearlineBucket.Spec.StorageClass = objectv1.Nearline
		projectAccessKeySecret := func(nameSuffix, accessKeyID string) *corev1.Secret {
			return &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:        objectv1.AccessKeySecretNamePrefix + nameSuffix,
					Namespace:   testProject,
					Labels:      map[string]string{objectv1.SubjectTypeLabel: "ServiceAccount"},
					Annotations: map[string]string{objectv1.SubjectAnnotation: serviceAccountName},
				},
				Data: map[string][]byte{"access-key-id": []byte(accessKeyID), "secret-access-key": []byte("testSecretKeyAccess")},
			}
		}

		var gotAccessKeyID string
		a := &actuator{
			client:  newTestClient(credentialSecret),
			decoder: serializer.NewCodecFactory(runtime.NewScheme(), serializer.EnableStrict).UniversalDecoder(),
			clientFactory: &mockClientFactory{
				mockNewS3ClientFn: func(config *s3.Config) (s3.Client, error) {
					gotAccessKeyID = config.AccessKeyId
					return s3.CreateMockS3Client(s3.MockS3ClientConfig{
						Buckets: map[string]*s3.MockBucket{testBucketFQN: {Objects: map[string]*s3.MockObject{}}},
					}), nil
				},
				mockGetOrgClientFn: func(_ *gdcclient.OrgClusterConfig, _ *auth.ServiceAccount, _ *runtime.Scheme) (client.Client, error) {
					return newTestClient(nearlineBucket, projectAccessKeySecret("nl-sa-1", "nearlineKeyID"), projectAccessKeySecret("std-sa-1", "standardKeyID")), nil
				},
			},
		}

		if err := a.Delete(context.Background(), logr.Logger{}, baseBackupEntry); err != nil {
			t.Fatalf("Delete() failed: %v", err)
		}
		if gotAccessKeyID != "nearlineKeyID" {
			t.Errorf("expected the nearline access key to be used, got %q", gotAccessKeyID)
		}
	})
}

// newTestClient creates a fake client with the necessary schemes.
func newTestClient(initObjs ...client.Object) client.Client {
	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(objectv1.AddToScheme(scheme))
	utilruntime.Must(extensionsv1alpha1.AddToScheme(scheme))
	utilruntime.Must(authorizationv1.AddToScheme(scheme))

	var accessibleSecretNames []string
	for _, obj := range initObjs {
		if secret, ok := obj.(*corev1.Secret); ok {
			accessibleSecretNames = append(accessibleSecretNames, secret.Name)
		}
	}

	ssrModifier := func(ssr *authorizationv1.SelfSubjectRulesReview) {
		ssr.Status.ResourceRules = []authorizationv1.ResourceRule{
			{
				Verbs:         []string{"get"},
				APIGroups:     []string{""},
				Resources:     []string{"secrets"},
				ResourceNames: accessibleSecretNames,
			},
		}
	}

	interceptors := interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if ssr, ok := obj.(*authorizationv1.SelfSubjectRulesReview); ok {
				ssrModifier(ssr)
			}
			return cl.Create(ctx, obj, opts...)
		},
	}

	return fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(initObjs...).
		WithInterceptorFuncs(interceptors).
		Build()
}

func newBucket(bucketName, s3EndPoint, region string) *objectv1.Bucket {
	return &objectv1.Bucket{
		ObjectMeta: metav1.ObjectMeta{
			Name:      bucketName,
			Namespace: testProject,
		},
		Status: objectv1.BucketStatus{
			Endpoint:           s3EndPoint,
			Region:             region,
			FullyQualifiedName: testBucketFQN,
			Conditions: []metav1.Condition{
				{
					Type:               objectv1.BucketReady,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.Now(),
					Reason:             "Test",
				},
			},
		},
	}
}

func newAccessKeySecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      credentialSecretName,
			Namespace: storage.ObjectStorageAccessKeyNamespace,
			Labels: map[string]string{
				objectv1.SubjectTypeLabel: "User",
			},
			Annotations: map[string]string{
				objectv1.SubjectAnnotation: fmt.Sprintf("system:serviceaccount:%s:%s", testProject, serviceAccountName),
			},
		},
		Data: map[string][]byte{
			"access-key-id":     []byte("testAccessKeyID"),
			"secret-access-key": []byte("testSecretKeyAccess"),
		},
	}
}

// It returns only the PEM-encoded certificate string
func generateCACertPEM(t *testing.T) string {
	certPEM, _, err := cert.GenerateSelfSignedCertKey("My Test CA", nil, nil)
	if err != nil {
		t.Fatalf("failed to generate cert: %v", err)
	}

	return base64.StdEncoding.EncodeToString(certPEM)
}
