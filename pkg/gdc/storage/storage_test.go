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

package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	globalv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/global/object/v1"
	objectv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/object/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/auth"
	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc/v1alpha1"
)

const (
	bucketName               = "bucketName"
	testProject              = "my-namespace"
	endpoint                 = "https://objectstorage.gdc1.us-west6-c.staging.gpcdemolabs.com"
	fullyQualifiedBucketName = "b1jr3qr-test-zone-bucket"
	resourceVersion          = "999"
	bucketRegion             = "us-west6-c"
	serviceAccountName       = "sa"
	testAccessKeyID          = "testAccessKeyID"
	testSecretAccessKey      = "testSecretAccessKey"
)

func TestGetAndValidateZonalBucket(t *testing.T) {
	// Define common variables for tests
	bucketName := bucketName
	namespace := testProject
	bucketKey := types.NamespacedName{Name: bucketName, Namespace: namespace}

	// Test cases
	testCases := []struct {
		name           string
		bucket         *objectv1.Bucket
		expectErr      bool
		expectedBucket *objectv1.Bucket
	}{
		{
			name: "should return bucket when it is ready and valid",
			bucket: &objectv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace, ResourceVersion: resourceVersion},
				Status: objectv1.BucketStatus{
					Endpoint:           endpoint,
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: false,
			expectedBucket: &objectv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace, ResourceVersion: resourceVersion}, // Fake client adds ResourceVersion
				Status: objectv1.BucketStatus{
					Endpoint:           endpoint,
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
		},
		{
			name:      "should return error when bucket is not found",
			bucket:    nil, // No bucket object provided to the fake client
			expectErr: true,
		},
		{
			name: "should return error when bucket is not ready",
			bucket: &objectv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: objectv1.BucketStatus{
					Conditions: []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionFalse}},
				},
			},
			expectErr: true,
		},
		{
			name: "should return error when bucket endpoint is empty",
			bucket: &objectv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: objectv1.BucketStatus{
					Endpoint:           "", // Missing endpoint
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: true,
		},
		{
			name: "should return error when bucket FQN is empty",
			bucket: &objectv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: objectv1.BucketStatus{
					Endpoint:           endpoint,
					FullyQualifiedName: "", // Missing FQN
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: true,
		},
		{
			name: "should return error when bucket region is empty",
			bucket: &objectv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: objectv1.BucketStatus{
					Endpoint:           endpoint,
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             "", // Missing region
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var fakeClient client.Client
			if tc.bucket != nil {
				fakeClient, _ = newFakeClient(nil, tc.bucket)
			} else {
				fakeClient, _ = newFakeClient(nil)
			}

			bucket, err := GetAndValidateZonalBucket(context.Background(), fakeClient, bucketKey)

			if tc.expectErr && err == nil {
				t.Errorf("GetAndValidateBucket() expected error, but got none")
			}
			if !tc.expectErr && err != nil {
				t.Errorf("GetAndValidateBucket() returned unexpected error: %v", err)
			}
			if !tc.expectErr {
				if diff := cmp.Diff(tc.expectedBucket, bucket); diff != "" {
					t.Errorf("GetAndValidateBucket() returned diff (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestGetAndValidateDualZoneBucket(t *testing.T) {
	// Define common variables for tests
	bucketName := bucketName
	namespace := testProject
	bucketKey := types.NamespacedName{Name: bucketName, Namespace: namespace}

	// Test cases
	testCases := []struct {
		name           string
		bucket         *globalv1.Bucket
		expectErr      bool
		expectedBucket *globalv1.Bucket
	}{
		{
			name: "should return bucket when it is ready and valid",
			bucket: &globalv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace, ResourceVersion: resourceVersion},
				Status: globalv1.BucketStatus{
					GlobalEndpoint:     endpoint,
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: false,
			expectedBucket: &globalv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace, ResourceVersion: resourceVersion}, // Fake client adds ResourceVersion
				Status: globalv1.BucketStatus{
					GlobalEndpoint:     endpoint,
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
		},
		{
			name:      "should return error when bucket is not found",
			bucket:    nil, // No bucket object provided to the fake client
			expectErr: true,
		},
		{
			name: "should return error when bucket is not ready",
			bucket: &globalv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: globalv1.BucketStatus{
					Conditions: []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionFalse}},
				},
			},
			expectErr: true,
		},
		{
			name: "should return error when bucket endpoint is empty",
			bucket: &globalv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: globalv1.BucketStatus{
					GlobalEndpoint:     "", // Missing endpoint
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: true,
		},
		{
			name: "should return error when bucket FQN is empty",
			bucket: &globalv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: globalv1.BucketStatus{
					GlobalEndpoint:     endpoint,
					FullyQualifiedName: "", // Missing FQN
					Region:             bucketRegion,
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: true,
		},
		{
			name: "should return error when bucket region is empty",
			bucket: &globalv1.Bucket{
				ObjectMeta: metav1.ObjectMeta{Name: bucketName, Namespace: namespace},
				Status: globalv1.BucketStatus{
					GlobalEndpoint:     endpoint,
					FullyQualifiedName: fullyQualifiedBucketName,
					Region:             "", // Missing region
					Conditions:         []metav1.Condition{{Type: objectv1.BucketReady, Status: metav1.ConditionTrue}},
				},
			},
			expectErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var fakeClient client.Client
			if tc.bucket != nil {
				fakeClient, _ = newFakeClient(nil, tc.bucket)
			} else {
				fakeClient, _ = newFakeClient(nil)
			}

			bucket, err := GetAndValidateDualZoneBucket(context.Background(), fakeClient, bucketKey)

			if tc.expectErr && err == nil {
				t.Errorf("GetAndValidateBucket() expected error, but got none")
			}
			if !tc.expectErr && err != nil {
				t.Errorf("GetAndValidateBucket() returned unexpected error: %v", err)
			}
			if !tc.expectErr {
				if diff := cmp.Diff(tc.expectedBucket, bucket); diff != "" {
					t.Errorf("GetAndValidateBucket() returned diff (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestGetAccessKeyAndKeyID(t *testing.T) {
	serviceAccount := &auth.ServiceAccount{
		Name:    serviceAccountName,
		Project: testProject,
	}
	serviceAccountNameStr := fmt.Sprintf("system:serviceaccount:%s:%s", serviceAccount.Project, serviceAccount.Name)

	// Secret in project namespace for the global cluster scenario (service account created as kind:ServiceAccount)
	projectNamespaceSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      objectv1.AccessKeySecretNamePrefix + "global-123",
			Namespace: testProject, // Project namespace
			Labels:    map[string]string{objectv1.SubjectTypeLabel: rbacv1.ServiceAccountKind},
			Annotations: map[string]string{
				objectv1.SubjectAnnotation: serviceAccountName,
			},
		},
		Data: map[string][]byte{
			accessKeyIDKey: []byte("globalAccessKeyID"),
			accessKeyKey:   []byte("globalSecretAccessKey"),
		},
	}

	// Secret in object-storage-access-keys namespace for the zonal cluster scenario (service account created as kind:User)
	objectStoreNamespaceSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      objectv1.AccessKeySecretNamePrefix + "zonal-456",
			Namespace: ObjectStorageAccessKeyNamespace, // Zonal namespace
			Labels:    map[string]string{objectv1.SubjectTypeLabel: rbacv1.UserKind},
			Annotations: map[string]string{
				objectv1.SubjectAnnotation: serviceAccountNameStr,
			},
		},
		Data: map[string][]byte{
			accessKeyIDKey: []byte(testAccessKeyID),
			accessKeyKey:   []byte(testSecretAccessKey),
		},
	}

	otherSASecret := objectStoreNamespaceSecret.DeepCopy()
	otherSASecret.Name = objectv1.AccessKeySecretNamePrefix + "other-sa"
	otherSASecret.Annotations[objectv1.SubjectAnnotation] = "another-sa"

	// keySecret returns a copy of base with the given name suffix, storage-class label (none if empty) and access key ID.
	keySecret := func(base *corev1.Secret, suffix, classLabel, accessKeyID string) *corev1.Secret {
		s := base.DeepCopy()
		s.Name = objectv1.AccessKeySecretNamePrefix + suffix
		if classLabel != "" {
			s.Labels[objectv1.StorageClassLabel] = classLabel
		}
		s.Data[accessKeyIDKey] = []byte(accessKeyID)
		return s
	}
	keysWithID := func(base *corev1.Secret, accessKeyID string) *AccessKeys {
		return &AccessKeys{AccessKeyID: []byte(accessKeyID), AccessKey: base.Data[accessKeyKey]}
	}

	testCases := []struct {
		name                string
		initialObjects      []client.Object
		accessibleSecrets   []string // Secrets that the SelfSubjectRulesReview will indicate are accessible
		storageClass        objectv1.ObjectStorageClass
		expectedKeys        *AccessKeys
		expectErr           bool
		expectedErrContains string
	}{
		{
			name:           "should find keys in project namespace (global cluster scenario)",
			initialObjects: []client.Object{projectNamespaceSecret, objectStoreNamespaceSecret},
			// SelfSubjectRulesReview names no secret, so the lookup falls through to the project namespace.
			accessibleSecrets: []string{},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte("globalAccessKeyID"),
				AccessKey:   []byte("globalSecretAccessKey"),
			},
			expectErr: false,
		},
		{
			name: "should find keys in project namespace with short service account name",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := projectNamespaceSecret.DeepCopy()
					s.Annotations[objectv1.SubjectAnnotation] = serviceAccountName
					return s
				}(),
			},
			accessibleSecrets: []string{},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte("globalAccessKeyID"),
				AccessKey:   []byte("globalSecretAccessKey"),
			},
			expectErr: false,
		},
		{
			name:           "should find keys using SelfSubjectRulesReview (zonal cluster scenario)",
			initialObjects: []client.Object{objectStoreNamespaceSecret, otherSASecret},
			// SelfSubjectRulesReview points to the zonal secret, the project namespace is not needed
			accessibleSecrets: []string{objectStoreNamespaceSecret.Name, otherSASecret.Name},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte(testAccessKeyID),
				AccessKey:   []byte(testSecretAccessKey),
			},
			expectErr: false,
		},
		{
			name: "throw error for key using SelfSubjectRulesReview with short service account name",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := objectStoreNamespaceSecret.DeepCopy()
					s.Annotations[objectv1.SubjectAnnotation] = serviceAccountName
					return s
				}(),
				otherSASecret,
			},
			accessibleSecrets:   []string{objectStoreNamespaceSecret.Name, otherSASecret.Name},
			expectErr:           true,
			expectedErrContains: "no access key secret for service account \"system:serviceaccount:my-namespace:sa\" is among the secrets it may get in namespace \"object-storage-access-keys\"",
		},
		{
			name:                "should return error if no secrets are found",
			initialObjects:      []client.Object{otherSASecret},
			accessibleSecrets:   []string{otherSASecret.Name}, // SelfSubjectRulesReview only finds other SA's secret
			expectErr:           true,
			expectedErrContains: "no access key secret for service account \"system:serviceaccount:my-namespace:sa\" is among the secrets it may get in namespace \"object-storage-access-keys\"",
		},
		{
			name:                "should return error if SelfSubjectRulesReview finds nothing and project namespace is empty",
			initialObjects:      []client.Object{},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "service account \"sa\" has no 'get' permissions on any secrets in namespace \"object-storage-access-keys\", and no access key secret matches in project namespace \"my-namespace\"",
		},
		{
			name: "should return error if secret is missing access key id",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := objectStoreNamespaceSecret.DeepCopy()
					delete(s.Data, accessKeyIDKey)
					return s
				}(),
			},
			accessibleSecrets:   []string{objectStoreNamespaceSecret.Name},
			expectErr:           true,
			expectedErrContains: "failed to get data from (secret/key)=(\"object-storage-key-zonal-456\"/\"access-key-id\")",
		},
		{
			name: "should return error if secret is missing secret access key",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := objectStoreNamespaceSecret.DeepCopy()
					delete(s.Data, accessKeyKey)
					return s
				}(),
			},
			accessibleSecrets:   []string{objectStoreNamespaceSecret.Name},
			expectErr:           true,
			expectedErrContains: "failed to get data from (secret/key)=(\"object-storage-key-zonal-456\"/\"secret-access-key\")",
		},
		{
			name: "should ignore secrets without the correct prefix",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := objectStoreNamespaceSecret.DeepCopy()
					s.Name = "not-the-right-prefix"
					return s
				}(),
			},
			accessibleSecrets:   []string{"not-the-right-prefix"},
			expectErr:           true,
			expectedErrContains: "no access key secret for service account \"system:serviceaccount:my-namespace:sa\" is among the secrets it may get in namespace \"object-storage-access-keys\"",
		},
		{
			name: "should ignore secrets without the correct label",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := objectStoreNamespaceSecret.DeepCopy()
					delete(s.Labels, objectv1.SubjectTypeLabel)
					return s
				}(),
			},
			accessibleSecrets:   []string{objectStoreNamespaceSecret.Name},
			expectErr:           true,
			expectedErrContains: "no access key secret for service account \"system:serviceaccount:my-namespace:sa\" is among the secrets it may get in namespace \"object-storage-access-keys\"",
		},
		{
			name:           "should use the shared namespace key when keys exist in both namespaces",
			initialObjects: []client.Object{projectNamespaceSecret, objectStoreNamespaceSecret},
			// The RBAC-anchored shared namespace is looked up first, so the project namespace key is not used.
			accessibleSecrets: []string{objectStoreNamespaceSecret.Name},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte(testAccessKeyID),
				AccessKey:   []byte(testSecretAccessKey),
			},
		},
		{
			name:           "should fall through to the project namespace when no accessible shared namespace secret matches",
			initialObjects: []client.Object{projectNamespaceSecret, otherSASecret},
			// RBAC only names another service account's key in the shared namespace.
			accessibleSecrets: []string{otherSASecret.Name},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte("globalAccessKeyID"),
				AccessKey:   []byte("globalSecretAccessKey"),
			},
		},
		{
			name: "should return error for ambiguous shared namespace keys even if the project namespace has a key",
			initialObjects: []client.Object{
				projectNamespaceSecret,
				keySecret(objectStoreNamespaceSecret, "std-user-222", "", "second"),
				keySecret(objectStoreNamespaceSecret, "std-user-111", "", "first"),
			},
			accessibleSecrets:   []string{objectv1.AccessKeySecretNamePrefix + "std-user-222", objectv1.AccessKeySecretNamePrefix + "std-user-111"},
			expectErr:           true,
			expectedErrContains: "failed to get access keys from shared namespace: multiple access key secrets (object-storage-key-std-user-111, object-storage-key-std-user-222) in namespace \"object-storage-access-keys\" can be the key for storage class \"Standard\"",
		},
		{
			name: "should return error for a malformed shared namespace key even if the project namespace has a key",
			initialObjects: []client.Object{
				projectNamespaceSecret,
				func() *corev1.Secret {
					s := objectStoreNamespaceSecret.DeepCopy()
					s.Data[accessKeyKey] = []byte{}
					return s
				}(),
			},
			accessibleSecrets:   []string{objectStoreNamespaceSecret.Name},
			expectErr:           true,
			expectedErrContains: "failed to get access keys from shared namespace: failed to get data from (secret/key)=(\"object-storage-key-zonal-456\"/\"secret-access-key\"): value is empty",
		},
		{
			name: "should return error for a shared nearline key on a standard bucket even if the project namespace has a standard key",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-123", string(objectv1.Standard), "standard"),
				keySecret(objectStoreNamespaceSecret, "nl-user-999", string(objectv1.Nearline), "nearline"),
			},
			accessibleSecrets:   []string{objectv1.AccessKeySecretNamePrefix + "nl-user-999"},
			storageClass:        objectv1.Standard,
			expectErr:           true,
			expectedErrContains: "failed to get access keys from shared namespace: none of the access key secrets (object-storage-key-nl-user-999(storage-class=Nearline)) in namespace \"object-storage-access-keys\" was issued for storage class \"Standard\"",
		},
		{
			name: "should return error for a shared sysstd key on a standard bucket even if the project namespace has a standard key",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-123", "standard", "standard"),
				keySecret(objectStoreNamespaceSecret, "sysstd-user-5d8f7c", "standard", "system"),
			},
			accessibleSecrets:   []string{objectv1.AccessKeySecretNamePrefix + "sysstd-user-5d8f7c"},
			storageClass:        objectv1.Standard,
			expectErr:           true,
			expectedErrContains: "failed to get access keys from shared namespace: none of the access key secrets (object-storage-key-sysstd-user-5d8f7c(storage-class=standard)) in namespace \"object-storage-access-keys\" was issued for storage class \"Standard\"",
		},
		{
			name:              "should skip a secret named by RBAC that no longer exists",
			initialObjects:    []client.Object{objectStoreNamespaceSecret},
			accessibleSecrets: []string{objectv1.AccessKeySecretNamePrefix + "deleted", objectStoreNamespaceSecret.Name},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte(testAccessKeyID),
				AccessKey:   []byte(testSecretAccessKey),
			},
		},
		{
			name: "should return error if several keys of the bucket's storage class match in project namespace",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-222", "", "second"),
				keySecret(projectNamespaceSecret, "std-sa-111", "", "first"),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "failed to get access keys from project namespace: multiple access key secrets (object-storage-key-std-sa-111, object-storage-key-std-sa-222) in namespace \"my-namespace\" can be the key for storage class \"Standard\"",
		},
		{
			name: "should return error if several keys of the bucket's storage class match in shared namespace",
			initialObjects: []client.Object{
				keySecret(objectStoreNamespaceSecret, "std-user-222", "", "second"),
				keySecret(objectStoreNamespaceSecret, "std-user-111", "", "first"),
			},
			accessibleSecrets:   []string{objectv1.AccessKeySecretNamePrefix + "std-user-222", objectv1.AccessKeySecretNamePrefix + "std-user-111"},
			expectErr:           true,
			expectedErrContains: "multiple access key secrets (object-storage-key-std-user-111, object-storage-key-std-user-222) in namespace \"object-storage-access-keys\" can be the key for storage class \"Standard\"",
		},
		{
			// A principal who may create secrets in the project namespace plants a key next to the real one.
			name: "should return error and not use a planted project secret labelled with the bucket's storage class",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-5d8f7c", "standard", "real"),
				keySecret(projectNamespaceSecret, "00attacker", "std", "planted"),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "multiple access key secrets (object-storage-key-00attacker(storage-class=std), object-storage-key-std-sa-5d8f7c(storage-class=standard)) in namespace \"my-namespace\" can be the key for storage class \"Standard\"",
		},
		{
			name: "should return error and not use a planted project secret named like a GDC key",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-5d8f7c", "standard", "real"),
				keySecret(projectNamespaceSecret, "std-sa-0000", "", "planted"),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "multiple access key secrets (object-storage-key-std-sa-0000, object-storage-key-std-sa-5d8f7c(storage-class=standard)) in namespace \"my-namespace\" can be the key for storage class \"Standard\"",
		},
		{
			name: "should return error and not use a planted project secret without a storage-class label",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-5d8f7c", "standard", "real"),
				keySecret(projectNamespaceSecret, "00attacker", "", "planted"),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "multiple access key secrets (object-storage-key-00attacker, object-storage-key-std-sa-5d8f7c(storage-class=standard)) in namespace \"my-namespace\" can be the key for storage class \"Standard\"",
		},
		{
			name: "should return error and not use a planted project secret named like a GDC key next to a key of unknown class",
			initialObjects: []client.Object{
				projectNamespaceSecret,
				keySecret(projectNamespaceSecret, "std-sa-x", "", "planted"),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "multiple access key secrets (object-storage-key-global-123, object-storage-key-std-sa-x) in namespace \"my-namespace\" can be the key for storage class \"Standard\"",
		},
		{
			// GDC system service accounts hold a std and a sysstd key that carry the same storage-class label.
			name: "should pick the std key of a std and sysstd pair with the same storage-class label",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "sysstd-sa-5d8f7c", "standard", "system"),
				keySecret(projectNamespaceSecret, "std-sa-5d8f7c", "standard", "standard"),
			},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Standard,
			expectedKeys:      keysWithID(projectNamespaceSecret, "standard"),
		},
		{
			name: "should return error if a single sysstd key is the only match for a standard bucket",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "sysstd-sa-5d8f7c", "standard", "system"),
			},
			accessibleSecrets:   []string{},
			storageClass:        objectv1.Standard,
			expectErr:           true,
			expectedErrContains: "failed to get access keys from project namespace: none of the access key secrets (object-storage-key-sysstd-sa-5d8f7c(storage-class=standard)) in namespace \"my-namespace\" was issued for storage class \"Standard\"",
		},
		{
			name: "should return error if a std and sysstd pair matches for a nearline bucket",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "sysstd-sa-5d8f7c", "standard", "system"),
				keySecret(projectNamespaceSecret, "std-sa-5d8f7c", "standard", "standard"),
			},
			accessibleSecrets:   []string{},
			storageClass:        objectv1.Nearline,
			expectErr:           true,
			expectedErrContains: "none of the access key secrets (object-storage-key-std-sa-5d8f7c(storage-class=standard), object-storage-key-sysstd-sa-5d8f7c(storage-class=standard)) in namespace \"my-namespace\" was issued for storage class \"Nearline\"",
		},
		{
			name: "should read the storage class from a GDC secret name even if the label names another class",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "nl-sa-999", "standard", "nearline"),
				keySecret(projectNamespaceSecret, "std-sa-123", "standard", "standard"),
			},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Standard,
			expectedKeys:      keysWithID(projectNamespaceSecret, "standard"),
		},
		{
			name:              "should deduplicate repeated secret names from SelfSubjectRulesReview",
			initialObjects:    []client.Object{objectStoreNamespaceSecret},
			accessibleSecrets: []string{objectStoreNamespaceSecret.Name, objectStoreNamespaceSecret.Name},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte(testAccessKeyID),
				AccessKey:   []byte(testSecretAccessKey),
			},
			expectErr: false,
		},
		{
			name: "should return error if a single project secret was issued for another storage class",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "std-sa-123", "std", "standard"),
			},
			accessibleSecrets:   []string{},
			storageClass:        objectv1.Nearline,
			expectErr:           true,
			expectedErrContains: "failed to get access keys from project namespace: none of the access key secrets (object-storage-key-std-sa-123(storage-class=std)) in namespace \"my-namespace\" was issued for storage class \"Nearline\"",
		},
		{
			name:              "should use a single secret of unknown class for any bucket storage class",
			initialObjects:    []client.Object{projectNamespaceSecret},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Nearline,
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte("globalAccessKeyID"),
				AccessKey:   []byte("globalSecretAccessKey"),
			},
		},
		{
			name: "should use a single secret of unknown class next to a sysstd key",
			initialObjects: []client.Object{
				projectNamespaceSecret,
				keySecret(projectNamespaceSecret, "sysstd-sa-5d8f7c", "standard", "system"),
			},
			accessibleSecrets: []string{},
			expectedKeys: &AccessKeys{
				AccessKeyID: []byte("globalAccessKeyID"),
				AccessKey:   []byte("globalSecretAccessKey"),
			},
		},
		{
			name: "should pick the key of the bucket's storage class in project namespace",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "nl-sa-999", string(objectv1.Nearline), "nearline"),
				keySecret(projectNamespaceSecret, "std-sa-123", string(objectv1.Standard), "standard"),
			},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Standard,
			expectedKeys:      keysWithID(projectNamespaceSecret, "standard"),
		},
		{
			name: "should pick the nearline key for a nearline bucket in shared namespace",
			initialObjects: []client.Object{
				keySecret(objectStoreNamespaceSecret, "nl-user-999", string(objectv1.Nearline), "nearline"),
				keySecret(objectStoreNamespaceSecret, "std-user-456", string(objectv1.Standard), "standard"),
			},
			accessibleSecrets: []string{
				objectv1.AccessKeySecretNamePrefix + "nl-user-999",
				objectv1.AccessKeySecretNamePrefix + "std-user-456",
			},
			storageClass: objectv1.Nearline,
			expectedKeys: keysWithID(objectStoreNamespaceSecret, "nearline"),
		},
		{
			name: "should read the storage class from the secret name when the label is missing",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "nl-sa-999", "", "nearline"),
				keySecret(projectNamespaceSecret, "std-sa-123", "", "standard"),
			},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Standard,
			expectedKeys:      keysWithID(projectNamespaceSecret, "standard"),
		},
		{
			name: "should pick the nearline key of a std and nl pair for a nearline bucket",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "nl-sa-999", "", "nearline"),
				keySecret(projectNamespaceSecret, "std-sa-123", "", "standard"),
			},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Nearline,
			expectedKeys:      keysWithID(projectNamespaceSecret, "nearline"),
		},
		{
			name: "should read the storage class from the label when the secret name has no class token",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "aaa", "Nearline", "nearline"),
				keySecret(projectNamespaceSecret, "bbb", "Standard", "standard"),
			},
			accessibleSecrets: []string{},
			storageClass:      objectv1.Nearline,
			expectedKeys:      keysWithID(projectNamespaceSecret, "nearline"),
		},
		{
			name: "should prefer the standard key when the storage class is unknown",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "nl-sa-999", "nl", "nearline"),
				keySecret(projectNamespaceSecret, "std-sa-123", "std", "standard"),
			},
			accessibleSecrets: []string{},
			expectedKeys:      keysWithID(projectNamespaceSecret, "standard"),
		},
		{
			name: "should return error if several keys match and none has the bucket's storage class",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "nl-sa-999", string(objectv1.Nearline), "second"),
				keySecret(projectNamespaceSecret, "nl-sa-111", string(objectv1.Nearline), "first"),
			},
			accessibleSecrets:   []string{},
			storageClass:        objectv1.Standard,
			expectErr:           true,
			expectedErrContains: "none of the access key secrets (object-storage-key-nl-sa-111(storage-class=Nearline), object-storage-key-nl-sa-999(storage-class=Nearline)) in namespace \"my-namespace\" was issued for storage class \"Standard\"",
		},
		{
			name: "should return error if several keys of unknown class match",
			initialObjects: []client.Object{
				keySecret(projectNamespaceSecret, "aaa", "", "first"),
				keySecret(projectNamespaceSecret, "bbb", "", "second"),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "multiple access key secrets (object-storage-key-aaa, object-storage-key-bbb) in namespace \"my-namespace\" can be the key for storage class \"Standard\"",
		},
		{
			name: "should return error if access key id is empty",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := projectNamespaceSecret.DeepCopy()
					s.Data[accessKeyIDKey] = []byte{}
					return s
				}(),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "value is empty",
		},
		{
			name: "should return error if secret access key is empty",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := projectNamespaceSecret.DeepCopy()
					s.Data[accessKeyKey] = []byte{}
					return s
				}(),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "value is empty",
		},
		{
			name: "should return error if secret has unexpected type",
			initialObjects: []client.Object{
				func() *corev1.Secret {
					s := projectNamespaceSecret.DeepCopy()
					s.Type = corev1.SecretTypeTLS
					return s
				}(),
			},
			accessibleSecrets:   []string{},
			expectErr:           true,
			expectedErrContains: "unexpected type",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient, _ := newFakeClient(tc.accessibleSecrets, tc.initialObjects...)

			keys, err := GetAccessKeyAndKeyID(context.Background(), fakeClient, serviceAccount, "https://dummy.url", tc.storageClass)

			if tc.expectErr {
				if err == nil {
					t.Errorf("GetAccessKeyAndKeyID() expected error, but got none")
					return
				}
				if !strings.Contains(err.Error(), tc.expectedErrContains) {
					t.Errorf("Expected the error message to contain\n \"%s\" \n\nbut got \"%s\"", tc.expectedErrContains, err.Error())
				}
				if keys != nil {
					t.Errorf("GetAccessKeyAndKeyID() returned keys together with an error")
				}
			} else {
				if err != nil {
					t.Errorf("GetAccessKeyAndKeyID() returned unexpected error: %v", err)
				}
				if diff := cmp.Diff(tc.expectedKeys, keys); diff != "" {
					t.Errorf("GetAccessKeyAndKeyID() returned diff (-want +got):\n%s", diff)
				}
			}
		})
	}

	ssrGroupKind := schema.GroupKind{Group: authorizationv1.GroupName, Kind: "SelfSubjectRulesReview"}
	ssrGroupResource := schema.GroupResource{Group: authorizationv1.GroupName, Resource: "selfsubjectrulesreviews"}
	for name, ssrErr := range map[string]error{
		"not found": apierrors.NewNotFound(ssrGroupResource, ""),
		"no match":  &meta.NoKindMatchError{GroupKind: ssrGroupKind},
		"forbidden": apierrors.NewForbidden(ssrGroupResource, "", fmt.Errorf("denied")),
	} {
		t.Run("should use the project namespace key when SelfSubjectRulesReview is not served or forbidden: "+name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(getRuntimeScheme()).
				WithObjects(projectNamespaceSecret).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, ok := obj.(*authorizationv1.SelfSubjectRulesReview); ok {
							return ssrErr
						}
						return cl.Create(ctx, obj, opts...)
					},
				}).
				Build()

			keys, err := GetAccessKeyAndKeyID(context.Background(), fakeClient, serviceAccount, "https://dummy.url", "")
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			want := &AccessKeys{
				AccessKeyID: []byte("globalAccessKeyID"),
				AccessKey:   []byte("globalSecretAccessKey"),
			}
			if diff := cmp.Diff(want, keys); diff != "" {
				t.Errorf("GetAccessKeyAndKeyID() returned diff (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("should return error naming both namespaces when SelfSubjectRulesReview is forbidden and the project namespace has no key", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(getRuntimeScheme()).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*authorizationv1.SelfSubjectRulesReview); ok {
						return apierrors.NewForbidden(ssrGroupResource, "", fmt.Errorf("denied"))
					}
					return cl.Create(ctx, obj, opts...)
				},
			}).
			Build()

		keys, err := GetAccessKeyAndKeyID(context.Background(), fakeClient, serviceAccount, "https://dummy.url", "")
		if err == nil {
			t.Fatal("expected error, but got none")
		}
		for _, want := range []string{
			"namespace \"object-storage-access-keys\" could not be checked",
			"denied",
			"no access key secret matches in project namespace \"my-namespace\"",
		} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("expected the error message to contain %q, got %q", want, err.Error())
			}
		}
		if keys != nil {
			t.Errorf("GetAccessKeyAndKeyID() returned keys together with an error")
		}
	})

	t.Run("should return a SelfSubjectRulesReview API error instead of falling through to the project namespace", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(getRuntimeScheme()).
			WithObjects(projectNamespaceSecret).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*authorizationv1.SelfSubjectRulesReview); ok {
						return apierrors.NewInternalError(fmt.Errorf("apiserver unavailable"))
					}
					return cl.Create(ctx, obj, opts...)
				},
			}).
			Build()

		_, err := GetAccessKeyAndKeyID(context.Background(), fakeClient, serviceAccount, "https://dummy.url", "")
		if err == nil || !strings.Contains(err.Error(), "apiserver unavailable") {
			t.Fatalf("expected internal SSR error, got %v", err)
		}
	})

	for name, getErr := range map[string]error{
		"internal error": apierrors.NewInternalError(fmt.Errorf("apiserver unavailable")),
		"forbidden":      apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, objectStoreNamespaceSecret.Name, fmt.Errorf("denied")),
	} {
		t.Run("should return a shared namespace Get error instead of falling through to the project namespace: "+name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithScheme(getRuntimeScheme()).
				WithObjects(projectNamespaceSecret, objectStoreNamespaceSecret).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if ssr, ok := obj.(*authorizationv1.SelfSubjectRulesReview); ok {
							ssr.Status.ResourceRules = []authorizationv1.ResourceRule{
								{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{objectStoreNamespaceSecret.Name}},
							}
						}
						return cl.Create(ctx, obj, opts...)
					},
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if key.Namespace == ObjectStorageAccessKeyNamespace {
							return getErr
						}
						return cl.Get(ctx, key, obj, opts...)
					},
				}).
				Build()

			keys, err := GetAccessKeyAndKeyID(context.Background(), fakeClient, serviceAccount, "https://dummy.url", "")
			if err == nil || !strings.Contains(err.Error(), "failed to get access keys from shared namespace: failed to get secret object") || !errors.Is(err, getErr) {
				t.Fatalf("expected shared namespace Get error, got %v", err)
			}
			if keys != nil {
				t.Errorf("GetAccessKeyAndKeyID() returned keys together with an error")
			}
		})
	}
}

func TestIsDualZoneBucketFlow(t *testing.T) {
	// Setup a decoder that understands the BackupBucketConfig type
	scheme := getRuntimeScheme()
	decoder := serializer.NewCodecFactory(scheme).UniversalDecoder()

	testCases := []struct {
		name               string
		gdchConfig         *gdcclient.OrgClusterConfig
		providerConfig     *runtime.RawExtension
		expectedIsDualZone bool
		expectErr          bool
		expectErrContains  string
		// expectErrOmits is a part of the orgClusterURL that the error must not print.
		expectErrOmits string
	}{
		{
			name: "should NOT be dual-zone with nil providerConfig",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://management-kube.apiserver.gdc1.us-west16-c.s.gpcdemolabs.com",
			},
			providerConfig:     nil,
			expectedIsDualZone: false,
			expectErr:          false,
		},
		{
			name: "should NOT be dual-zone with nil BackupBucket config",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://management-kube.apiserver.gdc1.us-west16-c.s.gpcdemolabs.com",
			},
			providerConfig:     newProviderConfig(t, nil),
			expectedIsDualZone: false,
			expectErr:          false,
		},
		{
			name: "should NOT be dual-zone with empty DualZoneBucketLocation",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://management-kube.apiserver.gdc1.us-west16-c.s.gpcdemolabs.com",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "", // Location is empty
			}),
			expectedIsDualZone: false,
			expectErr:          false,
		},
		{
			name: "should return error for zonal with non-glomanagement-kubebal orgClusterURL",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://api.some-region.example.com", // Not management-kube
			},
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'management-kube'",
		},
		{
			name: "should return error for dual-zone with non-global orgClusterURL",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://api.some-region.example.com", // Not global
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'global-api'",
		},
		{
			name: "should be dual-zone with global orgClusterURL and location",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://global-api.gdc1.us-west6-a.staging.gpcdemolabs.com", // Contains "global-api"
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: true,
			expectErr:          false,
		},
		{
			name:       "should return error for malformed providerConfig",
			gdchConfig: &gdcclient.OrgClusterConfig{},
			providerConfig: &runtime.RawExtension{
				Raw: []byte(`{"apiVersion": "v1", "kind": "Pod"}`), // Incorrect type
			},
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "failed to decode BackupBucketConfig",
		},
		{
			name: "should reject dual-zone URL with global-api only in path",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://attacker.example/global-api",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'global-api'",
		},
		{
			name: "should reject dual-zone URL with global-api only in query",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://attacker.example/?endpoint=global-api",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'global-api'",
		},
		{
			name: "should reject dual-zone URL with global-api in userinfo",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://global-api@attacker.example",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must be a valid https URL",
		},
		{
			name: "should reject dual-zone URL where global-api is only a label prefix",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://global-api-attacker.example",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'global-api'",
		},
		{
			name: "should reject dual-zone URL where global-api is not the leftmost label",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://attacker.global-api.example",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'global-api'",
		},
		{
			name: "should reject dual-zone URL using http scheme",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "http://global-api.org.example",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must be a valid https URL",
		},
		{
			name: "should reject zonal URL with management-kube only in path",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://attacker.example/management-kube",
			},
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'management-kube'",
		},
		{
			name: "should reject zonal URL with management-kube only in query",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://attacker.example/?q=management-kube",
			},
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'management-kube'",
		},
		{
			name: "should reject zonal URL where management-kube is only a label prefix",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://management-kube-attacker.example",
			},
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must use 'management-kube'",
		},
		{
			name: "should reject zonal URL using http scheme",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "http://management-kube.apiserver.org.example",
			},
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "must be a valid https URL",
		},
		{
			name: "should accept dual-zone URL with explicit port",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://global-api.org.example:443",
			},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: true,
			expectErr:          false,
		},
		{
			name: "should accept zonal URL with explicit port",
			gdchConfig: &gdcclient.OrgClusterConfig{
				OrgClusterURL: "https://management-kube.apiserver.org.example:6443",
			},
			expectedIsDualZone: false,
			expectErr:          false,
		},
		{
			name:       "should accept zonal host and port without scheme",
			gdchConfig: &gdcclient.OrgClusterConfig{OrgClusterURL: "management-kube.apiserver.org.example:443"},
		},
		{
			name:       "should accept zonal host without scheme",
			gdchConfig: &gdcclient.OrgClusterConfig{OrgClusterURL: "management-kube.apiserver.org.example"},
		},
		{
			name:       "should accept dual-zone host and port without scheme",
			gdchConfig: &gdcclient.OrgClusterConfig{OrgClusterURL: "global-api.org.example:443"},
			providerConfig: newProviderConfig(t, &apisgdc.BackupBucketConfig{
				DualZoneBucketLocation: "syncz1z2",
			}),
			expectedIsDualZone: true,
		},
		{
			name:              "should reject host without scheme that is not management-kube",
			gdchConfig:        &gdcclient.OrgClusterConfig{OrgClusterURL: "api.org.example:443"},
			expectErr:         true,
			expectErrContains: "must use 'management-kube'",
		},
		{
			name:              "should reject userinfo without printing it",
			gdchConfig:        &gdcclient.OrgClusterConfig{OrgClusterURL: "https://admin:s3cr3t@management-kube.apiserver.org.example"},
			expectErr:         true,
			expectErrContains: "orgClusterURL=https://management-kube.apiserver.org.example must be a valid https URL",
			expectErrOmits:    "admin",
		},
		{
			name:              "should reject userinfo without scheme without printing it",
			gdchConfig:        &gdcclient.OrgClusterConfig{OrgClusterURL: "admin:s3cr3t@management-kube.apiserver.org.example"},
			expectErr:         true,
			expectErrContains: "must be a valid https URL",
			expectErrOmits:    "admin",
		},
		{
			name:              "should not print an unparsable URL",
			gdchConfig:        &gdcclient.OrgClusterConfig{OrgClusterURL: "https://admin:s3cr3t@management-kube.apiserver.org.example:port"},
			expectErr:         true,
			expectErrContains: "must be a valid https URL",
			expectErrOmits:    "admin",
		},
		{
			name:              "should not print credentials of a wrong host",
			gdchConfig:        &gdcclient.OrgClusterConfig{OrgClusterURL: "//admin:s3cr3t@api.org.example"},
			expectErr:         true,
			expectErrContains: "must use 'management-kube'",
			expectErrOmits:    "admin",
		},
		{
			name:               "should reject nil gdchConfig",
			gdchConfig:         nil,
			expectedIsDualZone: false,
			expectErr:          true,
			expectErrContains:  "gdch-config is nil",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			isDualZone, err := IsDualZoneBucketFlow(decoder, "test-bucket", tc.gdchConfig, tc.providerConfig)

			if tc.expectErr {
				if err == nil {
					t.Fatal("IsDualZoneBucketFlow() expected an error, but got none")
				}
				if !strings.Contains(err.Error(), tc.expectErrContains) {
					t.Errorf("IsDualZoneBucketFlow() got error = %q, want error containing %q", err.Error(), tc.expectErrContains)
				}
				if tc.expectErrOmits != "" && strings.Contains(err.Error(), tc.expectErrOmits) {
					t.Errorf("IsDualZoneBucketFlow() got error = %q, want error without %q", err.Error(), tc.expectErrOmits)
				}
			} else {
				if err != nil {
					t.Fatalf("IsDualZoneBucketFlow() returned an unexpected error: %v", err)
				}
				if isDualZone != tc.expectedIsDualZone {
					t.Errorf("IsDualZoneBucketFlow() got isDualZone = %t, want %t", isDualZone, tc.expectedIsDualZone)
				}
			}
		})
	}
}

// Helper function to create a new fake client with a given scheme and initial objects.
func newFakeClient(accessibleSecretNames []string, initObjs ...client.Object) (client.Client, *runtime.Scheme) {
	scheme := getRuntimeScheme()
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
		Build(), scheme
}

func getRuntimeScheme() *runtime.Scheme {
	// Use a real scheme to encode/decode the object correctly
	scheme := runtime.NewScheme()
	_ = apisgdc.AddToScheme(scheme)
	_ = v1alpha1.AddToScheme(scheme)
	_ = objectv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	_ = rbacv1.AddToScheme(scheme)
	_ = authorizationv1.AddToScheme(scheme)
	_ = globalv1.AddToScheme(scheme)
	return scheme
}

// newProviderConfig is a helper to correctly encode a BackupBucketConfig into a RawExtension.
func newProviderConfig(t *testing.T, config *apisgdc.BackupBucketConfig) *runtime.RawExtension {
	t.Helper()
	if config == nil {
		return nil
	}

	// Use a real scheme to encode the object correctly
	scheme := getRuntimeScheme()
	codec := serializer.NewCodecFactory(scheme).LegacyCodec(v1alpha1.SchemeGroupVersion)

	// Set the GVK (GroupVersionKind) on the object before encoding.
	config.SetGroupVersionKind(v1alpha1.SchemeGroupVersion.WithKind("BackupBucketConfig"))

	encoded, err := runtime.Encode(codec, config)
	if err != nil {
		t.Fatalf("failed to encode provider config: %v", err)
	}
	return &runtime.RawExtension{Raw: encoded}
}
