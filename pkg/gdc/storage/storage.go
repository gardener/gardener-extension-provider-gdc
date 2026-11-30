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
	"bytes"
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"

	globalv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/global/object/v1"
	objectv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/object/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/auth"
	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/admission/validator"
)

const (
	accessKeyIDKey                  = "access-key-id"
	accessKeyKey                    = "secret-access-key"
	ObjectStorageAccessKeyNamespace = "object-storage-access-keys"
	zonalEndpointPrefix             = "management-kube"
	globalEndpointPrefix            = "global-api"
)

type AccessKeys struct {
	AccessKeyID []byte
	AccessKey   []byte
}

// GetAndValidateZonalBucket read bucket and throw error if required fields are missing.
func GetAndValidateZonalBucket(ctx context.Context, orgClient client.Client, bucketObjectKey client.ObjectKey) (*objectv1.Bucket, error) {
	bucketObject := objectv1.Bucket{}
	if err := orgClient.Get(ctx, bucketObjectKey, &bucketObject); err != nil {
		return nil, fmt.Errorf("failed to get zonal bucket object %v: %w", bucketObjectKey, err)
	}

	err := validateBucketStatus(
		bucketObject.Status.Conditions,
		bucketObject.Status.Endpoint,
		bucketObject.Status.FullyQualifiedName,
		bucketObject.Status.Region,
	)
	if err != nil {
		return nil, err
	}
	return &bucketObject, nil
}

// GetAndValidateDualZoneBucket read dual zone bucket and throw error if required fields are missing.
func GetAndValidateDualZoneBucket(ctx context.Context, orgClient client.Client, bucketObjectKey client.ObjectKey) (*globalv1.Bucket, error) {
	bucketObject := globalv1.Bucket{}
	if err := orgClient.Get(ctx, bucketObjectKey, &bucketObject); err != nil {
		return nil, fmt.Errorf("failed to get dual zone bucket object %v: %w", bucketObjectKey, err)
	}

	err := validateBucketStatus(
		bucketObject.Status.Conditions,
		bucketObject.Status.GlobalEndpoint,
		bucketObject.Status.FullyQualifiedName,
		bucketObject.Status.Region,
	)
	if err != nil {
		return nil, err
	}
	return &bucketObject, nil
}

// validateBucketStatus contains the common validation logic for any bucket type.
// It checks for readiness and the presence of essential status fields.
func validateBucketStatus(conditions []metav1.Condition, endpoint string, fqn string, region string) error {
	if !meta.IsStatusConditionTrue(conditions, objectv1.BucketReady) {
		return fmt.Errorf("bucket object is not ready")
	}
	if endpoint == "" {
		return fmt.Errorf("bucket Endpoint is empty")
	}
	if fqn == "" {
		return fmt.Errorf("bucket fully qualified name is empty")
	}
	if region == "" {
		return fmt.Errorf("bucket region is empty")
	}
	return nil
}

func formatSecretNames(secrets []*corev1.Secret) string {
	names := make([]string, len(secrets))
	for i, s := range secrets {
		if sc := s.Labels[objectv1.StorageClassLabel]; sc != "" {
			names[i] = fmt.Sprintf("%s(storage-class=%s)", s.Name, sc)
		} else {
			names[i] = s.Name
		}
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

func extractAndValidateAccessKeys(secret *corev1.Secret) (*AccessKeys, error) {
	if secret.Type != "" && secret.Type != corev1.SecretTypeOpaque {
		return nil, fmt.Errorf("access key secret %q has unexpected type %q (expected %q)", secret.Name, secret.Type, corev1.SecretTypeOpaque)
	}
	accessKeyID, ok := secret.Data[accessKeyIDKey]
	if !ok {
		return nil, fmt.Errorf("failed to get data from (secret/key)=(%q/%q)", secret.Name, accessKeyIDKey)
	}
	if len(accessKeyID) == 0 {
		return nil, fmt.Errorf("failed to get data from (secret/key)=(%q/%q): value is empty", secret.Name, accessKeyIDKey)
	}
	accessKey, ok := secret.Data[accessKeyKey]
	if !ok {
		return nil, fmt.Errorf("failed to get data from (secret/key)=(%q/%q)", secret.Name, accessKeyKey)
	}
	if len(accessKey) == 0 {
		return nil, fmt.Errorf("failed to get data from (secret/key)=(%q/%q): value is empty", secret.Name, accessKeyKey)
	}
	return &AccessKeys{
		AccessKeyID: bytes.Clone(accessKeyID),
		AccessKey:   bytes.Clone(accessKey),
	}, nil
}

// getAccessKeysFromProjectNamespace retrieves object storage access key pairs from the project namespace.
// It fails closed if more than one matching secret is found so that an attacker-created secret
// cannot shadow the legitimate key by sorting ahead in list order.
func getAccessKeysFromProjectNamespace(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount) (*AccessKeys, error) {
	secretList := &corev1.SecretList{}
	selector := client.MatchingLabels{
		objectv1.SubjectTypeLabel: rbacv1.ServiceAccountKind,
	}
	if err := orgClient.List(ctx, secretList, client.InNamespace(serviceAccount.Project), selector); err != nil {
		return nil, fmt.Errorf("failed to list secrets in namespace %q: %w", serviceAccount.Project, err)
	}

	serviceAccountName := serviceAccount.Name
	var matches []*corev1.Secret

	for i := range secretList.Items {
		secret := &secretList.Items[i]
		if !strings.HasPrefix(secret.Name, objectv1.AccessKeySecretNamePrefix) {
			continue
		}

		annotation, ok := secret.Annotations[objectv1.SubjectAnnotation]
		if !ok {
			continue
		}

		// Project namespace uses short service account name format.
		if annotation != serviceAccountName {
			continue
		}

		matches = append(matches, secret)
	}

	if len(matches) == 0 {
		return nil, nil
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf("multiple matching access key secrets (%s) found for service account %q in project namespace %q", formatSecretNames(matches), serviceAccount.Name, serviceAccount.Project)
	}

	matched := matches[0]
	keys, err := extractAndValidateAccessKeys(matched)
	if err != nil {
		return nil, err
	}
	if len(matched.OwnerReferences) == 0 {
		klog.Warningf("Access key secret %q in project namespace %q for service account %q has no ownerReferences", matched.Name, serviceAccount.Project, serviceAccount.Name)
	}

	klog.Infof("Successfully matched secret %q and retrieved access keys from project namespace %q for service account %q", matched.Name, serviceAccount.Project, serviceAccount.Name)
	return keys, nil
}

// getAccessibleSecretNamesFromAccessKeysNamespace retrieves a deduplicated list of secret names from the object-storage-access-keys namespace that are accessible by the service account.
// This function is designed for both zonal and global Kubernetes clusters if service account is created as kind: user. It uses SelfSubjectRulesReview to fetch the secret name.
func getAccessibleSecretNamesFromAccessKeysNamespace(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount) ([]string, error) {
	ssr := &authorizationv1.SelfSubjectRulesReview{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s-%s", serviceAccount.Project, serviceAccount.Name),
		},
		Spec: authorizationv1.SelfSubjectRulesReviewSpec{
			Namespace: ObjectStorageAccessKeyNamespace,
		},
	}

	if err := orgClient.Create(ctx, ssr); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("failed to perform self subject rules review: %w", err)
		}
	}

	seen := make(map[string]struct{})
	var accessibleSecretNames []string
	// Iterate through the resource rules from the SelfSubjectRulesReview (SSR) to determine
	// which specific Secret resources the service account has `get` access to.
	for _, rule := range ssr.Status.ResourceRules {
		isCoreAPIGroup := slices.Contains(rule.APIGroups, "") || slices.Contains(rule.APIGroups, "*")
		isSecretsResource := slices.Contains(rule.Resources, "secrets") || slices.Contains(rule.Resources, "*")
		canGet := slices.Contains(rule.Verbs, "get") || slices.Contains(rule.Verbs, "*")

		if isCoreAPIGroup && isSecretsResource && canGet {
			for _, name := range rule.ResourceNames {
				if _, exists := seen[name]; exists {
					continue
				}
				seen[name] = struct{}{}
				accessibleSecretNames = append(accessibleSecretNames, name)
			}
		}
	}
	return accessibleSecretNames, nil
}

// GetAccessKeyAndKeyID retrieves object storage access key pairs.
// It prefers the RBAC-anchored shared-namespace lookup (SelfSubjectRulesReview in
// object-storage-access-keys) so that forgeable metadata in the project namespace cannot
// preempt it, and falls back to the project namespace only when no matching accessible
// secret exists in the shared namespace.
func GetAccessKeyAndKeyID(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount, orgClusterURL string) (*AccessKeys, error) {
	keys, sharedNotFoundReason, err := getAccessKeysFromSharedNamespace(ctx, orgClient, serviceAccount)
	if err != nil {
		return nil, fmt.Errorf("failed to get access keys from shared namespace: %w", err)
	}
	if keys != nil {
		return keys, nil
	}

	klog.Infof("Access keys not found in shared namespace %q for service account %q on OrgCluster %q (%s). Falling back to project namespace %q", ObjectStorageAccessKeyNamespace, serviceAccount.Name, orgClusterURL, sharedNotFoundReason, serviceAccount.Project)
	keys, err = getAccessKeysFromProjectNamespace(ctx, orgClient, serviceAccount)
	if err != nil {
		return nil, fmt.Errorf("failed to get access keys from project namespace: %w", err)
	}
	if keys != nil {
		return keys, nil
	}

	return nil, fmt.Errorf("failed to find access keys for service account %q in project namespace %q or shared namespace %q: %s", serviceAccount.Name, serviceAccount.Project, ObjectStorageAccessKeyNamespace, sharedNotFoundReason)
}

// getAccessKeysFromSharedNamespace retrieves object storage access key pairs from the shared namespace.
// It returns (nil, reason, nil) when no matching accessible secret is found so callers can fall back
// to the project namespace, and returns a non-nil error on API failures, ambiguity, or malformed secrets.
func getAccessKeysFromSharedNamespace(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount) (*AccessKeys, string, error) {
	accessibleSecretNames, err := getAccessibleSecretNamesFromAccessKeysNamespace(ctx, orgClient, serviceAccount)
	if err != nil {
		if apierrors.IsForbidden(err) || apierrors.IsNotFound(err) {
			klog.Warningf("SelfSubjectRulesReview unavailable in namespace %q for service account %q: %v", ObjectStorageAccessKeyNamespace, serviceAccount.Name, err)
			return nil, fmt.Sprintf("unable to review secret permissions in namespace %q: %v", ObjectStorageAccessKeyNamespace, err), nil //nolint:nilerr // fall back to project namespace when SSR is forbidden or unavailable
		}
		return nil, "", fmt.Errorf("failed to perform self subject rules review: %w", err)
	}

	if len(accessibleSecretNames) == 0 {
		return nil, fmt.Sprintf("service account %q has no 'get' permissions on any secrets in namespace %q", serviceAccount.Name, ObjectStorageAccessKeyNamespace), nil
	}

	expectedServiceAccount := fmt.Sprintf("system:serviceaccount:%s:%s", serviceAccount.Project, serviceAccount.Name)
	var matches []*corev1.Secret
	for _, secretName := range accessibleSecretNames {
		if !strings.HasPrefix(secretName, objectv1.AccessKeySecretNamePrefix) {
			continue
		}

		objectStorageKey := &corev1.Secret{}
		secretObject := client.ObjectKey{Namespace: ObjectStorageAccessKeyNamespace, Name: secretName}
		if err := orgClient.Get(ctx, secretObject, objectStorageKey); err != nil {
			return nil, "", fmt.Errorf("failed to get secret object %v: %w", secretObject, err)
		}

		labelValue, ok := objectStorageKey.Labels[objectv1.SubjectTypeLabel]
		if !ok || labelValue != rbacv1.UserKind {
			continue
		}

		svcAccount, ok := objectStorageKey.Annotations[objectv1.SubjectAnnotation]
		if !ok || svcAccount != expectedServiceAccount {
			continue
		}

		matches = append(matches, objectStorageKey)
	}

	if len(matches) == 0 {
		return nil, fmt.Sprintf("failed to find matching secret to read bucket access keys for service account %q in namespace %q", expectedServiceAccount, ObjectStorageAccessKeyNamespace), nil
	}
	if len(matches) > 1 {
		return nil, "", fmt.Errorf("multiple matching access key secrets (%s) found for service account %q in namespace %q", formatSecretNames(matches), expectedServiceAccount, ObjectStorageAccessKeyNamespace)
	}

	keys, err := extractAndValidateAccessKeys(matches[0])
	if err != nil {
		return nil, "", err
	}

	klog.Infof("Successfully matched secret %q and retrieved access keys for service account %q in namespace %q", matches[0].Name, expectedServiceAccount, ObjectStorageAccessKeyNamespace)
	return keys, "", nil
}

// IsDualZoneBucketFlow determines if the configuration corresponds to a dual-zone backup bucket flow.
// It also validates the OrgClusterURL based on whether the flow is zonal or dual-zone.
func IsDualZoneBucketFlow(decoder runtime.Decoder, bucketName string, gdchConfig *gdcclient.OrgClusterConfig, providerConfig *runtime.RawExtension) (bool, error) {
	var isDualZone bool // Default is false (zonal)

	if providerConfig != nil {
		// Decode the provider configuration to check for the dual-zone location.
		backupBucketConfig, err := validator.DecodeBackupBucketConfig(decoder, providerConfig)
		if err != nil {
			return false, fmt.Errorf("failed to decode BackupBucketConfig for backup bucket %s: %w", bucketName, err)
		}

		// The presence of a DualZoneBucketLocation confirms a dual-zone flow.
		if backupBucketConfig != nil && backupBucketConfig.DualZoneBucketLocation != "" {
			isDualZone = true
		}
	}

	// Perform the URL validation once, based on the final determined flow type.
	if err := validateOrgClusterURL(gdchConfig, bucketName, isDualZone); err != nil {
		return false, err
	}

	return isDualZone, nil
}

// validateOrgClusterURL validates gdchConfig.OrgClusterURL using a parsed HTTPS URL
// and verifies that its leftmost DNS host label matches the required endpoint prefix.
func validateOrgClusterURL(gdchConfig *gdcclient.OrgClusterConfig, bucketName string, isDualZone bool) error {
	expectedPrefix := zonalEndpointPrefix
	bucketType := "zonal"
	if isDualZone {
		expectedPrefix = globalEndpointPrefix
		bucketType = "dual-zone"
	}

	if gdchConfig == nil {
		return fmt.Errorf("invalid gdch-config for %s bucket %s: gdch-config is nil", bucketType, bucketName)
	}

	parsedURL, err := url.Parse(gdchConfig.OrgClusterURL)
	if err != nil || !strings.EqualFold(parsedURL.Scheme, "https") || parsedURL.User != nil {
		return fmt.Errorf("invalid gdch-config for %s bucket %s: orgClusterURL=%s must be a valid https URL and use '%s'", bucketType, bucketName, gdchConfig.OrgClusterURL, expectedPrefix)
	}

	host := strings.ToLower(parsedURL.Hostname())
	if host == "" || !matchesEndpointHostLabel(host, expectedPrefix) {
		return fmt.Errorf("invalid gdch-config for %s bucket %s: orgClusterURL=%s must use '%s'", bucketType, bucketName, gdchConfig.OrgClusterURL, expectedPrefix)
	}
	return nil
}

// matchesEndpointHostLabel reports whether host starts with expectedLabel as an exact DNS label.
func matchesEndpointHostLabel(host, expectedLabel string) bool {
	if strings.Contains(host, "..") {
		return false
	}
	firstLabel, rest, hasDot := strings.Cut(host, ".")
	if firstLabel != expectedLabel {
		return false
	}
	return !hasDot || strings.TrimSuffix(rest, ".") != ""
}

// HasNativeExpiredObjectDeleteMarker returns true when the bucket's LifecyclePolicy is enabled
// and contains at least one bucket-wide Enabled rule with ExpiredObjectDeleteMarker set to true.
func HasNativeExpiredObjectDeleteMarker(lifecyclePolicy *objectv1.LifecyclePolicy) bool {
	if lifecyclePolicy == nil || !lifecyclePolicy.Enable {
		return false
	}
	for _, rule := range lifecyclePolicy.LifecycleRules {
		if rule == nil {
			continue
		}
		if rule.Status == nil || *rule.Status != objectv1.Enabled {
			continue
		}
		if rule.Filter != nil && ((rule.Filter.PrefixFilter != nil && *rule.Filter.PrefixFilter != "") || len(rule.Filter.TagFilters) > 0) {
			continue
		}
		if rule.ExpiredObjectDeleteMarker != nil && *rule.ExpiredObjectDeleteMarker {
			return true
		}
	}
	return false
}

// NeedsExpiredDeleteMarkerSweep returns true when object locking or lifecycle cleanup is enabled on
// a versioned BackupBucket, but the target GDC cluster's Bucket resource does not have native
// ExpiredObjectDeleteMarker enabled (e.g., on GDC 1.16.2 prior to HF#5).
func NeedsExpiredDeleteMarkerSweep(lockingPolicy *objectv1.LockingPolicy, lifecyclePolicy *objectv1.LifecyclePolicy) bool {
	hasLocking := lockingPolicy != nil && lockingPolicy.DefaultObjectRetentionDays != nil && *lockingPolicy.DefaultObjectRetentionDays > 0
	hasLifecycle := lifecyclePolicy != nil && lifecyclePolicy.Enable
	if !hasLocking && !hasLifecycle {
		return false
	}
	return !HasNativeExpiredObjectDeleteMarker(lifecyclePolicy)
}
