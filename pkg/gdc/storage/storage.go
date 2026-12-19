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
	"errors"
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

	// systemAccessKeyClass is the class of the access keys that GDC issues for its system storage class
	// (name token "sysstd"). It is not a bucket storage class, so such a key is never selected for any
	// bucket storage class.
	systemAccessKeyClass objectv1.ObjectStorageClass = "sysstd"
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

// ErrBucketNotReady indicates that a GDC Bucket resource exists and was read successfully,
// but has not yet reached a ready state with populated status fields.
var ErrBucketNotReady = errors.New("bucket object is not ready")

// validateBucketStatus contains the common validation logic for any bucket type.
// It checks for readiness and the presence of essential status fields.
func validateBucketStatus(conditions []metav1.Condition, endpoint string, fqn string, region string) error {
	if !meta.IsStatusConditionTrue(conditions, objectv1.BucketReady) {
		return ErrBucketNotReady
	}
	if endpoint == "" {
		return fmt.Errorf("%w: bucket Endpoint is empty", ErrBucketNotReady)
	}
	if fqn == "" {
		return fmt.Errorf("%w: bucket fully qualified name is empty", ErrBucketNotReady)
	}
	if region == "" {
		return fmt.Errorf("%w: bucket region is empty", ErrBucketNotReady)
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

// accessKeyStorageClass returns the class an access key secret was issued for, or "" if it is unknown.
// If the secret name has the GDC form object-storage-key-<token>-... with a known class token, the token
// decides: "std" is Standard, "nl" is Nearline and "sysstd" is the GDC system class, whose keys carry the
// same storage-class label as Standard keys. Any other name falls back to the storage-class label
// ("std" or "standard", "nl" or "nearline").
func accessKeyStorageClass(secret *corev1.Secret) objectv1.ObjectStorageClass {
	if rest, ok := strings.CutPrefix(secret.Name, objectv1.AccessKeySecretNamePrefix); ok {
		if token, _, ok := strings.Cut(rest, "-"); ok {
			switch token {
			case "std":
				return objectv1.Standard
			case "nl":
				return objectv1.Nearline
			case "sysstd":
				return systemAccessKeyClass
			}
		}
	}
	switch strings.ToLower(secret.Labels[objectv1.StorageClassLabel]) {
	case "std", "standard":
		return objectv1.Standard
	case "nl", "nearline":
		return objectv1.Nearline
	}
	return ""
}

// selectAccessKeySecret returns the one secret among matches that can be the access key for storageClass
// (Standard if empty). A secret can be that key if it was issued for storageClass or if its class is
// unknown; a secret of another known class is never selected, even if it is the only match. It never
// chooses between secrets by list order or by name: zero or more than one candidate secret is an error.
func selectAccessKeySecret(matches []*corev1.Secret, storageClass objectv1.ObjectStorageClass, namespace string) (*corev1.Secret, error) {
	if storageClass == "" {
		storageClass = objectv1.Standard
	}
	var candidates []*corev1.Secret
	for _, s := range matches {
		if class := accessKeyStorageClass(s); class == storageClass || class == "" {
			candidates = append(candidates, s)
		}
	}
	switch len(candidates) {
	case 0:
		return nil, fmt.Errorf("none of the access key secrets (%s) in namespace %q was issued for storage class %q", formatSecretNames(matches), namespace, storageClass)
	case 1:
		return candidates[0], nil
	default:
		return nil, fmt.Errorf("multiple access key secrets (%s) in namespace %q can be the key for storage class %q, refusing to choose one", formatSecretNames(candidates), namespace, storageClass)
	}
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
// A secret matches by name prefix, subject-type label and subject annotation, all of which anyone who
// may create secrets in that namespace can set. It returns (nil, nil) if no secret matches and an error
// if selectAccessKeySecret rejects the matching secrets (storage class mismatch or ambiguity) or the
// selected secret is malformed.
func getAccessKeysFromProjectNamespace(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount, storageClass objectv1.ObjectStorageClass) (*AccessKeys, error) {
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

	matched, err := selectAccessKeySecret(matches, storageClass, serviceAccount.Project)
	if err != nil {
		return nil, err
	}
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

// GetAccessKeyAndKeyID retrieves object storage access key pairs for the bucket's storage class
// (empty if the caller does not know it, which is read as Standard).
//
// The shared namespace object-storage-access-keys is looked up first, because the secrets considered
// there are the ones RBAC lets the service account get (service account created as kind: User). The
// project namespace (service account created as kind: ServiceAccount), where a secret is matched by
// metadata alone, is used only if no key for the service account can be found in the shared namespace
// (see getAccessKeysFromSharedNamespace). Any other outcome in the shared namespace (an API error,
// matching keys whose storage class does not match or that are ambiguous, a malformed key) is returned
// and does not fall through to the project namespace.
func GetAccessKeyAndKeyID(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount, orgClusterURL string, storageClass objectv1.ObjectStorageClass) (*AccessKeys, error) {
	keys, notFoundReason, err := getAccessKeysFromSharedNamespace(ctx, orgClient, serviceAccount, storageClass)
	if err != nil {
		return nil, fmt.Errorf("failed to get access keys from shared namespace: %w", err)
	}
	if keys != nil {
		return keys, nil
	}

	klog.Infof("Access keys not found in shared namespace %q for service account %q on OrgCluster %q (%s). Falling back to project namespace %q", ObjectStorageAccessKeyNamespace, serviceAccount.Name, orgClusterURL, notFoundReason, serviceAccount.Project)
	keys, err = getAccessKeysFromProjectNamespace(ctx, orgClient, serviceAccount, storageClass)
	if err != nil {
		return nil, fmt.Errorf("failed to get access keys from project namespace: %w", err)
	}
	if keys != nil {
		return keys, nil
	}

	return nil, fmt.Errorf("failed to find access keys for service account %q: %s, and no access key secret matches in project namespace %q", serviceAccount.Name, notFoundReason, serviceAccount.Project)
}

// getAccessKeysFromSharedNamespace retrieves object storage access key pairs from the shared namespace.
// It returns (nil, reason, nil) if no key for the service account can be found there, so that the caller
// can fall back to the project namespace: SelfSubjectRulesReview is not served or its creation is
// forbidden, the service account may get no secret there, or none of the secrets it may get matches it.
// It returns an error on any other API failure (including a forbidden Get of a secret the review names),
// if selectAccessKeySecret rejects the matching secrets (storage class mismatch or ambiguity), or if the
// selected secret is malformed.
func getAccessKeysFromSharedNamespace(ctx context.Context, orgClient client.Client, serviceAccount *auth.ServiceAccount, storageClass objectv1.ObjectStorageClass) (*AccessKeys, string, error) {
	accessibleSecretNames, err := getAccessibleSecretNamesFromAccessKeysNamespace(ctx, orgClient, serviceAccount)
	if err != nil {
		// None of these can be caused by creating secrets, and before the shared namespace was looked up
		// first, service accounts with a key in the project namespace never made this call.
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || apierrors.IsForbidden(err) {
			return nil, fmt.Sprintf("namespace %q could not be checked: %v", ObjectStorageAccessKeyNamespace, err), nil
		}
		return nil, "", err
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
			if apierrors.IsNotFound(err) {
				// RBAC may still name a key that has been deleted.
				klog.Infof("Skipping access key secret %v: it no longer exists", secretObject)
				continue
			}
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
		return nil, fmt.Sprintf("no access key secret for service account %q is among the secrets it may get in namespace %q", expectedServiceAccount, ObjectStorageAccessKeyNamespace), nil
	}

	matched, err := selectAccessKeySecret(matches, storageClass, ObjectStorageAccessKeyNamespace)
	if err != nil {
		return nil, "", err
	}
	keys, err := extractAndValidateAccessKeys(matched)
	if err != nil {
		return nil, "", err
	}

	klog.Infof("Successfully matched secret %q and retrieved access keys for service account %q in namespace %q", matched.Name, expectedServiceAccount, ObjectStorageAccessKeyNamespace)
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

// validateOrgClusterURL validates gdchConfig.OrgClusterURL using a parsed HTTPS URL (a value without
// scheme is read as https) and verifies that its leftmost DNS host label matches the required endpoint prefix.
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

	rawURL := gdchConfig.OrgClusterURL
	if !strings.Contains(rawURL, "://") {
		// As client-go does, read a host or host:port without scheme as https.
		rawURL = "https://" + rawURL
	}
	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid gdch-config for %s bucket %s: orgClusterURL must be a valid https URL and use '%s'", bucketType, bucketName, expectedPrefix)
	}
	// Errors show scheme and host only, so credentials embedded in the URL are never printed.
	printableURL := parsedURL.Scheme + "://" + parsedURL.Host
	if !strings.EqualFold(parsedURL.Scheme, "https") || parsedURL.User != nil {
		return fmt.Errorf("invalid gdch-config for %s bucket %s: orgClusterURL=%s must be a valid https URL without userinfo and use '%s'", bucketType, bucketName, printableURL, expectedPrefix)
	}

	host := strings.ToLower(parsedURL.Hostname())
	if host == "" || !matchesEndpointHostLabel(host, expectedPrefix) {
		return fmt.Errorf("invalid gdch-config for %s bucket %s: orgClusterURL=%s must use '%s'", bucketType, bucketName, printableURL, expectedPrefix)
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
