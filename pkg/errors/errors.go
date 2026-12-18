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

// Package errors implements functions to manipulate errors.
package errors

import (
	stderrors "errors"
	"regexp"

	"github.com/gardener/gardener/extensions/pkg/util"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	"github.com/gardener/gardener/pkg/controllerutils/reconciler"
)

var (
	// TODO(b/334957997): find out the GDCH specific error code and validate the error conversion
	unauthenticatedRegexp = regexp.MustCompile(`(?i)(Authentication failed|invalid character|invalid_client|cannot fetch token|InvalidSecretAccessKey)`)
	// The last alternative matches the Kubernetes RBAC denial message
	// (`User %q cannot %s resource %q ...`) emitted by the GDC KRM API servers. It is anchored on the
	// quoted user, verb, and resource so that it cannot match across two unrelated errors that
	// taskrunner joins onto one line.
	unauthorizedRegexp                  = regexp.MustCompile(`(?i)(Unauthorized|SignatureDoesNotMatch|invalid_grant|Authorization Profile was not found|no active subscriptions|not authorized|AccessDenied|Error 403|SERVICE_ACCOUNT_ACCESS_DENIED|is forbidden: User "[^"]*" cannot [^\s"]+ resource "[^"]*")`)
	quotaExceededRegexp                 = regexp.MustCompile(`(?i)((?:^|[^t]|(?:[^s]|^)t|(?:[^e]|^)st|(?:[^u]|^)est|(?:[^q]|^)uest|(?:[^e]|^)quest|(?:[^r]|^)equest)LimitExceeded|Quotas|Quota.*exceeded|exceeded quota|Quota has been met|QUOTA_EXCEEDED|ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS)`)
	rateLimitsExceededRegexp            = regexp.MustCompile(`(?i)(RequestLimitExceeded|Throttling|Too many requests)`)
	dependenciesRegexp                  = regexp.MustCompile(`(?i)(PendingVerification|Access Not Configured|accessNotConfigured|DependencyViolation|OptInRequired|Conflict|inactive billing state|is already being used|timeout while waiting for state to become|InvalidCidrBlock|already busy for|internalerror|internal server error|A resource with the ID)`)
	retryableDependenciesRegexp         = regexp.MustCompile(`(?i)(RetryableError)`)
	resourcesDepletedRegexp             = regexp.MustCompile(`(?i)(not available in the current hardware cluster|out of stock)`)
	configurationProblemRegexp          = regexp.MustCompile(`(?i)(not supported in your requested Availability Zone|notFound|Invalid value|violates constraint|no attached internet gateway found|invalid VPC attributes|unrecognized feature gate|runtime-config invalid key|strict decoder error|not allowed to configure an unsupported|error during apply of object .* is invalid:|duplicate zones|overlapping zones)`)
	retryableConfigurationProblemRegexp = regexp.MustCompile(`(?i)(is misconfigured and requires zero voluntary evictions|SDK.CanNotResolveEndpoint|The requested configuration is currently not supported)`)

	// knownCodes maps Gardener error codes to respective regex.
	knownCodes = map[gardencorev1beta1.ErrorCode]func(string) bool{
		gardencorev1beta1.ErrorInfraUnauthenticated:          unauthenticatedRegexp.MatchString,
		gardencorev1beta1.ErrorInfraUnauthorized:             unauthorizedRegexp.MatchString,
		gardencorev1beta1.ErrorInfraQuotaExceeded:            quotaExceededRegexp.MatchString,
		gardencorev1beta1.ErrorInfraRateLimitsExceeded:       rateLimitsExceededRegexp.MatchString,
		gardencorev1beta1.ErrorInfraDependencies:             dependenciesRegexp.MatchString,
		gardencorev1beta1.ErrorRetryableInfraDependencies:    retryableDependenciesRegexp.MatchString,
		gardencorev1beta1.ErrorInfraResourcesDepleted:        resourcesDepletedRegexp.MatchString,
		gardencorev1beta1.ErrorConfigurationProblem:          configurationProblemRegexp.MatchString,
		gardencorev1beta1.ErrorRetryableConfigurationProblem: retryableConfigurationProblemRegexp.MatchString,
	}
)

// unclassifiedError marks an error that DetermineError must return unchanged.
type unclassifiedError struct {
	err error
}

func (e *unclassifiedError) Error() string { return e.err.Error() }
func (e *unclassifiedError) Unwrap() error { return e.err }

// Unclassified wraps err so that DetermineError returns it without attaching Gardener error
// codes. Use it for errors from operator-managed credentials that run inside DetermineError
// (for example, the extension's own Seed API client for status or annotation patches): the Seed
// API server emits the same `is forbidden: User ... cannot ...` message as the GDC API servers,
// and classifying a missing permission of an operator-managed service account as a
// user-resolvable ERR_INFRA_UNAUTHORIZED would hide an operator problem.
func Unclassified(err error) error {
	if err == nil {
		return nil
	}
	return &unclassifiedError{err: err}
}

// DetermineError classifies provider errors into Gardener ErrorCodes while preserving
// *reconciler.RequeueAfterError as the outer error type so Gardener's ReconcileErr
// requeues after RequeueAfter instead of falling back to controller-runtime exponential backoff.
// Call this only for requests made with Shoot-owner-managed credentials (such as Infrastructure
// and Bastion); controllers using operator-managed Seed credentials (such as BackupBucket and
// BackupEntry) should not classify errors as user-resolvable.
// Errors wrapped with Unclassified (at any depth, including the cause of a
// *reconciler.RequeueAfterError) are returned unchanged.
func DetermineError(err error) error {
	if err == nil {
		return nil
	}
	if isUnclassified(err) {
		return err
	}
	if direct, ok := err.(*reconciler.RequeueAfterError); ok {
		return &reconciler.RequeueAfterError{
			Cause:        util.DetermineError(direct.Cause, knownCodes),
			RequeueAfter: direct.RequeueAfter,
		}
	}
	var requeueAfter *reconciler.RequeueAfterError
	if stderrors.As(err, &requeueAfter) {
		return &reconciler.RequeueAfterError{
			Cause:        util.DetermineError(err, knownCodes),
			RequeueAfter: requeueAfter.RequeueAfter,
		}
	}
	return util.DetermineError(err, knownCodes)
}

// isUnclassified reports whether err wraps an Unclassified error. *reconciler.RequeueAfterError
// does not implement Unwrap, so its Cause is inspected explicitly.
func isUnclassified(err error) bool {
	var unclassified *unclassifiedError
	if stderrors.As(err, &unclassified) {
		return true
	}
	var requeueAfter *reconciler.RequeueAfterError
	if stderrors.As(err, &requeueAfter) && requeueAfter.Cause != nil {
		return isUnclassified(requeueAfter.Cause)
	}
	return false
}
