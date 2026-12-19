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
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	gardencorev1beta1const "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	globalnetworkingv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/global/networking/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	"github.com/gardener/gardener-extension-provider-gdc/integration/pkg/kubernetes"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc/v1alpha1"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/controller/dnsrecord"
)

const (
	testIP         = "192.0.2.1"
	testWildcardIP = "192.0.2.2"
	testLegacyIP   = "192.0.2.3"
	// testCustomTTL differs from dnsrecord.DNSDefaultTTL, so that a honoured spec.ttl is visible.
	testCustomTTL = 120
	// testUnreachableHost is below the reserved .invalid TLD (RFC 6761) and never resolves, so a
	// gdch-config that points to it cannot reach any API server.
	testUnreachableHost = "global-api.dnsrecord-presubmit.invalid"
)

// legacyRRSInvalidChars and legacyRRSName pin the ResourceRecordSet name written by releases that did
// not hash the name yet. They are deliberately not taken from the controller code.
var legacyRRSInvalidChars = regexp.MustCompile(`[^a-z0-9-.]+`)

func legacyRRSName(recordType, domainName string) string {
	objName := fmt.Sprintf("%s-%s", recordType, strings.TrimPrefix(domainName, "*."))
	return legacyRRSInvalidChars.ReplaceAllString(strings.ToLower(objName), "-")
}

type dnsrecordControllerFixture struct {
	*commonTestFixture
	secretName    string
	domainName    string
	dnsRecordName string
	timeout       time.Duration
	interval      time.Duration
	ip            string
	// ttl is set as spec.ttl of the DNSRecords created by this fixture. Nil keeps the default.
	ttl *int64
}

// withSecret returns a copy of the fixture whose DNSRecords live in the given namespace and use their own
// secret with the given gdch-config. The config is part of the secret from its creation.
func (f *dnsrecordControllerFixture) withSecret(namespace, secretName string, gdchConfig *gdcclient.OrgClusterConfig) *dnsrecordControllerFixture {
	common := *f.commonTestFixture
	common.namespace = namespace
	common.gdchConfig = gdchConfig

	copied := *f
	copied.commonTestFixture = &common
	copied.secretName = secretName
	return &copied
}

func setupDNSRecordFixture(t *testing.T, common *commonTestFixture) *dnsrecordControllerFixture {
	t.Helper()
	t.Log("Setting up DNSRecord fixture")
	secretName := "dnsrecord-secret-" + *commitHash
	domainName := fmt.Sprintf("api.presubmit-dns.%s.%s", *commitHash, *managedDNSZone)
	dnsRecordName := "dnsrecord-" + *commitHash
	// Same SLO as agtest
	timeout := 5 * time.Minute
	interval := 5 * time.Second

	f := &dnsrecordControllerFixture{
		commonTestFixture: common,
		secretName:        secretName,
		domainName:        domainName,
		dnsRecordName:     dnsRecordName,
		timeout:           timeout,
		interval:          interval,
		ip:                testIP,
	}

	// Create a dedicated, isolated vcluster client for this subtest
	f.vucClient = f.NewVClusterClient(t)
	return f
}

func (f *dnsrecordControllerFixture) test(t *testing.T) {
	t.Logf("Running dnsrecord-controller presubmit test for commit %q", *commitHash)
	setupCtx, setupCancel := context.WithTimeout(context.Background(), f.timeout)
	defer setupCancel()

	// Create DNSRecord Secret shared across subtests; cleaned up after subtests finish.
	f.createDNSRecordSecret(t, setupCtx)

	t.Run("BasicLifecycle", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()

		// Create DNSRecord and Wait for Ready
		f.createAndVerifyDNSRecord(ctx, t, f.dnsRecordName, f.domainName, f.ip)

		// Verify RRS Existence
		f.waitForRRSReady(ctx, t, f.domainName, f.ip)

		// Delete DNSRecord and Verify Cleanup
		f.deleteAndVerifyCleanup(ctx, t, f.dnsRecordName, f.domainName)
	})

	t.Run("WildcardAndApexIsolation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()

		apexDomain := fmt.Sprintf("test-%s.%s", *commitHash, *managedDNSZone)
		wildcardDomain := "*." + apexDomain
		apexRecordName := "dnsrecord-apex-" + *commitHash
		wildcardRecordName := "dnsrecord-wildcard-" + *commitHash

		apexRRSName := dnsrecord.GetDNSRecordSetName("A", apexDomain)
		wildcardRRSName := dnsrecord.GetDNSRecordSetName("A", wildcardDomain)
		if apexRRSName == wildcardRRSName {
			t.Fatalf("expected distinct ResourceRecordSet names for apex %q and wildcard %q, both mapped to %q", apexDomain, wildcardDomain, apexRRSName)
		}

		// Create apex DNSRecord first and capture its ResourceRecordSet UID.
		f.createAndVerifyDNSRecord(ctx, t, apexRecordName, apexDomain, testIP)
		apexRRS := f.waitForRRSReady(ctx, t, apexDomain, testIP)
		apexUID := apexRRS.UID

		// Create colliding wildcard DNSRecord for the same domain with a different IP.
		f.createAndVerifyDNSRecord(ctx, t, wildcardRecordName, wildcardDomain, testWildcardIP)
		wildcardRRS := f.waitForRRSReady(ctx, t, wildcardDomain, testWildcardIP)
		if strings.TrimSuffix(wildcardRRS.Spec.Name, ".") != wildcardDomain {
			t.Fatalf("wildcard ResourceRecordSet spec.name = %q, want %q", wildcardRRS.Spec.Name, wildcardDomain)
		}

		// Verify the apex ResourceRecordSet was not clobbered by the wildcard creation.
		apexAfterWildcardCreate := &globalnetworkingv1.ResourceRecordSet{}
		if err := f.globalClient.Get(ctx, client.ObjectKey{Name: apexRRSName, Namespace: *project}, apexAfterWildcardCreate); err != nil {
			t.Fatalf("failed to fetch apex ResourceRecordSet %s after wildcard creation: %v", apexRRSName, err)
		}
		if apexAfterWildcardCreate.UID != apexUID {
			t.Fatalf("apex ResourceRecordSet UID changed from %s to %s after wildcard creation", apexUID, apexAfterWildcardCreate.UID)
		}
		if strings.TrimSuffix(apexAfterWildcardCreate.Spec.Name, ".") != apexDomain {
			t.Fatalf("apex ResourceRecordSet spec.name = %q, want %q", apexAfterWildcardCreate.Spec.Name, apexDomain)
		}
		if len(apexAfterWildcardCreate.Spec.RRData) != 1 || apexAfterWildcardCreate.Spec.RRData[0] != testIP {
			t.Fatalf("apex ResourceRecordSet rrData = %v, want [%s]", apexAfterWildcardCreate.Spec.RRData, testIP)
		}

		// Delete wildcard DNSRecord and verify only the wildcard ResourceRecordSet is removed.
		f.deleteAndVerifyCleanup(ctx, t, wildcardRecordName, wildcardDomain)

		apexAfterWildcardDelete := &globalnetworkingv1.ResourceRecordSet{}
		if err := f.globalClient.Get(ctx, client.ObjectKey{Name: apexRRSName, Namespace: *project}, apexAfterWildcardDelete); err != nil {
			t.Fatalf("apex ResourceRecordSet %s was unexpectedly affected by wildcard deletion: %v", apexRRSName, err)
		}
		if apexAfterWildcardDelete.DeletionTimestamp != nil {
			t.Fatalf("apex ResourceRecordSet %s is terminating after wildcard deletion", apexRRSName)
		}
		if apexAfterWildcardDelete.UID != apexUID {
			t.Fatalf("apex ResourceRecordSet UID changed from %s to %s after wildcard deletion", apexUID, apexAfterWildcardDelete.UID)
		}
		if len(apexAfterWildcardDelete.Spec.RRData) != 1 || apexAfterWildcardDelete.Spec.RRData[0] != testIP {
			t.Fatalf("apex ResourceRecordSet rrData = %v after wildcard deletion, want [%s]", apexAfterWildcardDelete.Spec.RRData, testIP)
		}

		// Clean up the apex DNSRecord and verify its ResourceRecordSet is deleted.
		f.deleteAndVerifyCleanup(ctx, t, apexRecordName, apexDomain)
	})

	// The subtests below need more records. They are skipped once a DNSRecord subtest has failed, so that a
	// broken controller or an unavailable GDC API does not add their timeouts to the run.
	skipAfterFailure := func(subtest *testing.T) {
		subtest.Helper()
		if t.Failed() {
			subtest.Skip("skipping: a previous DNSRecord subtest failed")
		}
	}

	t.Run("LegacyRecordSetAdoption", func(t *testing.T) {
		skipAfterFailure(t)
		ctx, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()

		suffix := *commitHash + "-" + rand.String(5)
		apexDomain := fmt.Sprintf("legacy-%s.%s", suffix, *managedDNSZone)
		wildcardDomain := "*." + apexDomain
		apexRecordName := "dnsrecord-legacy-apex-" + suffix
		wildcardRecordName := "dnsrecord-legacy-wildcard-" + suffix

		// Before names were hashed, the apex and the wildcard record shared this name.
		legacyName := legacyRRSName("A", apexDomain)
		hashedApexName := dnsrecord.GetDNSRecordSetName("A", apexDomain)
		if legacyName == hashedApexName || legacyName != legacyRRSName("A", wildcardDomain) {
			t.Fatalf("unexpected ResourceRecordSet names: legacy %q, hashed apex %q", legacyName, hashedApexName)
		}

		// DNSRecords of this subtest set spec.ttl.
		ttlFixture := *f
		ttlFixture.ttl = ptr.To(int64(testCustomTTL))

		// Simulate an apex record written by a previous release.
		legacyUID := f.createLegacyRRS(ctx, t, apexDomain, testLegacyIP)
		f.waitForRRSReadyByName(ctx, t, legacyName, testLegacyIP)

		// The apex DNSRecord takes over the existing ResourceRecordSet instead of creating a second one.
		ttlFixture.createAndVerifyDNSRecord(ctx, t, apexRecordName, apexDomain, testIP)
		duplicateRRS := &globalnetworkingv1.ResourceRecordSet{}
		if err := f.globalClient.Get(ctx, client.ObjectKey{Name: hashedApexName, Namespace: *project}, duplicateRRS); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no ResourceRecordSet %s next to the legacy %s, got error: %v", hashedApexName, legacyName, err)
		}
		adoptedRRS := f.waitForRRSReadyByName(ctx, t, legacyName, testIP)
		if adoptedRRS.UID != legacyUID {
			t.Fatalf("legacy ResourceRecordSet %s was recreated: UID changed from %s to %s", legacyName, legacyUID, adoptedRRS.UID)
		}
		if got := ptr.Deref(adoptedRRS.Spec.TTLSeconds, 0); got != testCustomTTL {
			t.Fatalf("adopted ResourceRecordSet %s ttlSeconds = %d, want %d", legacyName, got, testCustomTTL)
		}

		// The wildcard DNSRecord must neither adopt nor overwrite the apex record that holds the legacy name.
		ttlFixture.createAndVerifyDNSRecord(ctx, t, wildcardRecordName, wildcardDomain, testWildcardIP)
		wildcardRRS := f.waitForRRSReady(ctx, t, wildcardDomain, testWildcardIP)
		if got := ptr.Deref(wildcardRRS.Spec.TTLSeconds, 0); got != testCustomTTL {
			t.Fatalf("wildcard ResourceRecordSet %s ttlSeconds = %d, want %d", wildcardRRS.Name, got, testCustomTTL)
		}
		f.verifyRRSUntouched(ctx, t, legacyName, legacyUID, apexDomain, testIP)

		// Deleting the wildcard DNSRecord must keep the apex record that holds the legacy name.
		f.deleteAndVerifyCleanup(ctx, t, wildcardRecordName, wildcardDomain)
		f.verifyRRSUntouched(ctx, t, legacyName, legacyUID, apexDomain, testIP)

		// Deleting the apex DNSRecord removes the adopted ResourceRecordSet.
		f.deleteAndVerifyCleanup(ctx, t, apexRecordName, apexDomain)
		f.waitForRRSDeletedByName(ctx, t, legacyName)
	})

	t.Run("ShootEndpointFromCloudProfile", func(t *testing.T) {
		skipAfterFailure(t)
		ctx, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()

		suffix := *commitHash + "-" + rand.String(5)
		shootNamespace := f.namespace + "-dns-shoot"
		domainName := fmt.Sprintf("shoot-%s.%s", suffix, *managedDNSZone)
		dnsRecordName := "dnsrecord-shoot-" + suffix

		// The Cluster of the shoot namespace carries the real endpoint and CA in its CloudProfile.
		f.createShootNamespaceAndCluster(ctx, t, shootNamespace)

		// The DNS secret of the shoot points to a host that cannot be reached. Reconcile and delete can
		// therefore only succeed if the CloudProfile endpoint is used instead of the one from the secret.
		shoot := f.withSecret(shootNamespace, f.secretName, &gdcclient.OrgClusterConfig{
			OrgClusterURL: "https://" + testUnreachableHost,
			CAData:        f.gdchConfig.CAData,
		})
		shoot.createDNSRecordSecret(t, ctx)

		shoot.createAndVerifyDNSRecord(ctx, t, dnsRecordName, domainName, testIP)
		f.waitForRRSReady(ctx, t, domainName, testIP)
		shoot.deleteAndVerifyCleanup(ctx, t, dnsRecordName, domainName)
	})

	t.Run("RejectsInvalidGDCHConfig", func(t *testing.T) {
		skipAfterFailure(t)
		for _, tc := range []struct {
			name       string
			id         string
			gdchConfig *gdcclient.OrgClusterConfig
			wantErr    string
		}{
			{
				name: "NonHTTPSEndpoint",
				id:   "http",
				gdchConfig: &gdcclient.OrgClusterConfig{
					OrgClusterURL: "http://" + testUnreachableHost,
					CAData:        f.gdchConfig.CAData,
				},
				wantErr: "must use https scheme",
			},
			{
				name: "NonPEMCAData",
				id:   "ca",
				gdchConfig: &gdcclient.OrgClusterConfig{
					OrgClusterURL: "https://" + testUnreachableHost,
					CAData:        base64.StdEncoding.EncodeToString([]byte("not a PEM certificate")),
				},
				wantErr: "valid PEM certificate",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), f.timeout)
				defer cancel()

				suffix := fmt.Sprintf("%s-%s-%s", tc.id, *commitHash, rand.String(5))
				domainName := fmt.Sprintf("rejected-%s.%s", suffix, *managedDNSZone)

				// The secret holds the invalid gdch-config from the start and is used by this DNSRecord only.
				rejected := f.withSecret(f.namespace, "dnsrecord-secret-"+suffix, tc.gdchConfig)
				rejected.createDNSRecordSecret(t, ctx)

				dnsRecordObj := rejected.createDNSRecord(ctx, t, "dnsrecord-rejected-"+suffix, domainName, testIP)
				t.Cleanup(func() { rejected.releaseRejectedDNSRecord(t, dnsRecordObj, f.gdchConfig) })

				rejected.waitForDNSRecordError(ctx, t, dnsRecordObj, tc.wantErr)
			})
		}
	})
}

// createShootNamespaceAndCluster creates a namespace that the DNSRecord controller treats as a shoot namespace,
// and its Cluster whose CloudProfile sets the endpoint and CA of the global API of the fixture.
func (f *dnsrecordControllerFixture) createShootNamespaceAndCluster(ctx context.Context, t *testing.T, namespace string) {
	t.Helper()

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   namespace,
			Labels: map[string]string{gardencorev1beta1const.GardenRole: gardencorev1beta1const.GardenRoleShoot},
		},
	}
	t.Logf("Creating shoot namespace: %s", namespace)
	if err := f.vucClient.Create(ctx, ns); err != nil {
		t.Fatalf("failed to create shoot namespace %s: %v", namespace, err)
	}
	t.Cleanup(func() {
		cleanupContext, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()
		if err := f.vucClient.Delete(cleanupContext, ns); client.IgnoreNotFound(err) != nil {
			t.Logf("Warning: Failed to clean up shoot namespace %s: %v", namespace, err)
		}
	})

	cloudProfileConfig := &v1alpha1.CloudProfileConfig{
		TypeMeta: metav1.TypeMeta{
			APIVersion: v1alpha1.SchemeGroupVersion.String(),
			Kind:       "CloudProfileConfig",
		},
		OrgConfig: &v1alpha1.OrgConfig{
			OrgName:             *org,
			GlobalManagementAPI: f.gdchConfig.OrgClusterURL,
			CAData:              f.gdchConfig.CAData,
		},
	}
	cluster := &extensionsv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Name: namespace,
		},
		Spec: extensionsv1alpha1.ClusterSpec{
			CloudProfile: runtime.RawExtension{
				Raw: encode(t, &gardencorev1beta1.CloudProfile{
					Spec: gardencorev1beta1.CloudProfileSpec{
						Type: "gdch",
						ProviderConfig: &runtime.RawExtension{
							Raw: encode(t, cloudProfileConfig),
						},
					},
				}),
			},
			Seed: &runtime.RawExtension{Raw: encode(t, &gardencorev1beta1.Seed{})},
			Shoot: runtime.RawExtension{Raw: encode(t, &gardencorev1beta1.Shoot{
				Spec: gardencorev1beta1.ShootSpec{
					Kubernetes: gardencorev1beta1.Kubernetes{
						Version: k8sVersion(),
					},
				},
			})},
		},
	}
	if err := f.vucClient.Create(ctx, cluster); err != nil {
		t.Fatalf("failed to create Cluster %s: %v", cluster.Name, err)
	}
	// Registered before any DNSRecord of the namespace is created, so the Cluster outlives their deletion.
	t.Cleanup(func() {
		cleanupContext, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()
		if err := f.vucClient.Delete(cleanupContext, cluster); client.IgnoreNotFound(err) != nil {
			t.Logf("Warning: Failed to clean up Cluster %s: %v", cluster.Name, err)
		}
	})
}

// createLegacyRRS creates a ResourceRecordSet the way releases without hashed names did, and returns its UID.
func (f *dnsrecordControllerFixture) createLegacyRRS(ctx context.Context, t *testing.T, domainName, ip string) types.UID {
	t.Helper()

	// The zone is the ManagedDNSZone with the longest DNS name that the record belongs to.
	managedZones := &globalnetworkingv1.ManagedDNSZoneList{}
	if err := f.globalClient.List(ctx, managedZones, client.InNamespace(*project)); err != nil {
		t.Fatalf("failed to list ManagedDNSZones in project %s: %v", *project, err)
	}
	managedZone, longestDNSName := "", 0
	for _, zone := range managedZones.Items {
		zoneDNSName := strings.ToLower(strings.TrimSuffix(zone.Spec.DNSName, "."))
		if zoneDNSName != "" && strings.HasSuffix(strings.ToLower(domainName), "."+zoneDNSName) && len(zoneDNSName) > longestDNSName {
			managedZone, longestDNSName = zone.Name, len(zoneDNSName)
		}
	}
	if managedZone == "" {
		t.Fatalf("no ManagedDNSZone in project %s matches %s", *project, domainName)
	}

	ttl := uint32(dnsrecord.DNSDefaultTTL)
	rrs := &globalnetworkingv1.ResourceRecordSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      legacyRRSName("A", domainName),
			Namespace: *project,
		},
		Spec: globalnetworkingv1.ResourceRecordSetSpec{
			Name:       domainName,
			TTLSeconds: &ttl,
			Type:       "A",
			RRData:     []string{ip},
			DNSZone:    managedZone,
		},
	}
	t.Logf("Creating legacy ResourceRecordSet: %s (domain=%s, ip=%s, zone=%s)", rrs.Name, domainName, ip, managedZone)
	if err := f.globalClient.Create(ctx, rrs); err != nil {
		t.Fatalf("failed to create legacy ResourceRecordSet %s: %v", rrs.Name, err)
	}
	// Registered before the DNSRecords are created, so it runs after their deletion and only has to remove
	// the ResourceRecordSet if the controller did not.
	t.Cleanup(func() {
		cleanupContext, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()
		if err := f.globalClient.Delete(cleanupContext, rrs); client.IgnoreNotFound(err) != nil {
			t.Errorf("failed to clean up legacy ResourceRecordSet %s: %v", rrs.Name, err)
		}
	})
	return rrs.UID
}

// verifyRRSUntouched verifies that the ResourceRecordSet still is the same object and holds the same record.
func (f *dnsrecordControllerFixture) verifyRRSUntouched(ctx context.Context, t *testing.T, rrsName string, wantUID types.UID, wantDomain, wantIP string) {
	t.Helper()
	rrs := &globalnetworkingv1.ResourceRecordSet{}
	if err := f.globalClient.Get(ctx, client.ObjectKey{Name: rrsName, Namespace: *project}, rrs); err != nil {
		t.Fatalf("failed to fetch ResourceRecordSet %s: %v", rrsName, err)
	}
	if rrs.DeletionTimestamp != nil {
		t.Fatalf("ResourceRecordSet %s is terminating", rrsName)
	}
	if rrs.UID != wantUID {
		t.Fatalf("ResourceRecordSet %s UID changed from %s to %s", rrsName, wantUID, rrs.UID)
	}
	if strings.TrimSuffix(rrs.Spec.Name, ".") != wantDomain {
		t.Fatalf("ResourceRecordSet %s spec.name = %q, want %q", rrsName, rrs.Spec.Name, wantDomain)
	}
	if len(rrs.Spec.RRData) != 1 || rrs.Spec.RRData[0] != wantIP {
		t.Fatalf("ResourceRecordSet %s rrData = %v, want [%s]", rrsName, rrs.Spec.RRData, wantIP)
	}
}

// waitForDNSRecordError waits until the DNSRecord reports an error that contains wantErr.
// The gdch-config is validated before any call to GDC, so the wait is shorter than the reconcile timeout.
func (f *dnsrecordControllerFixture) waitForDNSRecordError(ctx context.Context, t *testing.T, dnsRecordObj *extensionsv1alpha1.DNSRecord, wantErr string) {
	t.Helper()
	t.Logf("Waiting for DNSRecord %s to be rejected with %q", dnsRecordObj.Name, wantErr)

	lastErr := ""
	err := wait.PollUntilContextTimeout(ctx, f.interval, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		obj := &extensionsv1alpha1.DNSRecord{}
		if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(dnsRecordObj), obj); err != nil {
			t.Logf("Waiting: failed to get DNSRecord %s: %v", dnsRecordObj.Name, err)
			return false, nil
		}
		if obj.Status.LastOperation != nil && obj.Status.LastOperation.State == gardencorev1beta1.LastOperationStateSucceeded {
			return false, fmt.Errorf("DNSRecord %s was reconciled successfully", obj.Name)
		}
		if obj.Status.LastError == nil {
			return false, nil
		}
		lastErr = obj.Status.LastError.Description
		return strings.Contains(lastErr, wantErr), nil
	})
	if err != nil {
		t.Fatalf("DNSRecord %s was not rejected with %q (last error: %q): %v", dnsRecordObj.Name, wantErr, lastErr, err)
	}
	t.Logf("Success: DNSRecord %s was rejected: %s", dnsRecordObj.Name, lastErr)
}

// releaseRejectedDNSRecord deletes a DNSRecord whose secret holds an invalid gdch-config.
// A DNSRecord that was never created in GDC is released without the secret being read. Should the controller
// call the delete path nevertheless, that path needs a valid gdch-config. The secret gets one only after the
// DNSRecord is terminating for a while, so that the record cannot be reconciled with it.
func (f *dnsrecordControllerFixture) releaseRejectedDNSRecord(t *testing.T, dnsRecordObj *extensionsv1alpha1.DNSRecord, validConfig *gdcclient.OrgClusterConfig) {
	t.Helper()
	cleanupContext, cancel := context.WithTimeout(context.Background(), f.timeout)
	defer cancel()

	if err := f.vucClient.Delete(cleanupContext, dnsRecordObj); client.IgnoreNotFound(err) != nil {
		t.Logf("Warning: Failed to delete DNSRecord %s: %v", dnsRecordObj.Name, err)
	}

	obj := &extensionsv1alpha1.DNSRecord{}
	err := wait.PollUntilContextTimeout(cleanupContext, time.Second, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		return apierrors.IsNotFound(f.vucClient.Get(ctx, client.ObjectKeyFromObject(dnsRecordObj), obj)), nil
	})
	if err == nil {
		return
	}
	if obj.DeletionTimestamp == nil {
		t.Logf("Warning: DNSRecord %s is not terminating, keeping the invalid gdch-config", dnsRecordObj.Name)
		return
	}

	t.Logf("DNSRecord %s is still terminating, giving its secret a valid gdch-config", dnsRecordObj.Name)
	configBytes, err := json.Marshal(validConfig)
	if err != nil {
		t.Logf("Warning: Failed to marshal gdch config: %v", err)
		return
	}
	secret := &corev1.Secret{}
	if err := f.vucClient.Get(cleanupContext, client.ObjectKey{Name: f.secretName, Namespace: f.namespace}, secret); err != nil {
		t.Logf("Warning: Failed to get secret %s: %v", f.secretName, err)
		return
	}
	secret.Data["gdch-config"] = configBytes
	if err := f.vucClient.Update(cleanupContext, secret); err != nil {
		t.Logf("Warning: Failed to update secret %s: %v", f.secretName, err)
	}
}

func (f *dnsrecordControllerFixture) waitForRRSReady(ctx context.Context, t *testing.T, domainName, expectedIP string) *globalnetworkingv1.ResourceRecordSet {
	t.Helper()
	return f.waitForRRSReadyByName(ctx, t, dnsrecord.GetDNSRecordSetName("A", domainName), expectedIP)
}

func (f *dnsrecordControllerFixture) waitForRRSReadyByName(ctx context.Context, t *testing.T, rrsName, expectedIP string) *globalnetworkingv1.ResourceRecordSet {
	t.Helper()
	t.Logf("Waiting for resourceRecordSet to be ready. Name: %s", rrsName)

	rrsKey := client.ObjectKey{
		Name:      rrsName,
		Namespace: *project,
	}
	var readyRRS *globalnetworkingv1.ResourceRecordSet
	err := wait.PollUntilContextTimeout(ctx, f.interval, f.timeout, true, func(ctx context.Context) (bool, error) {
		rrs := &globalnetworkingv1.ResourceRecordSet{}
		err := f.globalClient.Get(ctx, rrsKey, rrs)

		if err != nil {
			// If not found, continue polling until timeout
			return false, client.IgnoreNotFound(err)
		}

		// RRS found, verify the data is correct
		if len(rrs.Spec.RRData) > 0 && rrs.Spec.RRData[0] == expectedIP {
			if len(rrs.Status.Zones) == 0 {
				t.Logf("Waiting: RRS has no status zones yet")
				return false, nil
			}

			for _, zone := range rrs.Status.Zones {
				// Replica Ready
				isReady := false
				for _, cond := range zone.ReplicaStatus.Conditions {
					if cond.Type == "Ready" && cond.Status == "True" {
						isReady = true
						break
					}
				}
				if !isReady {
					t.Logf("Waiting: RRS Zone %s is not Ready", zone.Name)
					return false, nil
				}

				// Rollout Synced
				isSynced := false
				for _, cond := range zone.RolloutStatus.Conditions {
					if cond.Type == "Synced" && cond.Status == "True" {
						isSynced = true
						break
					}
				}
				if !isSynced {
					t.Logf("Waiting: RRS Zone %s is not Synced", zone.Name)
					return false, nil
				}
			}
			readyRRS = rrs
			return true, nil
		}

		// If RRS exists but IP is wrong (stale data), continue polling
		t.Logf("RRS exist but IP mismatch, want: %s, got: %v", expectedIP, rrs.Spec.RRData)
		return false, nil
	})

	if err != nil {
		t.Fatalf("Timed out waiting for ResourceRecordSet %s to exist with IP %s: %v", rrsName, expectedIP, err)
	}

	t.Logf("Success: ResourceRecordSet %v is ready", rrsName)
	return readyRRS
}

func (f *dnsrecordControllerFixture) waitForRRSDeleted(ctx context.Context, t *testing.T, domainName string) {
	t.Helper()
	f.waitForRRSDeletedByName(ctx, t, dnsrecord.GetDNSRecordSetName("A", domainName))
}

func (f *dnsrecordControllerFixture) waitForRRSDeletedByName(ctx context.Context, t *testing.T, rrsName string) {
	t.Helper()
	t.Logf("Waiting for resourceRecordSet to be deleted, Name: %s", rrsName)

	rrsKey := client.ObjectKey{
		Name:      rrsName,
		Namespace: *project,
	}
	err := wait.PollUntilContextTimeout(ctx, f.interval, f.timeout, true, func(ctx context.Context) (bool, error) {
		rrs := &globalnetworkingv1.ResourceRecordSet{}
		err := f.globalClient.Get(ctx, rrsKey, rrs)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		// RRS still exists, continue polling
		return false, nil
	})
	if err != nil {
		t.Fatalf("Timed out waiting for ResourceRecordSet %s to be deleted: %v", rrsName, err)
	}
	t.Logf("Success: ResourceRecordSet %s verified deleted", rrsName)
}

// createDNSRecord creates the DNSRecord without waiting for its reconciliation, and registers its cleanup.
func (f *dnsrecordControllerFixture) createDNSRecord(ctx context.Context, t *testing.T, dnsRecordName, domainName, ip string) *extensionsv1alpha1.DNSRecord {
	t.Helper()
	dnsRecordObj := &extensionsv1alpha1.DNSRecord{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dnsRecordName,
			Namespace: f.namespace,
		},
		Spec: extensionsv1alpha1.DNSRecordSpec{
			DefaultSpec: extensionsv1alpha1.DefaultSpec{
				Type: "gdch-dns",
			},
			Name: domainName,
			SecretRef: corev1.SecretReference{
				Name:      f.secretName,
				Namespace: f.namespace,
			},
			RecordType: extensionsv1alpha1.DNSRecordTypeA,
			Values:     []string{ip},
			TTL:        f.ttl,
		},
	}

	t.Logf("Creating DNSRecord: %s (domain=%s, ip=%s)", dnsRecordName, domainName, ip)
	if err := f.vucClient.Create(ctx, dnsRecordObj); err != nil {
		t.Fatalf("Failed to create DNSRecord %s: %v", dnsRecordName, err)
	}
	t.Cleanup(func() {
		t.Logf("Cleanup: Ensuring DNSRecord %s is deleted", dnsRecordName)
		cleanupContext, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()
		err := f.vucClient.Delete(cleanupContext, dnsRecordObj)
		if client.IgnoreNotFound(err) != nil {
			t.Logf("Warning: Failed to clean up DNSRecord %s: %v", dnsRecordName, err)
		}

		// Wait until DNSRecord is cleaned up to prevent leaks.
		// Note: f.deleteAndVerifyCleanup already has a wait loop, but it only runs when the whole test succeeds.
		// This t.Cleanup block is executed on test failures (e.g. fatal assertion), and without this synchronous
		// wait, the subsequent teardown of the test environment would immediately kill the extension controller,
		// leaving orphaned GDCH resources behind.
		if err := wait.PollUntilContextTimeout(cleanupContext, f.interval, f.timeout, true, func(ctx context.Context) (bool, error) {
			obj := &extensionsv1alpha1.DNSRecord{}
			err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(dnsRecordObj), obj)
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			return false, nil
		}); err != nil {
			t.Errorf("error waiting for DNSRecord object %s to be deleted: %v", dnsRecordName, err)
		}
	})
	return dnsRecordObj
}

// createAndVerifyDNSRecord creates the DNSRecord and waits until it is reconciled successfully.
func (f *dnsrecordControllerFixture) createAndVerifyDNSRecord(ctx context.Context, t *testing.T, dnsRecordName, domainName, ip string) {
	t.Helper()
	f.createDNSRecord(ctx, t, dnsRecordName, domainName, ip)

	listOptions := []client.ListOption{
		client.InNamespace(f.namespace),
	}

	err := kubernetes.WaitForCondition(
		ctx,
		f.timeout,
		func() (watch.Interface, error) {
			return f.vucClient.Watch(ctx, &extensionsv1alpha1.DNSRecordList{}, listOptions...)
		},
		func(obj *extensionsv1alpha1.DNSRecord) bool {
			if obj.Name != dnsRecordName {
				return false
			}
			if obj.Status.LastOperation != nil &&
				obj.Status.LastOperation.State == "Succeeded" {
				return true
			}
			if obj.Status.LastOperation != nil && obj.Status.LastOperation.State == "Error" {
				t.Logf("Warning: DNSRecord %s is in Error state: %s", obj.Name, obj.Status.LastOperation.Description)
			}

			return false
		},
	)
	if err != nil {
		t.Fatalf("Failed to create DNSRecord %s: %v", dnsRecordName, err)
	}
}

// deleteAndVerifyCleanup deletes the DNSRecord then verifies both the DNSRecord and ResourceRecordSet do not exist.
func (f *dnsrecordControllerFixture) deleteAndVerifyCleanup(ctx context.Context, t *testing.T, dnsRecordName, domainName string) {
	t.Helper()
	t.Logf("Deleting DNSRecord: %s", dnsRecordName)

	dnsRecordObj := &extensionsv1alpha1.DNSRecord{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dnsRecordName,
			Namespace: f.namespace,
		},
	}

	if err := f.vucClient.Delete(ctx, dnsRecordObj); err != nil {
		if !apierrors.IsNotFound(err) {
			t.Fatalf("Failed to delete DNSRecord %s: %v", dnsRecordName, err)
		}
	}

	// Wait until DNSRecord is cleaned up
	err := wait.PollUntilContextTimeout(ctx, f.interval, f.timeout, true, func(ctx context.Context) (bool, error) {
		obj := &extensionsv1alpha1.DNSRecord{}
		err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(dnsRecordObj), obj)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		return false, nil
	})

	if err != nil {
		t.Fatalf("Timed out waiting for DNSRecord k8s object %s to be deleted: %v", dnsRecordName, err)
	}

	f.waitForRRSDeleted(ctx, t, domainName)
}

func (f *dnsrecordControllerFixture) createDNSRecordSecret(t *testing.T, ctx context.Context) {
	configBytes, err := json.Marshal(f.commonTestFixture.gdchConfig)
	if err != nil {
		t.Fatalf("failed to marshal gdch config: %v", err)
	}

	saContent, err := os.ReadFile(*safile)
	if err != nil {
		t.Fatalf("failed to read service account file at %s: %v", *safile, err)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      f.secretName,
			Namespace: f.commonTestFixture.namespace,
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"gdch-config":         configBytes,
			"serviceaccount.json": saContent,
		},
	}

	t.Logf("Creating secret: %s/%s", f.commonTestFixture.namespace, secret.Name)
	err = f.commonTestFixture.vucClient.Create(ctx, secret)
	if err != nil {
		t.Fatalf("failed to create secret: %v", err)
	}

	t.Cleanup(func() {
		cleanupContext, cancel := context.WithTimeout(context.Background(), f.timeout)
		defer cancel()
		if err := f.commonTestFixture.vucClient.Delete(cleanupContext, secret); err != nil {
			t.Logf("Warning: Failed to clean up DNSRecord secret: %v", err)
		}
	})
}
