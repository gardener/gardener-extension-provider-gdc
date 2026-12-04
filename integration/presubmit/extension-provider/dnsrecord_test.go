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
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	globalnetworkingv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/global/networking/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gardener/gardener-extension-provider-gdc/integration/pkg/kubernetes"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/controller/dnsrecord"
)

const (
	testIP         = "192.0.2.1"
	testWildcardIP = "192.0.2.2"
)

type dnsrecordControllerFixture struct {
	*commonTestFixture
	secretName    string
	domainName    string
	dnsRecordName string
	timeout       time.Duration
	interval      time.Duration
	ip            string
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
}

func (f *dnsrecordControllerFixture) waitForRRSReady(ctx context.Context, t *testing.T, domainName, expectedIP string) *globalnetworkingv1.ResourceRecordSet {
	t.Helper()
	rrsName := dnsrecord.GetDNSRecordSetName("A", domainName)
	t.Logf("Waiting for resourceRecordSet to be ready. Name: %s, Domain: %s", rrsName, domainName)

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
	rrsName := dnsrecord.GetDNSRecordSetName("A", domainName)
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

func (f *dnsrecordControllerFixture) createAndVerifyDNSRecord(ctx context.Context, t *testing.T, dnsRecordName, domainName, ip string) {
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
