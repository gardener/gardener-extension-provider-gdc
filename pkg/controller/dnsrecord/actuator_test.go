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

package dnsrecord

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	extensionscontroller "github.com/gardener/gardener/extensions/pkg/controller"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"

	globalnetworkingv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/global/networking/v1"

	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	gdcconstants "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/constants"
	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	gdcinstall "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc/install"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
	gdcfake "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc/fake"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newTestScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(corev1.AddToScheme(scheme))
	utilruntime.Must(globalnetworkingv1.AddToScheme(scheme))
	utilruntime.Must(gdcinstall.AddToScheme(scheme))
	return scheme
}

func createCloudProviderSecretWithConfig(secretRef corev1.SecretReference, cfg *gdcclient.OrgClusterConfig) *corev1.Secret {
	cfgJSON, _ := json.Marshal(cfg)
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretRef.Name,
			Namespace: secretRef.Namespace,
		},
		Data: map[string][]byte{
			gdcconstants.GDCHConfigJSONField: cfgJSON,
		},
	}
}

func createCloudProviderSecret(t *testing.T, secretRef corev1.SecretReference) *corev1.Secret {
	t.Helper()
	return createCloudProviderSecretWithConfig(secretRef, &gdcclient.OrgClusterConfig{
		OrgClusterURL: "https://global-api.org.example.com",
		CAData:        generateTestCABase64(t),
	})
}

func createGDCCluster(t *testing.T, cpType, globalAPI, caData string) *extensionscontroller.Cluster {
	t.Helper()
	raw, err := json.Marshal(&apisgdc.CloudProfileConfig{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apisgdc.SchemeGroupVersion.String(),
			Kind:       "CloudProfileConfig",
		},
		OrgConfig: &apisgdc.OrgConfig{
			OrgName:             "test-org",
			GlobalManagementAPI: globalAPI,
			CAData:              caData,
		},
	})
	if err != nil {
		t.Fatalf("marshal cloudprofile config: %v", err)
	}
	return &extensionscontroller.Cluster{
		CloudProfile: &gardencorev1beta1.CloudProfile{
			Spec: gardencorev1beta1.CloudProfileSpec{
				Type: cpType,
				ProviderConfig: &runtime.RawExtension{
					Raw: raw,
				},
			},
		},
	}
}

func Test_actuator_ReconcileSuccess(t *testing.T) {
	type args struct {
		ctx     context.Context
		log     logr.Logger
		dns     *extensionsv1alpha1.DNSRecord
		cluster *extensionscontroller.Cluster
	}
	scheme := newTestScheme()

	projectID := "prj"
	ttl := uint32(DNSDefaultTTL)
	customTTL := uint32(120)
	clampedTTL := uint32(dnsMaxTTL)
	shortManagedZone := &globalnetworkingv1.ManagedDNSZone{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "short-test-zone",
			Namespace: projectID,
		},
		Spec: globalnetworkingv1.ManagedDNSZoneSpec{
			DNSName: "test-zone",
		},
	}

	longManagedZone := &globalnetworkingv1.ManagedDNSZone{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "long-test-zone",
			Namespace: projectID,
		},
		Spec: globalnetworkingv1.ManagedDNSZoneSpec{
			DNSName: "gdc.test-zone",
		},
	}
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)
	fakeclient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(shortManagedZone, longManagedZone, providerSecret).Build()
	legacyRRS := &globalnetworkingv1.ResourceRecordSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "a-test-domain.gdc.test-zone",
			Namespace: projectID,
		},
		Spec: globalnetworkingv1.ResourceRecordSetSpec{
			Name:       "test-domain.gdc.test-zone",
			TTLSeconds: &ttl,
			Type:       "A",
			RRData:     []string{"1.2.3.4"},
			DNSZone:    "test-zone",
		},
	}
	fakeclientWithLegacyRRS := fake.NewClientBuilder().WithScheme(scheme).WithObjects(legacyRRS, providerSecret).Build()

	tests := []struct {
		name   string
		args   args
		client client.Client
		want   *globalnetworkingv1.ResourceRecordSet
	}{
		{
			name:   "create record set from zone using spec with hashed name",
			client: fakeclient,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "_test-domain.gdc.test-zone",
						Zone:       ptr.To("test-zone"),
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
					},
				},
			},
			want: &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      GetDNSRecordSetName("A", "_test-domain.gdc.test-zone"),
					Namespace: projectID,
				},
				Spec: globalnetworkingv1.ResourceRecordSetSpec{
					Name:       "_test-domain.gdc.test-zone",
					TTLSeconds: &ttl,
					Type:       "A",
					RRData:     []string{"1.2.3.4"},
					DNSZone:    "test-zone",
				},
			},
		},
		{
			name:   "create record set by getting zone from listing all DNSManagedZone",
			client: fakeclient,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "test-domain.gdc.test-zone",
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
					},
				},
			},
			want: &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      GetDNSRecordSetName("A", "test-domain.gdc.test-zone"),
					Namespace: projectID,
				},
				Spec: globalnetworkingv1.ResourceRecordSetSpec{
					Name:       "test-domain.gdc.test-zone",
					TTLSeconds: &ttl,
					Type:       "A",
					RRData:     []string{"1.2.3.4"},
					DNSZone:    "long-test-zone",
				},
			},
		},
		{
			name:   "adopt and update matching legacy DNS record set in place",
			client: fakeclientWithLegacyRRS,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "test-domain.gdc.test-zone",
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						SecretRef:  secretRef,
						Values:     []string{"5.6.7.8"},
						Zone:       ptr.To("test-zone"),
					},
					Status: extensionsv1alpha1.DNSRecordStatus{
						Zone: ptr.To("test-zone"),
					},
				},
			},
			want: &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "a-test-domain.gdc.test-zone",
					Namespace: projectID,
				},
				Spec: globalnetworkingv1.ResourceRecordSetSpec{
					Name:       "test-domain.gdc.test-zone",
					TTLSeconds: &ttl,
					Type:       "A",
					RRData:     []string{"5.6.7.8"},
					DNSZone:    "test-zone",
				},
			},
		},
		{
			name:   "honor custom DNS TTL when provided",
			client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build(),
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "ttl.gdc.test-zone",
						Zone:       ptr.To("test-zone"),
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
						TTL:        ptr.To[int64](120),
					},
				},
			},
			want: &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      GetDNSRecordSetName("A", "ttl.gdc.test-zone"),
					Namespace: projectID,
				},
				Spec: globalnetworkingv1.ResourceRecordSetSpec{
					Name:       "ttl.gdc.test-zone",
					TTLSeconds: &customTTL,
					Type:       "A",
					RRData:     []string{"1.2.3.4"},
					DNSZone:    "test-zone",
				},
			},
		},
		{
			name:   "clamp oversized DNS TTL to GDC API maximum",
			client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build(),
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "maxttl.gdc.test-zone",
						Zone:       ptr.To("test-zone"),
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
						TTL:        ptr.To[int64](3000000000),
					},
				},
			},
			want: &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      GetDNSRecordSetName("A", "maxttl.gdc.test-zone"),
					Namespace: projectID,
				},
				Spec: globalnetworkingv1.ResourceRecordSetSpec{
					Name:       "maxttl.gdc.test-zone",
					TTLSeconds: &clampedTTL,
					Type:       "A",
					RRData:     []string{"1.2.3.4"},
					DNSZone:    "test-zone",
				},
			},
		},
		{
			name:   "non-positive DNS TTL falls back to default",
			client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build(),
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "zerottl.gdc.test-zone",
						Zone:       ptr.To("test-zone"),
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
						TTL:        ptr.To[int64](0),
					},
				},
			},
			want: &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      GetDNSRecordSetName("A", "zerottl.gdc.test-zone"),
					Namespace: projectID,
				},
				Spec: globalnetworkingv1.ResourceRecordSetSpec{
					Name:       "zerottl.gdc.test-zone",
					TTLSeconds: &ttl,
					Type:       "A",
					RRData:     []string{"1.2.3.4"},
					DNSZone:    "test-zone",
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := gdcfake.NewManager(tt.client)
			act := NewActuator(m)
			a := act.(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return tt.client, projectID, nil
			}
			if err := a.Reconcile(tt.args.ctx, tt.args.log, tt.args.dns, tt.args.cluster); err != nil {
				t.Fatalf("actuator.Reconcile() error = %v", err)
			}
			got := &globalnetworkingv1.ResourceRecordSet{}
			if err := tt.client.Get(context.Background(), client.ObjectKeyFromObject(tt.want), got); err != nil {
				t.Fatalf("actuator.Reconcile() error = %v", err)
			}
			if diff := cmp.Diff(tt.want, got, cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion", "UID", "CreationTimestamp")); diff != "" {
				t.Fatalf("Unexpected result (-want +got):\n%s", diff)
			}
		})
	}
}

func Test_actuator_CollisionIsolation(t *testing.T) {
	scheme := newTestScheme()
	projectID := "prj"
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)

	pairs := []struct {
		name       string
		recordType extensionsv1alpha1.DNSRecordType
		firstName  string
		firstVal   string
		secondName string
		secondVal  string
	}{
		{
			name:       "wildcard does not overwrite or delete apex",
			recordType: extensionsv1alpha1.DNSRecordTypeA,
			firstName:  "example.com",
			firstVal:   "192.0.2.1",
			secondName: "*.example.com",
			secondVal:  "192.0.2.2",
		},
		{
			name:       "underscore does not overwrite or delete hyphen",
			recordType: extensionsv1alpha1.DNSRecordTypeTXT,
			firstName:  "_acme-challenge.example.com",
			firstVal:   "token-underscore",
			secondName: "-acme-challenge.example.com",
			secondVal:  "token-hyphen",
		},
	}

	for _, tt := range pairs {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build()
			a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return fakeClient, projectID, nil
			}

			firstDNS := &extensionsv1alpha1.DNSRecord{
				Spec: extensionsv1alpha1.DNSRecordSpec{
					Name:       tt.firstName,
					Zone:       ptr.To("zone-1"),
					SecretRef:  secretRef,
					RecordType: tt.recordType,
					Values:     []string{tt.firstVal},
				},
			}
			secondDNS := &extensionsv1alpha1.DNSRecord{
				Spec: extensionsv1alpha1.DNSRecordSpec{
					Name:       tt.secondName,
					Zone:       ptr.To("zone-1"),
					SecretRef:  secretRef,
					RecordType: tt.recordType,
					Values:     []string{tt.secondVal},
				},
			}

			if err := a.Reconcile(context.Background(), logr.Discard(), firstDNS, nil); err != nil {
				t.Fatalf("reconcile first DNSRecord: %v", err)
			}
			if err := a.Reconcile(context.Background(), logr.Discard(), secondDNS, nil); err != nil {
				t.Fatalf("reconcile second DNSRecord: %v", err)
			}

			// Verify both ResourceRecordSets coexist with intact data.
			firstRRS := &globalnetworkingv1.ResourceRecordSet{}
			if err := fakeClient.Get(context.Background(), client.ObjectKey{Namespace: projectID, Name: GetDNSRecordSetName(string(tt.recordType), tt.firstName)}, firstRRS); err != nil {
				t.Fatalf("get first RRS: %v", err)
			}
			if firstRRS.Spec.Name != tt.firstName || !cmp.Equal(firstRRS.Spec.RRData, []string{tt.firstVal}) {
				t.Fatalf("first RRS was corrupted: got %+v", firstRRS.Spec)
			}

			secondRRS := &globalnetworkingv1.ResourceRecordSet{}
			if err := fakeClient.Get(context.Background(), client.ObjectKey{Namespace: projectID, Name: GetDNSRecordSetName(string(tt.recordType), tt.secondName)}, secondRRS); err != nil {
				t.Fatalf("get second RRS: %v", err)
			}
			if secondRRS.Spec.Name != tt.secondName || !cmp.Equal(secondRRS.Spec.RRData, []string{tt.secondVal}) {
				t.Fatalf("second RRS was corrupted: got %+v", secondRRS.Spec)
			}

			// Delete second DNSRecord and verify first RRS remains untouched.
			if err := a.Delete(context.Background(), logr.Discard(), secondDNS, nil); err != nil {
				t.Fatalf("delete second DNSRecord: %v", err)
			}
			if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(secondRRS), &globalnetworkingv1.ResourceRecordSet{}); !apierrors.IsNotFound(err) {
				t.Fatalf("expected second RRS to be deleted, got err=%v", err)
			}
			stillFirst := &globalnetworkingv1.ResourceRecordSet{}
			if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(firstRRS), stillFirst); err != nil {
				t.Fatalf("first RRS should still exist after deleting second: %v", err)
			}
			if stillFirst.Spec.Name != tt.firstName || !cmp.Equal(stillFirst.Spec.RRData, []string{tt.firstVal}) {
				t.Fatalf("first RRS changed after deleting second: %+v", stillFirst.Spec)
			}

			// Delete first DNSRecord and verify full cleanup.
			if err := a.Delete(context.Background(), logr.Discard(), firstDNS, nil); err != nil {
				t.Fatalf("delete first DNSRecord: %v", err)
			}
			rrsList := &globalnetworkingv1.ResourceRecordSetList{}
			if err := fakeClient.List(context.Background(), rrsList); err != nil {
				t.Fatalf("list RRS: %v", err)
			}
			if len(rrsList.Items) != 0 {
				t.Fatalf("expected 0 RRS remaining, got %d", len(rrsList.Items))
			}
		})
	}
}

func Test_actuator_LegacyCollisionSafety(t *testing.T) {
	scheme := newTestScheme()
	projectID := "prj"
	ttl := uint32(DNSDefaultTTL)
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)

	// Pre-existing legacy unhashed RRS belongs to apex "example.com".
	legacyApexRRS := &globalnetworkingv1.ResourceRecordSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      legacyDNSRecordSetName("A", "example.com"),
			Namespace: projectID,
			UID:       types.UID("legacy-apex-uid"),
		},
		Spec: globalnetworkingv1.ResourceRecordSetSpec{
			Name:       "example.com",
			TTLSeconds: &ttl,
			Type:       "A",
			RRData:     []string{"192.0.2.1"},
			DNSZone:    "zone-1",
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, legacyApexRRS).Build()
	a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
	a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
		return fakeClient, projectID, nil
	}

	// Reconcile wildcard "*.example.com" whose legacy name collides with "a-example.com".
	wildcardDNS := &extensionsv1alpha1.DNSRecord{
		Spec: extensionsv1alpha1.DNSRecordSpec{
			Name:       "*.example.com",
			Zone:       ptr.To("zone-1"),
			SecretRef:  secretRef,
			RecordType: extensionsv1alpha1.DNSRecordTypeA,
			Values:     []string{"192.0.2.2"},
		},
	}
	if err := a.Reconcile(context.Background(), logr.Discard(), wildcardDNS, nil); err != nil {
		t.Fatalf("reconcile wildcard DNSRecord: %v", err)
	}

	// Legacy apex RRS must remain untouched.
	gotLegacy := &globalnetworkingv1.ResourceRecordSet{}
	if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(legacyApexRRS), gotLegacy); err != nil {
		t.Fatalf("get legacy apex RRS: %v", err)
	}
	if gotLegacy.Spec.Name != "example.com" || !cmp.Equal(gotLegacy.Spec.RRData, []string{"192.0.2.1"}) {
		t.Fatalf("legacy apex RRS was modified: %+v", gotLegacy.Spec)
	}

	// Wildcard must have been created under its hashed name.
	hashedWildcardKey := client.ObjectKey{Namespace: projectID, Name: GetDNSRecordSetName("A", "*.example.com")}
	gotWildcard := &globalnetworkingv1.ResourceRecordSet{}
	if err := fakeClient.Get(context.Background(), hashedWildcardKey, gotWildcard); err != nil {
		t.Fatalf("get hashed wildcard RRS: %v", err)
	}
	if gotWildcard.Spec.Name != "*.example.com" || !cmp.Equal(gotWildcard.Spec.RRData, []string{"192.0.2.2"}) {
		t.Fatalf("unexpected wildcard RRS spec: %+v", gotWildcard.Spec)
	}

	// Deleting wildcard must delete only the hashed wildcard RRS and leave legacy apex untouched.
	if err := a.Delete(context.Background(), logr.Discard(), wildcardDNS, nil); err != nil {
		t.Fatalf("delete wildcard DNSRecord: %v", err)
	}
	if err := fakeClient.Get(context.Background(), hashedWildcardKey, &globalnetworkingv1.ResourceRecordSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected hashed wildcard RRS to be deleted, got err=%v", err)
	}
	if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(legacyApexRRS), gotLegacy); err != nil {
		t.Fatalf("legacy apex RRS was wrongly deleted when deleting colliding wildcard: %v", err)
	}

	// Deleting apex DNSRecord must clean up the matching legacy apex RRS.
	apexDNS := &extensionsv1alpha1.DNSRecord{
		Spec: extensionsv1alpha1.DNSRecordSpec{
			Name:       "example.com",
			Zone:       ptr.To("zone-1"),
			SecretRef:  secretRef,
			RecordType: extensionsv1alpha1.DNSRecordTypeA,
			Values:     []string{"192.0.2.1"},
		},
	}
	if err := a.Delete(context.Background(), logr.Discard(), apexDNS, nil); err != nil {
		t.Fatalf("delete apex DNSRecord: %v", err)
	}
	if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(legacyApexRRS), &globalnetworkingv1.ResourceRecordSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected legacy apex RRS to be deleted, got err=%v", err)
	}
}

func Test_actuator_OwnershipMismatchFailClosed(t *testing.T) {
	scheme := newTestScheme()
	projectID := "prj"
	ttl := uint32(DNSDefaultTTL)
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)

	dns := &extensionsv1alpha1.DNSRecord{
		Spec: extensionsv1alpha1.DNSRecordSpec{
			Name:       "app.example.com",
			Zone:       ptr.To("zone-a"),
			SecretRef:  secretRef,
			RecordType: extensionsv1alpha1.DNSRecordTypeA,
			Values:     []string{"192.0.2.10"},
		},
	}
	hashedName := GetDNSRecordSetName("A", dns.Spec.Name)

	mismatches := []struct {
		name string
		spec globalnetworkingv1.ResourceRecordSetSpec
	}{
		{
			name: "different spec.name on hashed object",
			spec: globalnetworkingv1.ResourceRecordSetSpec{
				Name:       "other.example.com",
				TTLSeconds: &ttl,
				Type:       "A",
				RRData:     []string{"192.0.2.99"},
				DNSZone:    "zone-a",
			},
		},
		{
			name: "different spec.type on hashed object",
			spec: globalnetworkingv1.ResourceRecordSetSpec{
				Name:       "app.example.com",
				TTLSeconds: &ttl,
				Type:       "TXT",
				RRData:     []string{"victim-txt"},
				DNSZone:    "zone-a",
			},
		},
		{
			name: "different spec.dnsZone on hashed object",
			spec: globalnetworkingv1.ResourceRecordSetSpec{
				Name:       "app.example.com",
				TTLSeconds: &ttl,
				Type:       "A",
				RRData:     []string{"192.0.2.99"},
				DNSZone:    "zone-b",
			},
		},
	}

	for _, tt := range mismatches {
		t.Run(tt.name, func(t *testing.T) {
			existing := &globalnetworkingv1.ResourceRecordSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      hashedName,
					Namespace: projectID,
				},
				Spec: tt.spec,
			}
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, existing).Build()
			a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return fakeClient, projectID, nil
			}

			// Reconcile must fail closed and leave existing RRS unchanged.
			if err := a.Reconcile(context.Background(), logr.Discard(), dns, nil); err == nil {
				t.Fatal("expected Reconcile error on ownership mismatch, got nil")
			}
			afterReconcile := &globalnetworkingv1.ResourceRecordSet{}
			if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(existing), afterReconcile); err != nil {
				t.Fatalf("get existing RRS after failed reconcile: %v", err)
			}
			if diff := cmp.Diff(tt.spec, afterReconcile.Spec); diff != "" {
				t.Fatalf("existing RRS was modified on mismatch (-want +got):\n%s", diff)
			}

			// Delete must fail closed and leave existing RRS intact.
			if err := a.Delete(context.Background(), logr.Discard(), dns, nil); err == nil {
				t.Fatal("expected Delete error on ownership mismatch, got nil")
			}
			afterDelete := &globalnetworkingv1.ResourceRecordSet{}
			if err := fakeClient.Get(context.Background(), client.ObjectKeyFromObject(existing), afterDelete); err != nil {
				t.Fatalf("existing RRS should not have been deleted on mismatch: %v", err)
			}
		})
	}
}

func TestFindZoneWithLongestSuffixDeterministic(t *testing.T) {
	zones := map[string]string{
		"zone-c": "example.com",
		"zone-a": "example.com",
		"zone-b": "example.com",
		"short":  "com",
	}
	for i := 0; i < 100; i++ {
		got := findZoneWithLongestSuffix(zones, "api.example.com")
		if got != "zone-a" {
			t.Fatalf("iteration %d: findZoneWithLongestSuffix() = %q, want %q", i, got, "zone-a")
		}
	}

	// Longer suffix must still beat a lexicographically smaller shorter zone.
	zonesWithLonger := map[string]string{
		"aaa-short":  "example.com",
		"zzz-longer": "sub.example.com",
	}
	if got := findZoneWithLongestSuffix(zonesWithLonger, "api.sub.example.com"); got != "zzz-longer" {
		t.Fatalf("findZoneWithLongestSuffix() = %q, want %q", got, "zzz-longer")
	}

	// Trailing root dots and mixed case should match cleanly.
	zonesWithTrailingDot := map[string]string{
		"zone-1": "Example.COM.",
	}
	if got := findZoneWithLongestSuffix(zonesWithTrailingDot, "api.example.com."); got != "zone-1" {
		t.Fatalf("findZoneWithLongestSuffix() with trailing dot = %q, want %q", got, "zone-1")
	}
}

func Test_actuator_EndpointAndTrustRootHardening(t *testing.T) {
	scheme := newTestScheme()
	projectID := "prj"
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	validCA := generateTestCABase64(t)
	cpCA := generateTestCABase64(t)

	t.Run("shoot cluster uses CloudProfile endpoint and CA instead of tenant gdch-config", func(t *testing.T) {
		// Secret carries an attacker-controlled http://127.0.0.1 gdch-config (or could omit it completely).
		maliciousSecret := createCloudProviderSecretWithConfig(secretRef, &gdcclient.OrgClusterConfig{
			OrgClusterURL: "http://127.0.0.1:8080",
			CAData:        "not-even-valid-ca",
		})
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(maliciousSecret).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)

		var capturedCfg *gdcclient.OrgClusterConfig
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			capturedCfg = orgClusterCfg
			return fakeClient, projectID, nil
		}

		cluster := createGDCCluster(t, gdc.Type, "https://global-api.cloudprofile.example.com", cpCA)
		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       "api.shoot.example.com",
				Zone:       ptr.To("zone-1"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"192.0.2.1"},
			},
		}

		if err := a.Reconcile(context.Background(), logr.Discard(), dns, cluster); err != nil {
			t.Fatalf("Reconcile with GDC CloudProfile failed: %v", err)
		}
		if capturedCfg == nil || capturedCfg.OrgClusterURL != "https://global-api.cloudprofile.example.com" || capturedCfg.CAData != cpCA {
			t.Fatalf("Reconcile did not use CloudProfile config, got %+v", capturedCfg)
		}

		capturedCfg = nil
		if err := a.Delete(context.Background(), logr.Discard(), dns, cluster); err != nil {
			t.Fatalf("Delete with GDC CloudProfile failed: %v", err)
		}
		if capturedCfg == nil || capturedCfg.OrgClusterURL != "https://global-api.cloudprofile.example.com" || capturedCfg.CAData != cpCA {
			t.Fatalf("Delete did not use CloudProfile config, got %+v", capturedCfg)
		}
	})

	t.Run("shoot cluster without gdch-config in secret still succeeds using CloudProfile", func(t *testing.T) {
		secretWithoutGDCHConfig := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretRef.Name,
				Namespace: secretRef.Namespace,
			},
			Data: map[string][]byte{},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secretWithoutGDCHConfig).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			return fakeClient, projectID, nil
		}

		cluster := createGDCCluster(t, gdc.Type, "https://global-api.cloudprofile.example.com", cpCA)
		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       "api.shoot.example.com",
				Zone:       ptr.To("zone-1"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"192.0.2.1"},
			},
		}
		if err := a.Reconcile(context.Background(), logr.Discard(), dns, cluster); err != nil {
			t.Fatalf("expected Reconcile to succeed using CloudProfile even without gdch-config in secret, got %v", err)
		}
	})

	t.Run("shoot cluster with invalid GDC CloudProfile fails closed instead of falling back to secret", func(t *testing.T) {
		validSecret := createCloudProviderSecretWithConfig(secretRef, &gdcclient.OrgClusterConfig{
			OrgClusterURL: "https://global-api.secret.example.com",
			CAData:        validCA,
		})
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(validSecret).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			t.Fatal("getClientAndProject must not be called when GDC CloudProfile is invalid")
			return nil, "", nil
		}

		badCluster := createGDCCluster(t, gdc.Type, "http://insecure.example.com", cpCA)
		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       "api.shoot.example.com",
				Zone:       ptr.To("zone-1"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"192.0.2.1"},
			},
		}
		if err := a.Reconcile(context.Background(), logr.Discard(), dns, badCluster); err == nil {
			t.Fatal("expected Reconcile error for invalid CloudProfile OrgConfig")
		}
		if err := a.Delete(context.Background(), logr.Discard(), dns, badCluster); err == nil {
			t.Fatal("expected Delete error for invalid CloudProfile OrgConfig")
		}
	})

	t.Run("non-GDC shoot cluster falls back to validated gdch-config in secret", func(t *testing.T) {
		validSecret := createCloudProviderSecretWithConfig(secretRef, &gdcclient.OrgClusterConfig{
			OrgClusterURL: "https://global-api.secret.example.com",
			CAData:        validCA,
		})
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(validSecret).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)

		var capturedCfg *gdcclient.OrgClusterConfig
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			capturedCfg = orgClusterCfg
			return fakeClient, projectID, nil
		}

		otherCloudCluster := &extensionscontroller.Cluster{
			CloudProfile: &gardencorev1beta1.CloudProfile{
				Spec: gardencorev1beta1.CloudProfileSpec{
					Type: "aws",
				},
			},
		}
		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       "api.aws-shoot.example.com",
				Zone:       ptr.To("zone-1"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"192.0.2.1"},
			},
		}
		if err := a.Reconcile(context.Background(), logr.Discard(), dns, otherCloudCluster); err != nil {
			t.Fatalf("expected non-GDC shoot to fall back to validated secret gdch-config, got %v", err)
		}
		if capturedCfg == nil || capturedCfg.OrgClusterURL != "https://global-api.secret.example.com" {
			t.Fatalf("unexpected orgClusterCfg: %+v", capturedCfg)
		}
	})

	t.Run("nil cluster rejects unsafe gdch-config URLs and invalid CA", func(t *testing.T) {
		badConfigs := []struct {
			name string
			cfg  *gdcclient.OrgClusterConfig
		}{
			{
				name: "http URL",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "http://global-api.org.example.com", CAData: validCA},
			},
			{
				name: "localhost URL",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "https://localhost:8443", CAData: validCA},
			},
			{
				name: "loopback IPv4 URL",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "https://127.0.0.1:8443", CAData: validCA},
			},
			{
				name: "loopback IPv6 URL",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "https://[::1]:8443", CAData: validCA},
			},
			{
				name: "link-local metadata URL",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "https://169.254.169.254/latest/meta-data", CAData: validCA},
			},
			{
				name: "invalid CA data",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "https://global-api.org.example.com", CAData: "not-a-cert"},
			},
			{
				name: "empty CA data",
				cfg:  &gdcclient.OrgClusterConfig{OrgClusterURL: "https://global-api.org.example.com", CAData: ""},
			},
		}

		for _, tc := range badConfigs {
			t.Run(tc.name, func(t *testing.T) {
				secret := createCloudProviderSecretWithConfig(secretRef, tc.cfg)
				fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
				a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
				a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
					t.Fatal("getClientAndProject must not be called for invalid gdch-config")
					return nil, "", nil
				}

				dns := &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "api.garden.example.com",
						Zone:       ptr.To("zone-1"),
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"192.0.2.1"},
					},
				}
				if err := a.Reconcile(context.Background(), logr.Discard(), dns, nil); err == nil {
					t.Fatalf("expected Reconcile error for %s, got nil", tc.name)
				}
				if err := a.Delete(context.Background(), logr.Discard(), dns, nil); err == nil {
					t.Fatalf("expected Delete error for %s, got nil", tc.name)
				}
			})
		}
	})
}

func Test_actuator_ReconcileErrors(t *testing.T) {
	type args struct {
		ctx context.Context
		log logr.Logger
		dns *extensionsv1alpha1.DNSRecord
	}
	scheme := newTestScheme()
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)
	fakeclient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build()

	projectID := "prj"
	zoneConfig := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dnssuffix",
			Namespace: "gpc-system",
		},
		Data: map[string]string{
			"dnsSuffix": "org-1.zone1.google.gdc.test",
		},
	}

	fakeclientWithZone := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, zoneConfig).Build()
	tests := []struct {
		name       string
		args       args
		client     client.Client
		wantErrMsg string
	}{
		{
			name:   "failed to find zone",
			client: fakeclientWithZone,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-domain",
						Namespace: "test-namespace",
					},
					Spec: extensionsv1alpha1.DNSRecordSpec{
						// name is a must have field.
						Name:       "test-domain.gdc.test-zone",
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
						SecretRef:  secretRef,
					},
				},
			},
			wantErrMsg: "could not find DNS managed zone for name",
		},
		{
			name:   "secret is not set",
			client: fakeclient,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-domain",
						Namespace: "test-namespace",
					},
					Spec: extensionsv1alpha1.DNSRecordSpec{
						// name is a must have field.
						Name:       "test-domain.gdc.test-zone",
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"1.2.3.4"},
					},
				},
			},
			wantErrMsg: "failed to fetch secret",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := gdcfake.NewManager(tt.client)
			act := NewActuator(m)
			a := act.(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return tt.client, projectID, nil
			}
			err := a.Reconcile(tt.args.ctx, tt.args.log, tt.args.dns, nil)
			if err == nil {
				t.Fatal("actuator.Reconcile() wants error but got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErrMsg) {
				t.Fatalf("actuator.Reconcile() error = %v, wantErrMsg %v", err.Error(), tt.wantErrMsg)
			}
		})
	}
}

func Test_actuator_Delete(t *testing.T) {
	scheme := newTestScheme()
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)
	fakeclient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build()
	ttl := uint32(DNSDefaultTTL)
	projectID := "prj"
	legacyRRS := &globalnetworkingv1.ResourceRecordSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "a-test-domain.gdc.test-zone",
			Namespace: projectID,
		},
		Spec: globalnetworkingv1.ResourceRecordSetSpec{
			Name:       "test-domain.gdc.test-zone",
			TTLSeconds: &ttl,
			Type:       "A",
			RRData:     []string{"1.2.3.4"},
			DNSZone:    "test-zone",
		},
	}
	hashedRRS := &globalnetworkingv1.ResourceRecordSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      GetDNSRecordSetName("A", "hashed.gdc.test-zone"),
			Namespace: projectID,
		},
		Spec: globalnetworkingv1.ResourceRecordSetSpec{
			Name:       "hashed.gdc.test-zone",
			TTLSeconds: &ttl,
			Type:       "A",
			RRData:     []string{"1.2.3.4"},
			DNSZone:    "test-zone",
		},
	}
	fakeclientWithLegacyRRS := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, legacyRRS).Build()
	fakeclientWithHashedRRS := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, hashedRRS).Build()
	type args struct {
		ctx context.Context
		log logr.Logger
		dns *extensionsv1alpha1.DNSRecord
	}
	tests := []struct {
		name   string
		client client.Client
		args   args
	}{
		{
			name:   "delete legacy record set by matching spec",
			client: fakeclientWithLegacyRRS,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "test-domain.gdc.test-zone",
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						SecretRef:  secretRef,
						Values:     []string{"1.2.3.4"},
					},
				},
			},
		},
		{
			name:   "delete hashed record set by matching spec",
			client: fakeclientWithHashedRRS,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "hashed.gdc.test-zone",
						Zone:       ptr.To("test-zone"),
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						SecretRef:  secretRef,
						Values:     []string{"1.2.3.4"},
					},
				},
			},
		},
		{
			name:   "delete non-existent record",
			client: fakeclient,
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "dns-name",
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						SecretRef:  secretRef,
						Values:     []string{"1.2.3.4"},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := gdcfake.NewManager(tt.client)
			act := NewActuator(m)
			a := act.(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return tt.client, projectID, nil
			}
			if err := a.Delete(tt.args.ctx, tt.args.log, tt.args.dns, nil); err != nil {
				t.Fatalf("actuator.Delete() error = %v", err)
			}
			rrslist := &globalnetworkingv1.ResourceRecordSetList{}
			if err := tt.client.List(context.Background(), rrslist); err != nil {
				t.Fatalf("resourcerecordset list() error = %v", err)
			}
			if len(rrslist.Items) != 0 {
				t.Errorf("expect empty recordset list, but got %v", len(rrslist.Items))
			}
		})
	}
}

func Test_actuator_DeleteErrors(t *testing.T) {
	scheme := newTestScheme()
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)
	fakeclient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build()

	projectID := "prj"

	type args struct {
		ctx context.Context
		log logr.Logger
		dns *extensionsv1alpha1.DNSRecord
	}
	tests := []struct {
		name       string
		client     client.Client
		clientErr  error
		args       args
		wantErrMsg string
	}{
		{
			name: "unable to create client",
			args: args{
				ctx: context.Background(),
				log: logr.Logger{},
				dns: &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:      "dns-name",
						SecretRef: secretRef,
					},
				},
			},
			client:     fakeclient,
			clientErr:  errors.New("cannot get client"),
			wantErrMsg: "failed to get gdcclient and project",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := gdcfake.NewManager(tt.client)
			act := NewActuator(m)
			a := act.(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return tt.client, projectID, tt.clientErr
			}
			err := a.Delete(tt.args.ctx, tt.args.log, tt.args.dns, nil)
			if err == nil {
				t.Fatal("actuator.Delete() wants error but got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErrMsg) {
				t.Fatalf("actuator.Delete() error = %v, wantErrMsg %v", err.Error(), tt.wantErrMsg)
			}
		})
	}
}
