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
	reconcilerutils "github.com/gardener/gardener/pkg/controllerutils/reconciler"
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

func Test_actuator_ReconcileExistingRecordSets(t *testing.T) {
	scheme := newTestScheme()
	projectID := "prj"
	ttl := uint32(DNSDefaultTTL)
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)
	dnsName := "app.gdc.test-zone"
	hashedName := GetDNSRecordSetName("A", dnsName)
	legacyName := legacyDNSRecordSetName("A", dnsName)
	recordSet := func(name, zone, value string) *globalnetworkingv1.ResourceRecordSet {
		return &globalnetworkingv1.ResourceRecordSet{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: projectID},
			Spec: globalnetworkingv1.ResourceRecordSetSpec{
				Name:       dnsName,
				TTLSeconds: &ttl,
				Type:       "A",
				RRData:     []string{value},
				DNSZone:    zone,
			},
		}
	}
	managedZone := func(name, domain string) *globalnetworkingv1.ManagedDNSZone {
		return &globalnetworkingv1.ManagedDNSZone{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: projectID},
			Spec:       globalnetworkingv1.ManagedDNSZoneSpec{DNSName: domain},
		}
	}

	tests := []struct {
		name     string
		existing []client.Object
		zone     *string
		want     *globalnetworkingv1.ResourceRecordSet
	}{
		{
			name: "move hashed record set when a more specific managed zone appears",
			existing: []client.Object{
				recordSet(hashedName, "short-test-zone", "1.2.3.4"),
				managedZone("short-test-zone", "test-zone"),
				managedZone("long-test-zone", "gdc.test-zone"),
			},
			want: recordSet(hashedName, "long-test-zone", "5.6.7.8"),
		},
		{
			name:     "move hashed record set when spec.zone changes",
			existing: []client.Object{recordSet(hashedName, "old-zone", "1.2.3.4")},
			zone:     ptr.To("new-zone"),
			want:     recordSet(hashedName, "new-zone", "5.6.7.8"),
		},
		{
			name:     "adopt legacy record set from another zone",
			existing: []client.Object{recordSet(legacyName, "old-zone", "1.2.3.4")},
			zone:     ptr.To("new-zone"),
			want:     recordSet(legacyName, "new-zone", "5.6.7.8"),
		},
		{
			name: "keep legacy record set and delete hashed twin",
			existing: []client.Object{
				recordSet(legacyName, "new-zone", "1.2.3.4"),
				recordSet(hashedName, "new-zone", "9.9.9.9"),
			},
			zone: ptr.To("new-zone"),
			want: recordSet(legacyName, "new-zone", "5.6.7.8"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(tt.existing, providerSecret)...).Build()
			a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
			a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
				return fakeClient, projectID, nil
			}
			dns := &extensionsv1alpha1.DNSRecord{
				Spec: extensionsv1alpha1.DNSRecordSpec{
					Name:       dnsName,
					Zone:       tt.zone,
					SecretRef:  secretRef,
					RecordType: extensionsv1alpha1.DNSRecordTypeA,
					Values:     []string{"5.6.7.8"},
				},
			}
			if err := a.Reconcile(context.Background(), logr.Discard(), dns, nil); err != nil {
				t.Fatalf("actuator.Reconcile() error = %v", err)
			}
			got := &globalnetworkingv1.ResourceRecordSetList{}
			if err := fakeClient.List(context.Background(), got); err != nil {
				t.Fatalf("resourcerecordset list() error = %v", err)
			}
			want := []globalnetworkingv1.ResourceRecordSet{*tt.want}
			if diff := cmp.Diff(want, got.Items, cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion", "UID", "CreationTimestamp")); diff != "" {
				t.Fatalf("Unexpected record sets (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("keep hashed twin and requeue while legacy record set is terminating", func(t *testing.T) {
		ctx := context.Background()
		terminatingLegacy := recordSet(legacyName, "new-zone", "1.2.3.4")
		terminatingLegacy.DeletionTimestamp = ptr.To(metav1.Now())
		terminatingLegacy.Finalizers = []string{"networking.gdc.goog/finalizer"}
		healthyHashed := recordSet(hashedName, "new-zone", "9.9.9.9")

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingLegacy, healthyHashed, providerSecret).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			return fakeClient, projectID, nil
		}
		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       dnsName,
				Zone:       ptr.To("new-zone"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"5.6.7.8"},
			},
		}

		err := a.Reconcile(ctx, logr.Discard(), dns, nil)
		if err == nil {
			t.Fatal("expected RequeueAfterError while legacy record set is terminating, got nil")
		}
		var requeueErr *reconcilerutils.RequeueAfterError
		if !errors.As(err, &requeueErr) {
			t.Fatalf("expected *reconcilerutils.RequeueAfterError, got %T: %v", err, err)
		}
		if requeueErr.RequeueAfter != requeueAfterOnProviderError {
			t.Fatalf("RequeueAfter = %v, want %v", requeueErr.RequeueAfter, requeueAfterOnProviderError)
		}

		// The healthy hashed twin must stay intact and unmodified while the legacy record set terminates.
		gotHashed := &globalnetworkingv1.ResourceRecordSet{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: hashedName}, gotHashed); err != nil {
			t.Fatalf("expected healthy hashed record set to remain intact: %v", err)
		}
		if !gotHashed.DeletionTimestamp.IsZero() {
			t.Fatalf("healthy hashed record set must not be deleted while legacy record set is terminating")
		}
		if diff := cmp.Diff(healthyHashed.Spec, gotHashed.Spec); diff != "" {
			t.Fatalf("healthy hashed record set was modified (-want +got):\n%s", diff)
		}

		gotLegacy := &globalnetworkingv1.ResourceRecordSet{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: legacyName}, gotLegacy); err != nil {
			t.Fatalf("expected terminating legacy record set to still exist: %v", err)
		}
		if diff := cmp.Diff(terminatingLegacy.Spec, gotLegacy.Spec); diff != "" {
			t.Fatalf("terminating legacy record set was modified (-want +got):\n%s", diff)
		}

		// Simulate the legacy finalizer clearing so deletion completes.
		gotLegacy.Finalizers = nil
		if err := fakeClient.Update(ctx, gotLegacy); err != nil {
			t.Fatalf("clear legacy finalizer: %v", err)
		}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: legacyName}, &globalnetworkingv1.ResourceRecordSet{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected legacy record set to disappear after clearing finalizer, got err=%v", err)
		}

		// Next reconcile sees legacy is gone and updates the healthy hashed copy in place.
		if err := a.Reconcile(ctx, logr.Discard(), dns, nil); err != nil {
			t.Fatalf("reconcile after legacy deletion completed failed: %v", err)
		}
		got := &globalnetworkingv1.ResourceRecordSetList{}
		if err := fakeClient.List(ctx, got); err != nil {
			t.Fatalf("resourcerecordset list() error = %v", err)
		}
		want := []globalnetworkingv1.ResourceRecordSet{*recordSet(hashedName, "new-zone", "5.6.7.8")}
		if diff := cmp.Diff(want, got.Items, cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion", "UID", "CreationTimestamp")); diff != "" {
			t.Fatalf("Unexpected record sets after legacy deletion (-want +got):\n%s", diff)
		}
	})

	t.Run("requeue without creating hashed twin while sole legacy record set is terminating", func(t *testing.T) {
		ctx := context.Background()
		terminatingLegacy := recordSet(legacyName, "new-zone", "1.2.3.4")
		terminatingLegacy.DeletionTimestamp = ptr.To(metav1.Now())
		terminatingLegacy.Finalizers = []string{"networking.gdc.goog/finalizer"}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(terminatingLegacy, providerSecret).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			return fakeClient, projectID, nil
		}
		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       dnsName,
				Zone:       ptr.To("new-zone"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"5.6.7.8"},
			},
		}

		err := a.Reconcile(ctx, logr.Discard(), dns, nil)
		if err == nil {
			t.Fatal("expected RequeueAfterError while sole legacy record set is terminating, got nil")
		}
		var requeueErr *reconcilerutils.RequeueAfterError
		if !errors.As(err, &requeueErr) {
			t.Fatalf("expected *reconcilerutils.RequeueAfterError, got %T: %v", err, err)
		}
		if requeueErr.RequeueAfter != requeueAfterOnProviderError {
			t.Fatalf("RequeueAfter = %v, want %v", requeueErr.RequeueAfter, requeueAfterOnProviderError)
		}

		// Must not create a duplicate hashed copy while the legacy one is still terminating.
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: hashedName}, &globalnetworkingv1.ResourceRecordSet{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no hashed record set while legacy is terminating, got err=%v", err)
		}
		gotLegacy := &globalnetworkingv1.ResourceRecordSet{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: legacyName}, gotLegacy); err != nil {
			t.Fatalf("expected terminating legacy record set to still exist: %v", err)
		}
		if diff := cmp.Diff(terminatingLegacy.Spec, gotLegacy.Spec); diff != "" {
			t.Fatalf("terminating legacy record set was modified (-want +got):\n%s", diff)
		}

		// Once the legacy finalizer clears, the next reconcile creates the hashed record set cleanly.
		gotLegacy.Finalizers = nil
		if err := fakeClient.Update(ctx, gotLegacy); err != nil {
			t.Fatalf("clear legacy finalizer: %v", err)
		}
		if err := a.Reconcile(ctx, logr.Discard(), dns, nil); err != nil {
			t.Fatalf("reconcile after legacy deletion completed failed: %v", err)
		}
		got := &globalnetworkingv1.ResourceRecordSetList{}
		if err := fakeClient.List(ctx, got); err != nil {
			t.Fatalf("resourcerecordset list() error = %v", err)
		}
		want := []globalnetworkingv1.ResourceRecordSet{*recordSet(hashedName, "new-zone", "5.6.7.8")}
		if diff := cmp.Diff(want, got.Items, cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion", "UID", "CreationTimestamp")); diff != "" {
			t.Fatalf("Unexpected record sets after legacy deletion (-want +got):\n%s", diff)
		}
	})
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

	t.Run("terminating legacy apex does not block colliding wildcard", func(t *testing.T) {
		ctx := context.Background()
		terminatingApex := legacyApexRRS.DeepCopy()
		terminatingApex.DeletionTimestamp = ptr.To(metav1.Now())
		terminatingApex.Finalizers = []string{"networking.gdc.goog/finalizer"}

		fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, terminatingApex).Build()
		act := NewActuator(gdcfake.NewManager(fc)).(*actuator)
		act.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			return fc, projectID, nil
		}

		if err := act.Reconcile(ctx, logr.Discard(), wildcardDNS, nil); err != nil {
			t.Fatalf("expected colliding wildcard reconcile to succeed while non-matching legacy apex terminates, got %v", err)
		}
		gotWildcardRRS := &globalnetworkingv1.ResourceRecordSet{}
		if err := fc.Get(ctx, hashedWildcardKey, gotWildcardRRS); err != nil {
			t.Fatalf("get hashed wildcard RRS: %v", err)
		}
		if gotWildcardRRS.Spec.Name != "*.example.com" || !cmp.Equal(gotWildcardRRS.Spec.RRData, []string{"192.0.2.2"}) {
			t.Fatalf("unexpected wildcard RRS spec: %+v", gotWildcardRRS.Spec)
		}
		gotApex := &globalnetworkingv1.ResourceRecordSet{}
		if err := fc.Get(ctx, client.ObjectKeyFromObject(terminatingApex), gotApex); err != nil {
			t.Fatalf("terminating legacy apex RRS should still exist: %v", err)
		}
		if diff := cmp.Diff(terminatingApex.Spec, gotApex.Spec); diff != "" {
			t.Fatalf("terminating legacy apex RRS was modified (-want +got):\n%s", diff)
		}
	})
}

// Test_actuator_RollbackDeleteLeavesOrphanedHashedRecordSet documents and verifies the
// rollback-then-delete sequence:
//  1. The new controller reconciles a DNSRecord and creates a hashed ResourceRecordSet.
//  2. The controller is rolled back to a pre-hash version and the DNSRecord is deleted before
//     upgrading again. Because the old controller only deletes the legacy unhashed name, it gets
//     NotFound, returns success, and leaves the hashed ResourceRecordSet orphaned in GDC with no
//     DNSRecord left to trigger another reconcile.
//  3. Recovery works either by upgrading back and reconciling a DNSRecord for the same name and
//     type (re-adopting the orphaned hashed ResourceRecordSet in place), or by deleting the
//     orphaned ResourceRecordSet directly in the GDC project.
func Test_actuator_RollbackDeleteLeavesOrphanedHashedRecordSet(t *testing.T) {
	scheme := newTestScheme()
	projectID := "prj"
	secretRef := corev1.SecretReference{Name: "my-secret", Namespace: "default"}
	providerSecret := createCloudProviderSecret(t, secretRef)
	dnsName := "rollback.gdc.test-zone"
	hashedName := GetDNSRecordSetName("A", dnsName)
	legacyName := legacyDNSRecordSetName("A", dnsName)

	// simulatePreHashDelete mirrors the pre-hash controller's deleteRRS, which only looked up
	// and deleted the legacy unhashed ResourceRecordSet name and ignored NotFound.
	simulatePreHashDelete := func(ctx context.Context, c client.Client, dns *extensionsv1alpha1.DNSRecord) error {
		legacyObj := &globalnetworkingv1.ResourceRecordSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      legacyDNSRecordSetName(string(dns.Spec.RecordType), dns.Spec.Name),
				Namespace: projectID,
			},
		}
		return client.IgnoreNotFound(c.Delete(ctx, legacyObj))
	}

	setupOrphanedHashedRRS := func(t *testing.T) (client.Client, *actuator, *extensionsv1alpha1.DNSRecord) {
		t.Helper()
		ctx := context.Background()
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret).Build()
		a := NewActuator(gdcfake.NewManager(fakeClient)).(*actuator)
		a.getClientAndProject = func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
			return fakeClient, projectID, nil
		}

		dns := &extensionsv1alpha1.DNSRecord{
			Spec: extensionsv1alpha1.DNSRecordSpec{
				Name:       dnsName,
				Zone:       ptr.To("zone-1"),
				SecretRef:  secretRef,
				RecordType: extensionsv1alpha1.DNSRecordTypeA,
				Values:     []string{"192.0.2.10"},
			},
		}

		// Step 1: Create DNSRecord with the new controller -> hashed ResourceRecordSet is created.
		if err := a.Reconcile(ctx, logr.Discard(), dns, nil); err != nil {
			t.Fatalf("new controller Reconcile failed: %v", err)
		}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: legacyName}, &globalnetworkingv1.ResourceRecordSet{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected no legacy ResourceRecordSet, got err=%v", err)
		}

		// Step 2: Roll back to the old controller and delete the DNSRecord before upgrading again.
		// The old controller deletes legacyName (NotFound -> success) and leaves the hashed RRS behind.
		if err := simulatePreHashDelete(ctx, fakeClient, dns); err != nil {
			t.Fatalf("old controller Delete returned unexpected error: %v", err)
		}

		orphan := &globalnetworkingv1.ResourceRecordSet{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: hashedName}, orphan); err != nil {
			t.Fatalf("expected orphaned hashed ResourceRecordSet %s to remain after rollback delete: %v", hashedName, err)
		}
		if orphan.Spec.Name != dnsName || orphan.Spec.Type != "A" || !cmp.Equal(orphan.Spec.RRData, []string{"192.0.2.10"}) {
			t.Fatalf("unexpected orphaned hashed ResourceRecordSet spec: %+v", orphan.Spec)
		}
		return fakeClient, a, dns
	}

	t.Run("re-upgrade and recreate DNSRecord re-adopts orphaned hashed record set in place", func(t *testing.T) {
		ctx := context.Background()
		fakeClient, a, dns := setupOrphanedHashedRRS(t)

		before := &globalnetworkingv1.ResourceRecordSet{}
		if err := fakeClient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: hashedName}, before); err != nil {
			t.Fatalf("get orphaned hashed RRS: %v", err)
		}

		recreatedDNS := dns.DeepCopy()
		recreatedDNS.Spec.Values = []string{"192.0.2.20"}
		if err := a.Reconcile(ctx, logr.Discard(), recreatedDNS, nil); err != nil {
			t.Fatalf("reconcile recreated DNSRecord after re-upgrade failed: %v", err)
		}

		rrsList := &globalnetworkingv1.ResourceRecordSetList{}
		if err := fakeClient.List(ctx, rrsList); err != nil {
			t.Fatalf("list RRS: %v", err)
		}
		if len(rrsList.Items) != 1 {
			t.Fatalf("expected 1 ResourceRecordSet after re-adoption, got %d", len(rrsList.Items))
		}
		adopted := rrsList.Items[0]
		if adopted.Name != hashedName || adopted.Spec.Name != dnsName || adopted.Spec.Type != "A" || !cmp.Equal(adopted.Spec.RRData, []string{"192.0.2.20"}) {
			t.Fatalf("unexpected re-adopted ResourceRecordSet: name=%q spec=%+v", adopted.Name, adopted.Spec)
		}
		if adopted.ResourceVersion == before.ResourceVersion {
			t.Fatalf("expected orphaned ResourceRecordSet to be updated in place, ResourceVersion stayed %q", adopted.ResourceVersion)
		}

		if err := a.Delete(ctx, logr.Discard(), recreatedDNS, nil); err != nil {
			t.Fatalf("delete recreated DNSRecord failed: %v", err)
		}
		rrsList = &globalnetworkingv1.ResourceRecordSetList{}
		if err := fakeClient.List(ctx, rrsList); err != nil {
			t.Fatalf("list RRS after delete: %v", err)
		}
		if len(rrsList.Items) != 0 {
			t.Fatalf("expected 0 ResourceRecordSets after deleting recreated DNSRecord, got %d", len(rrsList.Items))
		}
	})

	t.Run("direct cleanup removes orphaned hashed record set and allows clean subsequent lifecycle", func(t *testing.T) {
		ctx := context.Background()
		fakeClient, a, dns := setupOrphanedHashedRRS(t)

		// Operator removes the orphaned hashed ResourceRecordSet directly in the GDC project.
		if err := fakeClient.Delete(ctx, &globalnetworkingv1.ResourceRecordSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      hashedName,
				Namespace: projectID,
			},
		}); err != nil {
			t.Fatalf("direct delete of orphaned ResourceRecordSet failed: %v", err)
		}

		rrsList := &globalnetworkingv1.ResourceRecordSetList{}
		if err := fakeClient.List(ctx, rrsList); err != nil {
			t.Fatalf("list RRS after manual cleanup: %v", err)
		}
		if len(rrsList.Items) != 0 {
			t.Fatalf("expected 0 ResourceRecordSets after manual cleanup, got %d", len(rrsList.Items))
		}

		// Re-upgrading and recreating/deleting a DNSRecord for the same name works cleanly.
		recreatedDNS := dns.DeepCopy()
		recreatedDNS.Spec.Values = []string{"192.0.2.30"}
		if err := a.Reconcile(ctx, logr.Discard(), recreatedDNS, nil); err != nil {
			t.Fatalf("reconcile recreated DNSRecord failed: %v", err)
		}
		if err := a.Delete(ctx, logr.Discard(), recreatedDNS, nil); err != nil {
			t.Fatalf("delete recreated DNSRecord failed: %v", err)
		}
		rrsList = &globalnetworkingv1.ResourceRecordSetList{}
		if err := fakeClient.List(ctx, rrsList); err != nil {
			t.Fatalf("list RRS after recreated lifecycle: %v", err)
		}
		if len(rrsList.Items) != 0 {
			t.Fatalf("expected 0 ResourceRecordSets remaining, got %d", len(rrsList.Items))
		}
	})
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

	t.Run("shoot cluster whose CloudProfile lacks endpoint or CA keeps using gdch-config in secret", func(t *testing.T) {
		incompleteClusters := []struct {
			name    string
			cluster *extensionscontroller.Cluster
		}{
			{
				name:    "empty caData",
				cluster: createGDCCluster(t, gdc.Type, "https://global-api.cloudprofile.example.com", ""),
			},
			{
				name:    "empty globalManagementAPI",
				cluster: createGDCCluster(t, gdc.Type, "", cpCA),
			},
		}

		for _, tc := range incompleteClusters {
			t.Run(tc.name, func(t *testing.T) {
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

				dns := &extensionsv1alpha1.DNSRecord{
					Spec: extensionsv1alpha1.DNSRecordSpec{
						Name:       "api.shoot.example.com",
						Zone:       ptr.To("zone-1"),
						SecretRef:  secretRef,
						RecordType: extensionsv1alpha1.DNSRecordTypeA,
						Values:     []string{"192.0.2.1"},
					},
				}
				if err := a.Reconcile(context.Background(), logr.Discard(), dns, tc.cluster); err != nil {
					t.Fatalf("Reconcile failed: %v", err)
				}
				if capturedCfg == nil || capturedCfg.OrgClusterURL != "https://global-api.secret.example.com" || capturedCfg.CAData != validCA {
					t.Fatalf("Reconcile did not use gdch-config from secret, got %+v", capturedCfg)
				}

				capturedCfg = nil
				if err := a.Delete(context.Background(), logr.Discard(), dns, tc.cluster); err != nil {
					t.Fatalf("Delete failed: %v", err)
				}
				if capturedCfg == nil || capturedCfg.OrgClusterURL != "https://global-api.secret.example.com" || capturedCfg.CAData != validCA {
					t.Fatalf("Delete did not use gdch-config from secret, got %+v", capturedCfg)
				}
			})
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
	hashedRRSInOtherZone := hashedRRS.DeepCopy()
	hashedRRSInOtherZone.Spec.DNSZone = "other-zone"
	legacyTwinInOtherZone := hashedRRSInOtherZone.DeepCopy()
	legacyTwinInOtherZone.Name = legacyDNSRecordSetName("A", "hashed.gdc.test-zone")
	hashedDNSRecord := &extensionsv1alpha1.DNSRecord{
		Spec: extensionsv1alpha1.DNSRecordSpec{
			Name:       "hashed.gdc.test-zone",
			Zone:       ptr.To("test-zone"),
			RecordType: extensionsv1alpha1.DNSRecordTypeA,
			SecretRef:  secretRef,
			Values:     []string{"1.2.3.4"},
		},
	}
	type args struct {
		ctx context.Context
		log logr.Logger
		dns *extensionsv1alpha1.DNSRecord
	}
	tests := []struct {
		name        string
		client      client.Client
		args        args
		forceDelete bool
	}{
		{
			name:   "delete hashed record set after spec.zone changed",
			client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, hashedRRSInOtherZone.DeepCopy()).Build(),
			args:   args{ctx: context.Background(), log: logr.Logger{}, dns: hashedDNSRecord},
		},
		{
			name:        "force delete hashed record set after spec.zone changed",
			client:      fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, hashedRRSInOtherZone.DeepCopy()).Build(),
			args:        args{ctx: context.Background(), log: logr.Logger{}, dns: hashedDNSRecord},
			forceDelete: true,
		},
		{
			name:   "delete hashed and legacy twins in different zones",
			client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(providerSecret, hashedRRS.DeepCopy(), legacyTwinInOtherZone).Build(),
			args:   args{ctx: context.Background(), log: logr.Logger{}, dns: hashedDNSRecord},
		},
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
			deleteFn := a.Delete
			if tt.forceDelete {
				deleteFn = a.ForceDelete
			}
			if err := deleteFn(tt.args.ctx, tt.args.log, tt.args.dns, nil); err != nil {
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
