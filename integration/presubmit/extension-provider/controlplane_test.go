// Copyright 2026 Google LLC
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
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"

	resourcemanagerconfigv1alpha1 "github.com/gardener/gardener/pkg/apis/config/resourcemanager/v1alpha1"
	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	resourcesv1alpha1 "github.com/gardener/gardener/pkg/apis/resources/v1alpha1"
	"github.com/gardener/gardener/pkg/component/gardener/resourcemanager"
	"github.com/gardener/gardener/pkg/controllerutils"
	"github.com/gardener/gardener/pkg/resourcemanager/controller/garbagecollector/references"
	"github.com/gardener/gardener/pkg/utils"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	k8sjson "k8s.io/apimachinery/pkg/runtime/serializer/json"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/auth"
	"github.com/gardener/gardener-extension-provider-gdc/integration/pkg/kubernetes"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc/v1alpha1"

	cpactuator "github.com/gardener/gardener/extensions/pkg/controller/controlplane/genericactuator"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
)

const (
	yamlDecoderBufferSize                  = 4096
	kindConfigMap                          = "ConfigMap"
	cloudProviderConfig                    = "cloud-provider-config"
	legacyInfraClusterKubeconfigSecretName = "infra-cluster-kubeconfig"
	kubeconfigSecretPrefix                 = legacyInfraClusterKubeconfigSecretName + "-"
	csiKeyVolumeName                       = "infra-cluster-serviceaccount"
	csiKeySecretPrefix                     = csiKeyVolumeName + "-"
	csiControllerDeploymentName            = "kubevirt-csi-controller"
	csiKeyMountPath                        = "/var/run/secrets/" + csiKeyVolumeName
	csiKeyFileName                         = "serviceaccount.json"
	expectedCSIKeyFileArg                  = "--key-file=" + csiKeyMountPath + "/" + csiKeyFileName
)

type controlPlaneTestFixture struct {
	*commonTestFixture

	controlPlaneNamespace string
	availableZones        []string
}

func (f *controlPlaneTestFixture) test(t *testing.T) {
	ctx := context.Background()

	// Create a dedicated, isolated vcluster client for this subtest
	f.vucClient = f.NewVClusterClient(t)

	if f.controlPlaneNamespace == "" {
		t.Fatalf("controlPlaneNamespace is not set")
	}

	// Create unique namespace for the ControlPlane object
	if err := f.vucClient.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: f.controlPlaneNamespace,
		},
	}); err != nil {
		t.Fatalf("cannot create namespace for controlplane test %v", err)
	}
	t.Cleanup(func() {
		if err := f.vucClient.Delete(ctx, &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: f.controlPlaneNamespace,
			},
		}); err != nil {
			t.Fatalf("cannot delete namespace for controlplane test %v", err)
		}
	})

	// Deploy ResourceManager CRDs
	f.deployResourceManagerCRDs(t, ctx)

	t.Run("ControlPlaneCreation", func(t *testing.T) {
		// Arrange
		sa, err := os.ReadFile(*safile)
		if err != nil {
			t.Fatalf("cannot read service account file %v", err)
		}
		rawGDCHConfig, err := json.Marshal(f.gdchConfig)
		if err != nil {
			t.Fatalf("cannot marshal gdch-config %v", err)
		}
		saSecretName := "sa-" + ptr.Deref(commitHash, "")
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      saSecretName,
				Namespace: f.controlPlaneNamespace,
			},
			Data: map[string][]byte{
				"serviceaccount.json": sa,
				"gdch-config":         rawGDCHConfig,
			},
		}
		if err := f.vucClient.Create(ctx, secret); err != nil {
			t.Fatalf("unable to create Secret for controlplane test %v", err)
		}
		t.Cleanup(func() {
			if err := f.vucClient.Delete(ctx, secret); err != nil {
				t.Fatalf("unable to delete Secret for controlplane test %v", err)
			}
		})
		// Create Cluster resource
		zones := []*v1alpha1.ZoneEndpoints{}
		for _, z := range f.availableZones {
			zones = append(zones, &v1alpha1.ZoneEndpoints{
				Name:              z,
				ManagementAPI:     fmt.Sprintf("https://management-kube.apiserver.%s.%s.%s", *org, z, *labURL),
				InfrastructureAPI: fmt.Sprintf("https://infra-kube.apiserver.%s.%s.%s", *org, z, *labURL),
			})
		}
		gdchCloudProfile := &v1alpha1.CloudProfileConfig{
			OrgConfig: &v1alpha1.OrgConfig{
				OrgName:             *org,
				CAData:              f.gdchConfig.CAData,
				GlobalManagementAPI: fmt.Sprintf("https://global-api.%s.%s.%s", *org, *zone, *labURL),
				Zones:               zones,
			},
		}
		cluster := &extensionsv1alpha1.Cluster{
			TypeMeta: metav1.TypeMeta{},
			ObjectMeta: metav1.ObjectMeta{
				Name: f.controlPlaneNamespace,
			},
			Spec: extensionsv1alpha1.ClusterSpec{
				Seed: &runtime.RawExtension{Raw: encode(t, &gardencorev1beta1.Seed{})},
				Shoot: runtime.RawExtension{Raw: encode(t, &gardencorev1beta1.Shoot{
					Spec: gardencorev1beta1.ShootSpec{
						Kubernetes: gardencorev1beta1.Kubernetes{
							// Same version as the Standard User Cluster
							Version: k8sVersion(),
						},
					},
				})},
				CloudProfile: runtime.RawExtension{
					Raw: encode(t, &gardencorev1beta1.CloudProfile{
						Spec: gardencorev1beta1.CloudProfileSpec{
							ProviderConfig: &runtime.RawExtension{
								Raw: encode(t, gdchCloudProfile),
							},
						},
					}),
				},
			},
		}
		if err := f.vucClient.Create(ctx, cluster); err != nil {
			t.Fatalf("unable to create Cluster obj %v", err)
		}
		t.Cleanup(func() {
			if err := f.vucClient.Delete(ctx, cluster); err != nil {
				t.Fatalf("unable to delete Cluster obj %v", err)
			}
		})

		// The shoot of this test uses the first two available zones, like the multi-zone Infrastructure tests.
		// The ControlPlane gets them from the status of the Infrastructure, as gardenlet passes it in production.
		activeZones := f.availableZones
		if len(activeZones) > 2 {
			activeZones = activeZones[:2]
		}
		infraStatus := &v1alpha1.InfrastructureStatus{
			TypeMeta: metav1.TypeMeta{
				APIVersion: v1alpha1.SchemeGroupVersion.String(),
				Kind:       "InfrastructureStatus",
			},
		}
		for _, z := range activeZones {
			infraStatus.Networks.Zones = append(infraStatus.Networks.Zones, v1alpha1.Zones{Name: z, Subnet: "test-subnet-" + z})
		}

		// Pre-create a legacy unversioned kubeconfig Secret, a dummy CSI Deployment, and a dummy old Pod
		// mounting it so we can verify that the controller preserves the legacy Secret across the migration
		// until rollout completes and deletes it on the subsequent reconcile.
		legacyKubeconfigData := map[string][]byte{
			"us-west6-a": []byte("legacy-kubeconfig"),
		}
		legacyKubeconfigSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      legacyInfraClusterKubeconfigSecretName,
				Namespace: f.controlPlaneNamespace,
			},
			Data: maps.Clone(legacyKubeconfigData),
		}
		if err := f.vucClient.Create(ctx, legacyKubeconfigSecret); err != nil {
			t.Fatalf("unable to create legacy kubeconfig Secret: %v", err)
		}
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(f.vucClient.Delete(ctx, legacyKubeconfigSecret)); err != nil {
				t.Errorf("unable to delete legacy kubeconfig Secret: %v", err)
			}
		})

		legacyDeployment := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      csiControllerDeploymentName,
				Namespace: f.controlPlaneNamespace,
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To[int32](0),
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "kubevirt-csi-driver", "role": "controller"},
				},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "kubevirt-csi-driver", "role": "controller"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "csi-driver", Image: "registry.k8s.io/pause:3.9"},
						},
						Volumes: []corev1.Volume{
							{
								Name: legacyInfraClusterKubeconfigSecretName,
								VolumeSource: corev1.VolumeSource{
									Secret: &corev1.SecretVolumeSource{
										SecretName: legacyInfraClusterKubeconfigSecretName,
									},
								},
							},
						},
					},
				},
			},
		}
		if err := f.vucClient.Create(ctx, legacyDeployment); err != nil {
			t.Fatalf("unable to create dummy legacy CSI Deployment: %v", err)
		}
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(f.vucClient.Delete(ctx, legacyDeployment)); err != nil {
				t.Errorf("unable to delete dummy legacy CSI Deployment: %v", err)
			}
		})

		legacyPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      csiControllerDeploymentName + "-legacy",
				Namespace: f.controlPlaneNamespace,
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				NodeSelector:  map[string]string{"gardener.cloud/test-unschedulable": "true"},
				Containers: []corev1.Container{
					{Name: "csi-driver", Image: "registry.k8s.io/pause:3.9"},
				},
				Volumes: []corev1.Volume{
					{
						Name: legacyInfraClusterKubeconfigSecretName,
						VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{
								SecretName: legacyInfraClusterKubeconfigSecretName,
							},
						},
					},
				},
			},
		}
		if err := f.vucClient.Create(ctx, legacyPod); err != nil {
			t.Fatalf("unable to create dummy legacy CSI Pod: %v", err)
		}
		t.Cleanup(func() {
			if err := client.IgnoreNotFound(f.vucClient.Delete(ctx, legacyPod)); err != nil {
				t.Errorf("unable to delete dummy legacy CSI Pod: %v", err)
			}
		})

		// Action
		cp := &extensionsv1alpha1.ControlPlane{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "controlplane-" + *commitHash,
				Namespace: f.controlPlaneNamespace,
			},
			Spec: extensionsv1alpha1.ControlPlaneSpec{
				DefaultSpec: extensionsv1alpha1.DefaultSpec{
					Type: "gdch",
				},
				Region: *region,
				SecretRef: corev1.SecretReference{
					Name:      saSecretName,
					Namespace: f.controlPlaneNamespace,
				},
				InfrastructureProviderStatus: &runtime.RawExtension{Raw: encode(t, infraStatus)},
			},
		}
		if err := f.vucClient.Create(ctx, cp); err != nil {
			t.Fatalf("failed to create ControlPlane %v", err)
		}

		// Bypass ManagedResource reconciliation since gardener-resource-manager is not running in vuc.
		// This asynchronously waits for ManagedResource secrets and manually applies the resources they contain.
		go f.bypassManagedResourceReconciliation(ctx, t)
		t.Cleanup(func() {
			t.Logf(`cleaning up controlplane object "%s/%s"`, cp.Namespace, cp.Name)
			if err := f.vucClient.Delete(ctx, cp); err != nil {
				if apierrors.IsNotFound(err) {
					return
				}
				t.Fatalf("cannot delete controlplane object %v", err)
			}
			if err := wait.PollUntilContextTimeout(ctx, 5*time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
				if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
					if apierrors.IsNotFound(err) {
						return true, nil
					}
					return false, err
				}
				return false, nil
			}); err != nil {
				t.Fatalf("error waiting for controlplane object to be deleted: %v", err)
			}
		})

		// Assert
		controlplaneList := &extensionsv1alpha1.ControlPlaneList{}
		listOptions := []client.ListOption{
			client.InNamespace(f.controlPlaneNamespace),
			client.MatchingFields{"metadata.name": cp.Name},
		}
		if err := kubernetes.WaitForCondition[*extensionsv1alpha1.ControlPlane](ctx, 5*time.Minute, func() (watch.Interface, error) {
			return f.vucClient.Watch(ctx, controlplaneList, listOptions...)
		}, func(obj *extensionsv1alpha1.ControlPlane) bool {
			t.Logf("Waiting for %q, LastError: %q",
				obj.Name,
				ptr.Deref(obj.Status.LastError, gardencorev1beta1.LastError{}).Description)
			lastOptState := ptr.Deref(obj.Status.LastOperation, gardencorev1beta1.LastOperation{}).State
			return lastOptState == gardencorev1beta1.LastOperationStateSucceeded
		}); err != nil {
			t.Fatalf("ControlPlane is not Succeeded in 5 minutes %v", err)
		}

		kcSecretName := f.assertCSIControllerSeedManifests(ctx, t, sa, zones, activeZones)

		// Verify legacy Secret/infra-cluster-kubeconfig is retained untouched with the GC label
		// and the dummy old Pod carries the GRM reference annotation.
		gotLegacySecret := &corev1.Secret{}
		if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(legacyKubeconfigSecret), gotLegacySecret); err != nil {
			t.Fatalf("expected legacy Secret/%s to be retained while old CSI Pod exists, got err: %v", legacyInfraClusterKubeconfigSecretName, err)
		}
		if !maps.EqualFunc(gotLegacySecret.Data, legacyKubeconfigData, bytes.Equal) {
			t.Errorf("legacy Secret/%s data was modified during rollout migration", legacyInfraClusterKubeconfigSecretName)
		}
		if got := gotLegacySecret.Labels[references.LabelKeyGarbageCollectable]; got != references.LabelValueGarbageCollectable {
			t.Errorf("legacy Secret/%s label %q = %q, want %q", legacyInfraClusterKubeconfigSecretName, references.LabelKeyGarbageCollectable, got, references.LabelValueGarbageCollectable)
		}

		gotLegacyPod := &corev1.Pod{}
		if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(legacyPod), gotLegacyPod); err != nil {
			t.Fatalf("failed to get dummy legacy CSI Pod %q: %v", legacyPod.Name, err)
		}
		legacyRefKey := references.AnnotationKey(references.KindSecret, legacyInfraClusterKubeconfigSecretName)
		if got := gotLegacyPod.Annotations[legacyRefKey]; got != legacyInfraClusterKubeconfigSecretName {
			t.Errorf("dummy legacy CSI Pod %q annotation %q = %q, want %q", legacyPod.Name, legacyRefKey, got, legacyInfraClusterKubeconfigSecretName)
		}

		// Simulate rollout completion: migrate Deployment to the versioned kubeconfig Secret and remove the old Pod.
		if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(legacyDeployment), legacyDeployment); err != nil {
			t.Fatalf("failed to refresh dummy CSI Deployment: %v", err)
		}
		deployPatch := client.MergeFrom(legacyDeployment.DeepCopy())
		legacyDeployment.Spec.Template.Spec.Volumes[0].Secret.SecretName = kcSecretName
		if err := f.vucClient.Patch(ctx, legacyDeployment, deployPatch); err != nil {
			t.Fatalf("failed to update dummy CSI Deployment to versioned Secret %q: %v", kcSecretName, err)
		}

		if err := f.vucClient.Delete(ctx, legacyPod); err != nil && !apierrors.IsNotFound(err) {
			t.Fatalf("failed to delete dummy legacy CSI Pod: %v", err)
		}
		if err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 1*time.Minute, true, func(ctx context.Context) (bool, error) {
			err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(legacyPod), &corev1.Pod{})
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}); err != nil {
			t.Fatalf("timed out waiting for dummy legacy CSI Pod %q to be deleted: %v", legacyPod.Name, err)
		}

		// Trigger ControlPlane re-reconciliation. The test extension runs with ignoreOperationAnnotation=true,
		// so we bump spec generation via equivalent default Storage settings in addition to setting the operation annotation.
		if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(cp), cp); err != nil {
			t.Fatalf("failed to refresh ControlPlane %s/%s: %v", cp.Namespace, cp.Name, err)
		}
		oldGeneration := cp.Generation
		cpPatch := client.MergeFrom(cp.DeepCopy())
		cp.Spec.ProviderConfig = &runtime.RawExtension{
			Raw: encode(t, &v1alpha1.ControlPlaneConfig{
				TypeMeta: metav1.TypeMeta{
					APIVersion: v1alpha1.SchemeGroupVersion.String(),
					Kind:       "ControlPlaneConfig",
				},
				Storage: &v1alpha1.Storage{
					ManagedDefaultStorageClass:        ptr.To(true),
					ManagedDefaultVolumeSnapshotClass: ptr.To(true),
				},
			}),
		}
		if cp.Annotations == nil {
			cp.Annotations = map[string]string{}
		}
		cp.Annotations[v1beta1constants.GardenerOperation] = v1beta1constants.GardenerOperationReconcile
		if err := f.vucClient.Patch(ctx, cp, cpPatch); err != nil {
			t.Fatalf("failed to trigger re-reconciliation of ControlPlane %s/%s: %v", cp.Namespace, cp.Name, err)
		}
		if cp.Generation <= oldGeneration {
			t.Fatalf("patching ControlPlane %s/%s spec did not increment generation (still %d)", cp.Namespace, cp.Name, cp.Generation)
		}

		if err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
			secretErr := f.vucClient.Get(ctx, client.ObjectKeyFromObject(legacyKubeconfigSecret), &corev1.Secret{})
			if secretErr == nil {
				t.Logf("Waiting for legacy Secret/%s to be deleted after rollout completion", legacyInfraClusterKubeconfigSecretName)
				return false, nil
			}
			if !apierrors.IsNotFound(secretErr) {
				return false, secretErr
			}
			currentCP := &extensionsv1alpha1.ControlPlane{}
			if err := f.vucClient.Get(ctx, client.ObjectKeyFromObject(cp), currentCP); err != nil {
				return false, err
			}
			if currentCP.Annotations[v1beta1constants.GardenerOperation] != "" {
				return false, nil
			}
			lastOp := ptr.Deref(currentCP.Status.LastOperation, gardencorev1beta1.LastOperation{})
			if lastOp.State != gardencorev1beta1.LastOperationStateSucceeded {
				t.Logf("Waiting for ControlPlane %q re-reconcile to succeed (state=%q, lastError=%q)",
					currentCP.Name, lastOp.State, ptr.Deref(currentCP.Status.LastError, gardencorev1beta1.LastError{}).Description)
				return false, nil
			}
			return true, nil
		}); err != nil {
			t.Fatalf("legacy Secret/%s was not deleted after ControlPlane re-reconcile: %v", legacyInfraClusterKubeconfigSecretName, err)
		}
	})
}

func (f *controlPlaneTestFixture) assertCSIControllerSeedManifests(ctx context.Context, t *testing.T, saBytes []byte, zones []*v1alpha1.ZoneEndpoints, activeZones []string) string {
	t.Helper()

	var parsedSA auth.ServiceAccount
	if err := json.Unmarshal(saBytes, &parsedSA); err != nil {
		t.Fatalf("failed to unmarshal service account JSON: %v", err)
	}

	// With active zones, the chart renders one kubeconfig entry per active zone, named after the zone, and no
	// entry for the other zones of the CloudProfile. This is the path of every shoot with an Infrastructure status.
	if len(activeZones) == 0 {
		t.Fatalf("no active zones in the infrastructureProviderStatus of the controlplane test")
	}
	wantInfraAPIs := map[string]string{}
	for _, name := range activeZones {
		i := slices.IndexFunc(zones, func(z *v1alpha1.ZoneEndpoints) bool { return z.Name == name })
		if i < 0 {
			t.Fatalf("active zone %q is not in the CloudProfile of the controlplane test", name)
		}
		wantInfraAPIs[name] = zones[i].InfrastructureAPI
	}

	mr := &resourcesv1alpha1.ManagedResource{}
	if err := f.vucClient.Get(ctx, client.ObjectKey{
		Name:      cpactuator.ControlPlaneSeedChartResourceName,
		Namespace: f.controlPlaneNamespace,
	}, mr); err != nil {
		t.Fatalf("failed to get ManagedResource %q: %v", cpactuator.ControlPlaneSeedChartResourceName, err)
	}
	if len(mr.Spec.SecretRefs) == 0 {
		t.Fatalf("ManagedResource %q has no secretRefs", cpactuator.ControlPlaneSeedChartResourceName)
	}

	var kubeconfigSecret, keySecret, csiDeployment *unstructured.Unstructured
	for _, ref := range mr.Spec.SecretRefs {
		secret := &corev1.Secret{}
		if err := f.vucClient.Get(ctx, client.ObjectKey{Name: ref.Name, Namespace: f.controlPlaneNamespace}, secret); err != nil {
			t.Fatalf("failed to get ManagedResource secret %q: %v", ref.Name, err)
		}

		for _, data := range secret.Data {
			objs, err := decodeManagedResourceManifest(data)
			if err != nil {
				t.Fatalf("failed to decode ManagedResource secret %q: %v", ref.Name, err)
			}
			for _, obj := range objs {
				switch {
				case obj.GetKind() == "Secret" && obj.GetName() == legacyInfraClusterKubeconfigSecretName:
					t.Errorf("ManagedResource %q must not render unversioned Secret/%s", cpactuator.ControlPlaneSeedChartResourceName, legacyInfraClusterKubeconfigSecretName)
				case obj.GetKind() == "Secret" && obj.GetName() == csiKeyVolumeName:
					t.Errorf("ManagedResource %q must not render unversioned Secret/%s", cpactuator.ControlPlaneSeedChartResourceName, csiKeyVolumeName)
				case obj.GetKind() == "Secret" && strings.HasPrefix(obj.GetName(), kubeconfigSecretPrefix):
					if kubeconfigSecret != nil {
						t.Fatalf("ManagedResource %q rendered multiple kubeconfig Secrets: %q and %q", cpactuator.ControlPlaneSeedChartResourceName, kubeconfigSecret.GetName(), obj.GetName())
					}
					kubeconfigSecret = &obj
				case obj.GetKind() == "Secret" && strings.HasPrefix(obj.GetName(), csiKeySecretPrefix):
					if keySecret != nil {
						t.Fatalf("ManagedResource %q rendered multiple service account Secrets: %q and %q", cpactuator.ControlPlaneSeedChartResourceName, keySecret.GetName(), obj.GetName())
					}
					keySecret = &obj
				case obj.GetKind() == "Deployment" && obj.GetName() == csiControllerDeploymentName:
					csiDeployment = &obj
				}
			}
		}
	}

	if kubeconfigSecret == nil {
		t.Fatalf("ManagedResource %q did not render versioned Secret/%s<hash>", cpactuator.ControlPlaneSeedChartResourceName, kubeconfigSecretPrefix)
	}
	if keySecret == nil {
		t.Fatalf("ManagedResource %q did not render versioned Secret/%s<hash>", cpactuator.ControlPlaneSeedChartResourceName, csiKeySecretPrefix)
	}
	if csiDeployment == nil {
		t.Fatalf("ManagedResource %q did not render Deployment/%s", cpactuator.ControlPlaneSeedChartResourceName, csiControllerDeploymentName)
	}

	assertVersionedSecretName(t, kubeconfigSecret.GetName(), kubeconfigSecretPrefix)
	assertVersionedSecretName(t, keySecret.GetName(), csiKeySecretPrefix)
	assertInfraClusterKubeconfigSecret(t, *kubeconfigSecret, &parsedSA, wantInfraAPIs, f.gdchConfig.CAData)
	assertCSIKeySecret(t, *keySecret, &parsedSA)
	assertCSIControllerDeployment(t, *csiDeployment, activeZones, kubeconfigSecret.GetName(), keySecret.GetName())

	return kubeconfigSecret.GetName()
}

func decodeManagedResourceManifest(data []byte) ([]unstructured.Unstructured, error) {
	var reader io.Reader = bytes.NewReader(data)
	if bytes.HasPrefix(data, []byte("\x1f\x8b")) {
		gzReader, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("create gzip reader: %w", err)
		}
		defer gzReader.Close()
		reader = gzReader
	}

	var objs []unstructured.Unstructured
	decoder := yaml.NewYAMLOrJSONDecoder(reader, yamlDecoderBufferSize)
	for {
		var obj unstructured.Unstructured
		err := decoder.Decode(&obj)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(obj.Object) == 0 {
			continue
		}
		objs = append(objs, obj)
	}
	return objs, nil
}

func assertVersionedSecretName(t *testing.T, name, prefix string) {
	t.Helper()
	suffix := strings.TrimPrefix(name, prefix)
	if len(suffix) != 8 {
		t.Errorf("Secret/%s suffix %q must be 8 hex chars", name, suffix)
		return
	}
	for i := range len(suffix) {
		c := suffix[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			t.Errorf("Secret/%s suffix %q must be lowercase hex", name, suffix)
			return
		}
	}
}

func assertImmutableGarbageCollectableUnstructuredSecret(t *testing.T, obj unstructured.Unstructured) {
	t.Helper()
	immutable, found, err := unstructured.NestedBool(obj.Object, "immutable")
	if err != nil || !found || !immutable {
		t.Errorf("Secret/%s must set immutable: true (found=%v, value=%v, err=%v)", obj.GetName(), found, immutable, err)
	}
	if got := obj.GetLabels()[references.LabelKeyGarbageCollectable]; got != references.LabelValueGarbageCollectable {
		t.Errorf("Secret/%s label %q = %q, want %q", obj.GetName(), references.LabelKeyGarbageCollectable, got, references.LabelValueGarbageCollectable)
	}
}

// assertInfraClusterKubeconfigSecret checks the kubeconfig of every entry of the versioned infra-cluster-kubeconfig Secret.
// wantInfraAPIs maps each expected entry to the infra cluster URL of its zone.
func assertInfraClusterKubeconfigSecret(t *testing.T, obj unstructured.Unstructured, sa *auth.ServiceAccount, wantInfraAPIs map[string]string, caData string) {
	t.Helper()

	secretName := obj.GetName()
	assertImmutableGarbageCollectableUnstructuredSecret(t, obj)

	dataMap, found, err := unstructured.NestedStringMap(obj.Object, "data")
	if err != nil || !found || len(dataMap) == 0 {
		t.Fatalf("Secret/%s has empty or invalid data (found=%v, err=%v)", secretName, found, err)
	}
	if gotKeys, wantKeys := slices.Sorted(maps.Keys(dataMap)), slices.Sorted(maps.Keys(wantInfraAPIs)); !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("Secret/%s has entries %q, want %q", secretName, gotKeys, wantKeys)
	}

	for key, b64Value := range dataMap {
		rawKC, err := base64.StdEncoding.DecodeString(b64Value)
		if err != nil {
			t.Fatalf("Secret/%s key %q is not valid base64: %v", secretName, key, err)
		}
		kc := string(rawKC)
		if !strings.Contains(kc, expectedCSIKeyFileArg) {
			t.Errorf("Secret/%s key %q missing %q", secretName, key, expectedCSIKeyFileArg)
		}
		if strings.Contains(kc, "--key-string") {
			t.Errorf("Secret/%s key %q must not contain --key-string", secretName, key)
		}
		if sa.PrivateKey != "" {
			if strings.Contains(kc, sa.PrivateKey) || strings.Contains(kc, base64.StdEncoding.EncodeToString([]byte(sa.PrivateKey))) {
				t.Errorf("Secret/%s key %q must not embed private key material", secretName, key)
			}
		}
		if wantInfraAPI, ok := wantInfraAPIs[key]; ok {
			assertInfraClusterKubeconfigExec(t, secretName, key, rawKC, wantInfraAPI, caData)
		}
	}
}

// assertInfraClusterKubeconfigExec checks that the kubeconfig targets the infra cluster of its zone and that
// the auth plugin gets the audience, the key file path and the CA, and nothing else.
// Failures name flags only, never values: a regression could put key material there.
func assertInfraClusterKubeconfigExec(t *testing.T, secretName, key string, rawKC []byte, wantInfraAPI, caData string) {
	t.Helper()

	kubeconfig, err := clientcmd.Load(rawKC)
	if err != nil {
		t.Errorf("Secret/%s key %q is not a valid kubeconfig", secretName, key)
		return
	}
	if len(kubeconfig.Clusters) != 1 || len(kubeconfig.AuthInfos) != 1 {
		t.Errorf("Secret/%s key %q has %d clusters and %d users, want one of each", secretName, key, len(kubeconfig.Clusters), len(kubeconfig.AuthInfos))
		return
	}
	for _, cluster := range kubeconfig.Clusters {
		if cluster.Server != wantInfraAPI {
			t.Errorf("Secret/%s key %q has server %q, want %q", secretName, key, cluster.Server, wantInfraAPI)
		}
	}
	for _, authInfo := range kubeconfig.AuthInfos {
		if authInfo.Exec == nil {
			t.Errorf("Secret/%s key %q has no exec auth plugin", secretName, key)
			continue
		}
		wantArgs := []string{"--audience=" + wantInfraAPI, expectedCSIKeyFileArg, "--ca-cert=" + caData}
		if !slices.Equal(authInfo.Exec.Args, wantArgs) {
			gotFlags := make([]string, 0, len(authInfo.Exec.Args))
			for _, arg := range authInfo.Exec.Args {
				name, _, _ := strings.Cut(arg, "=")
				if !slices.Contains([]string{"--audience", "--key-file", "--ca-cert"}, name) {
					name = "<unexpected argument>"
				}
				gotFlags = append(gotFlags, name)
			}
			t.Errorf("Secret/%s key %q: auth plugin args are %q, want exactly --audience of the zone's infra cluster, %s and --ca-cert of the CloudProfile", secretName, key, gotFlags, expectedCSIKeyFileArg)
		}
		if len(authInfo.Exec.Env) != 0 {
			t.Errorf("Secret/%s key %q must not pass environment variables to the auth plugin, got %d", secretName, key, len(authInfo.Exec.Env))
		}
	}
}

// assertCSIKeySecret checks that the versioned infra-cluster-serviceaccount Secret holds the file that --key-file names and
// that this file has exactly the five fields of the service account key which the auth plugin needs.
// Any other field of the operator's key, such as ca_cert_path, must not reach the plugin.
// Failures name fields only, never values.
func assertCSIKeySecret(t *testing.T, obj unstructured.Unstructured, sa *auth.ServiceAccount) {
	t.Helper()

	secretName := obj.GetName()
	assertImmutableGarbageCollectableUnstructuredSecret(t, obj)

	dataMap, found, err := unstructured.NestedStringMap(obj.Object, "data")
	if err != nil || !found {
		t.Fatalf("Secret/%s has no or invalid data (found=%v, err=%v)", secretName, found, err)
	}
	if gotKeys := slices.Sorted(maps.Keys(dataMap)); !slices.Equal(gotKeys, []string{csiKeyFileName}) {
		t.Fatalf("Secret/%s has entries %q, want only %q", secretName, gotKeys, csiKeyFileName)
	}
	rawKey, err := base64.StdEncoding.DecodeString(dataMap[csiKeyFileName])
	if err != nil {
		t.Fatalf("Secret/%s key %q is not valid base64", secretName, csiKeyFileName)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(rawKey, &fields); err != nil {
		t.Fatalf("Secret/%s key %q is not a JSON object", secretName, csiKeyFileName)
	}
	wantFields := []string{"name", "private_key", "private_key_id", "project", "token_uri"}
	if gotFields := slices.Sorted(maps.Keys(fields)); !slices.Equal(gotFields, wantFields) {
		t.Errorf("Secret/%s key %q has fields %q, want exactly %q", secretName, csiKeyFileName, gotFields, wantFields)
	}

	var got auth.ServiceAccount
	if err := json.Unmarshal(rawKey, &got); err != nil {
		t.Fatalf("Secret/%s key %q cannot be decoded as a service account key", secretName, csiKeyFileName)
	}
	for _, field := range []struct {
		name      string
		got, want string
	}{
		{"name", got.Name, sa.Name},
		{"project", got.Project, sa.Project},
		{"token_uri", got.TokenURI, sa.TokenURI},
		{"private_key_id", got.PrivateKeyID, sa.PrivateKeyID},
		{"private_key", got.PrivateKey, sa.PrivateKey},
	} {
		if field.got != field.want {
			t.Errorf("Secret/%s key %q: field %q differs from the service account key of the ControlPlane's Secret", secretName, csiKeyFileName, field.name)
		}
	}
}

// assertCSIControllerDeployment checks that the csi-driver container mounts the versioned kubeconfig and
// service account key Secrets, carries the GRM reference annotations, and reads the per-zone kubeconfigs.
func assertCSIControllerDeployment(t *testing.T, obj unstructured.Unstructured, activeZones []string, kcSecretName, keySecretName string) {
	t.Helper()

	dep := &appsv1.Deployment{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, dep); err != nil {
		t.Fatalf("failed to convert Deployment/%s: %v", csiControllerDeploymentName, err)
	}

	wantKCAnnotationKey := references.AnnotationKey(references.KindSecret, kcSecretName)
	wantKeyAnnotationKey := references.AnnotationKey(references.KindSecret, keySecretName)
	for _, target := range []struct {
		name        string
		annotations map[string]string
	}{
		{"Deployment", dep.Annotations},
		{"PodTemplate", dep.Spec.Template.Annotations},
	} {
		if got := target.annotations[wantKCAnnotationKey]; got != kcSecretName {
			t.Errorf("Deployment/%s %s annotation %q = %q, want %q", csiControllerDeploymentName, target.name, wantKCAnnotationKey, got, kcSecretName)
		}
		if got := target.annotations[wantKeyAnnotationKey]; got != keySecretName {
			t.Errorf("Deployment/%s %s annotation %q = %q, want %q", csiControllerDeploymentName, target.name, wantKeyAnnotationKey, got, keySecretName)
		}
	}

	var foundKCVolume, foundKeyVolume bool
	for _, vol := range dep.Spec.Template.Spec.Volumes {
		switch vol.Name {
		case legacyInfraClusterKubeconfigSecretName:
			if vol.Secret != nil && vol.Secret.SecretName == kcSecretName {
				foundKCVolume = true
			}
		case csiKeyVolumeName:
			if vol.Secret != nil && vol.Secret.SecretName == keySecretName && ptr.Deref(vol.Secret.DefaultMode, 0) == 0o444 {
				foundKeyVolume = true
			}
		}
	}
	if !foundKCVolume {
		t.Errorf("Deployment/%s missing %s volume referencing Secret/%s", csiControllerDeploymentName, legacyInfraClusterKubeconfigSecretName, kcSecretName)
	}
	if !foundKeyVolume {
		t.Errorf("Deployment/%s missing %s volume referencing Secret/%s with mode 0444", csiControllerDeploymentName, csiKeyVolumeName, keySecretName)
	}

	wantArgs := []string{
		"--infra-cluster-kubeconfig-dir=/var/run/secrets/infra-cluster-kubeconfig",
		"--volume-topology-values=" + strings.Join(activeZones, ","),
	}
	var foundMount bool
	for _, ctr := range dep.Spec.Template.Spec.Containers {
		if ctr.Name != "csi-driver" {
			continue
		}
		for _, want := range wantArgs {
			if !slices.Contains(ctr.Args, want) {
				t.Errorf("Deployment/%s csi-driver container is missing argument %q", csiControllerDeploymentName, want)
			}
		}
		if slices.ContainsFunc(ctr.Args, func(arg string) bool { return strings.HasPrefix(arg, "--infra-cluster-kubeconfig=") }) {
			t.Errorf("Deployment/%s csi-driver container uses the single-zone --infra-cluster-kubeconfig although zones are active", csiControllerDeploymentName)
		}
		for _, vm := range ctr.VolumeMounts {
			if vm.Name == csiKeyVolumeName && vm.MountPath == csiKeyMountPath && vm.ReadOnly {
				foundMount = true
				break
			}
		}
	}
	if !foundMount {
		t.Errorf("Deployment/%s csi-driver container missing read-only key mount at %q", csiControllerDeploymentName, csiKeyMountPath)
	}
}

func (f *controlPlaneTestFixture) deployResourceManagerCRDs(t *testing.T, ctx context.Context) {
	scheme := runtime.NewScheme()
	utilruntime.Must(resourcemanagerconfigv1alpha1.AddToScheme(scheme))
	utilruntime.Must(apiextensionsv1.AddToScheme(scheme))
	ser := k8sjson.NewSerializerWithOptions(k8sjson.DefaultMetaFactory, scheme, scheme, k8sjson.SerializerOptions{
		Yaml:   true,
		Pretty: false,
		Strict: false,
	})
	versions := schema.GroupVersions([]schema.GroupVersion{
		resourcemanagerconfigv1alpha1.SchemeGroupVersion,
		apiextensionsv1.SchemeGroupVersion,
	})
	codec := serializer.NewCodecFactory(scheme).CodecForVersions(ser, ser, versions, versions)
	obj, err := runtime.Decode(codec, []byte(resourcemanager.CRD))
	if err != nil {
		t.Fatalf("cannot decode resource manager CRDs")
	}
	desiredCRD, ok := obj.(*apiextensionsv1.CustomResourceDefinition)
	if !ok {
		t.Fatalf("expected *apiextensionsv1.CustomResourceDefinition but got %T", obj)
	}
	crd := &apiextensionsv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: desiredCRD.Name}}
	if _, err = controllerutils.GetAndCreateOrMergePatch(ctx, f.vucClient, crd, func() error {
		crd.Annotations = utils.MergeStringMaps(crd.Annotations, desiredCRD.Annotations)
		crd.Labels = utils.MergeStringMaps(crd.Labels, desiredCRD.Labels)
		crd.Spec = desiredCRD.Spec
		return nil
	}); err != nil {
		t.Fatalf("failed to deploy Resource Manager CRD %v", err)
	}
	t.Cleanup(func() {
		if err := f.vucClient.Delete(ctx, crd); err != nil {
			t.Fatalf("unable to clean up Resource Manager CRD, %v", err)
		}
	})
}

func (f *controlPlaneTestFixture) bypassManagedResourceReconciliation(ctx context.Context, t *testing.T) {
	mrNames := []string{cpactuator.ControlPlaneSeedConfigurationChartResourceName, cpactuator.ShootWebhooksResourceName}
	for _, mrName := range mrNames {
		go f.reconcileManagedResourceBypass(ctx, t, mrName)
	}
}

func (f *controlPlaneTestFixture) reconcileManagedResourceBypass(ctx context.Context, t *testing.T, name string) {
	secret, err := f.waitForManagedResourceSecret(ctx, name)
	if err != nil {
		t.Logf("Failed to wait for secret for MR %s: %v", name, err)
		return
	}

	if err := f.applyCloudProviderConfigFromSecret(ctx, secret); err != nil {
		t.Logf("Failed to apply cloud provider config from secret for MR %s: %v", name, err)
	}

	// Periodically mark the ManagedResource healthy as soon as it is created by the actuator,
	// and keep conditions updated throughout the test to bypass gardener-resource-manager.
	for {
		select {
		case <-ctx.Done():
			return
		default:
			if err := f.markManagedResourceHealthy(ctx, name); err != nil && !apierrors.IsNotFound(err) {
				t.Logf("Failed to mark ManagedResource %s as healthy: %v", name, err)
			}
			time.Sleep(2 * time.Second)
		}
	}
}

func (f *controlPlaneTestFixture) waitForManagedResourceSecret(ctx context.Context, mrName string) (*corev1.Secret, error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			secrets := &corev1.SecretList{}
			if err := f.vucClient.List(ctx, secrets, client.InNamespace(f.controlPlaneNamespace)); err == nil {
				for _, s := range secrets.Items {
					if strings.HasPrefix(s.Name, mrName) {
						return &s, nil
					}
				}
			}
			time.Sleep(2 * time.Second)
		}
	}
}

func (f *controlPlaneTestFixture) applyCloudProviderConfigFromSecret(ctx context.Context, secret *corev1.Secret) error {
	for _, data := range secret.Data {
		var reader io.Reader = bytes.NewReader(data)
		// Gardener v1.149.3 compresses ManagedResource secret payloads using gzip.
		// Passing raw gzipped binary data directly into the YAML decoder causes
		// "yaml: control characters are not allowed", so we decompress if a gzip header is detected.
		if bytes.HasPrefix(data, []byte("\x1f\x8b")) {
			gzReader, err := gzip.NewReader(bytes.NewReader(data))
			if err == nil {
				defer gzReader.Close()
				reader = gzReader
			}
		}
		decoder := yaml.NewYAMLOrJSONDecoder(reader, yamlDecoderBufferSize)
		for {
			var obj unstructured.Unstructured
			err := decoder.Decode(&obj)
			if err == io.EOF {
				break
			}
			if err != nil {
				// Skip non-YAML binary entries (e.g. helm charts or webhook configs) that cannot be parsed as YAML.
				break
			}
			if obj.GetKind() == kindConfigMap && obj.GetName() == cloudProviderConfig {
				configData, found, err := unstructured.NestedStringMap(obj.Object, "data")
				if err != nil {
					return err
				}
				if !found {
					return fmt.Errorf("configmap %s has no data", cloudProviderConfig)
				}

				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{
						Name:      cloudProviderConfig,
						Namespace: f.controlPlaneNamespace,
					},
				}
				_, err = controllerutils.GetAndCreateOrMergePatch(ctx, f.vucClient, cm, func() error {
					cm.Data = configData
					return nil
				})
				return err
			}
		}
	}
	return nil
}

func (f *controlPlaneTestFixture) markManagedResourceHealthy(ctx context.Context, mrName string) error {
	mr := &resourcesv1alpha1.ManagedResource{}
	if err := f.vucClient.Get(ctx, client.ObjectKey{Name: mrName, Namespace: f.controlPlaneNamespace}, mr); err != nil {
		return err
	}
	patch := client.MergeFrom(mr.DeepCopy())
	mr.Status.Conditions = []gardencorev1beta1.Condition{
		{Type: "ResourcesApplied", Status: "True", LastUpdateTime: metav1.Now(), LastTransitionTime: metav1.Now()},
		{Type: "ResourcesHealthy", Status: "True", LastUpdateTime: metav1.Now(), LastTransitionTime: metav1.Now()},
		{Type: "ResourcesProgressing", Status: "False", LastUpdateTime: metav1.Now(), LastTransitionTime: metav1.Now()},
	}
	mr.Status.ObservedGeneration = mr.Generation
	return f.vucClient.Status().Patch(ctx, mr, patch)
}
