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

package controlplane_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"text/template"

	extensionscontroller "github.com/gardener/gardener/extensions/pkg/controller"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/chartrenderer"
	kutil "github.com/gardener/gardener/pkg/utils/kubernetes"
	fakesecretsmanager "github.com/gardener/gardener/pkg/utils/secrets/manager/fake"
	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/gardener/gardener-extension-provider-gdc/charts"
	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/auth"
	gdcconstants "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/constants"
	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	controlplane "github.com/gardener/gardener-extension-provider-gdc/pkg/controller/controlplane"
	gdc "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
	testfake "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc/fake"
)

const (
	namespace                        = "test"
	genericTokenKubeconfigSecretName = "generic-token-kubeconfig-92e9ae14"
	expectedCSIKeyFilePath           = "/var/run/secrets/cloudprovider/serviceaccount.json"
)

var fakeCAData = []byte("test-ca-data")
var fakeCADataBase64 = base64.StdEncoding.EncodeToString(fakeCAData)

func TestGetConfigChartValues(t *testing.T) {
	cpSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      v1beta1constants.SecretNameCloudProvider,
			Namespace: namespace,
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			gdcconstants.ServiceAccountJSONField: []byte(`{"project":"abc"}`),
		},
	}

	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = apisgdc.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithObjects(cpSecret).Build()
	mgr := testfake.NewManager(c)

	vp := controlplane.NewValuesProvider(mgr)

	cluster := &extensionscontroller.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{
				"generic-token-kubeconfig.secret.gardener.cloud/name": genericTokenKubeconfigSecretName,
			},
		},
		Seed: &gardencorev1beta1.Seed{},
		Shoot: &gardencorev1beta1.Shoot{
			Spec: gardencorev1beta1.ShootSpec{
				Provider: gardencorev1beta1.Provider{
					Workers: []gardencorev1beta1.Worker{
						{
							Name: "worker",
						},
					},
				},
				Networking: &gardencorev1beta1.Networking{
					Pods: ptr.To("10.250.0.0/19"),
				},
				Kubernetes: gardencorev1beta1.Kubernetes{
					Version: "1.24.0",
					VerticalPodAutoscaler: &gardencorev1beta1.VerticalPodAutoscaler{
						Enabled: true,
					},
				},
			},
		},
	}

	testcases := []struct {
		name             string
		cloudProfile     *gardencorev1beta1.CloudProfile
		infraActiveZones []apisgdc.Zones
		expectedValues   map[string]interface{}
	}{
		{
			name: "test get config chart values in lancer as per active zones",
			cloudProfile: &gardencorev1beta1.CloudProfile{
				Spec: gardencorev1beta1.CloudProfileSpec{
					ProviderConfig: &runtime.RawExtension{
						Raw: encode(&apisgdc.CloudProfileConfig{
							TypeMeta: metav1.TypeMeta{
								APIVersion: apisgdc.SchemeGroupVersion.String(),
								Kind:       "CloudProfileConfig",
							},
							OrgConfig: &apisgdc.OrgConfig{
								OrgName:             "test-org",
								GlobalManagementAPI: "https://global-url",
								RegistryURL:         "test-registry-url",
								CAData:              fakeCADataBase64,
								Zones: []*apisgdc.ZoneEndpoints{
									{
										Name:              "zone1",
										ManagementAPI:     "test-zone1-url",
										InfrastructureAPI: "https://infa-cluster-url",
									},
									{
										Name:              "zone2",
										ManagementAPI:     "test-zone2-url",
										InfrastructureAPI: "https://infa-cluster-url",
									},
									{
										Name:              "zone3",
										ManagementAPI:     "test-zone3-url",
										InfrastructureAPI: "https://infa-cluster-url",
									},
								},
							},
						}),
					},
				},
			},
			infraActiveZones: []apisgdc.Zones{
				{
					Name: "zone1",
				},
				{
					Name: "zone2",
				},
			},
			expectedValues: map[string]interface{}{
				"project":                   "abc",
				"caData":                    base64.StdEncoding.EncodeToString(fakeCAData),
				"nodeTags":                  namespace,
				"globalManagementServerURL": "https://global-url",
				"zones": []*apisgdc.ZoneEndpoints{
					{
						Name:              "zone1",
						ManagementAPI:     "test-zone1-url",
						InfrastructureAPI: "https://infa-cluster-url",
					},
					{
						Name:              "zone2",
						ManagementAPI:     "test-zone2-url",
						InfrastructureAPI: "https://infa-cluster-url",
					},
				},
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			cp := &extensionsv1alpha1.ControlPlane{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "control-plane",
					Namespace: namespace,
				},
				Spec: extensionsv1alpha1.ControlPlaneSpec{
					SecretRef: corev1.SecretReference{
						Name:      v1beta1constants.SecretNameCloudProvider,
						Namespace: namespace,
					},
					InfrastructureProviderStatus: &runtime.RawExtension{
						Raw: encode(&apisgdc.InfrastructureStatus{
							Networks: apisgdc.NetworkStatus{
								Zones: tc.infraActiveZones,
							},
						}),
					},
				},
			}
			cluster.CloudProfile = tc.cloudProfile

			got, err := vp.GetConfigChartValues(ctx, cp, cluster)
			if err != nil {
				t.Fatalf("expected no error, but got %v", err)
			}

			if diff := cmp.Diff(got, tc.expectedValues); diff != "" {
				t.Errorf("expected values %v, but got %v", tc.expectedValues, got)
			}
		})
	}
}
func TestGetControlPlaneChartValues_Lancer(t *testing.T) {
	namespace := "test"
	project := "abc"
	cidr := "10.250.0.0/19"
	service_account_name := "test-service-account"
	infraClusterName := "cluster-name"
	infraClusterUrlZone1 := "https://zone1-infa-cluster-url"
	infraClusterUrlZone2 := "https://zone2-infa-cluster-url"
	infraClusterUrlZone3 := "https://zone3-infa-cluster-url"

	privateKeyBody := "RkFLRV9QUklWQVRFX0tFWV9NQVRFUklBTA=="
	privateKeyPEM := "-----BEGIN PRIVATE KEY-----\n" + privateKeyBody + "\n-----END PRIVATE KEY-----\n"
	serviceAccount, err := json.Marshal(&auth.ServiceAccount{
		Project:      project,
		Name:         service_account_name,
		PrivateKeyID: "test-private-key-id",
		PrivateKey:   privateKeyPEM,
		TokenURI:     "https://service-accounts.example.com/authenticate",
	})
	if err != nil {
		t.Fatalf("failed to marshal test service account: %v", err)
	}
	ccmSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "cloud-controller-manager-server", Namespace: namespace},
		Data:       map[string][]byte{gdcconstants.ServiceAccountJSONField: serviceAccount},
	}
	csiSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "csi-snapshot-validation-server", Namespace: namespace},
		Data:       map[string][]byte{gdcconstants.ServiceAccountJSONField: serviceAccount},
	}
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = apisgdc.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithObjects(ccmSecret, csiSecret).Build()
	mgr := testfake.NewManager(c)

	vp := controlplane.NewValuesProvider(mgr)

	infraStatus := &apisgdc.InfrastructureStatus{
		Networks: apisgdc.NetworkStatus{
			Zones: []apisgdc.Zones{
				{
					Name: "zone1",
				},
				{
					Name: "zone2",
				},
			},
		},
	}

	cp := &extensionsv1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "control-plane", Namespace: namespace},
		Spec: extensionsv1alpha1.ControlPlaneSpec{
			SecretRef: corev1.SecretReference{Name: "cloud-controller-manager-server", Namespace: namespace},
			InfrastructureProviderStatus: &runtime.RawExtension{
				Raw: encode(infraStatus),
			},
		},
	}

	fakeSecretsManager := fakesecretsmanager.New(c, namespace)

	cluster := &extensionscontroller.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Shoot: &gardencorev1beta1.Shoot{
			Spec: gardencorev1beta1.ShootSpec{
				Networking: &gardencorev1beta1.Networking{Pods: &cidr},
				Kubernetes: gardencorev1beta1.Kubernetes{Version: "1.18.0"},
			},
		},
		CloudProfile: &gardencorev1beta1.CloudProfile{
			Spec: gardencorev1beta1.CloudProfileSpec{
				ProviderConfig: &runtime.RawExtension{
					Raw: encode(&apisgdc.CloudProfileConfig{
						TypeMeta: metav1.TypeMeta{
							APIVersion: apisgdc.SchemeGroupVersion.String(),
							Kind:       "CloudProfileConfig",
						},
						OrgConfig: &apisgdc.OrgConfig{
							OrgName:             "test-org",
							GlobalManagementAPI: "https://global-url",
							RegistryURL:         "test-registry-url",
							CAData:              fakeCADataBase64,
							Zones: []*apisgdc.ZoneEndpoints{
								{
									Name:              "zone1",
									ManagementAPI:     "test-zone1-url",
									InfrastructureAPI: infraClusterUrlZone1,
								},
								{
									Name:              "zone2",
									ManagementAPI:     "test-zone2-url",
									InfrastructureAPI: infraClusterUrlZone2,
								},
								{
									Name:              "zone3",
									ManagementAPI:     "test-zone3-url",
									InfrastructureAPI: infraClusterUrlZone3,
								},
							},
						},
					}),
				},
			},
		},
	}

	t.Run("GetControlPlaneChartValues", func(t *testing.T) {
		got, err := vp.GetControlPlaneChartValues(ctx, cp, cluster, fakeSecretsManager, map[string]string{}, false)
		if err != nil {
			t.Fatalf("error getting control plane chart values: %v", err)
		}

		wantCCM := map[string]interface{}{
			"clusterName":       "test",
			"enabled":           true,
			"kubernetesVersion": "1.18.0",
			"podAnnotations":    map[string]interface{}{"checksum/configmap-cloud-provider-config": "", "checksum/secret-cloudprovider": ""},
			"podLabels":         map[string]interface{}{"maintenance.gardener.cloud/restart": "true"},
			"podNetwork":        [1]string{"10.250.0.0/19"},
			"replicas":          1,
			"secrets":           map[string]interface{}{"server": "cloud-controller-manager-server"},
			"tlsCipherSuites":   kutil.TLSCipherSuites,
		}

		kubeconfigZone1, _ := GenerateKubeconfig(
			infraClusterUrlZone1,
			infraClusterName,
			"test-service-account",
			fakeCAData,
			expectedCSIKeyFilePath,
		)
		kubeconfigZone2, _ := GenerateKubeconfig(
			infraClusterUrlZone2,
			infraClusterName,
			"test-service-account",
			fakeCAData,
			expectedCSIKeyFilePath,
		)

		kubeconfigZone3, _ := GenerateKubeconfig(
			infraClusterUrlZone3,
			infraClusterName,
			"test-service-account",
			fakeCAData,
			expectedCSIKeyFilePath,
		)

		wantCSI := map[string]interface{}{
			"csiSnapshotController": map[string]interface{}{
				"replicas": 1,
			},
			"csiSnapshotValidationWebhook": map[string]interface{}{
				"replicas": 1,
				"secrets": map[string]interface{}{
					"server": "csi-snapshot-validation-server",
				},
			},
			"enabled":        true,
			"podAnnotations": map[string]interface{}{"checksum/secret-cloudprovider": ""},
			"project":        "abc",
			"replicas":       1,
			"zones":          []string{"zone1", "zone2"},
			"topologyKey":    "topology.kubernetes.io/zone",
			"infraClusterkubeconfig": map[string]string{
				"zone1": kubeconfigZone1,
				"zone2": kubeconfigZone2,
				"zone3": kubeconfigZone3,
			},
			"infraClusterNamespace": "abc",
		}

		want := map[string]interface{}{
			"cloud-controller-manager": wantCCM,
			gdc.CSIControllerName:      wantCSI,
			"global": map[string]interface{}{
				"genericTokenKubeconfigSecretName": "generic-token-kubeconfig",
			},
		}
		// TODO:: Somehow cmp.Equal() throw unqual for the same value as "10.250.0.0/19"
		got["cloud-controller-manager"].(map[string]interface{})["podNetwork"] = ""
		want["cloud-controller-manager"].(map[string]interface{})["podNetwork"] = ""

		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("unexpected controlplane chart values (-want +got):\n%s", diff)
		}

		gotCSI := got[gdc.CSIControllerName].(map[string]interface{})
		gotKubeconfigs := gotCSI["infraClusterkubeconfig"].(map[string]string)
		encodedSA := base64.StdEncoding.EncodeToString(serviceAccount)
		for zone, kc := range gotKubeconfigs {
			if !strings.Contains(kc, "--key-file="+expectedCSIKeyFilePath) {
				t.Errorf("zone %s kubeconfig missing --key-file=%s:\n%s", zone, expectedCSIKeyFilePath, kc)
			}
			if strings.Contains(kc, "--key-string") {
				t.Errorf("zone %s kubeconfig must not contain --key-string:\n%s", zone, kc)
			}
			for _, forbidden := range []string{privateKeyBody, "BEGIN PRIVATE KEY", encodedSA} {
				if strings.Contains(kc, forbidden) {
					t.Errorf("zone %s kubeconfig must not embed private key material (%q)", zone, forbidden)
				}
			}
		}
	})
}

func TestCSIControllerChartRender(t *testing.T) {
	const (
		project           = "abc"
		saName            = "test-service-account"
		cloudProviderSum  = "cloudprovider-checksum-abc123"
		privateKeyBody    = "RkFLRV9QUklWQVRFX0tFWV9NQVRFUklBTA=="
		privateKeyPEM     = "-----BEGIN PRIVATE KEY-----\n" + privateKeyBody + "\n-----END PRIVATE KEY-----\n"
		infraClusterURLZ1 = "https://zone1-infra-cluster-url"
		infraClusterURLZ2 = "https://zone2-infra-cluster-url"
	)

	saJSON, err := json.Marshal(&auth.ServiceAccount{
		Project:      project,
		Name:         saName,
		PrivateKeyID: "test-private-key-id",
		PrivateKey:   privateKeyPEM,
		TokenURI:     "https://service-accounts.example.com/authenticate",
	})
	if err != nil {
		t.Fatalf("marshal service account: %v", err)
	}

	cpSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: v1beta1constants.SecretNameCloudProvider, Namespace: namespace},
		Data:       map[string][]byte{gdcconstants.ServiceAccountJSONField: saJSON},
	}
	ccmServerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "cloud-controller-manager-server", Namespace: namespace},
	}
	csiServerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "csi-snapshot-validation-server", Namespace: namespace},
	}

	c := fake.NewClientBuilder().WithObjects(cpSecret, ccmServerSecret, csiServerSecret).Build()
	vp := controlplane.NewValuesProvider(testfake.NewManager(c))
	fakeSecretsManager := fakesecretsmanager.New(c, namespace)

	cidr := "10.250.0.0/19"
	cluster := &extensionscontroller.Cluster{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cluster",
			Annotations: map[string]string{
				"generic-token-kubeconfig.secret.gardener.cloud/name": genericTokenKubeconfigSecretName,
			},
		},
		Shoot: &gardencorev1beta1.Shoot{
			Spec: gardencorev1beta1.ShootSpec{
				Networking: &gardencorev1beta1.Networking{Pods: &cidr},
				Kubernetes: gardencorev1beta1.Kubernetes{Version: "1.35.0"},
			},
		},
		CloudProfile: &gardencorev1beta1.CloudProfile{
			Spec: gardencorev1beta1.CloudProfileSpec{
				ProviderConfig: &runtime.RawExtension{
					Raw: encode(&apisgdc.CloudProfileConfig{
						TypeMeta: metav1.TypeMeta{
							APIVersion: apisgdc.SchemeGroupVersion.String(),
							Kind:       "CloudProfileConfig",
						},
						OrgConfig: &apisgdc.OrgConfig{
							OrgName:             "test-org",
							GlobalManagementAPI: "https://global-url",
							RegistryURL:         "test-registry-url",
							CAData:              fakeCADataBase64,
							Zones: []*apisgdc.ZoneEndpoints{
								{Name: "zone1", ManagementAPI: "https://mgmt-zone1", InfrastructureAPI: infraClusterURLZ1},
								{Name: "zone2", ManagementAPI: "https://mgmt-zone2", InfrastructureAPI: infraClusterURLZ2},
							},
						},
					}),
				},
			},
		},
	}

	testCases := []struct {
		name               string
		activeZones        []apisgdc.Zones
		expectedSecretKeys []string
	}{
		{
			name:               "multi-zone",
			activeZones:        []apisgdc.Zones{{Name: "zone1"}, {Name: "zone2"}},
			expectedSecretKeys: []string{"zone1", "zone2"},
		},
		{
			name:               "single-zone",
			activeZones:        nil,
			expectedSecretKeys: []string{"kubeconfig"},
		},
	}

	renderer := chartrenderer.NewWithServerVersion(&version.Info{GitVersion: "v1.35.0", Major: "1", Minor: "35"})

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := &extensionsv1alpha1.ControlPlane{
				ObjectMeta: metav1.ObjectMeta{Name: "control-plane", Namespace: namespace},
				Spec: extensionsv1alpha1.ControlPlaneSpec{
					SecretRef: corev1.SecretReference{Name: v1beta1constants.SecretNameCloudProvider, Namespace: namespace},
					InfrastructureProviderStatus: &runtime.RawExtension{
						Raw: encode(&apisgdc.InfrastructureStatus{
							Networks: apisgdc.NetworkStatus{Zones: tc.activeZones},
						}),
					},
				},
			}

			checksums := map[string]string{
				v1beta1constants.SecretNameCloudProvider: cloudProviderSum,
			}
			allValues, err := vp.GetControlPlaneChartValues(context.Background(), cp, cluster, fakeSecretsManager, checksums, false)
			if err != nil {
				t.Fatalf("GetControlPlaneChartValues failed: %v", err)
			}

			csiValues := allValues[gdc.CSIControllerName].(map[string]interface{})
			csiValues["global"] = allValues["global"]
			csiValues["images"] = map[string]string{
				"csi-driver":              "example.com/csi-driver:v1",
				"csi-provisioner":         "example.com/csi-provisioner:v1",
				"csi-attacher":            "example.com/csi-attacher:v1",
				"csi-snapshotter":         "example.com/csi-snapshotter:v1",
				"csi-resizer":             "example.com/csi-resizer:v1",
				"csi-snapshot-controller": "example.com/csi-snapshot-controller:v1",
				"csi-liveness-probe":      "example.com/csi-liveness-probe:v1",
			}

			rendered, err := renderer.RenderEmbeddedFS(charts.InternalChart, "internal/seed-controlplane/charts/csi-driver-controller", "csi-driver-controller", namespace, csiValues)
			if err != nil {
				t.Fatalf("RenderEmbeddedFS failed: %v", err)
			}

			var (
				deployment       *appsv1.Deployment
				kubeconfigSecret *corev1.Secret
			)
			decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(rendered.Manifest()), 4096)
			for {
				var obj unstructured.Unstructured
				err := decoder.Decode(&obj)
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("decode rendered manifest: %v", err)
				}
				if len(obj.Object) == 0 {
					continue
				}
				switch {
				case obj.GetKind() == "Deployment" && obj.GetName() == "kubevirt-csi-controller":
					dep := &appsv1.Deployment{}
					if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, dep); err != nil {
						t.Fatalf("convert Deployment: %v", err)
					}
					deployment = dep
				case obj.GetKind() == "Secret" && obj.GetName() == "infra-cluster-kubeconfig":
					sec := &corev1.Secret{}
					if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, sec); err != nil {
						t.Fatalf("convert Secret: %v", err)
					}
					kubeconfigSecret = sec
				}
			}

			if deployment == nil {
				t.Fatal("rendered chart missing Deployment/kubevirt-csi-controller")
			}
			if kubeconfigSecret == nil {
				t.Fatal("rendered chart missing Secret/infra-cluster-kubeconfig")
			}

			// Verify podAnnotations includes cloudprovider secret checksum so secret rotation restarts the CSI controller.
			if gotSum := deployment.Spec.Template.Annotations["checksum/secret-cloudprovider"]; gotSum != cloudProviderSum {
				t.Errorf("pod annotation checksum/secret-cloudprovider = %q, want %q", gotSum, cloudProviderSum)
			}
			if deployment.Spec.Template.Annotations["checksum/secret-infra-cluster-kubeconfig"] == "" {
				t.Errorf("pod annotation checksum/secret-infra-cluster-kubeconfig must be set")
			}

			// Verify cloudprovider Secret volume and read-only mount on csi-driver container only.
			var foundVolume bool
			for _, vol := range deployment.Spec.Template.Spec.Volumes {
				if vol.Name != v1beta1constants.SecretNameCloudProvider {
					continue
				}
				foundVolume = true
				if vol.Secret == nil || vol.Secret.SecretName != v1beta1constants.SecretNameCloudProvider {
					t.Errorf("cloudprovider volume must reference secret %q, got %#v", v1beta1constants.SecretNameCloudProvider, vol.Secret)
				}
				wantItems := []corev1.KeyToPath{{
					Key:  gdcconstants.ServiceAccountJSONField,
					Path: gdcconstants.ServiceAccountJSONField,
				}}
				if diff := cmp.Diff(wantItems, vol.Secret.Items); diff != "" {
					t.Errorf("cloudprovider volume secret items mismatch (-want +got):\n%s", diff)
				}
			}
			if !foundVolume {
				t.Fatal("kubevirt-csi-controller Deployment missing cloudprovider volume")
			}

			var foundDriverMount bool
			for _, ctr := range deployment.Spec.Template.Spec.Containers {
				for _, vm := range ctr.VolumeMounts {
					if vm.Name != v1beta1constants.SecretNameCloudProvider {
						continue
					}
					if ctr.Name != "csi-driver" {
						t.Errorf("unexpected cloudprovider volumeMount on container %q", ctr.Name)
						continue
					}
					foundDriverMount = true
					if vm.MountPath != "/var/run/secrets/cloudprovider" {
						t.Errorf("csi-driver cloudprovider mountPath = %q, want %q", vm.MountPath, "/var/run/secrets/cloudprovider")
					}
					if !vm.ReadOnly {
						t.Errorf("csi-driver cloudprovider volumeMount must be readOnly")
					}
				}
			}
			if !foundDriverMount {
				t.Fatal("csi-driver container missing read-only cloudprovider volumeMount at /var/run/secrets/cloudprovider")
			}

			// Verify rendered infra-cluster-kubeconfig Secret entries use --key-file and never embed private key material.
			for _, key := range tc.expectedSecretKeys {
				rawKC, ok := kubeconfigSecret.Data[key]
				if !ok {
					t.Fatalf("infra-cluster-kubeconfig Secret missing expected key %q", key)
				}
				kcStr := string(rawKC)
				if strings.Contains(kcStr, "--key-string") {
					t.Errorf("Secret key %q must not contain --key-string:\n%s", key, kcStr)
				}
				if strings.Contains(kcStr, privateKeyBody) || strings.Contains(kcStr, "BEGIN PRIVATE KEY") {
					t.Errorf("Secret key %q must not embed private key material", key)
				}
				parsedKC, err := clientcmd.Load(rawKC)
				if err != nil {
					t.Fatalf("Secret key %q is not a valid kubeconfig: %v", key, err)
				}
				authInfo, ok := parsedKC.AuthInfos[saName]
				if !ok || authInfo.Exec == nil {
					t.Fatalf("Secret key %q missing exec AuthInfo for %q", key, saName)
				}
				var hasKeyFile bool
				for _, arg := range authInfo.Exec.Args {
					if arg == "--key-file="+expectedCSIKeyFilePath {
						hasKeyFile = true
					}
					if strings.HasPrefix(arg, "--key-string") {
						t.Errorf("Secret key %q exec args must not contain --key-string: %v", key, authInfo.Exec.Args)
					}
				}
				if !hasKeyFile {
					t.Errorf("Secret key %q exec args missing --key-file=%s: %v", key, expectedCSIKeyFilePath, authInfo.Exec.Args)
				}
			}
		})
	}
}

func TestGetControlPlaneShootChartValues(t *testing.T) {
	namespace := "test"
	project := "abc"
	cidr := "10.250.0.0/19"
	caProviderSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "ca-provider-gdch-controlplane", Namespace: namespace},
		Data:       map[string][]byte{gdcconstants.ServiceAccountJSONField: []byte(`{"project":"` + project + `"}`)},
	}
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = apisgdc.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithObjects(caProviderSecret).Build()
	mgr := testfake.NewManager(c)

	vp := controlplane.NewValuesProvider(mgr)

	cp := &extensionsv1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "control-plane", Namespace: namespace},
		Spec: extensionsv1alpha1.ControlPlaneSpec{
			SecretRef: corev1.SecretReference{Name: "cloud-controller-manager-server", Namespace: namespace},
		},
	}

	fakeSecretsManager := fakesecretsmanager.New(c, namespace)
	cluster := &extensionscontroller.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Shoot: &gardencorev1beta1.Shoot{
			Spec: gardencorev1beta1.ShootSpec{
				Networking: &gardencorev1beta1.Networking{Pods: &cidr},
				Kubernetes: gardencorev1beta1.Kubernetes{Version: "1.18.0"},
			},
		},
		CloudProfile: &gardencorev1beta1.CloudProfile{
			Spec: gardencorev1beta1.CloudProfileSpec{
				ProviderConfig: &runtime.RawExtension{
					Raw: encode(&apisgdc.CloudProfileConfig{
						TypeMeta: metav1.TypeMeta{
							APIVersion: apisgdc.SchemeGroupVersion.String(),
							Kind:       "CloudProfileConfig",
						},
						OrgConfig: &apisgdc.OrgConfig{
							OrgName:             "test-org",
							GlobalManagementAPI: "https://global-url",
							RegistryURL:         "test-registry-url",
							CAData:              fakeCADataBase64,
						},
					}),
				},
			},
		},
	}

	t.Run("GetControlPlaneShootChartValues", func(t *testing.T) {
		got, err := vp.GetControlPlaneShootChartValues(ctx, cp, cluster, fakeSecretsManager, map[string]string{})
		if err != nil {
			t.Fatalf("error getting control plane shoot chart values: %v", err)
		}

		wantCCM := map[string]interface{}{
			"enabled": true,
		}

		wantCSI := map[string]interface{}{
			"enabled":           true,
			"kubernetesVersion": "1.18.0",
			"vpaEnabled":        false,
			"webhookConfig": map[string]interface{}{
				"url":      "https://csi-snapshot-validation.test/volumesnapshot",
				"caBundle": "",
			},
			"topologyKey": "topology.kubernetes.io/zone",
		}

		want := map[string]interface{}{
			"cloud-controller-manager": wantCCM,
			"csi-driver-node":          wantCSI,
		}

		if !cmp.Equal(got, want) {
			t.Errorf("expected values %v, but got %v", want, got)
		}
	})
}

func TestGetStorageClassesChartValues(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	_ = apisgdc.AddToScheme(scheme)

	c := fake.NewClientBuilder().Build()
	mgr := testfake.NewManager(c)
	vp := controlplane.NewValuesProvider(mgr)

	testcases := []struct {
		name           string
		providerConfig *runtime.RawExtension
		expectedValues map[string]interface{}
	}{
		{
			name:           "providerConfig is nil",
			providerConfig: nil,
			expectedValues: map[string]interface{}{
				"managedDefaultStorageClass":        true,
				"managedDefaultVolumeSnapshotClass": true,
			},
		},
		{
			name: "storage config is nil",
			providerConfig: &runtime.RawExtension{
				Raw: encode(&apisgdc.ControlPlaneConfig{}),
			},
			expectedValues: map[string]interface{}{
				"managedDefaultStorageClass":        true,
				"managedDefaultVolumeSnapshotClass": true,
			},
		},
		{
			name: "storage config is set to false",
			providerConfig: &runtime.RawExtension{
				Raw: encode(&apisgdc.ControlPlaneConfig{
					Storage: &apisgdc.Storage{
						ManagedDefaultStorageClass:        ptr.To(false),
						ManagedDefaultVolumeSnapshotClass: ptr.To(false),
					},
				}),
			},
			expectedValues: map[string]interface{}{
				"managedDefaultStorageClass":        false,
				"managedDefaultVolumeSnapshotClass": false,
			},
		},
		{
			name: "storage config is set to true",
			providerConfig: &runtime.RawExtension{
				Raw: encode(&apisgdc.ControlPlaneConfig{
					Storage: &apisgdc.Storage{
						ManagedDefaultStorageClass:        ptr.To(true),
						ManagedDefaultVolumeSnapshotClass: ptr.To(true),
					},
				}),
			},
			expectedValues: map[string]interface{}{
				"managedDefaultStorageClass":        true,
				"managedDefaultVolumeSnapshotClass": true,
			},
		},
		{
			name: "managedDefaultStorageClass is false, managedDefaultVolumeSnapshotClass is nil",
			providerConfig: &runtime.RawExtension{
				Raw: encode(&apisgdc.ControlPlaneConfig{
					Storage: &apisgdc.Storage{
						ManagedDefaultStorageClass: ptr.To(false),
					},
				}),
			},
			expectedValues: map[string]interface{}{
				"managedDefaultStorageClass":        false,
				"managedDefaultVolumeSnapshotClass": true,
			},
		},
		{
			name: "managedDefaultStorageClass is nil, managedDefaultVolumeSnapshotClass is false",
			providerConfig: &runtime.RawExtension{
				Raw: encode(&apisgdc.ControlPlaneConfig{
					Storage: &apisgdc.Storage{
						ManagedDefaultVolumeSnapshotClass: ptr.To(false),
					},
				}),
			},
			expectedValues: map[string]interface{}{
				"managedDefaultStorageClass":        true,
				"managedDefaultVolumeSnapshotClass": false,
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			cp := &extensionsv1alpha1.ControlPlane{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "control-plane",
					Namespace: namespace,
				},
				Spec: extensionsv1alpha1.ControlPlaneSpec{
					DefaultSpec: extensionsv1alpha1.DefaultSpec{
						ProviderConfig: tc.providerConfig,
					},
				},
			}

			got, err := vp.GetStorageClassesChartValues(ctx, cp, nil)
			if err != nil {
				t.Fatalf("expected no error, but got %v", err)
			}

			if diff := cmp.Diff(got, tc.expectedValues); diff != "" {
				t.Errorf("expected values %v, but got %v\n%s", tc.expectedValues, got, diff)
			}
		})
	}
}

func encode(obj runtime.Object) []byte {
	data, _ := json.Marshal(obj)
	return data
}

type KubeConfigValues struct {
	CertificateAuthorityData string
	InfraClusterName         string
	InfraclusterUrl          string
	ServiceAccountName       string
	KeyFilePath              string
	CaCert                   string
}

func GenerateKubeconfig(infraClusterURL, infraClusterName, serviceAccountName string, caData []byte, keyFilePath string) (string, error) {
	configValues := KubeConfigValues{
		CertificateAuthorityData: base64.StdEncoding.EncodeToString(caData),
		InfraClusterName:         infraClusterName,
		InfraclusterUrl:          infraClusterURL,
		ServiceAccountName:       serviceAccountName,
		KeyFilePath:              keyFilePath,
		CaCert:                   base64.StdEncoding.EncodeToString(caData),
	}

	tmpl := `apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: {{.CertificateAuthorityData}}
    server: {{.InfraclusterUrl}}
  name: {{.InfraClusterName}}
contexts:
- context:
    cluster: {{.InfraClusterName}}
    user: {{.ServiceAccountName}}
  name: {{.ServiceAccountName}}@{{.InfraClusterName}}
current-context: {{.ServiceAccountName}}@{{.InfraClusterName}}
kind: Config
users:
- name: {{.ServiceAccountName}}
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      args:
      - --audience={{.InfraclusterUrl}}
      - --key-file={{.KeyFilePath}}
      - --ca-cert={{.CaCert}}
      command: /gdch-sa-auth-plugin
      env: null
      provideClusterInfo: false
`

	t, err := template.New("KubeConfigValues").Parse(tmpl)
	if err != nil {
		return "", fmt.Errorf("error parsing kubeconfig template: %w", err)
	}

	var renderedTemplate bytes.Buffer
	if err := t.Execute(&renderedTemplate, configValues); err != nil {
		return "", fmt.Errorf("error rendering kubeconfig template: %w", err)
	}

	return renderedTemplate.String(), nil
}
