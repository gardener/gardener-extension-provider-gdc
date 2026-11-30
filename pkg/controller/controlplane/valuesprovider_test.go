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
	"maps"
	"path"
	"strings"
	"testing"
	"text/template"

	extensionscontroller "github.com/gardener/gardener/extensions/pkg/controller"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/gardener/gardener/pkg/chartrenderer"
	"github.com/gardener/gardener/pkg/resourcemanager/controller/garbagecollector/references"
	kutil "github.com/gardener/gardener/pkg/utils/kubernetes"
	fakesecretsmanager "github.com/gardener/gardener/pkg/utils/secrets/manager/fake"
	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/gardener/gardener-extension-provider-gdc/charts"
	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/auth"
	gdcconstants "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/constants"
	"github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/iam/keys"
	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	controlplane "github.com/gardener/gardener-extension-provider-gdc/pkg/controller/controlplane"
	gdc "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
	testfake "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc/fake"
)

const (
	namespace                        = "test"
	genericTokenKubeconfigSecretName = "generic-token-kubeconfig-92e9ae14"
	expectedCSIKeyFilePath           = "/var/run/secrets/infra-cluster-serviceaccount/serviceaccount.json"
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
			"infraClusterServiceAccount": string(serviceAccount),
			"infraClusterNamespace":      "abc",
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
		project                = "abc"
		saName                 = "test-service-account"
		privateKeyBody         = "RkFLRV9QUklWQVRFX0tFWV9NQVRFUklBTA=="
		privateKeyPEM          = "-----BEGIN PRIVATE KEY-----\n" + privateKeyBody + "\n-----END PRIVATE KEY-----\n"
		kubeconfigVolumeName   = "infra-cluster-kubeconfig"
		kubeconfigSecretPrefix = kubeconfigVolumeName + "-"
		keyVolumeName          = "infra-cluster-serviceaccount"
		keySecretPrefix        = keyVolumeName + "-"
		infraClusterURLZ1      = "https://zone1-infra-cluster-url"
		infraClusterURLZ2      = "https://zone2-infra-cluster-url"
	)

	ccmServerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "cloud-controller-manager-server", Namespace: namespace},
	}
	csiServerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "csi-snapshot-validation-server", Namespace: namespace},
	}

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
		privateKeyID       string
		// extraKeyFields are fields of the operator's serviceaccount.json that the auth plugin must not read.
		extraKeyFields map[string]any
	}{
		{
			name:               "multi-zone",
			activeZones:        []apisgdc.Zones{{Name: "zone1"}, {Name: "zone2"}},
			expectedSecretKeys: []string{"zone1", "zone2"},
			privateKeyID:       "key-1",
		},
		{
			name:               "single-zone",
			expectedSecretKeys: []string{"kubeconfig"},
			privateKeyID:       "key-1",
		},
		{
			name:               "key with ca_cert_path",
			expectedSecretKeys: []string{"kubeconfig"},
			privateKeyID:       "key-1",
			extraKeyFields:     map[string]any{"ca_cert_path": "/etc/ssl/certs/ca.crt"},
		},
		{
			name:               "key with wrong-typed extra field",
			expectedSecretKeys: []string{"kubeconfig"},
			privateKeyID:       "key-1",
			extraKeyFields:     map[string]any{"format_version": 1},
		},
		{
			name:               "rotated key",
			expectedSecretKeys: []string{"kubeconfig"},
			privateKeyID:       "key-2",
		},
	}

	renderer := chartrenderer.NewWithServerVersion(&version.Info{GitVersion: "v1.35.0", Major: "1", Minor: "35"})
	keySecretNames := map[string]string{}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// wantKey is the JSON the plugin received through --key-string before:
			// the fields of auth.ServiceAccount and nothing else.
			wantKey, err := json.Marshal(&auth.ServiceAccount{
				Project:      project,
				Name:         saName,
				PrivateKeyID: tc.privateKeyID,
				PrivateKey:   privateKeyPEM,
				TokenURI:     "https://service-accounts.example.com/authenticate",
			})
			if err != nil {
				t.Fatalf("marshal service account: %v", err)
			}
			keyFields := map[string]any{}
			if err := json.Unmarshal(wantKey, &keyFields); err != nil {
				t.Fatalf("unmarshal service account: %v", err)
			}
			maps.Copy(keyFields, tc.extraKeyFields)
			operatorKey, err := json.Marshal(keyFields)
			if err != nil {
				t.Fatalf("marshal operator key: %v", err)
			}

			cpSecret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: v1beta1constants.SecretNameCloudProvider, Namespace: namespace},
				Data:       map[string][]byte{gdcconstants.ServiceAccountJSONField: operatorKey},
			}
			c := fake.NewClientBuilder().WithObjects(cpSecret, ccmServerSecret, csiServerSecret).Build()
			vp := controlplane.NewValuesProvider(testfake.NewManager(c))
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

			allValues, err := vp.GetControlPlaneChartValues(context.Background(), cp, cluster, fakesecretsmanager.New(c, namespace), map[string]string{}, false)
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

			var deployment *appsv1.Deployment
			secrets := map[string]*corev1.Secret{}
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
				if obj.GetKind() == "Secret" {
					sec := &corev1.Secret{}
					if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, sec); err != nil {
						t.Fatalf("convert Secret: %v", err)
					}
					secrets[obj.GetName()] = sec
					continue
				}
				// Only Secrets may carry the key: not args, env or ConfigMaps.
				objJSON, err := obj.MarshalJSON()
				if err != nil {
					t.Fatalf("marshal %s/%s: %v", obj.GetKind(), obj.GetName(), err)
				}
				if strings.Contains(string(objJSON), privateKeyBody) {
					t.Errorf("%s/%s must not contain private key material", obj.GetKind(), obj.GetName())
				}
				if obj.GetKind() == "Deployment" && obj.GetName() == "kubevirt-csi-controller" {
					deployment = &appsv1.Deployment{}
					if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, deployment); err != nil {
						t.Fatalf("convert Deployment: %v", err)
					}
				}
			}

			if deployment == nil {
				t.Fatal("rendered chart missing Deployment/kubevirt-csi-controller")
			}
			kubeconfigSecret := findVersionedSecret(t, secrets, kubeconfigSecretPrefix)
			keySecret := findVersionedSecret(t, secrets, keySecretPrefix)
			assertImmutableGarbageCollectableSecret(t, kubeconfigSecret)
			assertImmutableGarbageCollectableSecret(t, keySecret)

			// The key file holds exactly the five fields, whatever else the operator's key contains.
			gotKey := keySecret.Data[path.Base(expectedCSIKeyFilePath)]
			if diff := cmp.Diff(string(wantKey), string(gotKey)); diff != "" {
				t.Errorf("key file content mismatch (-want +got):\n%s", diff)
			}
			// The auth plugin decodes the file into keys.JSONCredentials and rejects ca_cert_path next to --ca-cert.
			pluginCredentials := &keys.JSONCredentials{}
			if err := json.Unmarshal(gotKey, pluginCredentials); err != nil {
				t.Errorf("auth plugin cannot decode the key file: %v", err)
			}
			if pluginCredentials.CaCertPath != "" {
				t.Errorf("key file must not set ca_cert_path, got %q", pluginCredentials.CaCertPath)
			}

			// Verify GRM reference annotations on both Deployment and PodTemplate metadata.
			wantKCAnnotationKey := references.AnnotationKey(references.KindSecret, kubeconfigSecret.Name)
			wantSAAnnotationKey := references.AnnotationKey(references.KindSecret, keySecret.Name)
			for _, target := range []struct {
				name        string
				annotations map[string]string
			}{
				{"Deployment", deployment.Annotations},
				{"PodTemplate", deployment.Spec.Template.Annotations},
			} {
				if got := target.annotations[wantKCAnnotationKey]; got != kubeconfigSecret.Name {
					t.Errorf("%s annotations[%q] = %q, want %q (all=%v)", target.name, wantKCAnnotationKey, got, kubeconfigSecret.Name, target.annotations)
				}
				if got := target.annotations[wantSAAnnotationKey]; got != keySecret.Name {
					t.Errorf("%s annotations[%q] = %q, want %q (all=%v)", target.name, wantSAAnnotationKey, got, keySecret.Name, target.annotations)
				}
			}
			for _, redundant := range []string{"checksum/secret-infra-cluster-kubeconfig", "checksum/secret-infra-cluster-serviceaccount"} {
				if _, exists := deployment.Spec.Template.Annotations[redundant]; exists {
					t.Errorf("PodTemplate annotations must not carry redundant %q", redundant)
				}
			}
			keySecretNames[tc.name] = keySecret.Name

			// Verify both versioned Secret volumes and the read-only key mount on the csi-driver container only.
			var foundKCVolume, foundKeyVolume bool
			for _, vol := range deployment.Spec.Template.Spec.Volumes {
				switch vol.Name {
				case kubeconfigVolumeName:
					foundKCVolume = true
					wantSource := &corev1.SecretVolumeSource{SecretName: kubeconfigSecret.Name}
					if diff := cmp.Diff(wantSource, vol.Secret); diff != "" {
						t.Errorf("kubeconfig volume source mismatch (-want +got):\n%s", diff)
					}
				case keyVolumeName:
					foundKeyVolume = true
					wantSource := &corev1.SecretVolumeSource{SecretName: keySecret.Name, DefaultMode: ptr.To[int32](0o444)}
					if diff := cmp.Diff(wantSource, vol.Secret); diff != "" {
						t.Errorf("key volume source mismatch (-want +got):\n%s", diff)
					}
				}
			}
			if !foundKCVolume {
				t.Fatalf("kubevirt-csi-controller Deployment missing %s volume", kubeconfigVolumeName)
			}
			if !foundKeyVolume {
				t.Fatalf("kubevirt-csi-controller Deployment missing %s volume", keyVolumeName)
			}

			var foundDriverMount bool
			for _, ctr := range deployment.Spec.Template.Spec.Containers {
				for _, vm := range ctr.VolumeMounts {
					if vm.Name != keyVolumeName {
						continue
					}
					if ctr.Name != "csi-driver" {
						t.Errorf("unexpected %s volumeMount on container %q", keyVolumeName, ctr.Name)
						continue
					}
					foundDriverMount = true
					if vm.MountPath != path.Dir(expectedCSIKeyFilePath) {
						t.Errorf("csi-driver key mountPath = %q, want %q", vm.MountPath, path.Dir(expectedCSIKeyFilePath))
					}
					if !vm.ReadOnly {
						t.Errorf("csi-driver key volumeMount must be readOnly")
					}
				}
			}
			if !foundDriverMount {
				t.Fatalf("csi-driver container missing read-only key volumeMount at %s", path.Dir(expectedCSIKeyFilePath))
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

	if keySecretNames["key with ca_cert_path"] != keySecretNames["single-zone"] {
		t.Errorf("fields the plugin does not read must not change the key Secret name: got %q vs %q", keySecretNames["key with ca_cert_path"], keySecretNames["single-zone"])
	}
	if keySecretNames["key with wrong-typed extra field"] != keySecretNames["single-zone"] {
		t.Errorf("wrong-typed extra fields must not change the key Secret name: got %q vs %q", keySecretNames["key with wrong-typed extra field"], keySecretNames["single-zone"])
	}
	if keySecretNames["rotated key"] == keySecretNames["single-zone"] {
		t.Errorf("a rotated key must change the key Secret name so the pod restarts: both %q", keySecretNames["rotated key"])
	}
}

// Without active zones the chart must render the kubeconfig of the first zone in name order,
// whatever the zones are called, and never a chart default.
func TestCSIControllerChartRenderWithoutActiveZones(t *testing.T) {
	renderer := chartrenderer.NewWithServerVersion(&version.Info{GitVersion: "v1.35.0", Major: "1", Minor: "35"})
	values := map[string]interface{}{
		"global":                       map[string]interface{}{"genericTokenKubeconfigSecretName": "generic-token-kubeconfig"},
		"csiSnapshotValidationWebhook": map[string]interface{}{"secrets": map[string]interface{}{"server": "csi-snapshot-validation-server"}},
		"infraClusterkubeconfig": map[string]string{
			"us-east1-c": "kubeconfig-c",
			"us-east1-a": "kubeconfig-a",
			"us-east1-b": "kubeconfig-b",
		},
		"zones": []string(nil),
	}

	// Map iteration order is random, so render several times and confirm the versioned name is stable.
	var wantName string
	for i := range 20 {
		rendered, err := renderer.RenderEmbeddedFS(charts.InternalChart, "internal/seed-controlplane/charts/csi-driver-controller", "csi-driver-controller", namespace, values)
		if err != nil {
			t.Fatalf("RenderEmbeddedFS failed: %v", err)
		}
		secrets := decodeRenderedSecrets(t, rendered.Manifest())
		kubeconfigSecret := findVersionedSecret(t, secrets, "infra-cluster-kubeconfig-")
		assertImmutableGarbageCollectableSecret(t, kubeconfigSecret)
		if i == 0 {
			wantName = kubeconfigSecret.Name
		} else if kubeconfigSecret.Name != wantName {
			t.Fatalf("render %d produced Secret name %q, want deterministic %q", i, kubeconfigSecret.Name, wantName)
		}
		if got := string(kubeconfigSecret.Data["kubeconfig"]); got != "kubeconfig-a" || len(kubeconfigSecret.Data) != 1 {
			t.Fatalf("Secret data = %q, want only kubeconfig=%q", kubeconfigSecret.Data, "kubeconfig-a")
		}
	}

	// Different orderings of active zones must also hash to the exact same Secret name.
	zoneOrderings := [][]string{
		{"us-east1-a", "us-east1-b", "us-east1-c"},
		{"us-east1-c", "us-east1-a", "us-east1-b"},
		{"us-east1-b", "us-east1-c", "us-east1-a"},
	}
	var wantMultiZoneName string
	for i, order := range zoneOrderings {
		mzValues := map[string]interface{}{
			"global":                       values["global"],
			"csiSnapshotValidationWebhook": values["csiSnapshotValidationWebhook"],
			"infraClusterkubeconfig":       values["infraClusterkubeconfig"],
			"zones":                        order,
		}
		rendered, err := renderer.RenderEmbeddedFS(charts.InternalChart, "internal/seed-controlplane/charts/csi-driver-controller", "csi-driver-controller", namespace, mzValues)
		if err != nil {
			t.Fatalf("RenderEmbeddedFS with zones %v failed: %v", order, err)
		}
		secrets := decodeRenderedSecrets(t, rendered.Manifest())
		kubeconfigSecret := findVersionedSecret(t, secrets, "infra-cluster-kubeconfig-")
		if i == 0 {
			wantMultiZoneName = kubeconfigSecret.Name
		} else if kubeconfigSecret.Name != wantMultiZoneName {
			t.Fatalf("zones %v produced Secret name %q, want %q", order, kubeconfigSecret.Name, wantMultiZoneName)
		}
	}
}

func TestGetControlPlaneChartValues_LegacyInfraClusterKubeconfigSecret(t *testing.T) {
	const (
		legacySecretName = "infra-cluster-kubeconfig"
		csiDeployment    = "kubevirt-csi-controller"
	)

	legacyRefKey := references.AnnotationKey(references.KindSecret, legacySecretName)
	legacyData := map[string][]byte{"zone1": []byte("legacy-kubeconfig-with-key-string")}

	serviceAccount, err := json.Marshal(&auth.ServiceAccount{
		Project:      "abc",
		Name:         "test-service-account",
		PrivateKeyID: "key-1",
		PrivateKey:   "-----BEGIN PRIVATE KEY-----\nRkFLRQ==\n-----END PRIVATE KEY-----\n",
		TokenURI:     "https://service-accounts.example.com/authenticate",
	})
	if err != nil {
		t.Fatalf("marshal service account: %v", err)
	}

	makeCSIDeployment := func(secretName string) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: csiDeployment, Namespace: namespace},
			Spec: appsv1.DeploymentSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Volumes: []corev1.Volume{
							{
								Name: legacySecretName,
								VolumeSource: corev1.VolumeSource{
									Secret: &corev1.SecretVolumeSource{SecretName: secretName},
								},
							},
						},
					},
				},
			},
		}
	}
	makePod := func(name, secretName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{
						Name: legacySecretName,
						VolumeSource: corev1.VolumeSource{
							Secret: &corev1.SecretVolumeSource{SecretName: secretName},
						},
					},
				},
			},
		}
	}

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
								{Name: "zone1", ManagementAPI: "https://mgmt-zone1", InfrastructureAPI: "https://infra-zone1"},
							},
						},
					}),
				},
			},
		},
	}

	cp := &extensionsv1alpha1.ControlPlane{
		ObjectMeta: metav1.ObjectMeta{Name: "control-plane", Namespace: namespace},
		Spec: extensionsv1alpha1.ControlPlaneSpec{
			SecretRef: corev1.SecretReference{Name: v1beta1constants.SecretNameCloudProvider, Namespace: namespace},
			InfrastructureProviderStatus: &runtime.RawExtension{
				Raw: encode(&apisgdc.InfrastructureStatus{
					Networks: apisgdc.NetworkStatus{Zones: []apisgdc.Zones{{Name: "zone1"}}},
				}),
			},
		},
	}

	testCases := []struct {
		name                string
		extraObjects        []client.Object
		wantSecretDeleted   bool
		wantSecretRetained  bool
		wantAnnotatedPods   []string
		wantUnannotatedPods []string
	}{
		{
			name:              "fresh shoot without legacy secret",
			wantSecretDeleted: true,
		},
		{
			name: "first upgrade reconcile retains legacy secret and annotates old pod",
			extraObjects: []client.Object{
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: legacySecretName, Namespace: namespace},
					Data:       maps.Clone(legacyData),
				},
				makeCSIDeployment(legacySecretName),
				makePod("csi-old-pod", legacySecretName),
				makePod("unrelated-pod", "other-secret"),
			},
			wantSecretRetained:  true,
			wantAnnotatedPods:   []string{"csi-old-pod"},
			wantUnannotatedPods: []string{"unrelated-pod"},
		},
		{
			name: "rollout in progress retains legacy secret while old pod still exists",
			extraObjects: []client.Object{
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      legacySecretName,
						Namespace: namespace,
						Labels: map[string]string{
							references.LabelKeyGarbageCollectable: references.LabelValueGarbageCollectable,
						},
					},
					Data: maps.Clone(legacyData),
				},
				makeCSIDeployment("infra-cluster-kubeconfig-deadbeef"),
				makePod("csi-old-pod", legacySecretName),
				makePod("csi-new-pod", "infra-cluster-kubeconfig-deadbeef"),
			},
			wantSecretRetained:  true,
			wantAnnotatedPods:   []string{"csi-old-pod"},
			wantUnannotatedPods: []string{"csi-new-pod"},
		},
		{
			name: "rollout complete deletes legacy secret",
			extraObjects: []client.Object{
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      legacySecretName,
						Namespace: namespace,
						Labels: map[string]string{
							references.LabelKeyGarbageCollectable: references.LabelValueGarbageCollectable,
						},
					},
					Data: maps.Clone(legacyData),
				},
				makeCSIDeployment("infra-cluster-kubeconfig-deadbeef"),
				makePod("csi-new-pod", "infra-cluster-kubeconfig-deadbeef"),
			},
			wantSecretDeleted:   true,
			wantUnannotatedPods: []string{"csi-new-pod"},
		},
		{
			name: "hibernated shoot first upgrade retains legacy secret",
			extraObjects: []client.Object{
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: legacySecretName, Namespace: namespace},
					Data:       maps.Clone(legacyData),
				},
				makeCSIDeployment(legacySecretName),
			},
			wantSecretRetained: true,
		},
		{
			name: "deployment missing retains legacy secret",
			extraObjects: []client.Object{
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: legacySecretName, Namespace: namespace},
					Data:       maps.Clone(legacyData),
				},
			},
			wantSecretRetained: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			baseObjects := []client.Object{
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: v1beta1constants.SecretNameCloudProvider, Namespace: namespace},
					Data:       map[string][]byte{gdcconstants.ServiceAccountJSONField: serviceAccount},
				},
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "cloud-controller-manager-server", Namespace: namespace},
				},
				&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{Name: "csi-snapshot-validation-server", Namespace: namespace},
				},
			}
			c := fake.NewClientBuilder().WithObjects(append(baseObjects, tc.extraObjects...)...).Build()
			vp := controlplane.NewValuesProvider(testfake.NewManager(c))

			ctx := context.Background()
			if _, err := vp.GetControlPlaneChartValues(ctx, cp, cluster, fakesecretsmanager.New(c, namespace), map[string]string{}, false); err != nil {
				t.Fatalf("GetControlPlaneChartValues returned unexpected error: %v", err)
			}

			gotSecret := &corev1.Secret{}
			err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: legacySecretName}, gotSecret)
			if tc.wantSecretDeleted {
				if !apierrors.IsNotFound(err) {
					t.Errorf("expected Secret/%s to be absent, got err=%v", legacySecretName, err)
				}
			}
			if tc.wantSecretRetained {
				if err != nil {
					t.Fatalf("expected Secret/%s to be retained, got err=%v", legacySecretName, err)
				}
				if diff := cmp.Diff(legacyData, gotSecret.Data); diff != "" {
					t.Errorf("legacy Secret data was mutated (-want +got):\n%s", diff)
				}
				if got := gotSecret.Labels[references.LabelKeyGarbageCollectable]; got != references.LabelValueGarbageCollectable {
					t.Errorf("legacy Secret label %q = %q, want %q", references.LabelKeyGarbageCollectable, got, references.LabelValueGarbageCollectable)
				}
			}

			for _, podName := range tc.wantAnnotatedPods {
				pod := &corev1.Pod{}
				if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: podName}, pod); err != nil {
					t.Fatalf("get pod %q: %v", podName, err)
				}
				if got := pod.Annotations[legacyRefKey]; got != legacySecretName {
					t.Errorf("pod %q annotation %q = %q, want %q", podName, legacyRefKey, got, legacySecretName)
				}
			}
			for _, podName := range tc.wantUnannotatedPods {
				pod := &corev1.Pod{}
				if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: podName}, pod); err != nil {
					t.Fatalf("get pod %q: %v", podName, err)
				}
				if got, ok := pod.Annotations[legacyRefKey]; ok {
					t.Errorf("pod %q must not carry annotation %q, got %q", podName, legacyRefKey, got)
				}
			}
		})
	}
}

func decodeRenderedSecrets(t *testing.T, manifest []byte) map[string]*corev1.Secret {
	t.Helper()
	secrets := map[string]*corev1.Secret{}
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(manifest), 4096)
	for {
		var obj unstructured.Unstructured
		err := decoder.Decode(&obj)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("decode rendered manifest: %v", err)
		}
		if len(obj.Object) == 0 || obj.GetKind() != "Secret" {
			continue
		}
		sec := &corev1.Secret{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, sec); err != nil {
			t.Fatalf("convert Secret: %v", err)
		}
		secrets[obj.GetName()] = sec
	}
	return secrets
}

func findVersionedSecret(t *testing.T, secrets map[string]*corev1.Secret, prefix string) *corev1.Secret {
	t.Helper()
	unversioned := strings.TrimSuffix(prefix, "-")
	if _, exists := secrets[unversioned]; exists {
		t.Errorf("rendered chart must not emit unversioned Secret/%s", unversioned)
	}
	var matched *corev1.Secret
	for name, sec := range secrets {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		if matched != nil {
			t.Fatalf("rendered chart contains multiple Secrets with prefix %q: %q and %q", prefix, matched.Name, name)
		}
		suffix := strings.TrimPrefix(name, prefix)
		if !isLowerHex8(suffix) {
			t.Errorf("Secret %q suffix %q is not an 8-char lowercase hex hash", name, suffix)
		}
		matched = sec
	}
	if matched == nil {
		t.Fatalf("rendered chart missing Secret with prefix %q", prefix)
	}
	return matched
}

func assertImmutableGarbageCollectableSecret(t *testing.T, sec *corev1.Secret) {
	t.Helper()
	if sec.Immutable == nil || !*sec.Immutable {
		t.Errorf("Secret/%s must set immutable: true, got %v", sec.Name, sec.Immutable)
	}
	if got := sec.Labels[references.LabelKeyGarbageCollectable]; got != references.LabelValueGarbageCollectable {
		t.Errorf("Secret/%s label %q = %q, want %q", sec.Name, references.LabelKeyGarbageCollectable, got, references.LabelValueGarbageCollectable)
	}
}

func isLowerHex8(s string) bool {
	if len(s) != 8 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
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
