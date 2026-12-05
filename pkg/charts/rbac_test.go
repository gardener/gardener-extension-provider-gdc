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

package charts_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/gardener/gardener/pkg/chartrenderer"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/apimachinery/pkg/version"

	"github.com/gardener/gardener-extension-provider-gdc/charts"
)

const (
	keepObjectAnnotation            = "resources.gardener.cloud/keep-object"
	deleteOnInvalidUpdateAnnotation = "resources.gardener.cloud/delete-on-invalid-update"
)

type renderedRBAC struct {
	clusterRoles        map[string]*rbacv1.ClusterRole
	clusterRoleBindings map[string]*rbacv1.ClusterRoleBinding
	roles               map[string]*rbacv1.Role
	roleBindings        map[string]*rbacv1.RoleBinding
	allObjects          []*unstructured.Unstructured
}

func newRenderer() chartrenderer.Interface {
	return chartrenderer.NewWithServerVersion(&version.Info{
		GitVersion: "v1.35.0",
		Major:      "1",
		Minor:      "35",
	})
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func archiveChartDir(t *testing.T, chartDir string) []byte {
	t.Helper()
	chartName := filepath.Base(chartDir)

	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)

	if err := filepath.WalkDir(chartDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(chartDir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		hdr := &tar.Header{
			Name: filepath.ToSlash(filepath.Join(chartName, rel)),
			Mode: 0o644,
			Size: int64(len(data)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err = tw.Write(data)
		return err
	}); err != nil {
		t.Fatalf("failed to archive chart %q: %v", chartDir, err)
	}

	if err := tw.Close(); err != nil {
		t.Fatalf("failed to close tar writer: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("failed to close gzip writer: %v", err)
	}
	return buf.Bytes()
}

func renderChartDir(t *testing.T, relPath, releaseName, namespace string, values any) *renderedRBAC {
	t.Helper()
	archive := archiveChartDir(t, filepath.Join(repoRoot(t), relPath))
	rendered, err := newRenderer().RenderArchive(archive, releaseName, namespace, values)
	if err != nil {
		t.Fatalf("failed to render chart %q: %v", relPath, err)
	}
	return decodeRBAC(t, rendered.Manifest())
}

func renderEmbeddedChart(t *testing.T, chartPath, releaseName, namespace string, values any) *renderedRBAC {
	t.Helper()
	rendered, err := newRenderer().RenderEmbeddedFS(charts.InternalChart, chartPath, releaseName, namespace, values)
	if err != nil {
		t.Fatalf("failed to render embedded chart %q: %v", chartPath, err)
	}
	return decodeRBAC(t, rendered.Manifest())
}

func decodeRBAC(t *testing.T, manifest []byte) *renderedRBAC {
	t.Helper()
	out := &renderedRBAC{
		clusterRoles:        make(map[string]*rbacv1.ClusterRole),
		clusterRoleBindings: make(map[string]*rbacv1.ClusterRoleBinding),
		roles:               make(map[string]*rbacv1.Role),
		roleBindings:        make(map[string]*rbacv1.RoleBinding),
	}

	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(manifest), 4096)
	for {
		var raw map[string]any
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("failed to decode rendered YAML: %v", err)
		}
		if len(raw) == 0 {
			continue
		}

		obj := &unstructured.Unstructured{Object: raw}
		out.allObjects = append(out.allObjects, obj)

		switch obj.GetKind() {
		case "ClusterRole":
			var cr rbacv1.ClusterRole
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &cr); err != nil {
				t.Fatalf("failed to decode ClusterRole %q: %v", obj.GetName(), err)
			}
			out.clusterRoles[cr.Name] = &cr
		case "ClusterRoleBinding":
			var crb rbacv1.ClusterRoleBinding
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &crb); err != nil {
				t.Fatalf("failed to decode ClusterRoleBinding %q: %v", obj.GetName(), err)
			}
			out.clusterRoleBindings[crb.Name] = &crb
		case "Role":
			var r rbacv1.Role
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &r); err != nil {
				t.Fatalf("failed to decode Role %q: %v", obj.GetName(), err)
			}
			out.roles[r.Namespace+"/"+r.Name] = &r
		case "RoleBinding":
			var rb rbacv1.RoleBinding
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &rb); err != nil {
				t.Fatalf("failed to decode RoleBinding %q: %v", obj.GetName(), err)
			}
			out.roleBindings[rb.Namespace+"/"+rb.Name] = &rb
		}
	}
	return out
}

func assertLeastPrivilegeInvariants(t *testing.T, chartLabel string, rbac *renderedRBAC) {
	t.Helper()

	for _, obj := range rbac.allObjects {
		if _, found := obj.GetAnnotations()[keepObjectAnnotation]; found {
			t.Errorf("%s: %s %q must not set %q annotation", chartLabel, obj.GetKind(), obj.GetName(), keepObjectAnnotation)
		}
	}

	forbiddenVerbs := []string{"*", "escalate", "bind", "impersonate"}
	checkRules := func(kind, name string, rules []rbacv1.PolicyRule, isClusterRole bool) {
		for i, rule := range rules {
			for _, g := range rule.APIGroups {
				if g == "*" {
					t.Errorf("%s: %s %q rule[%d] grants wildcard apiGroup", chartLabel, kind, name, i)
				}
			}
			for _, res := range rule.Resources {
				if res == "*" {
					t.Errorf("%s: %s %q rule[%d] grants wildcard resource", chartLabel, kind, name, i)
				}
				if isClusterRole && (res == "serviceaccounts/token" || res == "*/token") {
					t.Errorf("%s: %s %q rule[%d] must not grant cluster-wide %q", chartLabel, kind, name, i, res)
				}
			}
			for _, verb := range rule.Verbs {
				if slices.Contains(forbiddenVerbs, verb) {
					t.Errorf("%s: %s %q rule[%d] grants forbidden verb %q on resources %v", chartLabel, kind, name, i, verb, rule.Resources)
				}
			}
		}
	}

	for name, cr := range rbac.clusterRoles {
		checkRules("ClusterRole", name, cr.Rules, true)
	}
	for name, r := range rbac.roles {
		checkRules("Role", name, r.Rules, false)
	}
	for name, crb := range rbac.clusterRoleBindings {
		if crb.RoleRef.Kind == "ClusterRole" && crb.RoleRef.Name == "cluster-admin" {
			t.Errorf("%s: ClusterRoleBinding %q must not bind cluster-admin", chartLabel, name)
		}
	}
	for name, rb := range rbac.roleBindings {
		if rb.RoleRef.Kind == "ClusterRole" && rb.RoleRef.Name == "cluster-admin" {
			t.Errorf("%s: RoleBinding %q must not bind cluster-admin", chartLabel, name)
		}
	}
}

func assertWebhookWriteRulesScoped(t *testing.T, cr *rbacv1.ClusterRole, expectedWebhookName string, expectedResources ...string) {
	t.Helper()
	writeVerbs := []string{"patch", "update", "delete", "deletecollection"}
	foundScoped := make(map[string]bool, len(expectedResources))

	for i, rule := range cr.Rules {
		if !slices.Contains(rule.APIGroups, "admissionregistration.k8s.io") {
			continue
		}
		hasWriteVerb := false
		for _, v := range rule.Verbs {
			if slices.Contains(writeVerbs, v) {
				hasWriteVerb = true
				break
			}
		}
		if !hasWriteVerb {
			continue
		}
		if !slices.Equal(rule.ResourceNames, []string{expectedWebhookName}) {
			t.Errorf("ClusterRole %q rule[%d] grants write verbs %v on %v with resourceNames=%v; want [%q]",
				cr.Name, i, rule.Verbs, rule.Resources, rule.ResourceNames, expectedWebhookName)
		}
		for _, res := range rule.Resources {
			foundScoped[res] = true
		}
	}

	for _, res := range expectedResources {
		if !foundScoped[res] {
			t.Errorf("ClusterRole %q missing resourceNames-scoped write rule for %q", cr.Name, res)
		}
	}
}

func findRules(rules []rbacv1.PolicyRule, apiGroup, resource string) []rbacv1.PolicyRule {
	var matched []rbacv1.PolicyRule
	for _, r := range rules {
		if slices.Contains(r.APIGroups, apiGroup) && slices.Contains(r.Resources, resource) {
			matched = append(matched, r)
		}
	}
	return matched
}

func TestAdmissionChartsRBAC(t *testing.T) {
	appRBAC := renderChartDir(t, "charts/extension-admission/charts/application", "admission-gdch", "garden", map[string]any{})
	assertLeastPrivilegeInvariants(t, "extension-admission/application", appRBAC)

	const admissionName = "gardener-extension-admission-gdch"
	cr, ok := appRBAC.clusterRoles[admissionName]
	if !ok {
		t.Fatalf("expected ClusterRole %q in extension-admission/application", admissionName)
	}

	assertWebhookWriteRulesScoped(t, cr, admissionName, "mutatingwebhookconfigurations", "validatingwebhookconfigurations")

	secretRules := findRules(cr.Rules, "", "secrets")
	if len(secretRules) != 1 || !slices.Equal(secretRules[0].Verbs, []string{"get"}) {
		t.Errorf("expected admission secrets rule to grant only [get], got %+v", secretRules)
	}

	for _, res := range []string{"mutatingwebhookconfigurations", "validatingwebhookconfigurations"} {
		foundCreate := false
		for _, r := range findRules(cr.Rules, "admissionregistration.k8s.io", res) {
			if len(r.ResourceNames) == 0 && slices.Contains(r.Verbs, "create") && slices.Contains(r.Verbs, "get") {
				foundCreate = true
			}
		}
		if !foundCreate {
			t.Errorf("expected unscoped create/get rule for %q in admission ClusterRole", res)
		}
	}

	runtimeRBAC := renderChartDir(t, "charts/extension-admission/charts/runtime", "admission-gdch", "garden", map[string]any{})
	assertLeastPrivilegeInvariants(t, "extension-admission/runtime", runtimeRBAC)
}

func TestExtensionProviderSeedRBAC(t *testing.T) {
	seedRBAC := renderChartDir(t, "charts/extension-provider", "provider-gdch", "extension-provider-gdch-abc12", map[string]any{
		"gardener": map[string]any{
			"runtimeCluster": map[string]any{
				"enabled": false,
			},
		},
	})
	assertLeastPrivilegeInvariants(t, "extension-provider(seed)", seedRBAC)

	const providerName = "gardener-extension-provider-gdch"
	cr, ok := seedRBAC.clusterRoles[providerName]
	if !ok {
		t.Fatalf("expected ClusterRole %q in seed mode", providerName)
	}
	if len(seedRBAC.clusterRoles) != 1 {
		t.Errorf("expected exactly 1 ClusterRole in seed mode, got %d", len(seedRBAC.clusterRoles))
	}

	assertWebhookWriteRulesScoped(t, cr, providerName, "mutatingwebhookconfigurations")

	for _, res := range []string{"machineclasses", "machinedeployments", "machines", "machinesets"} {
		rules := findRules(cr.Rules, "machine.sapcloud.io", res)
		if len(rules) == 0 {
			t.Errorf("expected explicit machine.sapcloud.io rule for %q", res)
			continue
		}
		for _, v := range []string{"create", "get", "list", "watch", "patch", "update", "delete", "deletecollection"} {
			if !slices.Contains(rules[0].Verbs, v) {
				t.Errorf("machine.sapcloud.io %q missing verb %q", res, v)
			}
		}
	}

	if rules := findRules(cr.Rules, "resources.gardener.cloud", "managedresources"); len(rules) == 0 {
		t.Errorf("expected explicit managedresources rule in seed mode")
	}
	if rules := findRules(cr.Rules, "autoscaling.k8s.io", "verticalpodautoscalers"); len(rules) == 0 {
		t.Errorf("expected explicit verticalpodautoscalers rule in seed mode")
	}
	if rules := findRules(cr.Rules, "", "secrets"); len(rules) == 0 || !slices.Contains(rules[0].Verbs, "deletecollection") {
		t.Errorf("expected secrets rule with deletecollection in seed mode for worker cleanup")
	}
}

func TestExtensionProviderRuntimeRBAC(t *testing.T) {
	runtimeRBAC := renderChartDir(t, "charts/extension-provider", "provider-gdch", "runtime-extension-provider-gdch", map[string]any{
		"gardener": map[string]any{
			"runtimeCluster": map[string]any{
				"enabled":           true,
				"priorityClassName": "gardener-garden-system-400",
			},
		},
	})
	assertLeastPrivilegeInvariants(t, "extension-provider(runtime)", runtimeRBAC)

	const expectedRoleName = "gardener-extension-provider-gdch-runtime-runtime"
	const expectedWebhookName = "gardener-extension-provider-gdch-runtime"
	cr, ok := runtimeRBAC.clusterRoles[expectedRoleName]
	if !ok {
		t.Fatalf("expected ClusterRole %q in runtime mode, got keys %v", expectedRoleName, runtimeRBAC.clusterRoles)
	}
	if len(runtimeRBAC.clusterRoles) != 1 {
		t.Errorf("expected exactly 1 ClusterRole in runtime mode, got %d", len(runtimeRBAC.clusterRoles))
	}

	assertWebhookWriteRulesScoped(t, cr, expectedWebhookName, "mutatingwebhookconfigurations")

	nsRules := findRules(cr.Rules, "", "namespaces")
	if len(nsRules) != 1 || !slices.Equal(nsRules[0].Verbs, []string{"get", "list", "watch"}) {
		t.Errorf("expected read-only namespaces [get list watch] in runtime mode, got %+v", nsRules)
	}
	if nsFinalizerRules := findRules(cr.Rules, "", "namespaces/finalizers"); len(nsFinalizerRules) != 0 {
		t.Errorf("runtime mode must not grant namespaces/finalizers, got %+v", nsFinalizerRules)
	}

	secretRules := findRules(cr.Rules, "", "secrets")
	if len(secretRules) != 1 {
		t.Fatalf("expected 1 secrets rule in runtime mode, got %+v", secretRules)
	}
	if slices.Contains(secretRules[0].Verbs, "deletecollection") {
		t.Errorf("runtime mode must not grant deletecollection on secrets")
	}

	for _, disallowed := range []struct {
		group    string
		resource string
	}{
		{"extensions.gardener.cloud", "infrastructures"},
		{"extensions.gardener.cloud", "workers"},
		{"extensions.gardener.cloud", "controlplanes"},
		{"extensions.gardener.cloud", "bastions"},
		{"machine.sapcloud.io", "machineclasses"},
		{"rbac.authorization.k8s.io", "clusterrolebindings"},
	} {
		if rules := findRules(cr.Rules, disallowed.group, disallowed.resource); len(rules) != 0 {
			t.Errorf("runtime mode must not grant %s/%s, got %+v", disallowed.group, disallowed.resource, rules)
		}
	}
}

func TestShootCloudControllerManagerRBAC(t *testing.T) {
	ccmRBAC := renderEmbeddedChart(t, "internal/shoot-system-components/charts/cloud-controller-manager", "shoot-system-components", "kube-system", map[string]any{})
	assertLeastPrivilegeInvariants(t, "shoot-system-components/cloud-controller-manager", ccmRBAC)

	const ccmName = "extensions.gardener.cloud:provider-gdch:cloud-controller-manager"

	cr, ok := ccmRBAC.clusterRoles[ccmName]
	if !ok {
		t.Fatalf("expected scoped ClusterRole %q", ccmName)
	}
	for _, required := range []struct {
		group    string
		resource string
		verbs    []string
	}{
		{"", "events", []string{"create", "patch", "update"}},
		{"events.k8s.io", "events", []string{"create", "patch", "update"}},
		{"", "nodes", []string{"get", "list", "watch", "patch", "update", "delete"}},
		{"", "nodes/status", []string{"patch", "update"}},
		{"", "services", []string{"get", "list", "watch", "patch", "update"}},
		{"", "services/status", []string{"patch", "update"}},
		{"authentication.k8s.io", "tokenreviews", []string{"create"}},
		{"authorization.k8s.io", "subjectaccessreviews", []string{"create"}},
	} {
		rules := findRules(cr.Rules, required.group, required.resource)
		if len(rules) == 0 {
			t.Errorf("ClusterRole %q missing rule for %s/%s", ccmName, required.group, required.resource)
			continue
		}
		for _, v := range required.verbs {
			if !slices.Contains(rules[0].Verbs, v) {
				t.Errorf("ClusterRole %q %s/%s missing verb %q", ccmName, required.group, required.resource, v)
			}
		}
	}

	crb, ok := ccmRBAC.clusterRoleBindings[ccmName]
	if !ok {
		t.Fatalf("expected ClusterRoleBinding %q", ccmName)
	}
	if crb.RoleRef.Kind != "ClusterRole" || crb.RoleRef.Name != ccmName {
		t.Errorf("ClusterRoleBinding %q roleRef = %+v; want ClusterRole/%s", ccmName, crb.RoleRef, ccmName)
	}
	if crb.Annotations[deleteOnInvalidUpdateAnnotation] != "true" {
		t.Errorf("ClusterRoleBinding %q missing %q: \"true\" annotation for upgrade recreation", ccmName, deleteOnInvalidUpdateAnnotation)
	}

	roleKey := "kube-system/" + ccmName
	role, ok := ccmRBAC.roles[roleKey]
	if !ok {
		t.Fatalf("expected Role %q in kube-system", roleKey)
	}

	tokenRules := findRules(role.Rules, "", "serviceaccounts/token")
	if len(tokenRules) != 1 || !slices.Equal(tokenRules[0].ResourceNames, []string{"node-controller", "service-controller"}) || !slices.Equal(tokenRules[0].Verbs, []string{"create"}) {
		t.Errorf("expected kube-system Role serviceaccounts/token rule scoped to [node-controller service-controller] with [create], got %+v", tokenRules)
	}

	var foundNamedLease bool
	for _, r := range findRules(role.Rules, "coordination.k8s.io", "leases") {
		if slices.Equal(r.ResourceNames, []string{"cloud-controller-manager"}) &&
			slices.Contains(r.Verbs, "get") && slices.Contains(r.Verbs, "update") {
			foundNamedLease = true
		}
	}
	if !foundNamedLease {
		t.Errorf("expected kube-system Role leases rule scoped to resourceNames=[cloud-controller-manager]")
	}

	if _, ok := ccmRBAC.roleBindings[roleKey]; !ok {
		t.Errorf("expected RoleBinding %q", roleKey)
	}

	authReaderKey := "kube-system/" + ccmName + ":auth-reader"
	authRB, ok := ccmRBAC.roleBindings[authReaderKey]
	if !ok {
		t.Fatalf("expected RoleBinding %q", authReaderKey)
	}
	if authRB.RoleRef.Kind != "Role" || authRB.RoleRef.Name != "extension-apiserver-authentication-reader" {
		t.Errorf("RoleBinding %q roleRef = %+v; want Role/extension-apiserver-authentication-reader", authReaderKey, authRB.RoleRef)
	}

	// Verify sibling RBAC templates remain intact and compliant.
	for _, sibling := range []string{"gvm:cloud-provider", "system:controller:cloud-node-controller"} {
		if _, ok := ccmRBAC.clusterRoles[sibling]; !ok {
			t.Errorf("expected sibling ClusterRole %q", sibling)
		}
		if _, ok := ccmRBAC.clusterRoleBindings[sibling]; !ok {
			t.Errorf("expected sibling ClusterRoleBinding %q", sibling)
		}
	}

	// Also verify the full shoot-system-components umbrella chart (including csi-driver-node) renders cleanly.
	umbrellaRBAC := renderEmbeddedChart(t, "internal/shoot-system-components", "shoot-system-components", "kube-system", map[string]any{
		"cloud-controller-manager": map[string]any{"enabled": true},
		"csi-driver-node": map[string]any{
			"enabled":           true,
			"kubernetesVersion": "1.35.0",
			"vpaEnabled":        false,
			"topologyKey":       "topology.kubernetes.io/zone",
			"webhookConfig": map[string]any{
				"url":      "https://csi-snapshot-validation.test/volumesnapshot",
				"caBundle": "",
			},
			"images": map[string]any{
				"csi-driver":                "registry.example/csi-driver:v1",
				"csi-liveness-probe":        "registry.example/csi-liveness-probe:v1",
				"csi-node-driver-registrar": "registry.example/csi-node-driver-registrar:v1",
			},
		},
	})
	assertLeastPrivilegeInvariants(t, "shoot-system-components(umbrella)", umbrellaRBAC)
}
