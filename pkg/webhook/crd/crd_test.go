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

package crd

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestEscapeCELKeywords(t *testing.T) {
	tests := []struct {
		name        string
		expr        string
		want        string
		wantMutated bool
	}{
		{
			name:        "empty expression",
			expr:        "",
			want:        "",
			wantMutated: false,
		},
		{
			name:        "escape namespace on self and oldSelf",
			expr:        "self.namespace == oldSelf.namespace",
			want:        "self.__namespace__ == oldSelf.__namespace__",
			wantMutated: true,
		},
		{
			name:        "escape in and for field accesses",
			expr:        "self.in == item.for",
			want:        "self.__in__ == item.__for__",
			wantMutated: true,
		},
		{
			name:        "chained reserved keywords",
			expr:        "self.in.for.while.return",
			want:        "self.__in__.__for__.__while__.__return__",
			wantMutated: true,
		},
		{
			name:        "optional select on reserved keyword",
			expr:        "self.?namespace.orValue('') != ''",
			want:        "self.?__namespace__.orValue('') != ''",
			wantMutated: true,
		},
		{
			name:        "indexed and parenthesized receivers",
			expr:        "self.items[0].namespace == (self.ref).in",
			want:        "self.items[0].__namespace__ == (self.ref).__in__",
			wantMutated: true,
		},
		{
			name:        "identifier ending with digit",
			expr:        "v1.namespace == obj2.in",
			want:        "v1.__namespace__ == obj2.__in__",
			wantMutated: true,
		},
		{
			name:        "multiline select",
			expr:        "self\n  .namespace != 'default'",
			want:        "self\n  .__namespace__ != 'default'",
			wantMutated: true,
		},
		{
			name:        "variable named r or b or br",
			expr:        "r.namespace == b.in && br.for != ''",
			want:        "r.__namespace__ == b.__in__ && br.__for__ != ''",
			wantMutated: true,
		},
		{
			name:        "all 21 CEL reserved keywords",
			expr:        "a.true && a.false && a.null && a.in && a.as && a.break && a.const && a.continue && a.else && a.for && a.function && a.if && a.import && a.let && a.loop && a.package && a.namespace && a.return && a.var && a.void && a.while",
			want:        "a.__true__ && a.__false__ && a.__null__ && a.__in__ && a.__as__ && a.__break__ && a.__const__ && a.__continue__ && a.__else__ && a.__for__ && a.__function__ && a.__if__ && a.__import__ && a.__let__ && a.__loop__ && a.__package__ && a.__namespace__ && a.__return__ && a.__var__ && a.__void__ && a.__while__",
			wantMutated: true,
		},
		{
			name:        "standalone keywords untouched",
			expr:        "self.enabled == true && self.other != false && self.x != null && 'a' in self.list",
			want:        "self.enabled == true && self.other != false && self.x != null && 'a' in self.list",
			wantMutated: false,
		},
		{
			name:        "already escaped keyword is idempotent",
			expr:        "self.__namespace__ == oldSelf.__namespace__",
			want:        "self.__namespace__ == oldSelf.__namespace__",
			wantMutated: false,
		},
		{
			name:        "identifier with keyword prefix or suffix untouched",
			expr:        "self.namespaceName == self.in_progress && self.format == self.my_namespace",
			want:        "self.namespaceName == self.in_progress && self.format == self.my_namespace",
			wantMutated: false,
		},
		{
			name:        "single-quoted string literal untouched",
			expr:        "self.path == 'foo.namespace'",
			want:        "self.path == 'foo.namespace'",
			wantMutated: false,
		},
		{
			name:        "double-quoted string literal untouched",
			expr:        `self.path == "a.in.b"`,
			want:        `self.path == "a.in.b"`,
			wantMutated: false,
		},
		{
			name:        "raw string literals untouched",
			expr:        `self.pattern.matches(r"x.for") && self.pattern.matches(R'y.namespace')`,
			want:        `self.pattern.matches(r"x.for") && self.pattern.matches(R'y.namespace')`,
			wantMutated: false,
		},
		{
			name:        "raw string ending with backslash does not swallow following code",
			expr:        `r"C:\dir\.for\" + self.namespace`,
			want:        `r"C:\dir\.for\" + self.__namespace__`,
			wantMutated: true,
		},
		{
			name:        "bytes and raw bytes literals untouched",
			expr:        `self.raw == b"a.in" && self.raw2 == br'b.for' && self.raw3 == BR"""c.const"""`,
			want:        `self.raw == b"a.in" && self.raw2 == br'b.for' && self.raw3 == BR"""c.const"""`,
			wantMutated: false,
		},
		{
			name:        "triple-quoted string literals untouched",
			expr:        "self.text == \"\"\"\n.const\nself.namespace\n\"\"\" && self.other == '''\n.for\n'''",
			want:        "self.text == \"\"\"\n.const\nself.namespace\n\"\"\" && self.other == '''\n.for\n'''",
			wantMutated: false,
		},
		{
			name:        "escaped quotes inside single, double, and triple-quoted strings",
			expr:        `'it\'s.namespace' + "quote\".in" + "backslash\\" + """escaped \""" .const""" + self.namespace`,
			want:        `'it\'s.namespace' + "quote\".in" + "backslash\\" + """escaped \""" .const""" + self.__namespace__`,
			wantMutated: true,
		},
		{
			name:        "line comment untouched while following line is escaped",
			expr:        "// check self.namespace and .for\nself.namespace != 'default' // trailing .in",
			want:        "// check self.namespace and .for\nself.__namespace__ != 'default' // trailing .in",
			wantMutated: true,
		},
		{
			name:        "double slash inside string is not treated as comment",
			expr:        `self.url != "https://example.com/.namespace" && self.namespace != ""`,
			want:        `self.url != "https://example.com/.namespace" && self.__namespace__ != ""`,
			wantMutated: true,
		},
		{
			name:        "messageExpression preserves string literal and escapes field access",
			expr:        `"invalid .namespace value: " + self.namespace`,
			want:        `"invalid .namespace value: " + self.__namespace__`,
			wantMutated: true,
		},
		{
			name:        "double dot and numeric literals before dot untouched",
			expr:        `..namespace && self..in && 1.true && 1.5.for && 0x10.const && 10u.while`,
			want:        `..namespace && self..in && 1.true && 1.5.for && 0x10.const && 10u.while`,
			wantMutated: false,
		},
		{
			name:        "backtick-escaped identifier preserved and selectable",
			expr:        "self.`namespace` == self.`a-b`.namespace",
			want:        "self.`namespace` == self.`a-b`.__namespace__",
			wantMutated: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, mutated := escapeCELKeywords(tc.expr)
			if got != tc.want {
				t.Errorf("escapeCELKeywords(%q) = %q, want %q", tc.expr, got, tc.want)
			}
			if mutated != tc.wantMutated {
				t.Errorf("escapeCELKeywords(%q) mutated = %t, want %t", tc.expr, mutated, tc.wantMutated)
			}

			// Verify idempotency: running a second pass must produce zero further mutations.
			got2, mutated2 := escapeCELKeywords(got)
			if got2 != got || mutated2 {
				t.Errorf("escapeCELKeywords not idempotent: second pass(%q) = (%q, %t)", got, got2, mutated2)
			}
		})
	}
}

func TestMutate(t *testing.T) {
	t.Run("escapes only x-kubernetes-validations rule and messageExpression while preserving all other CRD fields", func(t *testing.T) {
		crd := &apiextensionsv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{
				Name: "widgets.example.com",
				Annotations: map[string]string{
					"example.com/field-ref": ".metadata.namespace",
					"example.com/keyword":   "self.in",
				},
			},
			Spec: apiextensionsv1.CustomResourceDefinitionSpec{
				Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
					{
						Name:   "v1alpha1",
						Schema: nil, // nil schema must be safely skipped
					},
					{
						Name:   "v1beta1",
						Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: nil},
					},
					{
						Name: "v1",
						AdditionalPrinterColumns: []apiextensionsv1.CustomResourceColumnDefinition{
							{
								Name:     "Namespace",
								Type:     "string",
								JSONPath: ".metadata.namespace",
							},
							{
								Name:     "Input",
								Type:     "string",
								JSONPath: ".spec.in",
							},
						},
						Schema: &apiextensionsv1.CustomResourceValidation{
							OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
								Type:        "object",
								Description: "CRD with self.namespace and .for in description",
								XValidations: apiextensionsv1.ValidationRules{
									{
										Rule:              "self.namespace == oldSelf.namespace && self.tag != 'foo.namespace'",
										Message:           "spec.namespace is immutable",
										MessageExpression: `"field .namespace cannot change from " + oldSelf.namespace + " to " + self.namespace`,
										FieldPath:         ".spec.namespace",
									},
								},
								Properties: map[string]apiextensionsv1.JSONSchemaProps{
									"mode": {
										Type:        "string",
										Description: "Accepts .namespace and .in literals",
										Pattern:     `^\.in$`,
										Default:     &apiextensionsv1.JSON{Raw: []byte(`".namespace"`)},
										Enum: []apiextensionsv1.JSON{
											{Raw: []byte(`".namespace"`)},
											{Raw: []byte(`".for"`)},
										},
									},
									"nested": {
										Type: "object",
										XValidations: apiextensionsv1.ValidationRules{
											{Rule: "self.in != ''"},
										},
										AdditionalProperties: &apiextensionsv1.JSONSchemaPropsOrBool{
											Schema: &apiextensionsv1.JSONSchemaProps{
												Type: "object",
												XValidations: apiextensionsv1.ValidationRules{
													{Rule: "self.for > 0"},
												},
											},
										},
									},
									"list": {
										Type: "array",
										Items: &apiextensionsv1.JSONSchemaPropsOrArray{
											Schema: &apiextensionsv1.JSONSchemaProps{
												Type: "object",
												XValidations: apiextensionsv1.ValidationRules{
													{Rule: "self.while == true"},
												},
											},
											JSONSchemas: []apiextensionsv1.JSONSchemaProps{
												{
													Type: "object",
													XValidations: apiextensionsv1.ValidationRules{
														{Rule: "self.return != ''"},
													},
												},
											},
										},
									},
									"combinators": {
										AllOf: []apiextensionsv1.JSONSchemaProps{
											{XValidations: apiextensionsv1.ValidationRules{{Rule: "self.as != ''"}}},
										},
										AnyOf: []apiextensionsv1.JSONSchemaProps{
											{XValidations: apiextensionsv1.ValidationRules{{Rule: "self.const != ''"}}},
										},
										OneOf: []apiextensionsv1.JSONSchemaProps{
											{XValidations: apiextensionsv1.ValidationRules{{Rule: "self.else != ''"}}},
										},
										Not: &apiextensionsv1.JSONSchemaProps{
											XValidations: apiextensionsv1.ValidationRules{{Rule: "self.void != ''"}},
										},
										Dependencies: apiextensionsv1.JSONSchemaDependencies{
											"depSchema": {
												Schema: &apiextensionsv1.JSONSchemaProps{
													XValidations: apiextensionsv1.ValidationRules{{Rule: "self.let != ''"}},
												},
											},
											"depNames": {
												Property: []string{".namespace"},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}

		expected := crd.DeepCopy()
		v1Schema := expected.Spec.Versions[2].Schema.OpenAPIV3Schema
		v1Schema.XValidations[0].Rule = "self.__namespace__ == oldSelf.__namespace__ && self.tag != 'foo.namespace'"
		v1Schema.XValidations[0].MessageExpression = `"field .namespace cannot change from " + oldSelf.__namespace__ + " to " + self.__namespace__`

		nested := v1Schema.Properties["nested"]
		nested.XValidations[0].Rule = "self.__in__ != ''"
		nested.AdditionalProperties.Schema.XValidations[0].Rule = "self.__for__ > 0"
		v1Schema.Properties["nested"] = nested

		list := v1Schema.Properties["list"]
		list.Items.Schema.XValidations[0].Rule = "self.__while__ == true"
		list.Items.JSONSchemas[0].XValidations[0].Rule = "self.__return__ != ''"
		v1Schema.Properties["list"] = list

		comb := v1Schema.Properties["combinators"]
		comb.AllOf[0].XValidations[0].Rule = "self.__as__ != ''"
		comb.AnyOf[0].XValidations[0].Rule = "self.__const__ != ''"
		comb.OneOf[0].XValidations[0].Rule = "self.__else__ != ''"
		comb.Not.XValidations[0].Rule = "self.__void__ != ''"
		comb.Dependencies["depSchema"].Schema.XValidations[0].Rule = "self.__let__ != ''"
		v1Schema.Properties["combinators"] = comb

		m := NewCRDMutator()
		if err := m.Mutate(context.Background(), crd, nil); err != nil {
			t.Fatalf("Mutate failed: %v", err)
		}

		if diff := cmp.Diff(expected, crd); diff != "" {
			t.Errorf("Unexpected mutation (-want +got):\n%s", diff)
		}

		// Calling Mutate a second time must be idempotent.
		if err := m.Mutate(context.Background(), crd, nil); err != nil {
			t.Fatalf("Second Mutate failed: %v", err)
		}
		if diff := cmp.Diff(expected, crd); diff != "" {
			t.Errorf("Second Mutate was not idempotent (-want +got):\n%s", diff)
		}
	})

	t.Run("does not mutate standalone keywords or non-validation fields", func(t *testing.T) {
		crd := &apiextensionsv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: "unchanged.example.com"},
			Spec: apiextensionsv1.CustomResourceDefinitionSpec{
				Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
					{
						Name: "v1",
						AdditionalPrinterColumns: []apiextensionsv1.CustomResourceColumnDefinition{
							{Name: "Namespace", Type: "string", JSONPath: ".metadata.namespace"},
						},
						Schema: &apiextensionsv1.CustomResourceValidation{
							OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
								Type: "object",
								XValidations: apiextensionsv1.ValidationRules{
									{Rule: "self.enabled == true && self.name != 'a.namespace' // .for"},
								},
							},
						},
					},
				},
			},
		}
		expected := crd.DeepCopy()

		m := NewCRDMutator()
		if err := m.Mutate(context.Background(), crd, nil); err != nil {
			t.Fatalf("Mutate failed: %v", err)
		}
		if diff := cmp.Diff(expected, crd); diff != "" {
			t.Errorf("Expected CRD to remain unchanged (-want +got):\n%s", diff)
		}
	})

	t.Run("returns error for non-CRD object", func(t *testing.T) {
		m := NewCRDMutator()
		if err := m.Mutate(context.Background(), &corev1.ConfigMap{}, nil); err == nil {
			t.Fatal("expected error when mutating non-CRD object, got nil")
		}
	})
}
