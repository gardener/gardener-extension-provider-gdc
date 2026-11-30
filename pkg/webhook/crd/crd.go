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
	"fmt"
	"strings"

	"github.com/gardener/gardener/extensions/pkg/webhook"
	"github.com/go-logr/logr"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// celReservedKeywords is the set of CEL reserved symbols that Kubernetes
// escapes as "__<keyword>__" in CRD validation schemas prior to Kubernetes 1.32.
// Matches k8s.io/apiserver/pkg/cel/escaping.go and the CEL language specification.
var celReservedKeywords = map[string]struct{}{
	"true":      {},
	"false":     {},
	"null":      {},
	"in":        {},
	"as":        {},
	"break":     {},
	"const":     {},
	"continue":  {},
	"else":      {},
	"for":       {},
	"function":  {},
	"if":        {},
	"import":    {},
	"let":       {},
	"loop":      {},
	"package":   {},
	"namespace": {},
	"return":    {},
	"var":       {},
	"void":      {},
	"while":     {},
}

type celTokenKind int

const (
	tokOther celTokenKind = iota
	tokMemberEnd
	tokSelectDot
	tokNumber
)

type mutator struct {
	logger logr.Logger
}

// NewCRDMutator returns a new CRD mutator.
func NewCRDMutator() webhook.Mutator {
	return &mutator{
		logger: log.Log.WithName("crd-mutator"),
	}
}

func (m *mutator) Mutate(_ context.Context, newObj, _ client.Object) error {
	crd, ok := newObj.(*apiextensionsv1.CustomResourceDefinition)
	if !ok {
		return fmt.Errorf("expected *apiextensionsv1.CustomResourceDefinition but got %T", newObj)
	}

	m.logger.Info("Mutating CRD", "name", crd.GetName())

	mutated := false
	for i := range crd.Spec.Versions {
		schema := crd.Spec.Versions[i].Schema
		if schema == nil || schema.OpenAPIV3Schema == nil {
			continue
		}
		if mutateSchema(schema.OpenAPIV3Schema) {
			mutated = true
		}
	}

	if mutated {
		m.logger.Info("CRD mutated to escape CEL keywords", "name", crd.GetName())
	}

	return nil
}

// mutateSchema recursively walks an OpenAPI v3 schema and escapes CEL reserved
// keywords only inside x-kubernetes-validations rule and messageExpression fields.
func mutateSchema(schema *apiextensionsv1.JSONSchemaProps) bool {
	if schema == nil {
		return false
	}

	mutated := false

	for i := range schema.XValidations {
		if escaped, changed := escapeCELKeywords(schema.XValidations[i].Rule); changed {
			schema.XValidations[i].Rule = escaped
			mutated = true
		}
		if escaped, changed := escapeCELKeywords(schema.XValidations[i].MessageExpression); changed {
			schema.XValidations[i].MessageExpression = escaped
			mutated = true
		}
	}

	for k, prop := range schema.Properties {
		if mutateSchema(&prop) {
			schema.Properties[k] = prop
			mutated = true
		}
	}

	for k, prop := range schema.PatternProperties {
		if mutateSchema(&prop) {
			schema.PatternProperties[k] = prop
			mutated = true
		}
	}

	for k, def := range schema.Definitions {
		if mutateSchema(&def) {
			schema.Definitions[k] = def
			mutated = true
		}
	}

	if schema.AdditionalProperties != nil && schema.AdditionalProperties.Schema != nil {
		if mutateSchema(schema.AdditionalProperties.Schema) {
			mutated = true
		}
	}

	if schema.AdditionalItems != nil && schema.AdditionalItems.Schema != nil {
		if mutateSchema(schema.AdditionalItems.Schema) {
			mutated = true
		}
	}

	if schema.Items != nil {
		if schema.Items.Schema != nil {
			if mutateSchema(schema.Items.Schema) {
				mutated = true
			}
		}
		for i := range schema.Items.JSONSchemas {
			if mutateSchema(&schema.Items.JSONSchemas[i]) {
				mutated = true
			}
		}
	}

	for i := range schema.AllOf {
		if mutateSchema(&schema.AllOf[i]) {
			mutated = true
		}
	}
	for i := range schema.AnyOf {
		if mutateSchema(&schema.AnyOf[i]) {
			mutated = true
		}
	}
	for i := range schema.OneOf {
		if mutateSchema(&schema.OneOf[i]) {
			mutated = true
		}
	}
	if schema.Not != nil {
		if mutateSchema(schema.Not) {
			mutated = true
		}
	}

	for k, dep := range schema.Dependencies {
		if dep.Schema != nil {
			if mutateSchema(dep.Schema) {
				schema.Dependencies[k] = dep
				mutated = true
			}
		}
	}

	return mutated
}

// escapeCELKeywords rewrites field-access occurrences of CEL reserved keywords
// (e.g. self.namespace -> self.__namespace__) while leaving string/bytes literals,
// comments, backtick-escaped identifiers, numeric tokens, and standalone keywords untouched.
func escapeCELKeywords(expr string) (string, bool) {
	if expr == "" {
		return expr, false
	}

	var b strings.Builder
	mutated := false
	lastToken := tokOther
	n := len(expr)

	for i := 0; i < n; {
		ch := expr[i]

		// Whitespace preserves the previous significant token (e.g. multi-line `self\n  .namespace`).
		if isCELWhitespace(ch) {
			b.WriteByte(ch)
			i++
			continue
		}

		// Line comment: '//' until newline or EOF. Copy verbatim and preserve lastToken.
		if ch == '/' && i+1 < n && expr[i+1] == '/' {
			start := i
			i += 2
			for i < n && expr[i] != '\n' {
				i++
			}
			b.WriteString(expr[start:i])
			continue
		}

		// String or bytes literal (including raw r/R, bytes b/B, and triple-quoted variants).
		if quoteStart, raw, ok := matchStringPrefix(expr, i); ok {
			end := scanStringLiteral(expr, quoteStart, raw)
			b.WriteString(expr[i:end])
			i = end
			lastToken = tokOther
			continue
		}

		// Backtick-escaped identifier: `...`
		if ch == '`' {
			start := i
			i++
			for i < n && expr[i] != '`' {
				i++
			}
			if i < n {
				i++
			}
			b.WriteString(expr[start:i])
			lastToken = tokMemberEnd
			continue
		}

		// Dot operator (field selection '.' or optional field selection '.?').
		if ch == '.' {
			if lastToken == tokMemberEnd {
				if i+1 < n && expr[i+1] == '?' {
					b.WriteString(".?")
					i += 2
				} else {
					b.WriteByte('.')
					i++
				}
				lastToken = tokSelectDot
			} else {
				b.WriteByte('.')
				i++
				lastToken = tokOther
			}
			continue
		}

		// Numeric literal.
		if isDigit(ch) {
			end := scanNumber(expr, i)
			b.WriteString(expr[i:end])
			i = end
			lastToken = tokNumber
			continue
		}

		// Identifier or keyword.
		if isIdentStart(ch) {
			start := i
			i++
			for i < n && isIdentPart(expr[i]) {
				i++
			}
			ident := expr[start:i]
			if lastToken == tokSelectDot {
				if _, reserved := celReservedKeywords[ident]; reserved {
					b.WriteString("__")
					b.WriteString(ident)
					b.WriteString("__")
					mutated = true
				} else {
					b.WriteString(ident)
				}
				lastToken = tokMemberEnd
			} else {
				b.WriteString(ident)
				if _, reserved := celReservedKeywords[ident]; reserved {
					lastToken = tokOther
				} else {
					lastToken = tokMemberEnd
				}
			}
			continue
		}

		// Closing delimiters that can end a selectable member expression.
		if ch == ')' || ch == ']' || ch == '}' {
			b.WriteByte(ch)
			i++
			lastToken = tokMemberEnd
			continue
		}

		// All other operators and punctuation.
		b.WriteByte(ch)
		i++
		lastToken = tokOther
	}

	if !mutated {
		return expr, false
	}
	return b.String(), true
}

// matchStringPrefix reports whether expr[i:] starts a CEL string or bytes literal
// (quotes ', ", ”', """ with optional raw r/R and/or bytes b/B prefixes).
func matchStringPrefix(expr string, i int) (quoteStart int, raw bool, ok bool) {
	n := len(expr)
	c := expr[i]
	if c == '\'' || c == '"' {
		return i, false, true
	}
	if i+1 < n {
		c1 := expr[i+1]
		if (c == 'r' || c == 'R') && (c1 == '\'' || c1 == '"') {
			return i + 1, true, true
		}
		if (c == 'b' || c == 'B') && (c1 == '\'' || c1 == '"') {
			return i + 1, false, true
		}
	}
	if i+2 < n {
		c1 := expr[i+1]
		c2 := expr[i+2]
		if (((c == 'b' || c == 'B') && (c1 == 'r' || c1 == 'R')) ||
			((c == 'r' || c == 'R') && (c1 == 'b' || c1 == 'B'))) &&
			(c2 == '\'' || c2 == '"') {
			return i + 2, true, true
		}
	}
	return 0, false, false
}

// scanStringLiteral scans a CEL string or bytes literal starting at quoteStart
// and returns the byte offset immediately after the closing quote (or len(expr) if unterminated).
func scanStringLiteral(expr string, quoteStart int, raw bool) int {
	n := len(expr)
	q := expr[quoteStart]

	// Triple-quoted string literal (''' or """).
	if quoteStart+2 < n && expr[quoteStart+1] == q && expr[quoteStart+2] == q {
		i := quoteStart + 3
		for i < n {
			if !raw && expr[i] == '\\' {
				i += 2
				if i > n {
					return n
				}
				continue
			}
			if i+2 < n && expr[i] == q && expr[i+1] == q && expr[i+2] == q {
				return i + 3
			}
			i++
		}
		return n
	}

	// Single-line string literal (' or ").
	i := quoteStart + 1
	for i < n {
		ch := expr[i]
		if !raw && ch == '\\' {
			i += 2
			if i > n {
				return n
			}
			continue
		}
		if ch == q {
			return i + 1
		}
		if ch == '\n' || ch == '\r' {
			return i
		}
		i++
	}
	return n
}

// scanNumber scans a CEL integer, unsigned integer, or floating-point literal starting at start.
func scanNumber(expr string, start int) int {
	n := len(expr)
	i := start

	// Hexadecimal literal: 0x... or 0X...
	if expr[i] == '0' && i+1 < n && (expr[i+1] == 'x' || expr[i+1] == 'X') {
		i += 2
		for i < n && isHexDigit(expr[i]) {
			i++
		}
		if i < n && (expr[i] == 'u' || expr[i] == 'U') {
			i++
		}
		return i
	}

	for i < n && isDigit(expr[i]) {
		i++
	}
	// Fractional part only when '.' is followed by a digit.
	if i+1 < n && expr[i] == '.' && isDigit(expr[i+1]) {
		i += 2
		for i < n && isDigit(expr[i]) {
			i++
		}
	}
	// Optional exponent: (e|E)[+-]?DIGIT+
	if i < n && (expr[i] == 'e' || expr[i] == 'E') {
		j := i + 1
		if j < n && (expr[j] == '+' || expr[j] == '-') {
			j++
		}
		if j < n && isDigit(expr[j]) {
			i = j + 1
			for i < n && isDigit(expr[i]) {
				i++
			}
		}
	}
	if i < n && (expr[i] == 'u' || expr[i] == 'U') {
		i++
	}
	return i
}

func isCELWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f'
}

func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

func isHexDigit(c byte) bool {
	return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || isDigit(c)
}
