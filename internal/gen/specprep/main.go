// Command specprep readies schemas/openapi.json for oapi-codegen, which reads OpenAPI
// 3.0 and is only asked for the client here (typegen writes the types).
//
// It writes a copy of the spec that:
//   - says 3.0.3 and rewrites the 3.1 forms oapi-codegen cannot read: `type: [T, "null"]`
//     becomes `type: T, nullable: true`, `const` becomes a one-value `enum`, boolean
//     schemas are left alone (paths have none), and `anyOf: [X, null]` becomes X;
//   - replaces every component schema with a stand-in of the same JSON type, since
//     oapi-codegen only needs the names (the types come from typegen);
//
// and an oapi-codegen config that excludes every component schema from type generation,
// so the client refers to typegen's types by name.
//
// Usage: specprep -spec openapi.json -out-spec prepped.json -out-config oapi.yaml -templates dir
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	spec := flag.String("spec", "", "OpenAPI 3.1 file")
	outSpec := flag.String("out-spec", "", "prepared spec to write")
	outConfig := flag.String("out-config", "", "oapi-codegen config to write")
	templates := flag.String("templates", "", "directory with the client templates")
	output := flag.String("output", "rest_gen.go", "the Go file oapi-codegen writes")
	pkg := flag.String("pkg", "cortadis", "package name")
	idsPath := flag.String("ids", "", "ids.json: named types for plain-string ID parameters")
	routes := flag.String("routes", "", "Go file to write the routes that take an Idempotency-Key to")
	flag.Parse()

	data, err := os.ReadFile(*spec)
	if err != nil {
		log.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		log.Fatal(err)
	}
	doc["openapi"] = "3.0.3"
	comps, _ := doc["components"].(map[string]any)
	schemas, _ := comps["schemas"].(map[string]any)
	var names []string
	for name, s := range schemas {
		names = append(names, name)
		schemas[name] = standIn(s, schemas)
	}
	sort.Strings(names)
	if *idsPath != "" {
		typeParams(*idsPath, doc["paths"])
	}
	if *routes != "" {
		writeRoutes(*routes, *pkg, doc["paths"])
	}
	if paths, ok := doc["paths"]; ok {
		doc["paths"] = downgrade(paths)
	}
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(*outSpec, out, 0o644); err != nil {
		log.Fatal(err)
	}

	abs := func(p string) string {
		a, err := filepath.Abs(p)
		if err != nil {
			log.Fatal(err)
		}
		return a
	}
	var cfg strings.Builder
	fmt.Fprintf(&cfg, "package: %s\noutput: %s\ngenerate:\n  client: true\n  models: true\n", *pkg, *output)
	cfg.WriteString("output-options:\n  client-type-name: rawClient\n  name-normalizer: ToCamelCaseWithInitialisms\n")
	fmt.Fprintf(&cfg, "  user-templates:\n    client.tmpl: %s\n    client-with-responses.tmpl: %s\n",
		abs(filepath.Join(*templates, "client.tmpl")), abs(filepath.Join(*templates, "client-with-responses.tmpl")))
	cfg.WriteString("  exclude-schemas:\n")
	for _, n := range names {
		fmt.Fprintf(&cfg, "    - %s\n", n)
	}
	if err := os.WriteFile(*outConfig, []byte(cfg.String()), 0o644); err != nil {
		log.Fatal(err)
	}
}

// standIn is a schema with the same JSON type as s, and nothing else.
func standIn(s any, all map[string]any) any {
	m, ok := s.(map[string]any)
	if !ok {
		return map[string]any{}
	}
	for depth := 0; depth < 8; depth++ {
		if ref, ok := m["$ref"].(string); ok && m["properties"] == nil {
			next, ok := all[ref[strings.LastIndex(ref, "/")+1:]].(map[string]any)
			if !ok {
				break
			}
			m = next
			continue
		}
		break
	}
	switch t := m["type"].(type) {
	case string:
		return map[string]any{"type": t}
	case []any:
		for _, x := range t {
			if x != "null" {
				return map[string]any{"type": x}
			}
		}
	}
	if m["enum"] != nil || m["const"] != nil {
		return map[string]any{"type": "string"}
	}
	if alts, ok := m["oneOf"].([]any); ok && m["discriminator"] == nil && m["properties"] == nil {
		allStrings := true
		for _, a := range alts {
			am, _ := a.(map[string]any)
			if am["type"] != "string" {
				allStrings = false
			}
		}
		if allStrings {
			return map[string]any{"type": "string"}
		}
	}
	return map[string]any{"type": "object"}
}

// downgrade rewrites the 3.1 schema forms in v to 3.0.
func downgrade(v any) any {
	switch x := v.(type) {
	case []any:
		for i := range x {
			x[i] = downgrade(x[i])
		}
		return x
	case map[string]any:
		if t, ok := x["type"].([]any); ok {
			var kinds []any
			for _, k := range t {
				if k == "null" {
					x["nullable"] = true
				} else {
					kinds = append(kinds, k)
				}
			}
			if len(kinds) == 1 {
				x["type"] = kinds[0]
			} else {
				delete(x, "type")
			}
		}
		if c, ok := x["const"]; ok {
			x["enum"] = []any{c}
			delete(x, "const")
		}
		if alts, ok := x["anyOf"].([]any); ok && len(alts) == 2 {
			for i, a := range alts {
				if am, ok := a.(map[string]any); ok && am["type"] == "null" && len(am) == 1 {
					other := downgrade(alts[1-i])
					delete(x, "anyOf")
					if om, ok := other.(map[string]any); ok {
						for k, val := range om {
							if _, exists := x[k]; !exists {
								x[k] = val
							}
						}
					}
					break
				}
			}
		}
		for k, val := range x {
			if k == "properties" {
				if props, ok := val.(map[string]any); ok {
					for pk, pv := range props {
						props[pk] = downgrade(pv)
					}
				}
				continue
			}
			x[k] = downgrade(val)
		}
		return x
	}
	return v
}

// writeRoutes writes the operations that take an Idempotency-Key header, so the client
// can give each call one and retry it safely.
func writeRoutes(path, pkg string, paths any) {
	pm, _ := paths.(map[string]any)
	var lines []string
	for p, item := range pm {
		ops, _ := item.(map[string]any)
		for method, op := range ops {
			om, ok := op.(map[string]any)
			if !ok {
				continue
			}
			params, _ := om["parameters"].([]any)
			for _, param := range params {
				pp, _ := param.(map[string]any)
				if pp["in"] == "header" && strings.EqualFold(fmt.Sprint(pp["name"]), "Idempotency-Key") {
					lines = append(lines, fmt.Sprintf("\t{method: %q, path: %q},", strings.ToUpper(method), p))
				}
			}
		}
	}
	sort.Strings(lines)
	var b strings.Builder
	b.WriteString("// Code generated by internal/gen/specprep from schemas/openapi.json. DO NOT EDIT.\n\n")
	fmt.Fprintf(&b, "package %s\n\n", pkg)
	b.WriteString("// idempotentRoutes are the operations that take an Idempotency-Key header.\n")
	b.WriteString("var idempotentRoutes = []route{\n")
	b.WriteString(strings.Join(lines, "\n"))
	b.WriteString("\n}\n")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		log.Fatal(err)
	}
}

// typeParams sets x-go-type on the path and query parameters ids.json names.
func typeParams(path string, paths any) {
	data, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	var ids struct {
		Params []struct {
			Prefix, Param, Type string
		} `json:"params"`
	}
	if err := json.Unmarshal(data, &ids); err != nil {
		log.Fatalf("%s: %v", path, err)
	}
	pm, _ := paths.(map[string]any)
	for p, item := range pm {
		ops, _ := item.(map[string]any)
		for _, op := range ops {
			om, _ := op.(map[string]any)
			params, _ := om["parameters"].([]any)
			for _, param := range params {
				pp, _ := param.(map[string]any)
				schema, _ := pp["schema"].(map[string]any)
				if schema == nil || schema["$ref"] != nil {
					continue
				}
				for _, rule := range ids.Params {
					if strings.HasPrefix(p, rule.Prefix) && pp["name"] == rule.Param {
						schema["x-go-type"] = rule.Type
					}
				}
			}
		}
	}
}
