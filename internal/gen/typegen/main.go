// Command typegen writes the Go types for the Cortadis contract: the OpenAPI components
// (schemas/openapi.json) and the socket frames (schemas/socket.schema.json).
//
// oapi-codegen generates the REST client but not these types: it reads OpenAPI 3.0 and
// has no sealed unions. typegen turns the contract's JSON Schema into:
//
//   - string enums: a named string type with one constant per value and IsKnown. An
//     unknown value from a newer server decodes as is, and IsKnown reports false.
//   - tagged unions (oneOf + discriminator): a sealed interface with an unexported marker
//     method, one struct per variant, and an <Union>Unknown variant that keeps the raw
//     JSON of a variant this SDK does not know.
//   - unions with shared fields (Envelope, MessageDraft): a struct with the shared fields
//     and one union field for the variant part.
//   - untagged unions (anyOf of objects): a sealed interface decoded by required fields.
//   - objects: structs. Optional and nullable fields are pointers, slices or maps.
//   - free-form JSON (`true` or `{}`): json.RawMessage.
//
// Usage: typegen -out types_gen.go -pkg cortadis openapi.json socket.schema.json
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"go/format"
	"log"
	"os"
	"regexp"
	"sort"
	"strings"
	"unicode"
)

// Schema is the subset of JSON Schema the contract uses.
type Schema struct {
	Bool          *bool              `json:"-"`
	Ref           string             `json:"$ref"`
	Type          typeList           `json:"type"`
	Format        string             `json:"format"`
	Description   string             `json:"description"`
	Enum          []json.RawMessage  `json:"enum"`
	Const         json.RawMessage    `json:"const"`
	Properties    map[string]*Schema `json:"properties"`
	Required      []string           `json:"required"`
	Items         *Schema            `json:"items"`
	AdditionalRaw json.RawMessage    `json:"additionalProperties"`
	OneOf         []*Schema          `json:"oneOf"`
	AnyOf         []*Schema          `json:"anyOf"`
	AllOf         []*Schema          `json:"allOf"`
	Discriminator *struct {
		PropertyName string            `json:"propertyName"`
		Mapping      map[string]string `json:"mapping"`
	} `json:"discriminator"`
	Pattern string `json:"pattern"`
}

func (s *Schema) UnmarshalJSON(data []byte) error {
	t := bytes.TrimSpace(data)
	if bytes.Equal(t, []byte("true")) || bytes.Equal(t, []byte("false")) {
		b := t[0] == 't'
		s.Bool = &b
		return nil
	}
	type plain Schema
	return json.Unmarshal(data, (*plain)(s))
}

type typeList []string

func (t *typeList) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] == '[' {
		return json.Unmarshal(data, (*[]string)(t))
	}
	var one string
	if err := json.Unmarshal(data, &one); err != nil {
		return err
	}
	*t = typeList{one}
	return nil
}

// additional is the schema of additionalProperties, when it is one.
func (s *Schema) additional() *Schema {
	if len(s.AdditionalRaw) == 0 {
		return nil
	}
	var a Schema
	if err := json.Unmarshal(s.AdditionalRaw, &a); err != nil || a.Bool != nil {
		return nil
	}
	return &a
}

// nonNull is the schema's type without "null", and whether "null" was allowed.
func (s *Schema) nonNull() (string, bool) {
	var kinds []string
	nullable := false
	for _, k := range s.Type {
		if k == "null" {
			nullable = true
		} else {
			kinds = append(kinds, k)
		}
	}
	if len(kinds) == 1 {
		return kinds[0], nullable
	}
	return "", nullable
}

func (s *Schema) isNull() bool {
	k, n := s.nonNull()
	return k == "" && n && len(s.Type) == 1
}

func (s *Schema) constString() (string, bool) {
	if len(s.Const) == 0 {
		return "", false
	}
	var v string
	if json.Unmarshal(s.Const, &v) != nil {
		return "", false
	}
	return v, true
}

func (s *Schema) freeForm() bool {
	if s.Bool != nil {
		return *s.Bool
	}
	return s.Ref == "" && len(s.Type) == 0 && s.Properties == nil && s.Items == nil &&
		s.OneOf == nil && s.AnyOf == nil && s.AllOf == nil && s.Enum == nil && s.Const == nil
}

// stringValues is every string value of an enum, a const, or a oneOf of those.
func (s *Schema) stringValues() ([]enumValue, bool) {
	if c, ok := s.constString(); ok {
		return []enumValue{{c, s.Description}}, true
	}
	if len(s.Enum) > 0 {
		var out []enumValue
		for _, raw := range s.Enum {
			var v string
			if json.Unmarshal(raw, &v) != nil {
				return nil, false
			}
			out = append(out, enumValue{v, ""})
		}
		return out, true
	}
	if len(s.OneOf) > 0 && s.Discriminator == nil && s.Properties == nil {
		var out []enumValue
		for _, alt := range s.OneOf {
			vs, ok := alt.stringValues()
			if !ok {
				return nil, false
			}
			out = append(out, vs...)
		}
		return out, true
	}
	return nil, false
}

// openStringValues handles `anyOf` of inline string schemas: enums and patterns. It
// gives the enums' values; strings matching a pattern decode as values IsKnown rejects.
func openStringValues(s *Schema) ([]enumValue, bool) {
	if len(s.AnyOf) == 0 || s.Properties != nil {
		return nil, false
	}
	var out []enumValue
	for _, a := range s.AnyOf {
		if a.Ref != "" {
			return nil, false
		}
		if k, _ := a.nonNull(); k != "string" {
			return nil, false
		}
		if vs, ok := a.stringValues(); ok {
			out = append(out, vs...)
		}
	}
	return out, len(out) > 0
}

type enumValue struct{ value, doc string }

// ---- naming, matching oapi-codegen's ToCamelCaseWithInitialisms ----

var initialisms = map[string]string{}

func init() {
	for _, w := range []string{
		"ACL", "API", "ASCII", "CPU", "CSS", "DNS", "EOF", "GUID", "HTML", "HTTP", "HTTPS", "ID", "IP", "JSON",
		"QPS", "RAM", "RPC", "SLA", "SMTP", "SQL", "SSH", "TCP", "TLS", "TTL", "UDP", "UI", "GID", "UID", "UUID",
		"URI", "URL", "UTF8", "VM", "XML", "XMPP", "XSRF", "XSS", "SIP", "RTP", "AMQP", "DB", "TS",
	} {
		initialisms[strings.ToLower(w)] = w
	}
}

var camelParts = regexp.MustCompile(`[\p{Lu}\d]+([\p{Ll}\d]+|$)`)

func camelDigits(s string) string {
	var b strings.Builder
	capNext := true
	for _, r := range s {
		switch {
		case unicode.IsUpper(r):
			b.WriteRune(r)
			capNext = false
		case unicode.IsDigit(r):
			b.WriteRune(r)
			capNext = true
		case unicode.IsLower(r):
			if capNext {
				r = unicode.ToUpper(r)
			}
			b.WriteRune(r)
			capNext = false
		default:
			capNext = true
		}
	}
	return b.String()
}

func goName(s string) string {
	parts := camelParts.FindAllString(camelDigits(s), -1)
	for i, p := range parts {
		if v, ok := initialisms[strings.ToLower(p)]; ok {
			parts[i] = v
		}
	}
	n := strings.Join(parts, "")
	if n == "" || unicode.IsDigit(rune(n[0])) {
		n = "N" + n
	}
	return n
}

// ---- model ----

type kind int

const (
	kindStruct  kind = iota
	kindEnum         // named string with constants
	kindAlias        // named scalar (IDs and the like)
	kindUnion        // sealed interface, tagged
	kindAnyOf        // sealed interface, untagged
	kindMixed        // struct with shared fields + a union field
	kindRawJSON      // json.RawMessage
)

type field struct {
	JSON     string
	Go       string
	Type     string // Go type expression
	Doc      string
	Optional bool   // omitempty
	Union    string // the union interface this field holds, or []-of it
	Slice    bool
}

type variant struct {
	Tag  string
	Type string
}

type typ struct {
	Name     string
	Kind     kind
	Doc      string
	Fields   []field
	Embed    string // embedded named struct
	Base     string // underlying type for kindAlias
	Values   []enumValue
	TagKey   string    // union: discriminator property
	Variants []variant // union / anyOf
	// mixed
	UnionField string // Go field name of the variant part
	UnionJSON  string
	UnionType  string
	// variant membership: union interface name and the tag this type carries.
	MemberOf []variant // {Tag, Type=union}
	TagValue string
}

// idTypes is internal/gen/ids.json: extra named ID types for plain-string IDs.
type idTypes struct {
	Types      map[string]string `json:"types"`
	Properties map[string]string `json:"properties"`
}

type gen struct {
	ids idTypes
	// variantKey is the tag key of every schema that is a variant of a tagged union.
	variantKey map[string]string
	defs       map[string]*Schema
	types      map[string]*typ
	order      []string
}

func refName(ref string) string {
	i := strings.LastIndex(ref, "/")
	return ref[i+1:]
}

func (g *gen) add(t *typ) *typ {
	if old, ok := g.types[t.Name]; ok {
		return old
	}
	g.types[t.Name] = t
	g.order = append(g.order, t.Name)
	return t
}

// define builds the named type for schema s.
func (g *gen) define(name string, s *Schema) {
	goN := goName(name)
	if _, ok := g.types[goN]; ok {
		return
	}
	if key, ok := g.variantKey[name]; ok {
		g.defineVariant(name, s, key)
		return
	}
	t := &typ{Name: goN, Doc: s.Description}
	if s.freeForm() {
		t.Kind = kindRawJSON
		g.add(t)
		return
	}
	if vals, ok := s.stringValues(); ok && s.Properties == nil {
		t.Kind = kindEnum
		t.Values = vals
		g.add(t)
		return
	}
	if s.Discriminator != nil && len(s.OneOf) > 0 {
		key := s.Discriminator.PropertyName
		if s.Properties != nil {
			g.defineMixed(t, name, s, key)
			return
		}
		t.Kind = kindUnion
		t.TagKey = key
		g.add(t)
		t.Variants = g.variants(t.Name, s, key)
		return
	}
	if vals, ok := openStringValues(s); ok {
		// A string that is one of the listed values or matches a pattern (`AgentScope`:
		// a tool name, or `room:<id>`): a string enum whose IsKnown covers the list.
		t.Kind = kindEnum
		t.Values = vals
		g.add(t)
		return
	}
	if len(s.AnyOf) > 0 && s.Properties == nil {
		var alts []*Schema
		for _, a := range s.AnyOf {
			if !a.isNull() {
				alts = append(alts, a)
			}
		}
		if len(alts) > 1 {
			t.Kind = kindAnyOf
			g.add(t)
			for _, a := range alts {
				if a.Ref == "" {
					log.Fatalf("%s: anyOf alternatives must be $refs", name)
				}
				vn := refName(a.Ref)
				g.define(vn, g.defs[vn])
				vt := g.types[goName(vn)]
				vt.MemberOf = append(vt.MemberOf, variant{Type: t.Name})
				t.Variants = append(t.Variants, variant{Type: vt.Name})
			}
			return
		}
	}
	k, _ := s.nonNull()
	switch {
	case s.Properties != nil || k == "object" || s.Ref != "":
		if s.Properties == nil && s.Ref == "" {
			if a := s.additional(); a != nil {
				t.Kind = kindAlias
				t.Base = "map[string]" + g.typeOf(goN+"Value", a)
				g.add(t)
				return
			}
			t.Kind = kindRawJSON
			g.add(t)
			return
		}
		t.Kind = kindStruct
		g.add(t)
		if s.Ref != "" {
			t.Embed = goName(refName(s.Ref))
			g.define(refName(s.Ref), g.defs[refName(s.Ref)])
		}
		t.Fields = g.fields(goN, s, "")
	default:
		t.Kind = kindAlias
		g.add(t)
		t.Base = g.scalar(s)
	}
}

func (g *gen) defineMixed(t *typ, name string, s *Schema, key string) {
	t.Kind = kindMixed
	g.add(t)
	t.Fields = g.fields(t.Name, s, key)
	// The variant part: every variant has `key` plus the same single other property
	// (`body`), so the union field is named after it; otherwise it is `Content`.
	shared := ""
	for i, alt := range s.OneOf {
		v := g.defs[refName(alt.Ref)]
		var others []string
		for p := range v.Properties {
			if p != key {
				others = append(others, p)
			}
		}
		if len(others) != 1 || (i > 0 && others[0] != shared) {
			shared = ""
			break
		}
		shared = others[0]
	}
	fieldName := "Content"
	if shared != "" {
		fieldName = goName(shared)
	}
	u := &typ{Name: t.Name + fieldName, Kind: kindUnion, TagKey: key,
		Doc: fmt.Sprintf("The %s part of a %s, tagged by `%s`.", strings.ToLower(fieldName), t.Name, key)}
	g.add(u)
	u.Variants = g.variants(u.Name, s, key)
	t.UnionField = fieldName
	t.UnionType = u.Name
	t.UnionJSON = shared
}

func (g *gen) variants(union string, s *Schema, key string) []variant {
	tags := map[string]string{}
	for tag, ref := range s.Discriminator.Mapping {
		tags[refName(ref)] = tag
	}
	var out []variant
	for _, alt := range s.OneOf {
		if alt.Ref == "" {
			log.Fatalf("%s: oneOf alternatives must be $refs", union)
		}
		vn := refName(alt.Ref)
		vs := g.defs[vn]
		tag, ok := tags[vn]
		if !ok {
			if p := vs.Properties[key]; p != nil {
				tag, _ = p.constString()
			}
		}
		if tag == "" {
			log.Fatalf("%s: no tag for variant %s", union, vn)
		}
		g.defineVariant(vn, vs, key)
		vt := g.types[goName(vn)]
		vt.MemberOf = append(vt.MemberOf, variant{Tag: tag, Type: union})
		vt.TagValue = tag
		if vt.TagKey == "" {
			vt.TagKey = key
		} else if vt.TagKey != key {
			log.Fatalf("%s is a variant under two tag keys", vn)
		}
		out = append(out, variant{Tag: tag, Type: vt.Name})
	}
	return out
}

func (g *gen) defineVariant(name string, s *Schema, key string) {
	goN := goName(name)
	if _, ok := g.types[goN]; ok {
		return
	}
	t := &typ{Name: goN, Kind: kindStruct, Doc: s.Description}
	g.add(t)
	if s.Ref != "" {
		t.Embed = goName(refName(s.Ref))
		g.define(refName(s.Ref), g.defs[refName(s.Ref)])
	}
	t.Fields = g.fields(goN, s, key)
}

func (g *gen) fields(owner string, s *Schema, skip string) []field {
	req := map[string]bool{}
	for _, r := range s.Required {
		req[r] = true
	}
	var names []string
	for p := range s.Properties {
		if p != skip {
			names = append(names, p)
		}
	}
	sort.Slice(names, func(i, j int) bool {
		if req[names[i]] != req[names[j]] {
			return req[names[i]]
		}
		return names[i] < names[j]
	})
	var out []field
	for _, p := range names {
		ps := s.Properties[p]
		f := field{JSON: p, Go: goName(p), Doc: ps.Description}
		inner, nullable := g.unwrapNull(ps)
		if f.Doc == "" {
			f.Doc = inner.Description
		}
		typeExpr := g.typeOf(owner+goName(p), inner)
		if id, ok := g.ids.Properties[owner+"."+p]; ok {
			if typeExpr != "string" {
				log.Fatalf("ids.json: %s.%s is %s, not a plain string", owner, p, typeExpr)
			}
			typeExpr = id
			delete(g.ids.Properties, owner+"."+p)
		}
		optional := !req[p] || nullable
		f.Optional = !req[p]
		if u := g.unionOf(inner); u != "" {
			f.Union = u
		} else if inner.Items != nil {
			if u := g.unionOf(inner.Items); u != "" {
				f.Union, f.Slice = u, true
			}
		}
		if optional && g.needsPointer(typeExpr) {
			typeExpr = "*" + typeExpr
		}
		f.Type = typeExpr
		out = append(out, f)
	}
	return out
}

// unwrapNull strips `anyOf: [X, null]` and `type: [T, null]`.
func (g *gen) unwrapNull(s *Schema) (*Schema, bool) {
	if len(s.AnyOf) == 2 && s.Properties == nil {
		for i, a := range s.AnyOf {
			if a.isNull() {
				other := s.AnyOf[1-i]
				return other, true
			}
		}
	}
	if k, n := s.nonNull(); n && k != "" {
		c := *s
		c.Type = typeList{k}
		return &c, true
	}
	return s, false
}

func (g *gen) unionOf(s *Schema) string {
	if s.Ref == "" {
		return ""
	}
	n := refName(s.Ref)
	g.define(n, g.defs[n])
	t := g.types[goName(n)]
	if t != nil && (t.Kind == kindUnion || t.Kind == kindAnyOf) {
		return t.Name
	}
	return ""
}

func (g *gen) needsPointer(expr string) bool {
	if strings.HasPrefix(expr, "[]") || strings.HasPrefix(expr, "map[") || expr == "json.RawMessage" {
		return false
	}
	if t, ok := g.types[expr]; ok {
		switch t.Kind {
		case kindUnion, kindAnyOf, kindRawJSON:
			return false
		case kindAlias:
			return !strings.HasPrefix(t.Base, "map[")
		}
	}
	return true
}

func (g *gen) typeOf(hint string, s *Schema) string {
	if s.freeForm() {
		return "json.RawMessage"
	}
	if s.Ref != "" && s.Properties == nil {
		n := refName(s.Ref)
		def, ok := g.defs[n]
		if !ok {
			log.Fatalf("unknown $ref %s", s.Ref)
		}
		g.define(n, def)
		return goName(n)
	}
	if inner, nullable := g.unwrapNull(s); nullable {
		return g.typeOf(hint, inner)
	}
	if vals, ok := s.stringValues(); ok && len(s.Const) == 0 {
		if _, exists := g.types[hint]; !exists {
			g.add(&typ{Name: hint, Kind: kindEnum, Values: vals, Doc: s.Description})
		}
		return hint
	}
	if len(s.OneOf) > 0 || len(s.AnyOf) > 0 || len(s.AllOf) > 0 || s.Properties != nil {
		g.define(hint, s)
		return hint
	}
	k, _ := s.nonNull()
	switch k {
	case "array":
		if s.Items == nil {
			return "[]json.RawMessage"
		}
		return "[]" + g.typeOf(hint+"Item", s.Items)
	case "object":
		if a := s.additional(); a != nil {
			return "map[string]" + g.typeOf(hint+"Value", a)
		}
		return "json.RawMessage"
	}
	return g.scalar(s)
}

func (g *gen) scalar(s *Schema) string {
	k, _ := s.nonNull()
	switch k {
	case "string":
		if s.Format == "date-time" {
			return "time.Time"
		}
		return "string"
	case "boolean":
		return "bool"
	case "number":
		return "float64"
	case "integer":
		switch s.Format {
		case "int32":
			return "int32"
		case "uint16":
			return "uint16"
		case "uint32":
			return "uint32"
		case "uint64":
			return "uint64"
		case "int8", "int16", "uint8", "uint":
			return s.Format
		}
		return "int64"
	}
	return "json.RawMessage"
}

// ---- output ----

func comment(b *bytes.Buffer, indent, text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	for _, line := range strings.Split(text, "\n") {
		fmt.Fprintf(b, "%s// %s\n", indent, strings.TrimRight(line, " "))
	}
}

func (g *gen) emit(pkg string) []byte {
	var b bytes.Buffer
	b.WriteString("// Code generated by internal/gen/typegen from the Cortadis contract. DO NOT EDIT.\n\n")
	fmt.Fprintf(&b, "package %s\n\n", pkg)
	b.WriteString("import (\n\t\"encoding/json\"\n\t\"fmt\"\n\t\"time\"\n)\n\n")
	b.WriteString("var _ = time.Time{}\nvar _ = fmt.Errorf\n\n")
	names := append([]string(nil), g.order...)
	sort.Strings(names)
	for _, n := range names {
		t := g.types[n]
		switch t.Kind {
		case kindRawJSON:
			comment(&b, "", t.Doc)
			fmt.Fprintf(&b, "type %s = json.RawMessage\n\n", t.Name)
		case kindAlias:
			comment(&b, "", t.Doc)
			fmt.Fprintf(&b, "type %s %s\n\n", t.Name, t.Base)
		case kindEnum:
			g.emitEnum(&b, t)
		case kindStruct:
			g.emitStruct(&b, t)
		case kindMixed:
			g.emitStruct(&b, t)
			g.emitMixedJSON(&b, t)
		case kindUnion:
			g.emitUnion(&b, t)
		case kindAnyOf:
			g.emitAnyOf(&b, t)
		}
	}
	b.WriteString(helpers)
	out, err := format.Source(b.Bytes())
	if err != nil {
		os.Stdout.Write(b.Bytes())
		log.Fatalf("gofmt: %v", err)
	}
	return out
}

func (g *gen) emitEnum(b *bytes.Buffer, t *typ) {
	comment(b, "", t.Doc)
	if t.Doc != "" {
		b.WriteString("//\n")
	}
	fmt.Fprintf(b, "// A value this SDK does not know (from a newer server) is kept as is; IsKnown\n// reports false for it.\ntype %s string\n\n", t.Name)
	b.WriteString("const (\n")
	seen := map[string]bool{}
	for _, v := range t.Values {
		if seen[v.value] {
			continue
		}
		seen[v.value] = true
		comment(b, "\t", v.doc)
		fmt.Fprintf(b, "\t%s%s %s = %q\n", t.Name, goName(v.value), t.Name, v.value)
	}
	b.WriteString(")\n\n")
	fmt.Fprintf(b, "// IsKnown reports whether v is one of the values this SDK was generated with.\nfunc (v %s) IsKnown() bool {\n\tswitch v {\n\tcase ", t.Name)
	var cs []string
	seen = map[string]bool{}
	for _, v := range t.Values {
		if !seen[v.value] {
			seen[v.value] = true
			cs = append(cs, t.Name+goName(v.value))
		}
	}
	b.WriteString(strings.Join(cs, ", "))
	b.WriteString(":\n\t\treturn true\n\t}\n\treturn false\n}\n\n")
}

func (g *gen) emitStruct(b *bytes.Buffer, t *typ) {
	comment(b, "", t.Doc)
	fmt.Fprintf(b, "type %s struct {\n", t.Name)
	if t.Embed != "" {
		fmt.Fprintf(b, "\t%s\n", t.Embed)
	}
	for _, f := range t.Fields {
		comment(b, "\t", f.Doc)
		tag := f.JSON
		if f.Optional {
			tag += ",omitempty"
		}
		fmt.Fprintf(b, "\t%s %s `json:%q`\n", f.Go, f.Type, tag)
	}
	if t.Kind == kindMixed {
		fmt.Fprintf(b, "\t// %s is the part that depends on `%s`. Use a type switch on it.\n", t.UnionField, g.types[t.UnionType].TagKey)
		fmt.Fprintf(b, "\t%s %s `json:\"-\"`\n", t.UnionField, t.UnionType)
	}
	b.WriteString("}\n\n")
	for _, m := range t.MemberOf {
		fmt.Fprintf(b, "func (%s) is%s() {}\n\n", t.Name, m.Type)
	}
	if t.TagValue != "" {
		fmt.Fprintf(b, "// MarshalJSON writes %s with its tag, `%q: %q`.\n", t.Name, t.TagKey, t.TagValue)
		fmt.Fprintf(b, "func (v %s) MarshalJSON() ([]byte, error) {\n\ttype plain %s\n\treturn withTag(%q, %q, plain(v))\n}\n\n", t.Name, t.Name, t.TagKey, t.TagValue)
	}
	if t.Kind == kindStruct && hasUnionFields(t) {
		g.emitShadowUnmarshal(b, t, "")
	}
}

func hasUnionFields(t *typ) bool {
	for _, f := range t.Fields {
		if f.Union != "" {
			return true
		}
	}
	return false
}

// emitShadowUnmarshal decodes the plain fields with encoding/json and each union field
// with its decoder. extra runs last (the variant part of a mixed union).
func (g *gen) emitShadowUnmarshal(b *bytes.Buffer, t *typ, extra string) {
	fmt.Fprintf(b, "// UnmarshalJSON decodes %s, including its union fields.\n", t.Name)
	fmt.Fprintf(b, "func (v *%s) UnmarshalJSON(data []byte) error {\n\ttype plain %s\n\tvar shadow struct {\n\t\t*plain\n", t.Name, t.Name)
	for _, f := range t.Fields {
		if f.Union == "" {
			continue
		}
		rt := "json.RawMessage"
		if f.Slice {
			rt = "[]json.RawMessage"
		}
		fmt.Fprintf(b, "\t\t%s %s `json:%q`\n", f.Go, rt, f.JSON)
	}
	b.WriteString("\t}\n\tshadow.plain = (*plain)(v)\n\tif err := json.Unmarshal(data, &shadow); err != nil {\n\t\treturn err\n\t}\n")
	for _, f := range t.Fields {
		if f.Union == "" {
			continue
		}
		if f.Slice {
			fmt.Fprintf(b, "\tv.%s = nil\n\tfor _, raw := range shadow.%s {\n\t\tu, err := Unmarshal%s(raw)\n\t\tif err != nil {\n\t\t\treturn fmt.Errorf(\"decoding %s.%s: %%w\", err)\n\t\t}\n\t\tv.%s = append(v.%s, u)\n\t}\n",
				f.Go, f.Go, f.Union, t.Name, f.JSON, f.Go, f.Go)
		} else {
			fmt.Fprintf(b, "\tv.%s = nil\n\tif !isNull(shadow.%s) {\n\t\tu, err := Unmarshal%s(shadow.%s)\n\t\tif err != nil {\n\t\t\treturn fmt.Errorf(\"decoding %s.%s: %%w\", err)\n\t\t}\n\t\tv.%s = u\n\t}\n",
				f.Go, f.Go, f.Union, f.Go, t.Name, f.JSON, f.Go)
		}
	}
	b.WriteString(extra)
	b.WriteString("\treturn nil\n}\n\n")
}

func (g *gen) emitMixedJSON(b *bytes.Buffer, t *typ) {
	extra := fmt.Sprintf("\tu, err := Unmarshal%s(data)\n\tif err != nil {\n\t\treturn fmt.Errorf(\"decoding %s: %%w\", err)\n\t}\n\tv.%s = u\n", t.UnionType, t.Name, t.UnionField)
	g.emitShadowUnmarshal(b, t, extra)
	fmt.Fprintf(b, "// MarshalJSON writes the shared fields and the %s part as one object.\n", t.UnionField)
	fmt.Fprintf(b, "func (v %s) MarshalJSON() ([]byte, error) {\n\tif v.%s == nil {\n\t\treturn nil, fmt.Errorf(\"encoding %s: %s is not set\")\n\t}\n\ttype plain %s\n\treturn mergeObjects(plain(v), v.%s)\n}\n\n",
		t.Name, t.UnionField, t.Name, t.UnionField, t.Name, t.UnionField)
}

func (g *gen) emitUnion(b *bytes.Buffer, t *typ) {
	comment(b, "", t.Doc)
	if t.Doc != "" {
		b.WriteString("//\n")
	}
	fmt.Fprintf(b, "// %s is a sealed union tagged by `%s`. Handle it with a type switch:\n//\n//\tswitch v := x.(type) {\n", t.Name, t.TagKey)
	for _, v := range t.Variants {
		fmt.Fprintf(b, "//\tcase %s: // %s\n", v.Type, v.Tag)
	}
	fmt.Fprintf(b, "//\tcase %sUnknown: // a variant from a newer server\n//\t}\ntype %s interface {\n\tis%s()\n}\n\n", t.Name, t.Name, t.Name)
	fmt.Fprintf(b, "// %sUnknown is a %s variant this SDK does not know, from a newer server. Raw is\n// the whole JSON object, so it round-trips unchanged.\ntype %sUnknown struct {\n\t// Tag is the value of `%s`.\n\tTag string\n\tRaw json.RawMessage\n}\n\n", t.Name, t.Name, t.Name, t.TagKey)
	fmt.Fprintf(b, "func (%sUnknown) is%s() {}\n\n", t.Name, t.Name)
	fmt.Fprintf(b, "// MarshalJSON writes the raw JSON back.\nfunc (v %sUnknown) MarshalJSON() ([]byte, error) {\n\treturn rawOrNull(v.Raw), nil\n}\n\n", t.Name)
	fmt.Fprintf(b, "// Unmarshal%s decodes a %s by its `%s` tag. An unknown tag gives %sUnknown.\nfunc Unmarshal%s(data []byte) (%s, error) {\n\ttag, err := readTag(data, %q)\n\tif err != nil {\n\t\treturn nil, err\n\t}\n\tswitch tag {\n",
		t.Name, t.Name, t.TagKey, t.Name, t.Name, t.Name, t.TagKey)
	for _, v := range t.Variants {
		fmt.Fprintf(b, "\tcase %q:\n\t\tvar v %s\n\t\tif err := json.Unmarshal(data, &v); err != nil {\n\t\t\treturn nil, err\n\t\t}\n\t\treturn v, nil\n", v.Tag, v.Type)
	}
	fmt.Fprintf(b, "\t}\n\treturn %sUnknown{Tag: tag, Raw: append(json.RawMessage(nil), data...)}, nil\n}\n\n", t.Name)
}

func (g *gen) emitAnyOf(b *bytes.Buffer, t *typ) {
	comment(b, "", t.Doc)
	if t.Doc != "" {
		b.WriteString("//\n")
	}
	fmt.Fprintf(b, "// %s is a sealed union with no tag; it is decoded by which fields are present.\n// Handle it with a type switch:\n//\n//\tswitch v := x.(type) {\n", t.Name)
	for _, v := range t.Variants {
		fmt.Fprintf(b, "//\tcase %s:\n", v.Type)
	}
	fmt.Fprintf(b, "//\tcase %sUnknown:\n//\t}\ntype %s interface {\n\tis%s()\n}\n\n", t.Name, t.Name, t.Name)
	fmt.Fprintf(b, "// %sUnknown is a %s this SDK could not match to a known shape. Raw is the JSON.\ntype %sUnknown struct {\n\tRaw json.RawMessage\n}\n\n", t.Name, t.Name, t.Name)
	fmt.Fprintf(b, "func (%sUnknown) is%s() {}\n\n", t.Name, t.Name)
	fmt.Fprintf(b, "// MarshalJSON writes the raw JSON back.\nfunc (v %sUnknown) MarshalJSON() ([]byte, error) {\n\treturn rawOrNull(v.Raw), nil\n}\n\n", t.Name)
	fmt.Fprintf(b, "// Unmarshal%s picks the first variant whose required fields are all present, then\n// the first with any of its fields present.\nfunc Unmarshal%s(data []byte) (%s, error) {\n\tvar keys map[string]json.RawMessage\n\tif err := json.Unmarshal(data, &keys); err != nil {\n\t\treturn nil, err\n\t}\n", t.Name, t.Name, t.Name)
	type cand struct {
		typ       string
		req, prop []string
	}
	var cands []cand
	for _, v := range t.Variants {
		vt := g.types[v.Type]
		c := cand{typ: v.Type}
		for _, f := range vt.Fields {
			c.prop = append(c.prop, f.JSON)
			if !f.Optional {
				c.req = append(c.req, f.JSON)
			}
		}
		cands = append(cands, c)
	}
	decode := func(typ string) string {
		return fmt.Sprintf("\t\tvar v %s\n\t\tif err := json.Unmarshal(data, &v); err != nil {\n\t\t\treturn nil, err\n\t\t}\n\t\treturn v, nil\n", typ)
	}
	for _, c := range cands {
		if len(c.req) > 0 {
			fmt.Fprintf(b, "\tif hasAll(keys, %s) {\n%s\t}\n", quoteList(c.req), decode(c.typ))
		}
	}
	for _, c := range cands {
		fmt.Fprintf(b, "\tif hasAny(keys, %s) {\n%s\t}\n", quoteList(c.prop), decode(c.typ))
	}
	fmt.Fprintf(b, "\treturn %sUnknown{Raw: append(json.RawMessage(nil), data...)}, nil\n}\n\n", t.Name)
}

func quoteList(xs []string) string {
	q := make([]string, len(xs))
	for i, x := range xs {
		q[i] = fmt.Sprintf("%q", x)
	}
	return strings.Join(q, ", ")
}

const helpers = `
// readTag reads the string property key of a JSON object.
func readTag(data []byte, key string) (string, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return "", err
	}
	raw, ok := obj[key]
	if !ok {
		return "", fmt.Errorf("missing %q", key)
	}
	var tag string
	if err := json.Unmarshal(raw, &tag); err != nil {
		return "", fmt.Errorf("%q: %w", key, err)
	}
	return tag, nil
}

// withTag marshals v (a JSON object) with key set to tag.
func withTag(key, tag string, v any) ([]byte, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		obj = map[string]json.RawMessage{}
	}
	t, _ := json.Marshal(tag)
	obj[key] = t
	return json.Marshal(obj)
}

// mergeObjects marshals a and b (both JSON objects) into one object; b wins on a clash.
func mergeObjects(a, b any) ([]byte, error) {
	out := map[string]json.RawMessage{}
	for _, v := range []any{a, b} {
		body, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(body, &obj); err != nil {
			return nil, err
		}
		for k, x := range obj {
			out[k] = x
		}
	}
	return json.Marshal(out)
}

func isNull(raw json.RawMessage) bool {
	return len(raw) == 0 || string(raw) == "null"
}

func rawOrNull(raw json.RawMessage) []byte {
	if len(raw) == 0 {
		return []byte("null")
	}
	return raw
}

func hasAll(keys map[string]json.RawMessage, names ...string) bool {
	for _, n := range names {
		if _, ok := keys[n]; !ok {
			return false
		}
	}
	return true
}

func hasAny(keys map[string]json.RawMessage, names ...string) bool {
	for _, n := range names {
		if _, ok := keys[n]; ok {
			return true
		}
	}
	return false
}
`

// load reads the named schemas of an OpenAPI file (components.schemas) or a JSON Schema
// file ($defs).
func load(path string) (map[string]*Schema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Components struct {
			Schemas map[string]*Schema `json:"schemas"`
		} `json:"components"`
		Defs map[string]*Schema `json:"$defs"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if doc.Components.Schemas != nil {
		return doc.Components.Schemas, nil
	}
	return doc.Defs, nil
}

func main() {
	out := flag.String("out", "types_gen.go", "output file")
	pkg := flag.String("pkg", "cortadis", "package name")
	idsPath := flag.String("ids", "", "ids.json: named types for plain-string IDs")
	flag.Parse()
	g := &gen{defs: map[string]*Schema{}, types: map[string]*typ{}, variantKey: map[string]string{}}
	if *idsPath != "" {
		data, err := os.ReadFile(*idsPath)
		if err != nil {
			log.Fatal(err)
		}
		if err := json.Unmarshal(data, &g.ids); err != nil {
			log.Fatalf("%s: %v", *idsPath, err)
		}
		for name, doc := range g.ids.Types {
			g.add(&typ{Name: name, Kind: kindAlias, Base: "string", Doc: doc})
		}
	}
	// Earlier files win: the OpenAPI components first, then the socket frames that only
	// the socket schema has.
	for _, path := range flag.Args() {
		defs, err := load(path)
		if err != nil {
			log.Fatal(err)
		}
		for k, v := range defs {
			if _, ok := g.defs[k]; !ok {
				g.defs[k] = v
			}
		}
	}
	for _, s := range g.defs {
		if s.Discriminator != nil {
			for _, alt := range s.OneOf {
				g.variantKey[refName(alt.Ref)] = s.Discriminator.PropertyName
			}
		}
	}
	var names []string
	for k := range g.defs {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, n := range names {
		g.define(n, g.defs[n])
	}
	for k := range g.ids.Properties {
		log.Printf("ids.json: %s matched no plain-string property; skipped", k)
	}
	if err := os.WriteFile(*out, g.emit(*pkg), 0o644); err != nil {
		log.Fatal(err)
	}
}
