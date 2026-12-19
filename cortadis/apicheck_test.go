package cortadis

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"strings"
	"testing"
)

// TestNoUntypedPublicAPI fails if an exported declaration (type, field, function or
// method signature, constant or variable) uses `any` or `interface{}`. Unions are sealed
// interfaces with a marker method, and free-form JSON is json.RawMessage.
func TestNoUntypedPublicAPI(t *testing.T) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(fi fs.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	report := func(n ast.Node, what string) {
		t.Errorf("%s: %s uses any or interface{} in the public API", fset.Position(n.Pos()), what)
	}
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				switch d := decl.(type) {
				case *ast.FuncDecl:
					if !d.Name.IsExported() {
						continue
					}
					if d.Recv != nil && !exportedRecv(d.Recv) {
						continue
					}
					if untyped(d.Type) || (d.Recv != nil && untyped(d.Recv)) {
						report(d, d.Name.Name)
					}
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch s := spec.(type) {
						case *ast.TypeSpec:
							if s.Name.IsExported() && untypedType(s) {
								report(s, s.Name.Name)
							}
						case *ast.ValueSpec:
							for _, n := range s.Names {
								if n.IsExported() && s.Type != nil && untyped(s.Type) {
									report(s, n.Name)
								}
							}
						}
					}
				}
			}
		}
	}
}

func exportedRecv(recv *ast.FieldList) bool {
	if len(recv.List) == 0 {
		return false
	}
	t := recv.List[0].Type
	if s, ok := t.(*ast.StarExpr); ok {
		t = s.X
	}
	if ix, ok := t.(*ast.IndexExpr); ok {
		t = ix.X
	}
	id, ok := t.(*ast.Ident)
	return ok && id.IsExported()
}

// untypedType checks a type declaration, skipping unexported struct fields and the
// sealed unions' marker-only interfaces.
func untypedType(s *ast.TypeSpec) bool {
	if s.TypeParams != nil && untyped(s.TypeParams) {
		return true
	}
	switch t := s.Type.(type) {
	case *ast.StructType:
		for _, f := range t.Fields.List {
			exported := len(f.Names) == 0
			for _, n := range f.Names {
				exported = exported || n.IsExported()
			}
			if exported && untyped(f.Type) {
				return true
			}
		}
		return false
	case *ast.InterfaceType:
		if t.Methods == nil || len(t.Methods.List) == 0 {
			return true
		}
		for _, m := range t.Methods.List {
			if untyped(m.Type) {
				return true
			}
		}
		return false
	}
	return untyped(s.Type)
}

func untyped(n ast.Node) bool {
	found := false
	ast.Inspect(n, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.Ident:
			if x.Name == "any" {
				found = true
			}
		case *ast.InterfaceType:
			if x.Methods == nil || len(x.Methods.List) == 0 {
				found = true
			}
		}
		return !found
	})
	return found
}
