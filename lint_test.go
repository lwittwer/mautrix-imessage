package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// TestNoZerologMsgf enforces the repository's zerolog-ban-msgf rule directly
// in `go test` / CI rather than relying solely on optional pre-commit hooks.
func TestNoZerologMsgf(t *testing.T) {
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "build" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, parseErr := parser.ParseFile(fset, path, nil, 0)
		if parseErr != nil {
			t.Errorf("failed to parse %s: %v", path, parseErr)
			return nil
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "Msgf" {
				return true
			}
			pos := fset.Position(sel.Sel.Pos())
			t.Errorf("%s:%d: zerolog .Msgf(...) is banned; use structured fields with .Msg(...) instead", pos.Filename, pos.Line)
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("failed walking repository: %v", err)
	}
}

// TestNoShadowBuiltinClear prevents local variables, parameters, or assignments
// from shadowing Go 1.21's built-in `clear` function (a recurring bug observed
// across 8/9 ablation replicates).
func TestNoShadowBuiltinClear(t *testing.T) {
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "build" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, parseErr := parser.ParseFile(fset, path, nil, 0)
		if parseErr != nil {
			t.Errorf("failed to parse %s: %v", path, parseErr)
			return nil
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.AssignStmt:
				if node.Tok == token.DEFINE {
					for _, lhs := range node.Lhs {
						if ident, ok := lhs.(*ast.Ident); ok && ident.Name == "clear" {
							pos := fset.Position(ident.Pos())
							t.Errorf("%s:%d: declaration shadows Go built-in `clear`", pos.Filename, pos.Line)
						}
					}
				}
			case *ast.ValueSpec:
				for _, name := range node.Names {
					if name.Name == "clear" {
						pos := fset.Position(name.Pos())
						t.Errorf("%s:%d: declaration shadows Go built-in `clear`", pos.Filename, pos.Line)
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("failed walking repository: %v", err)
	}
}
