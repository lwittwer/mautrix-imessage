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

// inspectRepoGo parses every Go file in the repository and calls visit on each
// AST node.
func inspectRepoGo(t *testing.T, visit func(fset *token.FileSet, n ast.Node)) {
	t.Helper()
	fset := token.NewFileSet()
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "build", "vendor":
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
			visit(fset, n)
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("failed walking repository: %v", err)
	}
}

// TestNoZerologMsgf enforces the zerolog-ban-msgf rule in `go test` / CI
// rather than relying solely on optional pre-commit hooks.
func TestNoZerologMsgf(t *testing.T) {
	inspectRepoGo(t, func(fset *token.FileSet, n ast.Node) {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "Msgf" {
			return
		}
		pos := fset.Position(sel.Sel.Pos())
		t.Errorf("%s:%d: zerolog .Msgf(...) is banned; use structured fields with .Msg(...) instead", pos.Filename, pos.Line)
	})
}

// TestNoShadowBuiltinClear rejects any declaration that shadows Go 1.21's
// built-in `clear` (a recurring defect in agent-written code): := and var/const
// declarations, range variables, function parameters and results, types, and
// package-level functions.
func TestNoShadowBuiltinClear(t *testing.T) {
	inspectRepoGo(t, func(fset *token.FileSet, n ast.Node) {
		var idents []*ast.Ident
		addExpr := func(e ast.Expr) {
			if ident, ok := e.(*ast.Ident); ok {
				idents = append(idents, ident)
			}
		}
		addFields := func(fl *ast.FieldList) {
			if fl == nil {
				return
			}
			for _, f := range fl.List {
				idents = append(idents, f.Names...)
			}
		}
		switch node := n.(type) {
		case *ast.AssignStmt:
			if node.Tok == token.DEFINE {
				for _, lhs := range node.Lhs {
					addExpr(lhs)
				}
			}
		case *ast.RangeStmt:
			if node.Tok == token.DEFINE {
				addExpr(node.Key)
				addExpr(node.Value)
			}
		case *ast.ValueSpec:
			idents = append(idents, node.Names...)
		case *ast.TypeSpec:
			idents = append(idents, node.Name)
		case *ast.FuncType:
			addFields(node.Params)
			addFields(node.Results)
		case *ast.FuncDecl:
			if node.Recv == nil {
				idents = append(idents, node.Name)
			}
		}
		for _, ident := range idents {
			if ident.Name == "clear" {
				pos := fset.Position(ident.Pos())
				t.Errorf("%s:%d: declaration shadows Go built-in `clear`", pos.Filename, pos.Line)
			}
		}
	})
}
