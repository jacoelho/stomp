package session_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// pureImports are the packages the session core may import: none performs
// I/O or starts goroutines, and fmt and time are further limited below.
var pureImports = map[string]bool{
	"bytes": true, "cmp": true, "errors": true, "fmt": true, "iter": true, "maps": true,
	"math": true, "math/bits": true, "slices": true, "sort": true, "strconv": true,
	"strings": true, "time": true, "unicode": true, "unicode/utf8": true,
	"github.com/jacoelho/stomp/stomptext": true,
}

// impureSelectors are the parts of the allowed packages that read the clock,
// wait, or write to a stream.
var impureSelectors = map[string][]string{
	"time": {"Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTimer", "NewTicker"},
	"fmt":  {"Print", "Fprint", "Scan", "Fscan", "Sscan"},
}

func TestSessionCorePerformsNoIOReadsNoClockAndStartsNoGoroutine(t *testing.T) {
	names, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	files := 0
	for _, name := range names {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		files++
		for _, imp := range file.Imports {
			if path, _ := strconv.Unquote(imp.Path.Value); !pureImports[path] {
				t.Errorf("%s imports %q; the session core imports only packages without I/O, clocks or goroutines (specs/decisions/0002)", fset.Position(imp.Pos()), path)
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.GoStmt:
				t.Errorf("%s starts a goroutine (specs/decisions/0002)", fset.Position(n.Pos()))
			case *ast.SelectorExpr:
				pkg, ok := n.X.(*ast.Ident)
				if !ok {
					break
				}
				for _, prefix := range impureSelectors[pkg.Name] {
					if strings.HasPrefix(n.Sel.Name, prefix) {
						t.Errorf("%s uses %s.%s (specs/decisions/0002)", fset.Position(n.Pos()), pkg.Name, n.Sel.Name)
					}
				}
			}
			return true
		})
	}
	if files == 0 {
		t.Fatal("no source files inspected")
	}
}
