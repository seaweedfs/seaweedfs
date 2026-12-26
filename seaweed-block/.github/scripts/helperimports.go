// Command helperimports prints each Go file under ROOT, _test.go files left out,
// that imports a test helper of this module: internal/weedtest or a testutil
// package below the module root, the same paths spec-trace-check.sh treats as
// helpers.
//
// Usage: go run helperimports.go ROOT
//
// Exit 0: every file was read; 2: usage error or a file that does not parse.
package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: helperimports ROOT")
		os.Exit(2)
	}
	root := os.Args[1]
	err := filepath.WalkDir(root, func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return err
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range f.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			pkg, ours := strings.CutPrefix(path+"/", "github.com/seaweedfs/seaweed-block/")
			if ours && (strings.HasPrefix(pkg, "internal/weedtest/") || strings.Contains(pkg, "/testutil/")) {
				rel, err := filepath.Rel(root, name)
				if err != nil {
					return err
				}
				fmt.Println(filepath.ToSlash(rel))
				break
			}
		}
		return nil
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}
