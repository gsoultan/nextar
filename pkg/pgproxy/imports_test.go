// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pgproxy

import (
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"strings"
	"testing"
)

// The proxy is a library a program embeds on a database server, so what it
// imports is what that program ships. It speaks PostgreSQL itself, from the
// standard library and this module's pooling engine. A driver arriving here
// (caduceus included, which the core module does require) would turn the
// smallest component of a deployment into the one with the most to audit.
//
// This used to be checked on the example's go.mod, while the code lived in a
// package main; as a package of the core module it is checked by import.
func TestImportsOnlyTheStandardLibraryAndThisModule(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			first, _, _ := strings.Cut(path, "/")
			if strings.Contains(first, ".") && !strings.HasPrefix(path, "github.com/gsoultan/nextar/") {
				t.Errorf("%s imports %s; the proxy depends on nothing outside this module", name, path)
			}
		}
	}
}
