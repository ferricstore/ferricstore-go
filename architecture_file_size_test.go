package ferricstore

import (
	"go/scanner"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// maxProductionGoFileLines limits code lines. Comments, doc comments and blank
// lines are free, so that a file never has to choose between the two.
const maxProductionGoFileLines = 525

func TestProductionGoFilesStayFocused(t *testing.T) {
	directory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	err = filepath.WalkDir(directory, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if entry.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		contents, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if lines := goCodeLineCount(contents); lines > maxProductionGoFileLines {
			relative, relErr := filepath.Rel(directory, path)
			if relErr != nil {
				return relErr
			}
			t.Errorf("%s has %d lines of code; split production files above %d lines by responsibility", relative, lines, maxProductionGoFileLines)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// goCodeLineCount counts the lines of a Go file that hold code. A line with only
// a comment or white space does not count; every line of a multi-line string does.
func goCodeLineCount(contents []byte) int {
	files := token.NewFileSet()
	file := files.AddFile("", files.Base(), len(contents))
	var lexer scanner.Scanner
	lexer.Init(file, contents, nil, 0)
	lines, last := 0, 0
	for {
		position, kind, literal := lexer.Scan()
		if kind == token.EOF {
			return lines
		}
		if kind == token.SEMICOLON && literal == "\n" {
			continue
		}
		first := file.Line(position)
		end := first + strings.Count(literal, "\n")
		if first <= last {
			first = last + 1
		}
		if end >= first {
			lines += end - first + 1
			last = end
		}
	}
}

func TestGoCodeLineCountIgnoresCommentsAndBlankLines(t *testing.T) {
	for _, tc := range []struct {
		name string
		code string
		want int
	}{
		{"empty", "", 0},
		{"only comments", "// Package p does work.\n\n/* and\nmore */\n", 0},
		{"code between comments", "// doc\npackage p\n\n// F is documented.\nfunc F() {\n\t// why\n\treturn // trailing\n}\n", 4},
		{"raw string", "package p\n\nconst s = `a\n\n// not a comment\n`\n", 5},
		{"no final newline", "package p\nvar x = 1", 2},
	} {
		if got := goCodeLineCount([]byte(tc.code)); got != tc.want {
			t.Errorf("%s: counted %d lines, want %d", tc.name, got, tc.want)
		}
	}
}
