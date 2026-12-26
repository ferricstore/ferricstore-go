// Command ferricstore-check finds mistakes in FerricFlow workflow code, such as a
// step to a state that has no handler. It reads the code and never runs it, and
// it needs no server.
//
//	go run github.com/ferricstore/ferricstore-go/cmd/ferricstore-check ./...
//
// docs/check.md says what it finds and how to correct it.
package main

import (
	"os"

	"github.com/ferricstore/ferricstore-go/internal/check"
)

func main() {
	os.Exit(check.Main(os.Args[1:], os.Stdout, os.Stderr))
}
