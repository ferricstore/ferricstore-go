// Package check finds mistakes in the workflows of a Go program: a step to a
// state without a handler, an outcome that nobody returns, a call that a second
// run would make twice.
//
// It reads the code and never runs it. load.go reads the packages, names.go
// finds out which text or function an expression stands for, flows.go finds the
// workflows, read.go follows their handlers, rules.go compares both, and
// repeats.go looks at what is not safe to do twice. cmd/ferricstore-check is the
// command.
package check
