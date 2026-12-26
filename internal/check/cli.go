package check

import (
	"errors"
	"flag"
	"fmt"
	"io"
)

const usage = `usage: ferricstore-check [--json] [--external STATE]... [PACKAGE]...

Finds mistakes in FerricFlow workflow code. It reads the code and never runs it, and it needs
no server. It shows each workflow: compare that with what you want it to do.

Packages are named as for "go build": "./..." is all of this module, and "." this folder. Give
it all of them: a handler or signal in a package that it does not see is missing for it. Files
with tests, and files of another system, are not read.

  --json             write JSON, for programs
  --external STATE   a state that a signal or another program leaves; can be given more than once

comments in the code:
  // flow: external          the state on this line is left by a signal or another program
  // flow: ignore FLOW003    do not tell this about this line

exit code: 0 no errors (there may be warnings and recommendations), 1 errors,
           2 a package that cannot be read, or code that does not compile
`

type states []string

func (s *states) String() string { return fmt.Sprint([]string(*s)) }

func (s *states) Set(state string) error {
	*s = append(*s, state)
	return nil
}

// Main runs the command with its arguments and returns its exit code.
func Main(arguments []string, out, complaints io.Writer) int {
	options := flag.NewFlagSet("ferricstore-check", flag.ContinueOnError)
	options.SetOutput(complaints)
	options.Usage = func() { _, _ = io.WriteString(complaints, usage) }
	refuse := func(problem error) int {
		_, _ = fmt.Fprintln(complaints, problem)
		return 2
	}
	isJSON := options.Bool("json", false, "")
	var external states
	options.Var(&external, "external", "")
	if err := options.Parse(arguments); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil {
		return 2
	}
	patterns := options.Args()
	if len(patterns) == 0 {
		patterns = []string{"."}
	}
	loaded, err := load(patterns)
	if err != nil {
		return refuse(err)
	}
	found := check(findFlows(loaded), external)
	written := found.asText()
	if *isJSON {
		if written, err = found.asJSON(); err != nil {
			return refuse(err)
		}
	}
	if _, err := io.WriteString(out, written); err != nil {
		return refuse(err)
	}
	if found.count(isWrong) > 0 {
		return 1
	}
	return 0
}
