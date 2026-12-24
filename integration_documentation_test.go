//go:build integration && !compatibility_floor

package ferricstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	// documentationAddress is the address in every example; the tests put the
	// one of the test server in its place.
	documentationAddress = "127.0.0.1:6388"

	// stopSoon is added to a program that works until it is told to stop. It
	// sends the signal two seconds after the program began to listen for it.
	stopSoon = `package main

import (
	"context"
	"os"
	"syscall"
	"time"
)

func stopSoon(ctx context.Context, stop context.CancelFunc) (context.Context, context.CancelFunc) {
	time.AfterFunc(2*time.Second, func() { _ = syscall.Kill(os.Getpid(), syscall.SIGTERM) })
	return ctx, stop
}
`
)

var notifyContextCall = regexp.MustCompile(`signal\.NotifyContext\(.*\)`)

// serverExamplesOutput marks what an example prints with a server. Without
// one, go test must not run it, so the comment is not "// Output:".
var serverExamplesOutput = regexp.MustCompile(`// Prints( on ferricstore2)?:`)

// TestIntegrationDocumentationExamplesPrintWhatTheySay runs the Example
// functions that need a server and compares what they print.
func TestIntegrationDocumentationExamplesPrintWhatTheySay(t *testing.T) {
	flowsOnly := documentationServerHasOnlyFlows(t)
	paths, err := filepath.Glob("example_*test.go")
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	overlay := struct{ Replace map[string]string }{make(map[string]string)}
	directory, enabled := t.TempDir(), 0
	for _, path := range paths {
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var rewritten strings.Builder
		// Each part ends where an Example function does.
		for _, part := range strings.SplitAfter(string(contents), "\n}\n") {
			part = serverExamplesOutput.ReplaceAllStringFunc(part, func(marker string) string {
				needsFerricStore := strings.Contains(part, "Needs the FerricStore (Elixir) server")
				if (needsFerricStore && flowsOnly) || (strings.Contains(marker, "ferricstore2") && !flowsOnly) {
					return marker
				}
				enabled++
				return "// Output:"
			})
			rewritten.WriteString(strings.ReplaceAll(part, documentationAddress, integrationAddress()))
		}
		replacement := filepath.Join(directory, path)
		if err := os.WriteFile(replacement, []byte(rewritten.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		overlay.Replace[filepath.Join(root, path)] = replacement
	}
	encoded, err := json.Marshal(overlay)
	if err != nil {
		t.Fatal(err)
	}
	overlayPath := filepath.Join(directory, "overlay.json")
	if err := os.WriteFile(overlayPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := integrationContext(t)
	defer cancel()
	binary := filepath.Join(directory, "examples.test")
	if output, err := exec.CommandContext(ctx, "go", "test", "-c", "-o", binary, "-overlay", overlayPath, ".").CombinedOutput(); err != nil {
		t.Fatalf("build the examples: %v\n%s", err, output)
	}
	list, err := exec.CommandContext(ctx, binary, "-test.list", "^Example").Output()
	if err != nil {
		t.Fatal(err)
	}
	// One process for each: an example ends with log.Fatal when it fails.
	names := strings.Fields(string(list))
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			output, err := documentationCommand(ctx, binary, "-test.v", "-test.run", "^"+name+"$").CombinedOutput()
			if err != nil || !bytes.Contains(output, []byte("--- PASS: "+name+" ")) {
				t.Errorf("it does not print what it says: %v\n%s", err, output)
			}
		})
	}
	if enabled == 0 || len(names) < enabled {
		t.Fatalf("%d examples ran, want at least the %d that need a server", len(names), enabled)
	}
	t.Logf("%d examples ran against the server", enabled)
}

// TestIntegrationDocumentationProgramsRun runs every complete program of the
// README and the guides.
func TestIntegrationDocumentationProgramsRun(t *testing.T) {
	flowsOnly := documentationServerHasOnlyFlows(t)
	for _, page := range documentationPages(t) {
		contents, err := os.ReadFile(page)
		if err != nil {
			t.Fatal(err)
		}
		for index, match := range goFence.FindAllSubmatchIndex(contents, -1) {
			code := string(contents[match[2]:match[3]])
			if !strings.HasPrefix(code, "package main") {
				continue
			}
			before, after := string(contents[:match[0]]), string(contents[match[1]:])
			t.Run(fmt.Sprintf("%s/%d", page, index+1), func(t *testing.T) {
				t.Parallel()
				switch {
				case strings.Contains(code, `exec.Command("ferricstore2"`):
					if _, err := exec.LookPath("ferricstore2"); err != nil {
						t.Skip("this program starts ferricstore2, which is not on the PATH")
					}
				case strings.Contains(before, "\nNeeds `ferricstore2`") && !flowsOnly:
					t.Skip("this guide needs ferricstore2")
				case strings.Contains(before, "Needs the FerricStore (Elixir) server") && flowsOnly:
					t.Skip("this guide needs FerricStore")
				}
				output := runDocumentationProgram(t, code)
				if _, expected, found := strings.Cut(after, "It prints:\n\n```text\n"); found && strings.HasPrefix(after, "\n\nIt prints:") {
					expected, _, _ = strings.Cut(expected, "```")
					if output != expected {
						t.Errorf("it prints %q, and the guide says %q", output, expected)
					}
				}
			})
		}
	}
}

func runDocumentationProgram(t *testing.T, code string) string {
	t.Helper()
	ctx, cancel := integrationContext(t)
	defer cancel()
	directory := t.TempDir()
	binary := filepath.Join(directory, "program")
	sources := map[string]string{"main.go": strings.ReplaceAll(code, documentationAddress, integrationAddress())}
	if notifyContextCall.MatchString(code) {
		sources["main.go"] = notifyContextCall.ReplaceAllString(sources["main.go"], "stopSoon($0)")
		sources["stop_soon.go"] = stopSoon
	}
	build := []string{"build", "-o", binary}
	for name, source := range sources {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
		build = append(build, path)
	}
	if output, err := exec.CommandContext(ctx, "go", build...).CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, output)
	}

	var stdout, stderr bytes.Buffer
	program := documentationCommand(ctx, binary)
	program.Dir, program.Stdout, program.Stderr = directory, &stdout, &stderr
	if err := program.Run(); err != nil {
		t.Fatalf("run: %v\n%s%s", err, stdout.String(), stderr.String())
	}
	t.Logf("%s%s", stdout.String(), stderr.String())
	return stdout.String()
}

// documentationCommand runs a program without the settings of the test run, which
// a program could take for its own.
func documentationCommand(ctx context.Context, name string, arguments ...string) *exec.Cmd {
	command := exec.CommandContext(ctx, name, arguments...)
	command.Env = slices.DeleteFunc(os.Environ(), func(setting string) bool {
		return strings.HasPrefix(setting, "FERRICSTORE_")
	})
	return command
}

// documentationServerHasOnlyFlows tells ferricstore2 from FerricStore.
func documentationServerHasOnlyFlows(t *testing.T) bool {
	t.Helper()
	if integrationUsesHTTP() {
		t.Skip("the examples use the native protocol")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := integrationDirectClient(RawCodec{})
	defer func() { _ = client.Close() }()
	_, err := client.KV().Get(ctx, "documentation:probe")
	var refused NativeError
	if errors.As(err, &refused) && strings.Contains(refused.Error(), "not supported by this server") {
		return true
	}
	if err != nil {
		t.Fatal(err)
	}
	return false
}
