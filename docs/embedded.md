# An embedded node

A desktop program, a command-line tool or a small service on one machine may want
Flows without a server that somebody has to install and look after. `ferricstore2`
runs as a child process of your program: one binary and one directory. Your program
starts it, talks to it with the same SDK, and it stops when your program ends. If
you need a server for several machines later, you change the address and nothing
else.

It has [everything about Flows](concepts.md#two-servers), and no key-value stores.

The Go SDK has no function that starts the node. These forty lines do it:

```go
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strings"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// node is a ferricstore2 that belongs to this program.
type node struct {
	process *exec.Cmd
	stdin   io.Closer
	address string
}

func startNode(dataDir string) (*node, error) {
	process := exec.Command("ferricstore2", "--host", "127.0.0.1", "--port", "0",
		"--data-dir", dataDir, "--stop-with-stdin", "true")
	process.Stderr = os.Stderr // its log
	stdin, err := process.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := process.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := process.Start(); err != nil {
		return nil, err
	}

	// It says "READY port=53124 shards=8" when it takes commands.
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		_ = stdin.Close()
		return nil, errors.Join(errors.New("ferricstore2 did not start"), process.Wait())
	}
	for _, field := range strings.Fields(line) {
		if port, found := strings.CutPrefix(field, "port="); found {
			return &node{process: process, stdin: stdin, address: "127.0.0.1:" + port}, nil
		}
	}
	_ = stdin.Close()
	return nil, errors.Join(fmt.Errorf("unexpected first line %q", line), process.Wait())
}

func (n *node) stop() error {
	_ = n.stdin.Close() // this ends it
	return n.process.Wait()
}

func main() {
	directory, err := os.MkdirTemp("", "flows") // a real program keeps its directory
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(directory) }()
	node, err := startNode(directory)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = node.stop() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := ferricstore.NewClient(node.address)
	defer func() { _ = client.Close() }()
	photos := ferricstore.NewQueueClient(client).Queue("embedded-photo")
	if _, err := photos.Enqueue(ctx, "import:cat.png", "cat.png", ferricstore.CreateOptions{}); err != nil {
		log.Fatal(err)
	}
	worker := photos.Worker("importer", func(ctx context.Context, job ferricstore.FlowRecord) error {
		fmt.Printf("importing %s\n", job.Payload)
		return nil
	}, ferricstore.WorkerOptions{})
	if _, err := worker.RunOnce(ctx); err != nil {
		log.Fatal(err)
	}
}
```

It prints:

```text
importing cat.png
```

## Getting the binary

The npm package `@ferricstore/ferricstore2` holds it for each system. For a program
you give to others, ship the file for their system next to your own, and pass its
full path to `exec.Command` instead of the name.

## What the flags are for

| Flag | Why |
|---|---|
| `--host 127.0.0.1` | only this machine reaches the node |
| `--port 0` | the system picks a free port, so two programs never collide |
| `--data-dir` | where the Flows are, also between two runs. One node for each directory: a second one ends with an error |
| `--stop-with-stdin true` | the node ends when its input closes, so it cannot outlive your program, however that ends |

Three more that matter when the machine is somebody's laptop:

- `--max-memory` is how much memory the node may use, in bytes. It takes the whole
  machine to be its own otherwise. It has no effect on macOS.
- `--min-free-disk` is how much disk to leave free, in bytes. Below it the node
  refuses new Flows as `busy`; on a disk that is nearly full that is the first
  thing you will meet. `0` turns this off.
- `--http-enabled true --http-port 0` adds HTTP, so that `curl` works on the same
  node. The first line then also says `http_port=`.

## Stopping

Keep the node's input open for as long as it should run, and close it to stop. Do
that after your workers have [drained](production.md#shutting-down) and the client
is closed. Nothing that was answered is lost, even if your program is killed: each
change is on disk before its answer. Flows that a worker held are due again when
their leases end, also after the next start.

## In tests

`startNode(t.TempDir())` gives a test a real server of its own, in a directory that
goes away with the test. A test of tomorrow's reminder should not take a day: add
`"--client-clock", "true"` to the arguments, and the node takes the time from the
`NowMS` of each call. Create the reminder, then claim with a `NowMS` of tomorrow.
Never set this flag for real work.
