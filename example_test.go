package ferricstore_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

// A web server puts an e-mail in a queue and answers its visitor at once. A
// worker, usually another program on another machine, sends it. When sending
// fails, the job comes back after a wait and is tried again.
func Example() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	emails := ferricstore.NewQueueClient(client).Queue("welcome-email")

	// In the web server. The id says what the work is, so that a request
	// that is sent twice does not send two mails.
	_, err := emails.Enqueue(ctx, "welcome-user-12", map[string]any{"to": "ann@example.com"},
		ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)})
	if err != nil {
		log.Fatal(err)
	}

	// In the worker. A handler that returns nil is done with the job.
	worker := emails.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
		mail := job.Payload.(map[string]any)
		fmt.Println("sending a welcome to", mail["to"])
		return nil
	}, ferricstore.WorkerOptions{})
	result, err := worker.RunOnce(ctx) // a service calls Start or RunForever
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("completed:", result.Completed)

	// Prints:
	// sending a welcome to ann@example.com
	// completed: 1
}

// An order goes through two steps. Each has a state of its own, so a crash
// while shipping never charges the card again: what was moved stays moved.
func Example_workflow() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()

	orders := ferricstore.NewWorkflowClient(client).Workflow("shop-order", "charge")
	orders.State("charge", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		fmt.Println("charging", w.ID())
		return ferricstore.TransitionTo("ship", nil), nil
	})
	orders.State("ship", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		fmt.Println("shipping", w.ID())
		return ferricstore.CompleteWith(map[string]any{"parcel": "ZX-81"}), nil
	})

	_, err := orders.Start(ctx, "shop-order-1042", map[string]any{"total": 129}, ferricstore.CreateOptions{})
	if err != nil {
		log.Fatal(err)
	}

	worker := orders.Worker("orders-1", nil, ferricstore.WorkerOptions{})
	for step := 0; step < 2; step++ {
		if _, err := worker.RunOnce(ctx); err != nil {
			log.Fatal(err)
		}
	}
	order, err := client.Get(ctx, "shop-order-1042", "", nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(order.ID, "is", order.State)

	// Prints:
	// charging shop-order-1042
	// shipping shop-order-1042
	// shop-order-1042 is completed
}

// A desktop program or a small service keeps its jobs on its own disk, with no
// server to install: it starts ferricstore2 as a child process, on a free port
// that only this machine reaches. The program needs the ferricstore2 binary.
func Example_embeddedNode() {
	node := exec.Command("ferricstore2", "--host", "127.0.0.1", "--port", "0",
		"--data-dir", "./flows", "--stop-with-stdin", "true")
	node.Stderr = os.Stderr
	// The node stops when its input closes, so it cannot outlive this program.
	stdin, err := node.StdinPipe()
	if err != nil {
		log.Fatal(err)
	}
	stdout, err := node.StdoutPipe()
	if err != nil {
		log.Fatal(err)
	}
	if err := node.Start(); err != nil {
		log.Fatal(err)
	}
	defer func() {
		_ = stdin.Close()
		_ = node.Wait()
	}()

	// The first line is "READY port=53124 shards=8".
	ready, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		log.Fatal("ferricstore2 did not start: ", err)
	}
	port, found := strings.CutPrefix(strings.Fields(ready)[1], "port=")
	if !found {
		log.Fatal("unexpected first line: ", ready)
	}

	client := ferricstore.NewClient("127.0.0.1:" + port)
	defer func() { _ = client.Close() }()
	answer, err := client.Ping(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(answer)
}

// A worker service runs until its machine asks it to stop. Drain then lets the
// running handlers finish and hands every other claimed Flow back, so a deploy
// delays no job and costs none an attempt.
func Example_shutdown() {
	client := ferricstore.NewClient("127.0.0.1:6388")
	defer func() { _ = client.Close() }()
	worker := ferricstore.NewQueueClient(client).Queue("video").Worker("encoder-1",
		func(ctx context.Context, job ferricstore.FlowRecord) error {
			return exec.CommandContext(ctx, "ffmpeg", "-i", job.ID+".mov", job.ID+".mp4").Run()
		}, ferricstore.WorkerOptions{LeaseMS: 600_000})

	stopping, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	// Not the signal's context: it would cancel the handlers at once.
	running := worker.Start(context.Background(), time.Second)
	<-stopping.Done()
	result, err := running.Drain(ferricstore.DrainOptions{Timeout: 25 * time.Second, Reason: "deploy"})
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
	fmt.Println("completed", result.Completed, "and handed back", result.Released)
}
