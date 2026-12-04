// Large payloads: documents of about 500 KB go through a queue and a workflow
// as ordinary payloads. Reads return payloads inline up to 64 KiB and the
// server keeps larger ones on disk; workers and workflow handlers still get the
// whole payload, because a claim fetches the large ones by reference in one
// extra request per batch.
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func document(name string, size int) map[string]any {
	return map[string]any{"name": name, "body": strings.Repeat("lorem ipsum ", size/12+1)[:size]}
}

func body(payload any) string {
	doc, _ := payload.(map[string]any)
	text, _ := doc["body"].(string)
	return text
}

func run(ctx context.Context, client *ferricstore.Client) error {
	// A queue: the worker gets each document whole, even at 500 KB.
	queue := ferricstore.NewQueueClient(client).Queue("index-documents")
	for id, doc := range map[string]map[string]any{
		"doc-1": document("handbook.txt", 500_000),
		"doc-2": document("notes.txt", 200_000),
	} {
		if _, err := queue.Enqueue(ctx, id, doc, ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)}); err != nil {
			return err
		}
	}
	worker := queue.Worker("indexer-1", func(_ context.Context, job ferricstore.FlowRecord) error {
		fmt.Printf("indexed %s: %d words\n", job.ID, len(strings.Fields(body(job.Payload))))
		return nil
	}, ferricstore.WorkerOptions{BatchSize: 10})
	if _, err := worker.RunOnce(ctx); err != nil {
		return err
	}

	// A workflow: every state's handler gets the whole payload.
	summaries := ferricstore.NewWorkflowClient(client).Workflow("summarize-document", "received")
	summaries.State("received", func(_ context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.TransitionTo("summarized", nil), nil
	})
	summaries.State("summarized", func(_ context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.CompleteWith(map[string]any{"bytes": len(body(w.Payload()))}), nil
	})
	if _, err := summaries.Start(ctx, "doc-3", document("report.txt", 500_000), ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)}); err != nil {
		return err
	}
	for range 2 {
		if _, err := summaries.Worker("summarizer-1", nil, ferricstore.WorkerOptions{}).RunOnce(ctx); err != nil {
			return err
		}
	}

	// Outside a worker, a read names a large payload's reference; ValueMGet reads it.
	record, err := client.Get(ctx, "doc-1", "", nil)
	if err != nil || record == nil {
		return fmt.Errorf("read doc-1: %w", err)
	}
	if record.Payload == nil && record.PayloadRef != "" {
		values, err := client.ValueMGet(ctx, []string{record.PayloadRef}, ferricstore.Int64(16<<20))
		if err != nil {
			return err
		}
		fmt.Printf("doc-1 read by reference: %d bytes\n", len(body(values[0])))
	}
	return nil
}

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	if err := run(ctx, client); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
