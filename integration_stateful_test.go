//go:build integration

package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestIntegrationBufferedAndAutoBatchExecution(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	base := integrationClient(JSONCodec{})
	defer base.Close()
	runID := integrationSuffix("stateful")
	typeName := "go-sdk-batching-" + runID
	partition := "go-sdk:batching:" + runID + ":partition"

	buffered := NewBufferedExecutor(base)
	bufferedClient := NewClientWithExecutor(buffered, WithCodec(JSONCodec{}))
	if _, err := bufferedClient.Create(ctx, CreateOptions{
		ID:           "go-sdk:buffered:" + runID,
		Type:         typeName,
		State:        "queued",
		PartitionKey: partition,
		Payload:      map[string]any{"buffered": true},
		Idempotent:   Bool(true),
	}); err != nil {
		t.Fatalf("buffered Create: %v", err)
	}
	if value, err := bufferedClient.Command(ctx, "PING"); err != nil || !isQueued(value) {
		t.Fatalf("buffered PING = %#v, %v", value, err)
	}
	results, err := buffered.Flush(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 || asString(results[1]) != "PONG" {
		t.Fatalf("buffered flush = %#v", results)
	}
	if record := must[*FlowRecord](t)(base.Get(ctx, "go-sdk:buffered:"+runID, partition, nil)); record == nil || record.State != "queued" {
		t.Fatalf("buffered created flow = %#v", record)
	}

	batchOptions := AutoBatchOptions{MaxSize: 8, FlushInterval: time.Millisecond, QueueSize: 64}
	var auto *Client
	if integrationUsesHTTP() {
		var err error
		auto, err = NewAutoBatchClientFromURL(
			os.Getenv("FERRICSTORE_URL"), batchOptions,
			WithCodec(JSONCodec{}), WithHTTPOptions(integrationHTTPOptions()...),
		)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		auto = NewAutoBatchClient(integrationAddress(), batchOptions, WithCodec(JSONCodec{}))
	}
	defer auto.Close()
	const commands = 16
	errs := make(chan error, commands)
	var wg sync.WaitGroup
	for index := range commands {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			id := fmt.Sprintf("go-sdk:auto:%s:%d", runID, index)
			if _, err := auto.Create(ctx, CreateOptions{
				ID:           id,
				Type:         typeName,
				State:        "queued",
				PartitionKey: partition,
				Payload:      map[string]any{"index": index},
				Idempotent:   Bool(true),
			}); err != nil {
				errs <- err
			}
		}(index)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for index := range commands {
		id := fmt.Sprintf("go-sdk:auto:%s:%d", runID, index)
		record, err := auto.Get(ctx, id, partition, nil)
		if err != nil || record == nil || record.State != "queued" {
			t.Fatalf("autobatch GET %d = %#v, %v", index, record, err)
		}
	}

	canceled, cancelRequest := context.WithCancel(ctx)
	cancelRequest()
	canceledID := "go-sdk:auto:" + runID + ":canceled"
	if _, err := auto.Create(canceled, CreateOptions{
		ID:           canceledID,
		Type:         typeName,
		State:        "queued",
		PartitionKey: partition,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled autobatch FLOW.CREATE = %v", err)
	}
	if record, err := base.Get(ctx, canceledID, partition, nil); err != nil || record != nil {
		t.Fatalf("pre-canceled autobatch mutated server: %#v, %v", record, err)
	}
}

func TestIntegrationReconnectAndBlockingCancellation(t *testing.T) {
	ctx, cancel := integrationContext(t)
	defer cancel()

	var client *Client
	if integrationUsesHTTP() {
		client = integrationClient(JSONCodec{})
	} else {
		exec := NewNativeExecutor(
			integrationAddress(),
			WithNativeReconnect(1),
			WithNativeHeartbeat(0, 0),
			WithNativeGoAwayDrainTimeout(time.Second),
		)
		client = NewClientWithExecutor(exec, WithCodec(JSONCodec{}))
		client.closer = exec.Close

		if _, err := client.Ping(ctx); err != nil {
			t.Fatal(err)
		}
		exec.mu.Lock()
		conn := exec.conn
		exec.mu.Unlock()
		if conn == nil {
			t.Fatal("native client did not establish a connection")
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for {
			exec.mu.Lock()
			closed := exec.conn == nil
			exec.mu.Unlock()
			if closed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("reader did not observe forced socket closure")
			}
			time.Sleep(time.Millisecond)
		}
		if pong, err := client.Ping(ctx); err != nil || pong != "PONG" {
			t.Fatalf("PING after reconnect = %q, %v", pong, err)
		}
	}
	defer client.Close()

	runID := integrationSuffix("block-cancel")
	requestCtx, cancelRequest := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelRequest()
	started := time.Now()
	_, err := client.ClaimJobs(requestCtx, ClaimDueOptions{
		Type:         "go-sdk-empty-" + runID,
		State:        "queued",
		Worker:       "go-sdk-cancel-worker",
		PartitionKey: "go-sdk:block:" + runID,
		BlockMS:      Int64(10_000),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled blocking FLOW.CLAIM_DUE = %v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("blocking FLOW.CLAIM_DUE cancellation took %v", elapsed)
	}
	if pong, err := client.Ping(ctx); err != nil || pong != "PONG" {
		t.Fatalf("PING after blocking cancellation = %q, %v", pong, err)
	}
}

func isQueued(value any) bool {
	return strings.EqualFold(asString(value), "QUEUED")
}
