//go:build integration

package ferricstore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func seedPartitionedFlows(t *testing.T, ctx context.Context, client *Client, flowType string, partitions []string, count int) {
	t.Helper()
	const batchSize = 500
	for start := 0; start < count; start += batchSize {
		end := min(count, start+batchSize)
		items := make([]CreateItem, 0, end-start)
		for i := start; i < end; i++ {
			items = append(items, CreateItem{
				ID:           fmt.Sprintf("%s-%d", flowType, i),
				PartitionKey: partitions[i%len(partitions)],
			})
		}
		if _, err := client.CreateMany(ctx, CreateManyOptions{
			Type:  flowType,
			State: "queued",
			Items: items,
		}); err != nil {
			t.Fatalf("seed CreateMany [%d:%d]: %v", start, end, err)
		}
	}
}

func totalFlowStateCount(ctx context.Context, client *Client, flowType string, partitions []string, field string) (int64, error) {
	var total int64
	for _, partition := range partitions {
		info, err := client.Info(ctx, flowType, partition, nil, nil)
		if err != nil {
			return 0, err
		}
		total += asInt64(info[field])
	}
	return total, nil
}

func watchMaxRunningFlows(ctx context.Context, client *Client, flowType string, partitions []string) (stop func() int64) {
	var maxRunning atomic.Int64
	watchCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			if running, err := totalFlowStateCount(watchCtx, client, flowType, partitions, "running"); err == nil {
				for {
					prev := maxRunning.Load()
					if running <= prev || maxRunning.CompareAndSwap(prev, running) {
						break
					}
				}
			}
			select {
			case <-watchCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() int64 {
		cancel()
		<-done
		return maxRunning.Load()
	}
}

func drainPushSubscriptionWithoutGranting(
	t *testing.T,
	ctx context.Context,
	sub *FlowPushSubscription,
	completer *Client,
	quiet time.Duration,
) int {
	t.Helper()
	drained := 0
	for {
		waitCtx, cancel := context.WithTimeout(ctx, quiet)
		batch, err := sub.Next(waitCtx)
		cancel()
		if err != nil {
			return drained
		}
		for _, job := range batch {
			if _, err := completer.Complete(ctx, CompleteOptions{
				ID:           job.ID,
				LeaseToken:   job.LeaseToken,
				FencingToken: job.FencingToken,
				PartitionKey: job.PartitionKey,
			}); err != nil {
				t.Fatalf("complete drained job %s: %v", job.ID, err)
			}
			drained++
		}
	}
}

type captureWarnHandler struct {
	mu      sync.Mutex
	records []capturedWarnRecord
}

type capturedWarnRecord struct {
	level   slog.Level
	message string
	attrs   map[string]string
}

func (h *captureWarnHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn
}

func (h *captureWarnHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]string)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, capturedWarnRecord{level: r.Level, message: r.Message, attrs: attrs})
	h.mu.Unlock()
	return nil
}

func (h *captureWarnHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *captureWarnHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *captureWarnHandler) countForPool(pool string) (int, []capturedWarnRecord) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var matched []capturedWarnRecord
	for _, rec := range h.records {
		if rec.attrs["pool"] == pool {
			matched = append(matched, rec)
		}
	}
	return len(matched), matched
}

func startEphemeralFerricStoreForPushTest(t *testing.T) (addr string, pid int, cleanup func()) {
	t.Helper()
	bin := strings.TrimSpace(os.Getenv("FERRICSTORE_BINARY"))
	if bin == "" {
		found, err := exec.LookPath("ferricstore2")
		if err != nil {
			t.Skip("ferricstore2 binary not available on PATH or FERRICSTORE_BINARY")
		}
		bin = found
	}
	cmd := exec.Command(bin,
		"--data-dir", t.TempDir(),
		"--host", "127.0.0.1",
		"--port", "0",
		"--protected-mode", "false",
		"--stop-with-stdin", "true",
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start ephemeral ferricstore2: %v", err)
	}
	childPID := cmd.Process.Pid
	var once sync.Once
	stop := func() {
		once.Do(func() {
			_ = syscall.Kill(childPID, syscall.SIGCONT)
			_ = stdin.Close()
			_ = syscall.Kill(childPID, syscall.SIGTERM)
			done := make(chan struct{})
			go func() {
				_ = cmd.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				_ = syscall.Kill(childPID, syscall.SIGKILL)
				<-done
			}
		})
	}
	readyCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			if idx := strings.Index(line, "READY port="); idx >= 0 {
				fields := strings.Fields(line[idx:])
				if len(fields) >= 2 && strings.HasPrefix(fields[1], "port=") {
					readyCh <- strings.TrimPrefix(fields[1], "port=")
					return
				}
			}
		}
		if scanErr := scanner.Err(); scanErr != nil {
			errCh <- scanErr
		} else {
			errCh <- errors.New("ephemeral ferricstore2 exited before READY")
		}
	}()
	select {
	case port := <-readyCh:
		return "127.0.0.1:" + port, childPID, stop
	case err := <-errCh:
		stop()
		t.Fatalf("ephemeral ferricstore2 startup failed: %v", err)
	case <-time.After(15 * time.Second):
		stop()
		t.Fatal("timed out waiting for ephemeral ferricstore2 READY")
	}
	return "", 0, stop
}
