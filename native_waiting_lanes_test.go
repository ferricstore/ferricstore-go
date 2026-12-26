package ferricstore

import (
	"bufio"
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// laneServer answers as a FerricStore server does: the commands of one lane one
// after the other, and a claim that waits only when released.
type laneServer struct {
	listener net.Listener
	release  chan struct{}
	mu       sync.Mutex
	lanes    map[uint16][]uint32
}

func newLaneServer(t *testing.T) *laneServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &laneServer{listener: listener, release: make(chan struct{}), lanes: map[uint16][]uint32{}}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.serve(conn)
		}
	}()
	return server
}

func (s *laneServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	reader, writer := bufio.NewReader(conn), bufio.NewWriter(conn)
	startup, err := readNativeRequestFrame(reader)
	if err != nil {
		return
	}
	var writeMu sync.Mutex
	if writeNativeTestResponse(writer, startup, nativeStatusOK, map[string]any{
		"multiplexing": map[string]any{"max_lanes_per_connection": int64(1024)},
	}) != nil {
		return
	}
	queues := map[uint32]chan nativeFrame{}
	for {
		frame, err := readNativeRequestFrame(reader)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.lanes[frame.opcode] = append(s.lanes[frame.opcode], frame.laneID)
		s.mu.Unlock()
		queue, exists := queues[frame.laneID]
		if !exists {
			queue = make(chan nativeFrame, 64)
			queues[frame.laneID] = queue
			go func() {
				for frame := range queue {
					var value any = []byte("value")
					if frame.opcode == nativeOpFlowClaimDue {
						<-s.release
						value = []any{}
					}
					writeMu.Lock()
					_ = writeNativeTestResponse(writer, frame, nativeStatusOK, value)
					writeMu.Unlock()
				}
			}()
		}
		queue <- frame
	}
}

func (s *laneServer) seen(opcode uint16) []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint32(nil), s.lanes[opcode]...)
}

func TestCommandsThatWaitAtTheServerDoNotHoldUpOthers(t *testing.T) {
	server := newLaneServer(t)
	exec := NewNativeExecutor(server.listener.Addr().String(), WithNativeTimeout(2*time.Second), WithNativeHeartbeat(0, 0))
	defer func() { _ = exec.Close() }()
	client := NewClientWithExecutor(exec)
	const waiting = 10
	var claims sync.WaitGroup
	for range waiting {
		claims.Add(1)
		go func() {
			defer claims.Done()
			if _, err := client.ClaimDue(context.Background(), ClaimDueOptions{Type: "email", Worker: "w", BlockMS: Int64(5_000)}); err != nil {
				t.Errorf("a waiting claim failed: %v", err)
			}
		}()
	}
	for len(server.seen(nativeOpFlowClaimDue)) < waiting {
		time.Sleep(time.Millisecond)
	}
	for range 20 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if _, err := client.Command(ctx, "GET", "key"); err != nil {
			t.Fatalf("a read next to waiting claims: %v", err)
		}
		cancel()
	}
	lanes := map[uint32]bool{}
	for _, lane := range server.seen(nativeOpFlowClaimDue) {
		if lane < nativeFirstWaitingLane || lanes[lane] {
			t.Fatalf("waiting claims used the lanes %v", server.seen(nativeOpFlowClaimDue))
		}
		lanes[lane] = true
	}
	close(server.release)
	claims.Wait()

	// The lanes are given back and used again.
	if _, err := client.ClaimDue(context.Background(), ClaimDueOptions{Type: "email", Worker: "w", BlockMS: Int64(5)}); err != nil {
		t.Fatal(err)
	}
	seen := server.seen(nativeOpFlowClaimDue)
	if last := seen[len(seen)-1]; !lanes[last] {
		t.Fatalf("a later claim took the new lane %d", last)
	}
}

func TestWaitingLanesStayWithinWhatTheServerAllows(t *testing.T) {
	exec := NewNativeExecutor("127.0.0.1:1")
	exec.mu.Lock()
	exec.limitWaitingLanesLocked(4)
	exec.mu.Unlock()
	waits := nativeRequestBudget{extension: time.Second}
	first, giveBackFirst := exec.waitingLane(nativeAutoLaneID, waits)
	second, _ := exec.waitingLane(nativeAutoLaneID, waits)
	if first != nativeFirstWaitingLane || second != nativeFirstWaitingLane+1 {
		t.Fatalf("waiting lanes = %d, %d", first, second)
	}
	if lane, giveBack := exec.waitingLane(nativeAutoLaneID, waits); lane != nativeAutoLaneID || giveBack != nil {
		t.Fatalf("a third waiting command got lane %d", lane)
	}
	giveBackFirst()
	if lane, _ := exec.waitingLane(nativeAutoLaneID, waits); lane != first {
		t.Fatalf("a lane that was given back is not used again: %d", lane)
	}
	if lane, giveBack := exec.waitingLane(nativeAutoLaneID, nativeRequestBudget{}); lane != nativeAutoLaneID || giveBack != nil {
		t.Fatalf("a command that does not wait got lane %d", lane)
	}
	if lane, giveBack := exec.waitingLane(7, waits); lane != 7 || giveBack != nil {
		t.Fatalf("an explicit caller lane was overridden to %d", lane)
	}
}

func TestBlockZeroOnFlowCommandsWaitsIndefinitely(t *testing.T) {
	for _, args := range [][]any{
		{"FLOW.CLAIM_DUE", "job", "BLOCK", int64(0)},
		{"FLOW.CLAIM_DUE", "job", "BLOCK_MS", int64(0)},
		{"FLOW.SCHEDULE.FIRE_DUE", "BLOCK", int64(0)},
		{"FLOW.SCHEDULE.FIRE_DUE", "BLOCK_MS", int64(0)},
	} {
		if budget := blockingCommandBudget(args); !budget.disableDefault || !budget.waits() {
			t.Fatalf("%v budget = %#v, want disableDefault=true", args, budget)
		}
	}
	if budget := blockingCommandBudget([]any{"FETCH_OR_COMPUTE", "report", int64(60_000)}); budget.extension != time.Minute {
		t.Fatalf("FETCH_OR_COMPUTE budget = %#v", budget)
	}
}
