package ferricstore

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPolicyArchiveValidationEncodingAndCapabilityGate(t *testing.T) {
	ctx := context.Background()

	// Validation errors.
	for name, opt := range map[string]PolicyOptions{
		"uppercase":        {Archive: "Audit"},
		"underscore":       {Archive: "audit_log"},
		"too long":         {Archive: strings.Repeat("a", 33)},
		"none forbidden":   {Archive: "none"},
		"both set/clear":   {Archive: "audit", ClearArchive: true},
		"space forbidden":  {Archive: "audit 1"},
		"symbol forbidden": {Archive: "audit.1"},
	} {
		t.Run(name, func(t *testing.T) {
			exec := &fakeExecutor{}
			if _, err := NewClientWithExecutor(exec).SetPolicy(ctx, "invoice", opt); err == nil {
				t.Fatalf("SetPolicy(%s) succeeded unexpectedly", name)
			}
			if len(exec.calls) != 0 {
				t.Fatalf("invalid policy reached transport: %#v", exec.calls)
			}
		})
	}

	// State-level ARCHIVE rejected in native builder.
	if _, _, err := buildFlowPolicySetNative([]any{"invoice", "STATE", "queued", "ARCHIVE", "audit"}); err == nil {
		t.Fatal("state-level ARCHIVE was accepted")
	}

	// Omitting Archive & ClearArchive NEVER sends ARCHIVE or requires flow_archive.
	omitCmd, ok, err := buildFlowPolicySetNative([]any{"invoice", "MAX_RETRIES", 5})
	if err != nil || !ok || omitCmd.requiredCap != nativeCapNone {
		t.Fatalf("policy without archive = (%+v, %v, %v)", omitCmd, ok, err)
	}
	if _, hasArchive := omitCmd.payload.(map[string]any)["archive"]; hasArchive {
		t.Fatalf("omitted archive unexpectedly present in payload: %#v", omitCmd.payload)
	}

	// Setting Archive sends 0x021E with "archive": "audit" and requires flow_archive.
	setCmd, ok, err := buildFlowPolicySetNative([]any{"invoice", "ARCHIVE", "audit", "RETENTION_TTL_MS", int64(1000)})
	if err != nil || !ok || setCmd.opcode != nativeOpFlowPolicySet || setCmd.requiredCap != nativeCapFlowArchive {
		t.Fatalf("policy set archive = (%+v, %v, %v)", setCmd, ok, err)
	}
	if setCmd.payload.(map[string]any)["archive"] != "audit" {
		t.Fatalf("policy set archive payload = %#v", setCmd.payload)
	}

	// Clearing Archive sends 0x021E with "archive": nil and requires flow_archive.
	clearCmd, ok, err := buildFlowPolicySetNative([]any{"invoice", "ARCHIVE", "NONE"})
	if err != nil || !ok || clearCmd.opcode != nativeOpFlowPolicySet || clearCmd.requiredCap != nativeCapFlowArchive {
		t.Fatalf("policy clear archive = (%+v, %v, %v)", clearCmd, ok, err)
	}
	clearPayload := clearCmd.payload.(map[string]any)
	if val, exists := clearPayload["archive"]; !exists || val != nil {
		t.Fatalf("policy clear archive payload = %#v, want explicit nil", clearPayload)
	}

	// SetPolicy decodes Archive and validates applied set/clear.
	exec := &funcExecutor{fn: func(_ context.Context, args []any) (any, error) {
		resp := map[string]any{"type": "invoice", "generation": int64(1)}
		if indexOf(args, "audit") >= 0 {
			resp["archive"] = "audit"
		}
		return resp, nil
	}}
	client := NewClientWithExecutor(exec)
	snap, err := client.SetPolicy(ctx, "invoice", PolicyOptions{Archive: "audit"})
	if err != nil || snap.Archive != "audit" {
		t.Fatalf("SetPolicy(Archive=audit) = (%+v, %v)", snap, err)
	}
	snap, err = client.SetPolicy(ctx, "invoice", PolicyOptions{ClearArchive: true})
	if err != nil || snap.Archive != "" {
		t.Fatalf("SetPolicy(ClearArchive=true) = (%+v, %v)", snap, err)
	}

	// Older native server without flow_archive refuses SetPolicy with Archive or ClearArchive locally.
	done := make(chan struct{})
	server := startScriptedNativeServer(t, v0218Hello(nil, map[string]bool{"flow_archive": false}),
		func(reader *bufio.Reader, _ *bufio.Writer, conn net.Conn) error {
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	oldClient := newScriptedClient(t, server.addr)
	if _, err := oldClient.SetPolicy(ctx, "invoice", PolicyOptions{Archive: "audit"}); !errors.Is(err, ErrFlowArchiveUnsupported) {
		t.Fatalf("SetPolicy(Archive) on older server = %v, want ErrFlowArchiveUnsupported", err)
	}
	if _, err := oldClient.SetPolicy(ctx, "invoice", PolicyOptions{ClearArchive: true}); !errors.Is(err, ErrFlowArchiveUnsupported) {
		t.Fatalf("SetPolicy(ClearArchive) on older server = %v, want ErrFlowArchiveUnsupported", err)
	}
	close(done)
	server.wait(t)
}

func TestArchiveCommandsOpcodesRoutingAndCapabilityGate(t *testing.T) {
	ctx := context.Background()

	// Validation errors.
	client := NewClientWithExecutor(&fakeExecutor{})
	neg := int64(-1)
	zero := int64(0)
	from := int64(200)
	to := int64(100)
	if _, err := client.ArchiveGet(ctx, "", ArchiveGetOptions{}); err == nil {
		t.Fatal("ArchiveGet accepted empty id")
	}
	if _, err := client.ArchiveGet(ctx, "f1", ArchiveGetOptions{FromMS: &from, ToMS: &to}); err == nil {
		t.Fatal("ArchiveGet accepted FromMS > ToMS")
	}
	if _, err := client.ArchiveGet(ctx, "f1", ArchiveGetOptions{History: 10001}); err == nil {
		t.Fatal("ArchiveGet accepted History=10001")
	}
	if _, err := client.ArchiveGet(ctx, "f1", ArchiveGetOptions{MaxBytes: &neg}); err == nil {
		t.Fatal("ArchiveGet accepted negative MaxBytes")
	}
	if _, err := client.ArchiveList(ctx, "", ArchiveListOptions{}); err == nil {
		t.Fatal("ArchiveList accepted empty type")
	}
	if _, err := client.ArchiveList(ctx, "inv", ArchiveListOptions{Limit: 1001}); err == nil {
		t.Fatal("ArchiveList accepted Limit=1001")
	}
	if _, err := client.ArchiveRestore(ctx, "f1", ArchiveRestoreOptions{RetentionTTLMS: &zero}); err == nil {
		t.Fatal("ArchiveRestore accepted RetentionTTLMS=0")
	}
	if _, err := client.ArchiveErase(ctx, "f1", ArchiveEraseOptions{FromMS: &neg}); err == nil {
		t.Fatal("ArchiveErase accepted negative FromMS")
	}

	// Native opcodes & map keys.
	checks := []struct {
		args       []any
		wantOpcode uint16
		wantKeys   map[string]any
	}{
		{
			[]any{"FLOW.ARCHIVE.STATUS", "OBJECTS", "true"},
			0x0266, map[string]any{"objects": true},
		},
		{
			[]any{"FLOW.ARCHIVE.GET", "inv-1", "PARTITION", "acme", "FROM", int64(10), "TO", int64(20), "HISTORY", 5, "MAXBYTES", int64(1024)},
			0x0267, map[string]any{"id": "inv-1", "partition_key": "acme", "from_ms": int64(10), "to_ms": int64(20), "history": int64(5), "max_bytes": int64(1024)},
		},
		{
			[]any{"FLOW.ARCHIVE.LIST", "invoice", "PARTITION", "acme", "STATE", "completed", "FROM", int64(10), "TO", int64(20), "LIMIT", 50, "CURSOR", "abc:2"},
			0x0268, map[string]any{"type": "invoice", "partition_key": "acme", "state": "completed", "from_ms": int64(10), "to_ms": int64(20), "limit": int64(50), "cursor": "abc:2"},
		},
		{
			[]any{"FLOW.ARCHIVE.RESTORE", "inv-1", "PARTITION", "acme", "FROM", int64(10), "TO", int64(20), "RETENTION_TTL_MS", int64(86400000)},
			0x0269, map[string]any{"id": "inv-1", "partition_key": "acme", "from_ms": int64(10), "to_ms": int64(20), "retention_ttl_ms": int64(86400000)},
		},
		{
			[]any{"FLOW.ARCHIVE.ERASE", "inv-1", "PARTITION", "acme", "FROM", int64(10), "TO", int64(20)},
			0x026A, map[string]any{"id": "inv-1", "partition_key": "acme", "from_ms": int64(10), "to_ms": int64(20)},
		},
	}
	for _, tc := range checks {
		cmd, err := buildNativeCommand(tc.args)
		if err != nil {
			t.Fatalf("%v build error: %v", tc.args[0], err)
		}
		if cmd.opcode != tc.wantOpcode || cmd.requiredCap != nativeCapFlowArchive {
			t.Fatalf("%v = opcode %#x cap %v, want %#x/flowArchive", tc.args[0], cmd.opcode, cmd.requiredCap, tc.wantOpcode)
		}
		if !reflect.DeepEqual(cmd.payload, tc.wantKeys) {
			t.Fatalf("%v payload = %#v, want %#v", tc.args[0], cmd.payload, tc.wantKeys)
		}
	}

	// Cluster routing: STATUS, RESTORE, ERASE are leader-routed; GET and LIST allow any member.
	if key, ok := routingKeyForCommand([]any{"FLOW.ARCHIVE.STATUS"}); !ok || key != topologyRouteSlot(0) {
		t.Fatalf("FLOW.ARCHIVE.STATUS route = (%#v, %v), want slot 0", key, ok)
	}
	if _, ok := routingKeyForCommand([]any{"FLOW.ARCHIVE.RESTORE", "inv-1", "PARTITION", "acme"}); !ok {
		t.Fatal("FLOW.ARCHIVE.RESTORE should be leader-routed")
	}
	if _, ok := routingKeyForCommand([]any{"FLOW.ARCHIVE.ERASE", "inv-1"}); !ok {
		t.Fatal("FLOW.ARCHIVE.ERASE should be leader-routed")
	}
	if key, ok := routingKeyForCommand([]any{"FLOW.ARCHIVE.GET", "inv-1", "PARTITION", "acme"}); ok {
		t.Fatalf("FLOW.ARCHIVE.GET should allow any member, got route %#v", key)
	}
	if key, ok := routingKeyForCommand([]any{"FLOW.ARCHIVE.LIST", "invoice", "PARTITION", "acme"}); ok {
		t.Fatalf("FLOW.ARCHIVE.LIST should allow any member, got route %#v", key)
	}

	// Older native server without flow_archive refuses all 5 archive commands locally.
	done := make(chan struct{})
	server := startScriptedNativeServer(t, v0218Hello(nil, map[string]bool{"flow_archive": false}),
		func(reader *bufio.Reader, _ *bufio.Writer, conn net.Conn) error {
			<-done
			return expectNoFurtherFrames(reader, conn, 100*time.Millisecond)
		})
	oldClient := newScriptedClient(t, server.addr)
	for name, fn := range map[string]func() error{
		"ArchiveStatus":  func() error { _, err := oldClient.ArchiveStatus(ctx, ArchiveStatusOptions{}); return err },
		"ArchiveGet":     func() error { _, err := oldClient.ArchiveGet(ctx, "inv-1", ArchiveGetOptions{}); return err },
		"ArchiveList":    func() error { _, err := oldClient.ArchiveList(ctx, "inv", ArchiveListOptions{}); return err },
		"ArchiveRestore": func() error { _, err := oldClient.ArchiveRestore(ctx, "inv-1", ArchiveRestoreOptions{}); return err },
		"ArchiveErase":   func() error { _, err := oldClient.ArchiveErase(ctx, "inv-1", ArchiveEraseOptions{}); return err },
	} {
		err := fn()
		if !errors.Is(err, ErrFlowArchiveUnsupported) || !strings.Contains(err.Error(), "requires ferricstore2 0.2.18 or newer") {
			t.Fatalf("%s on older server = %v, want ErrFlowArchiveUnsupported", name, err)
		}
	}
	close(done)
	server.wait(t)
}

func TestArchiveGetNullVsErrorsAndNoGetFallback(t *testing.T) {
	ctx := context.Background()

	// 1. Null reply -> (nil, nil).
	exec := &fakeExecutor{value: nil}
	client := NewClientWithExecutor(exec, WithCodec(JSONCodec{}))
	got, err := client.ArchiveGet(ctx, "missing", ArchiveGetOptions{PartitionKey: "acme"})
	if err != nil || got != nil {
		t.Fatalf("ArchiveGet(null) = (%+v, %v), want (nil, nil)", got, err)
	}

	// 2. Errors MUST NEVER become (nil, nil).
	for _, simErr := range []error{
		NativeError{Status: nativeStatusError, Value: "ERR the archive cannot be read now: timeout"},
		NativeError{Status: nativeStatusError, Value: "ERR object must be thawed"},
		NativeError{Status: nativeStatusBusy, Value: map[string]any{"code": "busy", "message": "ERR busy"}},
		errors.New("connection reset"),
	} {
		errExec := &fakeExecutor{err: simErr}
		got, err := NewClientWithExecutor(errExec).ArchiveGet(ctx, "inv-1", ArchiveGetOptions{})
		if err == nil || got != nil {
			t.Fatalf("ArchiveGet(%v) = (%+v, %v), must never hide error as (nil, nil)", simErr, got, err)
		}
	}

	// 3. Client.Get returns (nil, nil) and NEVER calls FLOW.ARCHIVE.GET.
	getExec := &fakeExecutor{value: nil}
	rec, err := NewClientWithExecutor(getExec).Get(ctx, "inv-1", "acme", nil)
	if err != nil || rec != nil {
		t.Fatalf("Get = (%+v, %v)", rec, err)
	}
	if len(getExec.calls) != 1 || getExec.calls[0][0] != "FLOW.GET" {
		t.Fatalf("Get issued unexpected calls: %#v", getExec.calls)
	}

	// 4. ArchiveGet decodes JSON payload/result, ArchiveLocation, Unreadable, and History.
	decodedExec := &fakeExecutor{value: map[string]any{
		"id": "inv-1", "type": "invoice", "state": "completed", "partition_key": "acme", "version": int64(3),
		"payload": []byte(`{"books":3}`),
		"result":  []byte(`{"paid":true}`),
		"archive": map[string]any{
			"class": "audit", "pack": "pack-1",
			"unreadable": []any{map[string]any{"pack": "pack-2", "why": "damaged"}},
		},
		"history": []any{[]any{"1000-1", map[string]any{"event": "completed"}}},
	}}
	archived, err := NewClientWithExecutor(decodedExec, WithCodec(JSONCodec{})).ArchiveGet(ctx, "inv-1", ArchiveGetOptions{History: 1})
	if err != nil || archived == nil {
		t.Fatalf("ArchiveGet decoded = (%+v, %v)", archived, err)
	}
	if archived.ID != "inv-1" || archived.Archive.Class != "audit" || archived.Archive.Pack != "pack-1" ||
		len(archived.Archive.Unreadable) != 1 || archived.Archive.Unreadable[0].Pack != "pack-2" ||
		len(archived.History) != 1 {
		t.Fatalf("unexpected ArchivedFlow: %+v", archived)
	}
	if payloadMap, ok := archived.Payload.(map[string]any); !ok || payloadMap["books"] != float64(3) {
		t.Fatalf("payload not decoded with JSONCodec: %#v", archived.Payload)
	}
}

func TestArchiveListIteratorEmptyPagesAndDeduplication(t *testing.T) {
	ctx := context.Background()
	entry := func(pk, id string, ver int64, pack string) map[string]any {
		return map[string]any{
			"id": id, "partition_key": pk, "type": "invoice", "state": "completed",
			"created_at_ms": int64(100), "finished_at_ms": int64(200), "version": ver,
			"class": "audit", "pack": pack,
		}
	}

	pageCalls := 0
	exec := &funcExecutor{fn: func(_ context.Context, args []any) (any, error) {
		pageCalls++
		switch pageCalls {
		case 1:
			// First page has 2 items + cursor.
			return map[string]any{
				"flows":      []any{entry("acme", "f1", 3, "p3"), entry("acme", "f2", 2, "p3")},
				"cursor":     "p3:2",
				"unreadable": []any{map[string]any{"pack": "bad-1", "why": "corrupt"}},
			}, nil
		case 2:
			// Second page is EMPTY with a non-empty cursor -> iterator MUST keep paging!
			return map[string]any{
				"flows":      []any{},
				"cursor":     "p2:0",
				"unreadable": []any{},
			}, nil
		case 3:
			// Third page repeats (acme, f1, 3) (must be deduplicated), adds earlier run (acme, f1, 2)
			// and same id in another partition (beta, f1, 3) (both must be kept!), cursor=nil.
			return map[string]any{
				"flows": []any{
					entry("acme", "f1", 3, "p1"), // duplicate!
					entry("acme", "f1", 2, "p1"), // distinct version
					entry("beta", "f1", 3, "p1"), // distinct partition
				},
				"cursor":     nil,
				"unreadable": []any{map[string]any{"pack": "bad-2", "why": "thaw"}},
			}, nil
		default:
			t.Fatalf("unexpected extra page call %d", pageCalls)
			return nil, nil
		}
	}}

	iter := NewClientWithExecutor(exec).IterArchiveList("invoice", ArchiveListOptions{Limit: 10})
	var got []string
	for iter.Next(ctx) {
		item := iter.Item()
		got = append(got, item.PartitionKey+":"+item.ID+":"+string(rune('0'+item.Version)))
	}
	if err := iter.Err(); err != nil {
		t.Fatalf("iterator err = %v", err)
	}
	want := []string{"acme:f1:3", "acme:f2:2", "acme:f1:2", "beta:f1:3"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("iter items = %v, want %v", got, want)
	}
	if pageCalls != 3 {
		t.Fatalf("pageCalls = %d, want 3", pageCalls)
	}
	if len(iter.Unreadable()) != 2 {
		t.Fatalf("Unreadable = %+v, want 2 entries", iter.Unreadable())
	}
}

func TestArchiveRestoreErrorClassificationAndEraseTimeout(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name      string
		err       error
		wantIs    error
		retryable bool
	}{
		{"already exists", NativeError{Status: nativeStatusError, Value: "ERR flow already exists"}, ErrArchiveAlreadyExists, false},
		{"not found", NativeError{Status: nativeStatusError, Value: "ERR flow not found"}, ErrArchiveNotFound, false},
		{"damaged later run", NativeError{Status: nativeStatusError, Value: "ERR a later Flow of the id may be in a pack that cannot be read, pack-1"}, ErrArchiveLaterRunUncertain, false},
		{"deleted later run", NativeError{Status: nativeStatusError, Value: "ERR a later Flow of the id was in pack-1 and is deleted; TO says which one is meant"}, ErrArchiveLaterRunUncertain, false},
		{"native busy", NativeError{Status: nativeStatusBusy, Value: map[string]any{"code": "busy", "message": "ERR busy"}}, ErrArchiveBusy, true},
		{"http busy", &HTTPError{StatusCode: 200, Code: "busy", Message: "busy", Retryable: true}, ErrArchiveBusy, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec := &fakeExecutor{err: tc.err}
			_, err := NewClientWithExecutor(exec).ArchiveRestore(ctx, "inv-1", ArchiveRestoreOptions{})
			if !errors.Is(err, tc.wantIs) {
				t.Fatalf("ArchiveRestore err = %v, want errors.Is(%v)", err, tc.wantIs)
			}
			var archiveErr *ArchiveError
			if !errors.As(err, &archiveErr) || archiveErr.Retryable != tc.retryable {
				t.Fatalf("ArchiveError = %+v, want retryable=%v", archiveErr, tc.retryable)
			}
		})
	}

	// ArchiveErase applies default 60s timeout when ctx has no deadline, and never swallows timeout/errors.
	var seenDeadline time.Time
	var hadDeadline bool
	eraseExec := &funcExecutor{
		fn: func(callCtx context.Context, args []any) (any, error) {
			seenDeadline, hadDeadline = callCtx.Deadline()
			return map[string]any{"flows": int64(1), "packs": int64(1), "node": "finished"}, nil
		},
	}
	before := time.Now()
	res, err := NewClientWithExecutor(eraseExec).ArchiveErase(context.Background(), "inv-1", ArchiveEraseOptions{PartitionKey: "acme"})
	if err != nil || res.Flows != 1 || res.Packs != 1 || res.Node != ArchiveEraseNodeFinished {
		t.Fatalf("ArchiveErase = (%+v, %v)", res, err)
	}
	if !hadDeadline {
		t.Fatal("ArchiveErase did not attach a default deadline")
	}
	remaining := seenDeadline.Sub(before)
	if remaining < 55*time.Second || remaining > 65*time.Second {
		t.Fatalf("ArchiveErase default deadline = %s, want ~60s", remaining)
	}

	// ArchiveErase NEVER treats timeout or partial-erase error as done.
	timeoutExec := &fakeExecutor{err: context.DeadlineExceeded}
	if _, err := NewClientWithExecutor(timeoutExec).ArchiveErase(ctx, "inv-1", ArchiveEraseOptions{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ArchiveErase timeout err = %v, want context.DeadlineExceeded", err)
	}

	// HTTP older server refusal maps to ErrFlowArchiveUnsupported.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"encoding":"ferricstore-json-v1","results":[{"status":"error","error":{"code":"error","message":"ERR unknown command 'FLOW.ARCHIVE.STATUS'"}}]}`))
	}))
	defer srv.Close()
	httpClient, err := NewClientFromURL(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = httpClient.Close() }()
	if _, err := httpClient.ArchiveStatus(ctx, ArchiveStatusOptions{}); !errors.Is(err, ErrFlowArchiveUnsupported) {
		t.Fatalf("HTTP ArchiveStatus = %v, want ErrFlowArchiveUnsupported", err)
	}
}

type funcExecutor struct {
	mu    sync.Mutex
	calls [][]any
	fn    func(context.Context, []any) (any, error)
}

func (e *funcExecutor) Do(ctx context.Context, args ...any) (any, error) {
	e.mu.Lock()
	e.calls = append(e.calls, append([]any(nil), args...))
	e.mu.Unlock()
	return e.fn(ctx, args)
}
