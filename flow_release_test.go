package ferricstore

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestReleaseSendsTheClaim(t *testing.T) {
	exec := &fakeExecutor{value: "OK"}
	client := NewClientWithExecutor(exec)
	err := client.Release(context.Background(), ReleaseOptions{
		ID: "job-1", LeaseToken: "lease", FencingToken: 7, PartitionKey: "p",
		RunAtMS: 9, Reason: "wrong model", NowMS: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []any{"FLOW.RELEASE", "job-1", "lease", "FENCING", int64(7), "NOW", int64(5),
		"PARTITION", "p", "RUN_AT", int64(9), "REASON", "wrong model"}
	if !reflect.DeepEqual(exec.calls[0], want) {
		t.Fatalf("sent %#v, want %#v", exec.calls[0], want)
	}
}

func TestReleaseCommandsUseTheirNativeForms(t *testing.T) {
	command, ok, err := buildFlowNativeCommand("FLOW.RELEASE", []any{
		"job-1", "lease", "FENCING", int64(7), "NOW", int64(5), "PARTITION", "p", "RUN_AT", int64(9), "REASON", "drain",
	})
	if err != nil || !ok {
		t.Fatalf("build: ok=%v err=%v", ok, err)
	}
	want := map[string]any{
		"id": "job-1", "lease_token": "lease", "fencing_token": int64(7), "now_ms": int64(5),
		"partition_key": "p", "run_at_ms": int64(9), "reason": "drain",
	}
	if command.opcode != 0x0261 || !reflect.DeepEqual(command.payload, want) {
		t.Fatalf("unexpected FLOW.RELEASE command: %#x %#v", command.opcode, command.payload)
	}
	command, ok, err = buildFlowNativeCommand("FLOW.RELEASE_MANY", []any{
		"MIXED", "REASON", "drain", "NOW", int64(5), "INDEPENDENT", "true", "ITEMS", "job-1", "p", "lease", int64(7),
	})
	if err != nil || !ok {
		t.Fatalf("build many: ok=%v err=%v", ok, err)
	}
	payload := command.payload.(map[string]any)
	items := []any{map[string]any{"id": "job-1", "partition_key": "p", "lease_token": "lease", "fencing_token": int64(7)}}
	if command.opcode != 0x0262 || payload["reason"] != "drain" || !reflect.DeepEqual(payload["items"], items) {
		t.Fatalf("unexpected FLOW.RELEASE_MANY command: %#x %#v", command.opcode, payload)
	}
}

func TestReleaseRoutesLikeTheOtherClaimMutations(t *testing.T) {
	for _, pair := range [][2][]any{
		{{"FLOW.RELEASE", "job-1", "lease", "FENCING", 7}, {"FLOW.RETRY", "job-1", "lease", "FENCING", 7}},
		{{"FLOW.RELEASE", "job-1", "lease", "PARTITION", "p"}, {"FLOW.RETRY", "job-1", "lease", "PARTITION", "p"}},
		{{"FLOW.RELEASE_MANY", "p", "ITEMS"}, {"FLOW.RETRY_MANY", "p", "ITEMS"}},
		{{"FLOW.RELEASE_MANY", "MIXED", "ITEMS"}, {"FLOW.RETRY_MANY", "MIXED", "ITEMS"}},
	} {
		got, gotOK := routingKeyForCommand(pair[0])
		want, wantOK := routingKeyForCommand(pair[1])
		if gotOK != wantOK || !reflect.DeepEqual(got, want) {
			t.Errorf("%v routes to %v (%v), want %v (%v)", pair[0], got, gotOK, want, wantOK)
		}
	}
}

func TestReleaseManyNamesTheRejectedItems(t *testing.T) {
	exec := &fakeExecutor{value: []any{"OK", []any{"error", "ERR stale flow lease"}, []byte("OK")}}
	client := NewClientWithExecutor(exec)
	items := []ClaimedItem{
		{ID: "a", PartitionKey: "p", LeaseToken: "la", FencingToken: 1},
		{ID: "b", PartitionKey: "p", LeaseToken: "lb", FencingToken: 2},
		{ID: "c", PartitionKey: "q", LeaseToken: "lc", FencingToken: 3},
	}
	released, err := client.ReleaseMany(context.Background(), ReleaseManyOptions{
		Items: items, Reason: "drain", NowMS: 5, Independent: Bool(true),
	})
	var rejected *ReleaseItemsError
	if released != 2 || !errors.As(err, &rejected) || len(rejected.Failures) != 1 {
		t.Fatalf("released %d, err %v", released, err)
	}
	if rejected.Failures[0].Item.ID != "b" || rejected.Failures[0].Message != "ERR stale flow lease" {
		t.Fatalf("unexpected failure %+v", rejected.Failures[0])
	}
	want := []any{"FLOW.RELEASE_MANY", "MIXED", "NOW", int64(5), "REASON", "drain", "INDEPENDENT", "true",
		"ITEMS", "a", "p", "la", int64(1), "b", "p", "lb", int64(2), "c", "q", "lc", int64(3)}
	if !reflect.DeepEqual(exec.calls[0], want) {
		t.Fatalf("sent %#v, want %#v", exec.calls[0], want)
	}
}

func TestReleaseManyAcceptsEveryAcknowledgement(t *testing.T) {
	items := []ClaimedItem{{ID: "a", LeaseToken: "l", FencingToken: 1}, {ID: "b", LeaseToken: "l", FencingToken: 1}}
	for _, value := range []any{"OK", nativeCompactOKCount(2), []any{"OK", "OK"}} {
		client := NewClientWithExecutor(&fakeExecutor{value: value})
		released, err := client.ReleaseMany(context.Background(), ReleaseManyOptions{PartitionKey: "p", Items: items})
		if released != 2 || err != nil {
			t.Errorf("%v: released %d, err %v", value, released, err)
		}
	}
	for _, value := range []any{nil, "NO", nativeCompactOKCount(1), []any{"OK"}, []any{"OK", 4}} {
		client := NewClientWithExecutor(&fakeExecutor{value: value})
		if released, err := client.ReleaseMany(context.Background(), ReleaseManyOptions{PartitionKey: "p", Items: items}); err == nil {
			t.Errorf("%v: accepted as %d released", value, released)
		}
	}
}

func TestReleaseRefusesWhatTheServerWould(t *testing.T) {
	exec := &fakeExecutor{value: "OK"}
	client := NewClientWithExecutor(exec)
	ctx := context.Background()
	long := strings.Repeat("é", 33)
	if err := client.Release(ctx, ReleaseOptions{ID: "a", LeaseToken: "l", Reason: long}); err == nil {
		t.Error("a reason over 64 bytes was sent")
	}
	if err := client.Release(ctx, ReleaseOptions{ID: "a"}); err == nil {
		t.Error("a release without a lease was sent")
	}
	if err := client.Release(ctx, ReleaseOptions{ID: "a", LeaseToken: "l", RunAtMS: -1}); err == nil {
		t.Error("a negative run_at was sent")
	}
	if _, err := client.ReleaseMany(ctx, ReleaseManyOptions{Items: []ClaimedItem{{ID: "a", LeaseToken: "l"}}, Reason: long}); err == nil {
		t.Error("a group with a reason over 64 bytes was sent")
	}
	for _, limit := range []int64{-1, 1_000_001} {
		if _, err := client.SetPolicy(ctx, "t", PolicyOptions{MaxReleases: Int64(limit)}); err == nil {
			t.Errorf("MaxReleases %d was sent", limit)
		}
	}
	if len(exec.calls) != 0 {
		t.Fatalf("sent %v", exec.calls)
	}
}

func TestPolicyCarriesMaxReleases(t *testing.T) {
	policy := map[string]any{"type": "t", "generation": int64(1), "max_releases": int64(0)}
	exec := &fakeExecutor{value: policy}
	client := NewClientWithExecutor(exec)
	snapshot, err := client.SetPolicy(context.Background(), "t", PolicyOptions{MaxReleases: Int64(0)})
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.MaxReleases == nil || *snapshot.MaxReleases != 0 {
		t.Fatalf("snapshot %+v", snapshot)
	}
	if want := []any{"FLOW.POLICY.SET", "t", "MAX_RELEASES", int64(0)}; !reflect.DeepEqual(exec.calls[0], want) {
		t.Fatalf("sent %#v, want %#v", exec.calls[0], want)
	}
	command, ok, err := buildFlowPolicySetNative([]any{"t", "MAX_RELEASES", int64(3)})
	if err != nil || !ok || command.payload.(map[string]any)["max_releases"] != int64(3) {
		t.Fatalf("native policy %#v ok=%v err=%v", command.payload, ok, err)
	}
	if _, _, err := buildFlowPolicySetNative([]any{"t", "STATE", "queued", "MAX_RELEASES", int64(3)}); err == nil {
		t.Fatal("MAX_RELEASES was accepted for one state")
	}
	delete(policy, "max_releases")
	if _, err := client.SetPolicy(context.Background(), "t", PolicyOptions{MaxReleases: Int64(3)}); err == nil {
		t.Fatal("a server that ignored MAX_RELEASES was not noticed")
	}
}

func TestFlowRecordCountsReleases(t *testing.T) {
	record, err := recordFromMap(map[string]any{"id": "a", "releases": int64(4)}, RawCodec{})
	if err != nil || record.Releases != 4 {
		t.Fatalf("record %+v, err %v", record, err)
	}
}
