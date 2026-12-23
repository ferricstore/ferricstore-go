package ferricstore

import (
	"bytes"
	"strings"
	"testing"
)

func TestNativeEncodeStringSliceMatchesAnySliceByteForByte(t *testing.T) {
	cases := []struct {
		name  string
		input []string
	}{
		{name: "nil", input: nil},
		{name: "empty", input: []string{}},
		{name: "single", input: []string{"warm"}},
		{name: "multi and unicode", input: []string{"alpha", "", "β-partition", "next"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			asAny := make([]any, len(tc.input))
			for i, s := range tc.input {
				asAny[i] = s
			}
			got, err := encodeNativeValue(tc.input)
			if err != nil {
				t.Fatalf("encode []string: %v", err)
			}
			want, err := encodeNativeValue(asAny)
			if err != nil {
				t.Fatalf("encode []any: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("[]string wire bytes = %x, want %x", got, want)
			}

			gotMap, err := encodeNativeValue(map[string]any{"prefer_partitions": tc.input, "worker": "w"})
			if err != nil {
				t.Fatalf("encode map with []string: %v", err)
			}
			wantMap, err := encodeNativeValue(map[string]any{"prefer_partitions": asAny, "worker": "w"})
			if err != nil {
				t.Fatalf("encode map with []any: %v", err)
			}
			if !bytes.Equal(gotMap, wantMap) {
				t.Fatalf("map with []string wire bytes = %x, want %x", gotMap, wantMap)
			}
		})
	}
}

func TestNativeEncodeStringSliceRespectsDepthAndItemBudget(t *testing.T) {
	wrap := func(leaf any, levels int) any {
		value := leaf
		for range levels {
			value = []any{value}
		}
		return value
	}

	// Empty []string at max depth succeeds, matching []any{}.
	gotEmpty, err := encodeNativeValue(wrap([]string{}, nativeMaxEncodeDepth))
	if err != nil {
		t.Fatalf("empty []string at depth %d failed: %v", nativeMaxEncodeDepth, err)
	}
	wantEmpty, err := encodeNativeValue(wrap([]any{}, nativeMaxEncodeDepth))
	if err != nil {
		t.Fatalf("empty []any at depth %d failed: %v", nativeMaxEncodeDepth, err)
	}
	if !bytes.Equal(gotEmpty, wantEmpty) {
		t.Fatalf("nested empty []string bytes = %x, want %x", gotEmpty, wantEmpty)
	}

	// Non-empty []string at max depth fails because elements are at depth+1, matching []any{"x"}.
	_, errStr := encodeNativeValue(wrap([]string{"x"}, nativeMaxEncodeDepth))
	_, errAny := encodeNativeValue(wrap([]any{"x"}, nativeMaxEncodeDepth))
	if errStr == nil || errAny == nil || !strings.Contains(errStr.Error(), "maximum nesting depth") {
		t.Fatalf("depth %d non-empty: []string err=%v, []any err=%v, want nesting depth error", nativeMaxEncodeDepth, errStr, errAny)
	}

	// Non-empty []string at max depth - 1 succeeds.
	if _, err := encodeNativeValue(wrap([]string{"x"}, nativeMaxEncodeDepth-1)); err != nil {
		t.Fatalf("non-empty []string at depth %d failed: %v", nativeMaxEncodeDepth-1, err)
	}

	// Item budget accounting matches []any identically.
	bufStr := &nativeEncodeBuffer{limit: nativeMaxFrameBytes}
	stateStr := &nativeEncodeState{remaining: 5}
	if err := writeNativeValue(bufStr, []any{[]string{"a", "b"}, "c"}, stateStr, 0); err != nil {
		t.Fatalf("writeNativeValue within budget failed: %v", err)
	}
	bufAny := &nativeEncodeBuffer{limit: nativeMaxFrameBytes}
	stateAny := &nativeEncodeState{remaining: 5}
	if err := writeNativeValue(bufAny, []any{[]any{"a", "b"}, "c"}, stateAny, 0); err != nil {
		t.Fatalf("writeNativeValue []any within budget failed: %v", err)
	}
	if stateStr.remaining != stateAny.remaining || stateStr.remaining != 0 {
		t.Fatalf("remaining budget: []string=%d, []any=%d, want 0", stateStr.remaining, stateAny.remaining)
	}
	if !bytes.Equal(bufStr.Bytes(), bufAny.Bytes()) {
		t.Fatalf("encoded bytes mismatch: %x vs %x", bufStr.Bytes(), bufAny.Bytes())
	}

	// Exceeding remaining item budget rejects []string before writing.
	bufOver := &nativeEncodeBuffer{limit: nativeMaxFrameBytes}
	stateOver := &nativeEncodeState{remaining: 2}
	if err := writeNativeValue(bufOver, []string{"a", "b"}, stateOver, 0); err == nil || !strings.Contains(err.Error(), "aggregate item limit") {
		t.Fatalf("over-budget []string err = %v, want aggregate item limit error", err)
	}
}

func TestNativeEncodeStringSliceSkipsIdentityAndReflect(t *testing.T) {
	values := []string{"p1", "p2", "p3", "p4"}
	if _, tracked := nativeEncodeIdentity(values); tracked {
		t.Fatal("nativeEncodeIdentity tracked []string; want false")
	}

	buf := &nativeEncodeBuffer{limit: nativeMaxFrameBytes}
	buf.Grow(128)
	state := &nativeEncodeState{remaining: nativeMaxContainerItems}
	if err := writeNativeValue(buf, values, state, 0); err != nil {
		t.Fatalf("writeNativeValue []string failed: %v", err)
	}
	if state.visiting != nil {
		t.Fatalf("state.visiting was allocated for []string: %#v", state.visiting)
	}

	var boxed any = values
	allocs := testing.AllocsPerRun(1_000, func() {
		buf.Reset()
		state.remaining = nativeMaxContainerItems
		if err := writeNativeValue(buf, boxed, state, 0); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("writeNativeValue([]string) allocated %v times per run, want 0", allocs)
	}
}
