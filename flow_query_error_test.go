package ferricstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestFlowQueryErrorFormatting(t *testing.T) {
	tests := []struct {
		name string
		err  *FlowQueryError
		want string
	}{
		{
			name: "nil receiver",
			err:  nil,
			want: "",
		},
		{
			name: "empty struct",
			err:  &FlowQueryError{},
			want: "",
		},
		{
			name: "code fallback when message empty",
			err:  &FlowQueryError{Code: "unsupported_query_shape"},
			want: "unsupported_query_shape",
		},
		{
			name: "message only",
			err:  &FlowQueryError{Message: "unsupported query shape"},
			want: "unsupported query shape",
		},
		{
			name: "message and code",
			err: &FlowQueryError{
				Code:    "unsupported_query_shape",
				Message: "unsupported query shape",
			},
			want: "unsupported query shape [unsupported_query_shape]",
		},
		{
			name: "message code and position",
			err: &FlowQueryError{
				Code:     "unsupported_field",
				Message:  "unsupported query field",
				Position: &FlowQueryErrorPosition{Line: 2, Column: 7, Byte: 24},
			},
			want: "unsupported query field [unsupported_field] (line 2, column 7, byte 24)",
		},
		{
			name: "message code and detail",
			err: &FlowQueryError{
				Code:    "unsupported_query_shape",
				Message: "unsupported query shape",
				Detail:  "Collection queries require partition_key = @p.",
			},
			want: "unsupported query shape [unsupported_query_shape]: Collection queries require partition_key = @p.",
		},
		{
			name: "message code and hint without detail",
			err: &FlowQueryError{
				Code:    "unsupported_query_shape",
				Message: "unsupported query shape",
				Hint:    "Add partition_key = @partition.",
			},
			want: "unsupported query shape [unsupported_query_shape]: Hint: Add partition_key = @partition.",
		},
		{
			name: "message code position and hint without detail",
			err: &FlowQueryError{
				Code:     "unsupported_field",
				Message:  "unsupported query field",
				Position: &FlowQueryErrorPosition{Line: 1, Column: 19, Byte: 18},
				Hint:     "Use attribute['customer'].",
			},
			want: "unsupported query field [unsupported_field] (line 1, column 19, byte 18): Hint: Use attribute['customer'].",
		},
		{
			name: "full diagnostic with sentence detail",
			err: &FlowQueryError{
				Code:     "unsupported_field",
				Message:  "unsupported query field",
				Position: &FlowQueryErrorPosition{Line: 1, Column: 19, Byte: 18},
				Detail:   "Use a supported field.",
				Hint:     "Valid fields are listed in context.supported_fields.",
			},
			want: "unsupported query field [unsupported_field] (line 1, column 19, byte 18): Use a supported field. Hint: Valid fields are listed in context.supported_fields.",
		},
		{
			name: "full diagnostic with phrase detail",
			err: &FlowQueryError{
				Code:     "unsupported_field",
				Message:  "unsupported query field",
				Position: &FlowQueryErrorPosition{Line: 1, Column: 19, Byte: 18},
				Detail:   "unknown field attr.customer",
				Hint:     "Use attribute.customer or attribute['customer'].",
			},
			want: "unsupported query field [unsupported_field] (line 1, column 19, byte 18): unknown field attr.customer; Hint: Use attribute.customer or attribute['customer'].",
		},
		{
			name: "code fallback with position detail and hint",
			err: &FlowQueryError{
				Code:     "unsupported_field",
				Position: &FlowQueryErrorPosition{Line: 1, Column: 19, Byte: 18},
				Detail:   "Use a supported field.",
				Hint:     "Valid fields are listed in context.supported_fields.",
			},
			want: "unsupported_field (line 1, column 19, byte 18): Use a supported field. Hint: Valid fields are listed in context.supported_fields.",
		},
		{
			name: "position only",
			err:  &FlowQueryError{Position: &FlowQueryErrorPosition{Line: 3, Column: 1, Byte: 40}},
			want: "(line 3, column 1, byte 40)",
		},
		{
			name: "detail only",
			err:  &FlowQueryError{Detail: "detail only"},
			want: "detail only",
		},
		{
			name: "hint only",
			err:  &FlowQueryError{Hint: "try again"},
			want: "Hint: try again",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.err.Error(); got != test.want {
				t.Fatalf("Error() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestFlowQueryErrorFormattingFromWireDiagnostics(t *testing.T) {
	want := "unsupported query field [unsupported_field] (line 1, column 19, byte 18): Use a supported field. Hint: See context.supported_fields."

	t.Run("native diagnostic", func(t *testing.T) {
		nativeErr := NativeError{
			Status: 4,
			Kind:   "bad_request",
			Value:  flowQueryDiagnosticForTest(),
		}
		client := NewClientWithExecutor(&fakeExecutor{err: nativeErr})

		_, err := client.FlowQuery(context.Background(), "FROM runs WHERE nope = 1 RETURN RECORD", nil)
		var queryErr *FlowQueryError
		if !errors.As(err, &queryErr) {
			t.Fatalf("error = %T %v, want *FlowQueryError", err, err)
		}
		if got := err.Error(); got != want {
			t.Fatalf("Error() = %q, want %q", got, want)
		}
	})

	t.Run("http diagnostic", func(t *testing.T) {
		details := flowQueryDiagnosticForTest()
		details["retry_after_ms"] = json.Number("0")
		details["position"] = map[string]any{
			"byte": json.Number("18"), "line": json.Number("1"), "column": json.Number("19"),
		}
		cause := &HTTPError{
			StatusCode: 200,
			Code:       "unsupported_field",
			Message:    "ERR FQL1 field is not supported",
			Details:    details,
		}

		err := wrapFlowQueryError(cause)
		var queryErr *FlowQueryError
		if !errors.As(err, &queryErr) {
			t.Fatalf("error = %T %v, want *FlowQueryError", err, err)
		}
		if got := err.Error(); got != want {
			t.Fatalf("Error() = %q, want %q", got, want)
		}
		if !errors.Is(err, cause) {
			t.Fatal("wrapped error does not unwrap to HTTP cause")
		}
	})
}
