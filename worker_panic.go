package ferricstore

import (
	"context"
	"fmt"
)

// HandlerPanicError is a panic of a handler, which the worker caught. The
// [ErrorPolicy] treats it as any other error, so the Flow is tried again and
// the worker goes on.
type HandlerPanicError struct {
	// Handler is the kind of handler: "queue" or "workflow".
	Handler string
	// Value is what was passed to panic.
	Value any
}

// Error describes the panic, as in "ferricstore queue handler panic: runtime
// error: index out of range".
func (e *HandlerPanicError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("ferricstore %s handler panic: %v", e.Handler, e.Value)
}

// Unwrap returns Value when it is an error, so that [errors.Is] finds it;
// otherwise nil.
func (e *HandlerPanicError) Unwrap() error {
	if e == nil {
		return nil
	}
	err, _ := e.Value.(error)
	return err
}

func invokeQueueHandler(handler QueueHandler, ctx context.Context, job FlowRecord) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &HandlerPanicError{Handler: "queue", Value: value}
		}
	}()
	return handler(ctx, job)
}

func invokeWorkflowHandler(
	handler WorkflowHandler,
	ctx context.Context,
	workflowContext WorkflowContext,
) (outcome Outcome, err error) {
	defer func() {
		if value := recover(); value != nil {
			outcome = nil
			err = &HandlerPanicError{Handler: "workflow", Value: value}
		}
	}()
	return handler(ctx, workflowContext)
}
