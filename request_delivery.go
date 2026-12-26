package ferricstore

import "errors"

// RequestDelivery says whether a command that failed reached the server. It
// matters for writes: after a timeout the write may have happened, and doing it
// again would do the work twice.
//
//	_, err := client.KV().Incr(ctx, "invoice-number")
//	var failure ferricstore.RequestDeliveryFailure
//	if errors.As(err, &failure) && failure.RequestDelivery() != ferricstore.RequestDeliveryUnknown {
//		_, err = client.KV().Incr(ctx, "invoice-number") // safe: the first one did not run
//	}
//
// With RequestDeliveryUnknown, read the state first and then decide.
type RequestDelivery uint8

const (
	// RequestDeliveryUnknown means the command may have run. It is the zero
	// value.
	RequestDeliveryUnknown RequestDelivery = iota
	// RequestDeliveryNotSent means the command never left this process, for
	// example because a queue was full.
	RequestDeliveryNotSent
	// RequestDeliveryRejected means the server got the command and refused it
	// without a change.
	RequestDeliveryRejected
)

// RequestDeliveryFailure is an error that knows whether its command reached the
// server; [NativeError] and [HTTPError] are two. Implement it in your own
// [Executor] when you can prove that a request was not sent or was refused.
type RequestDeliveryFailure interface {
	error
	// RequestDelivery returns what is known about the failed command.
	RequestDelivery() RequestDelivery
}

// commandNotSentError marks a local command failure that happened before any
// request bytes were written. Mutation callers can safely distinguish it from
// a transport failure whose application outcome is unknown.
type commandNotSentError struct{ cause error }

func (e *commandNotSentError) Error() string { return e.cause.Error() }
func (e *commandNotSentError) Unwrap() error { return e.cause }
func (e *commandNotSentError) RequestDelivery() RequestDelivery {
	return RequestDeliveryNotSent
}

func markCommandNotSent(err error) error {
	if err == nil {
		return nil
	}
	var marked *commandNotSentError
	if errors.As(err, &marked) {
		return err
	}
	return &commandNotSentError{cause: err}
}

// localEncodeError marks a local codec, wire-encoding, or payload-size failure
// that occurred before a command reached the server.
type localEncodeError struct{ cause error }

func (e *localEncodeError) Error() string { return e.cause.Error() }
func (e *localEncodeError) Unwrap() error { return e.cause }
func (e *localEncodeError) RequestDelivery() RequestDelivery {
	return RequestDeliveryNotSent
}

func markLocalEncodeError(err error) error {
	if err == nil {
		return nil
	}
	var marked *localEncodeError
	if errors.As(err, &marked) {
		return err
	}
	return &localEncodeError{cause: err}
}

// localOutcomeError marks a local client-side validation failure of what a
// workflow handler returned (for example, priority on a FIFO state, an invalid
// target state, or invalid outcome options). Retrying the same Flow would fail
// the same way, so the worker fails that single Flow and continues running.
type localOutcomeError struct{ cause error }

func (e *localOutcomeError) Error() string { return e.cause.Error() }
func (e *localOutcomeError) Unwrap() error { return e.cause }
func (e *localOutcomeError) RequestDelivery() RequestDelivery {
	return RequestDeliveryNotSent
}

func markLocalOutcomeError(err error) error {
	if err == nil {
		return nil
	}
	var marked *localOutcomeError
	if errors.As(err, &marked) {
		return err
	}
	return &localOutcomeError{cause: err}
}
