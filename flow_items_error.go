package ferricstore

import (
	"errors"
	"fmt"
	"strings"
)

// flowItemsErrorShown is how many refused Flows the text of an error names.
const flowItemsErrorShown = 5

// FlowItemsError names the Flows of a batch that the server refused.
// [Client.CreateMany], [Client.TransitionMany], [Client.RetryMany],
// [Client.FailMany] and [Client.CancelMany] return it. The Flows that it does
// not name were taken; doing the whole batch again would do them twice.
//
//	_, err := client.RetryMany(ctx, ferricstore.RetryManyOptions{
//		Items: jobs, Error: "the service is down", Independent: ferricstore.Bool(true),
//	})
//	var refused *ferricstore.FlowItemsError
//	if errors.As(err, &refused) {
//		for _, failure := range refused.Failures {
//			slog.Warn("not put back", "flow", failure.ID, "reason", failure.Message)
//		}
//	}
//
// Without Independent, one refused Flow has all those of its partition refused
// too, and each of them is named. [Client.CompleteMany] returns a
// [CompleteItemsError] instead, and [Client.ReleaseMany] a [ReleaseItemsError].
type FlowItemsError struct {
	// Command is the command that was sent, such as "FLOW.RETRY_MANY".
	Command string
	// Sent is how many Flows the batch had.
	Sent int
	// Failures are the refused Flows, in the order they were sent.
	Failures []FlowItemFailure
}

// FlowItemFailure is one Flow of a batch that the server refused.
type FlowItemFailure struct {
	// Index is the place of the Flow in the Items that were sent, from 0.
	Index int
	// ID is the id of the Flow.
	ID string
	// PartitionKey is its partition as it was sent with the item, or empty.
	PartitionKey string
	// Message is the answer of the server, such as "ERR stale flow lease".
	Message string
}

// Error names the command and the first refused Flows, with the reason of each.
func (e *FlowItemsError) Error() string {
	if e == nil || len(e.Failures) == 0 {
		return "ferricstore refused Flows of a batch"
	}
	reasons := make([]string, 0, flowItemsErrorShown+1)
	for index, failure := range e.Failures {
		if index == flowItemsErrorShown {
			reasons = append(reasons, fmt.Sprintf("and %d more", len(e.Failures)-index))
			break
		}
		reasons = append(reasons, failure.ID+": "+failure.Message)
	}
	return fmt.Sprintf(
		"ferricstore refused %d of the %d Flows of %s (%s)",
		len(e.Failures), e.Sent, e.Command, strings.Join(reasons, "; "),
	)
}

// flowBatchRefusals are the answers of the server for the Flows it refused, by
// their place in the batch.
type flowBatchRefusals map[int]string

func (r flowBatchRefusals) Error() string {
	return fmt.Sprintf("ferricstore refused %d Flows of a batch", len(r))
}

// batchRefusals finds the refusals in the list a batch command answers with.
func batchRefusals(items []any) flowBatchRefusals {
	var refusals flowBatchRefusals
	for index, item := range items {
		if message, refused := batchItemRefusal(item); refused {
			if refusals == nil {
				refusals = flowBatchRefusals{}
			}
			refusals[index] = message
		}
	}
	return refusals
}

// batchItemRefusal reads ["error", message], the server's answer for one Flow
// that it refused.
func batchItemRefusal(item any) (string, bool) {
	answer, ok := item.([]any)
	if !ok || len(answer) != 2 || !strings.EqualFold(asString(answer[0]), "error") {
		return "", false
	}
	return nativeErrorMessage(answer[1]), true
}

// namedFlowRefusals gives the refused Flows of a batch their names. Any other
// error comes back as it is.
func namedFlowRefusals(command string, sent int, err error, name func(index int) (id, partitionKey string)) error {
	var refusals flowBatchRefusals
	if !errors.As(err, &refusals) {
		return err
	}
	named := &FlowItemsError{Command: command, Sent: sent, Failures: make([]FlowItemFailure, 0, len(refusals))}
	for index := range sent {
		if message, refused := refusals[index]; refused {
			id, partitionKey := name(index)
			named.Failures = append(named.Failures, FlowItemFailure{
				Index: index, ID: id, PartitionKey: partitionKey, Message: message,
			})
		}
	}
	return named
}

func createdItemRefusals(items []CreateItem, err error) error {
	return namedFlowRefusals("FLOW.CREATE_MANY", len(items), err, func(index int) (string, string) {
		return items[index].ID, items[index].PartitionKey
	})
}

func claimedItemRefusals(command string, items []ClaimedItem, err error) error {
	return namedFlowRefusals(command, len(items), err, func(index int) (string, string) {
		return items[index].ID, items[index].PartitionKey
	})
}

func fencedItemRefusals(command string, items []FencedItem, err error) error {
	return namedFlowRefusals(command, len(items), err, func(index int) (string, string) {
		return items[index].ID, items[index].PartitionKey
	})
}

func completedItemRefusals(items []ClaimedItem, err error) error {
	var refusals flowBatchRefusals
	if !errors.As(err, &refusals) {
		return err
	}
	return completeItemsError(refusals, items)
}

func completeItemsError(refusals map[int]string, items []ClaimedItem) *CompleteItemsError {
	failures := make([]CompleteItemFailure, 0, len(refusals))
	for index, item := range items {
		if message, refused := refusals[index]; refused {
			failures = append(failures, CompleteItemFailure{Item: item, Message: message})
		}
	}
	return &CompleteItemsError{Failures: failures}
}
