package ferricstore

import (
	"errors"
	"fmt"
	"strings"
)

// Sentinel errors classifying S3 Flow archive refusals and capability mismatches.
var (
	// ErrFlowArchiveUnsupported is returned when an archive command or policy
	// archive setting is sent to a server that does not advertise flow_archive
	// (requires ferricstore2 0.2.18 or newer).
	ErrFlowArchiveUnsupported = errors.New("ferricstore server does not support flow archive; requires ferricstore2 0.2.18 or newer")
	// ErrArchiveAlreadyExists indicates that [Client.ArchiveRestore] could not
	// restore the Flow because the live node already holds a Flow with this id.
	ErrArchiveAlreadyExists = errors.New("ferricstore: archived flow already exists on node")
	// ErrArchiveNotFound indicates that [Client.ArchiveRestore] found no pack
	// containing the requested Flow in the given time window.
	ErrArchiveNotFound = errors.New("ferricstore: archived flow not found")
	// ErrArchiveLaterRunUncertain indicates that [Client.ArchiveRestore] was
	// called without ToMS while a newer run of the id may reside in an
	// unreadable or deleted pack; specify ToMS to select the run explicitly.
	ErrArchiveLaterRunUncertain = errors.New("ferricstore: later archived flow run is unreadable or deleted; specify ToMS")
	// ErrArchiveBusy indicates a transient, retryable busy refusal from the
	// archive subsystem (for example concurrency limits, another erase running,
	// or node memory/disk pressure).
	ErrArchiveBusy = errors.New("ferricstore: archive operation is busy; retry later")
)

// ArchiveError classifies a server refusal from an archive operation while
// preserving the underlying [NativeError] or [HTTPError] via Unwrap.
type ArchiveError struct {
	// Reason is one of [ErrArchiveAlreadyExists], [ErrArchiveNotFound],
	// [ErrArchiveLaterRunUncertain], or [ErrArchiveBusy].
	Reason error
	// Message is the server's original refusal text.
	Message string
	// Retryable reports whether retrying the operation later may succeed.
	Retryable bool
	// Err is the underlying transport or protocol error.
	Err error
}

// Error returns the server refusal message or the classified reason text.
func (e *ArchiveError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Reason != nil {
		return e.Reason.Error()
	}
	return "ferricstore archive error"
}

// Unwrap returns the underlying error so [errors.As] still matches
// [NativeError] or [HTTPError].
func (e *ArchiveError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is makes [errors.Is] match Reason (such as [ErrArchiveAlreadyExists],
// [ErrArchiveNotFound], [ErrArchiveLaterRunUncertain], or [ErrArchiveBusy]).
//
//	_, err := client.ArchiveRestore(ctx, "invoice-7", ferricstore.ArchiveRestoreOptions{
//		PartitionKey: "acme",
//	})
//	if errors.Is(err, ferricstore.ErrArchiveNotFound) {
//		slog.Warn("no archived run found")
//	}
func (e *ArchiveError) Is(target error) bool {
	return e != nil && target != nil && e.Reason == target
}

func classifyArchiveError(err error, forRestore bool) error {
	if err == nil || errors.Is(err, ErrFlowArchiveUnsupported) {
		return err
	}
	message := archiveErrorMessage(err)
	lower := strings.ToLower(strings.TrimSpace(message))
	if strings.Contains(lower, "unknown command") ||
		strings.Contains(lower, "unsupported opcode") ||
		strings.Contains(lower, "unknown opcode") {
		return fmt.Errorf("%w: %w", ErrFlowArchiveUnsupported, err)
	}
	if isArchiveBusyError(err, lower) {
		return &ArchiveError{
			Reason:    ErrArchiveBusy,
			Message:   message,
			Retryable: true,
			Err:       err,
		}
	}
	if forRestore {
		switch {
		case strings.Contains(lower, "flow already exists"):
			return &ArchiveError{Reason: ErrArchiveAlreadyExists, Message: message, Err: err}
		case strings.Contains(lower, "flow not found"):
			return &ArchiveError{Reason: ErrArchiveNotFound, Message: message, Err: err}
		case strings.Contains(lower, "a later flow of the id") &&
			(strings.Contains(lower, "cannot be read") || strings.Contains(lower, "is deleted")):
			return &ArchiveError{Reason: ErrArchiveLaterRunUncertain, Message: message, Err: err}
		}
	}
	return err
}

func wrapFlowArchivePolicyError(err error) error {
	if err == nil || errors.Is(err, ErrFlowArchiveUnsupported) {
		return err
	}
	lower := strings.ToLower(archiveErrorMessage(err))
	if strings.Contains(lower, "has no option archive") ||
		strings.Contains(lower, "unknown option") ||
		strings.Contains(lower, "unknown field") ||
		strings.Contains(lower, "syntax error") {
		return fmt.Errorf("%w: %w", ErrFlowArchiveUnsupported, err)
	}
	return err
}

func archiveErrorMessage(err error) string {
	if nativeErr, ok := nativeErrorValue(err); ok {
		if msg := strings.TrimSpace(nativeErrorMessage(nativeErr.Value)); msg != "" {
			return msg
		}
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr != nil && httpErr.Message != "" {
		return httpErr.Message
	}
	return err.Error()
}

func isArchiveBusyError(err error, lowerMessage string) bool {
	if nativeErr, ok := nativeErrorValue(err); ok {
		if nativeErrorHasKind(nativeErr, nativeStatusBusy, "busy") {
			return true
		}
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) && httpErr != nil {
		if strings.EqualFold(httpErr.Code, "busy") {
			return true
		}
		if httpErr.Retryable && strings.Contains(lowerMessage, "busy") {
			return true
		}
	}
	return strings.HasPrefix(lowerMessage, "busy") || strings.Contains(lowerMessage, ": busy")
}

func decodeArchiveStatus(value any) (ArchiveStatus, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return ArchiveStatus{}, fmt.Errorf("decode FLOW.ARCHIVE.STATUS response: %w", err)
	}
	configured, err := requiredResponseBoolField(mapping, "configured", "archive status")
	if err != nil {
		return ArchiveStatus{}, err
	}
	lastError, err := optionalResponseStringValue(mapping["last_error"], "archive status last_error")
	if err != nil {
		return ArchiveStatus{}, err
	}
	lastErrorAtMS, err := optionalResponseInt64PtrField(mapping, "last_error_at_ms", "archive status")
	if err != nil {
		return ArchiveStatus{}, err
	}
	classes, err := decodeArchiveClassStatuses(mapping["classes"])
	if err != nil {
		return ArchiveStatus{}, err
	}
	var objects []string
	if rawObjects, present := mapping["objects"]; present && rawObjects != nil {
		objects, err = decodeRequiredStringList(mapping, "objects", "archive status")
		if err != nil {
			return ArchiveStatus{}, err
		}
	}
	return ArchiveStatus{
		Configured:    configured,
		Classes:       classes,
		LastError:     lastError,
		LastErrorAtMS: lastErrorAtMS,
		Objects:       objects,
	}, nil
}

func decodeArchiveClassStatuses(raw any) ([]ArchiveClassStatus, error) {
	if raw == nil {
		return []ArchiveClassStatus{}, nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("decode archive status classes: expected array, got %T", raw)
	}
	out := make([]ArchiveClassStatus, 0, len(items))
	for index, item := range items {
		m, err := nativeMap(item)
		if err != nil {
			return nil, fmt.Errorf("decode archive status class %d: %w", index, err)
		}
		className, err := requiredResponseStringField(m, "class", "archive class status")
		if err != nil {
			return nil, err
		}
		packs, err := requiredResponseInt64Field(m, "packs", "archive class status")
		if err != nil {
			return nil, err
		}
		flows, err := requiredResponseInt64Field(m, "flows", "archive class status")
		if err != nil {
			return nil, err
		}
		bytesCount, err := requiredResponseInt64Field(m, "bytes", "archive class status")
		if err != nil {
			return nil, err
		}
		rawBytes, err := requiredResponseInt64Field(m, "raw_bytes", "archive class status")
		if err != nil {
			return nil, err
		}
		finishedFromMS, err := optionalResponseInt64PtrField(m, "finished_from_ms", "archive class status")
		if err != nil {
			return nil, err
		}
		finishedToMS, err := optionalResponseInt64PtrField(m, "finished_to_ms", "archive class status")
		if err != nil {
			return nil, err
		}
		begun, err := requiredResponseInt64Field(m, "begun", "archive class status")
		if err != nil {
			return nil, err
		}
		waiting, err := requiredResponseInt64Field(m, "waiting", "archive class status")
		if err != nil {
			return nil, err
		}
		waitingBytes, err := requiredResponseInt64Field(m, "waiting_bytes", "archive class status")
		if err != nil {
			return nil, err
		}
		waitingSinceMS, err := optionalResponseInt64PtrField(m, "waiting_since_ms", "archive class status")
		if err != nil {
			return nil, err
		}
		unreadable, err := requiredResponseInt64Field(m, "unreadable", "archive class status")
		if err != nil {
			return nil, err
		}
		out = append(out, ArchiveClassStatus{
			Class:          className,
			Packs:          packs,
			Flows:          flows,
			Bytes:          bytesCount,
			RawBytes:       rawBytes,
			FinishedFromMS: finishedFromMS,
			FinishedToMS:   finishedToMS,
			Begun:          begun,
			Waiting:        waiting,
			WaitingBytes:   waitingBytes,
			WaitingSinceMS: waitingSinceMS,
			Unreadable:     unreadable,
		})
	}
	return out, nil
}

func decodeArchivedFlow(value any, codec Codec) (*ArchivedFlow, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return nil, fmt.Errorf("decode archived flow: %w", err)
	}
	record, err := recordFromMap(mapping, codec)
	if err != nil {
		return nil, err
	}
	location, err := decodeArchiveLocation(mapping["archive"])
	if err != nil {
		return nil, err
	}
	var history []any
	if rawHistory, present := mapping["history"]; present && rawHistory != nil {
		items, ok := rawHistory.([]any)
		if !ok {
			return nil, fmt.Errorf("decode archived flow history: expected array, got %T", rawHistory)
		}
		history = items
	}
	return &ArchivedFlow{
		FlowRecord: record,
		Archive:    location,
		History:    history,
	}, nil
}

func decodeArchiveLocation(raw any) (ArchiveLocation, error) {
	if raw == nil {
		return ArchiveLocation{}, errors.New("decode archived flow archive: missing archive location")
	}
	m, err := nativeMap(raw)
	if err != nil {
		return ArchiveLocation{}, fmt.Errorf("decode archived flow archive: %w", err)
	}
	className, err := requiredResponseStringField(m, "class", "archive location")
	if err != nil {
		return ArchiveLocation{}, err
	}
	pack, err := requiredResponseStringField(m, "pack", "archive location")
	if err != nil {
		return ArchiveLocation{}, err
	}
	unreadable, err := decodeArchiveUnreadablePacks(m["unreadable"])
	if err != nil {
		return ArchiveLocation{}, err
	}
	return ArchiveLocation{
		Class:      className,
		Pack:       pack,
		Unreadable: unreadable,
	}, nil
}

func decodeArchiveUnreadablePacks(raw any) ([]ArchiveUnreadablePack, error) {
	if raw == nil {
		return []ArchiveUnreadablePack{}, nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("decode archive unreadable packs: expected array, got %T", raw)
	}
	out := make([]ArchiveUnreadablePack, 0, len(items))
	for index, item := range items {
		m, err := nativeMap(item)
		if err != nil {
			return nil, fmt.Errorf("decode archive unreadable pack %d: %w", index, err)
		}
		pack, err := requiredResponseStringField(m, "pack", "archive unreadable pack")
		if err != nil {
			return nil, err
		}
		why, err := optionalResponseStringValue(m["why"], "archive unreadable pack why")
		if err != nil {
			return nil, err
		}
		out = append(out, ArchiveUnreadablePack{Pack: pack, Why: why})
	}
	return out, nil
}

func decodeArchiveListPage(value any) (ArchiveListPage, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return ArchiveListPage{}, fmt.Errorf("decode FLOW.ARCHIVE.LIST response: %w", err)
	}
	cursor, err := optionalResponseStringValue(mapping["cursor"], "archive list cursor")
	if err != nil {
		return ArchiveListPage{}, err
	}
	unreadable, err := decodeArchiveUnreadablePacks(mapping["unreadable"])
	if err != nil {
		return ArchiveListPage{}, err
	}
	rawFlows, exists := mapping["flows"]
	if !exists || rawFlows == nil {
		return ArchiveListPage{}, errors.New("decode archive list flows: missing array field")
	}
	items, ok := rawFlows.([]any)
	if !ok {
		return ArchiveListPage{}, fmt.Errorf("decode archive list flows: expected array, got %T", rawFlows)
	}
	flows := make([]ArchivedFlowSummary, 0, len(items))
	for index, item := range items {
		m, err := nativeMap(item)
		if err != nil {
			return ArchiveListPage{}, fmt.Errorf("decode archive list flow %d: %w", index, err)
		}
		id, err := requiredResponseStringField(m, "id", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		partitionKey, err := optionalResponseStringValue(m["partition_key"], "archived flow summary partition_key")
		if err != nil {
			return ArchiveListPage{}, err
		}
		flowType, err := requiredResponseStringField(m, "type", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		state, err := requiredResponseStringField(m, "state", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		createdAtMS, err := requiredResponseInt64Field(m, "created_at_ms", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		finishedAtMS, err := requiredResponseInt64Field(m, "finished_at_ms", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		version, err := requiredResponseInt64Field(m, "version", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		className, err := requiredResponseStringField(m, "class", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		pack, err := requiredResponseStringField(m, "pack", "archived flow summary")
		if err != nil {
			return ArchiveListPage{}, err
		}
		flows = append(flows, ArchivedFlowSummary{
			ID:           id,
			PartitionKey: partitionKey,
			Type:         flowType,
			State:        state,
			CreatedAtMS:  createdAtMS,
			FinishedAtMS: finishedAtMS,
			Version:      version,
			Class:        className,
			Pack:         pack,
		})
	}
	return ArchiveListPage{
		Flows:      flows,
		Cursor:     cursor,
		Unreadable: unreadable,
	}, nil
}

func decodeArchiveEraseResult(value any) (ArchiveEraseResult, error) {
	mapping, err := nativeMap(value)
	if err != nil {
		return ArchiveEraseResult{}, fmt.Errorf("decode FLOW.ARCHIVE.ERASE response: %w", err)
	}
	flows, err := requiredResponseInt64Field(mapping, "flows", "archive erase")
	if err != nil {
		return ArchiveEraseResult{}, err
	}
	packs, err := requiredResponseInt64Field(mapping, "packs", "archive erase")
	if err != nil {
		return ArchiveEraseResult{}, err
	}
	nodeText, err := optionalResponseStringValue(mapping["node"], "archive erase node")
	if err != nil {
		return ArchiveEraseResult{}, err
	}
	var node ArchiveEraseNodeState
	switch nodeText {
	case "":
		node = ArchiveEraseNodeNone
	case string(ArchiveEraseNodeFinished):
		node = ArchiveEraseNodeFinished
	case string(ArchiveEraseNodeRunning):
		node = ArchiveEraseNodeRunning
	default:
		return ArchiveEraseResult{}, fmt.Errorf("decode archive erase node: unsupported state %q", nodeText)
	}
	return ArchiveEraseResult{
		Flows: flows,
		Packs: packs,
		Node:  node,
	}, nil
}
