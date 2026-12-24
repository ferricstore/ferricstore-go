package ferricstore

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	flowQueryMaxProjectionFields = 32
	flowQueryMaxDynamicNameBytes = 64
)

// FlowProjectionShape says whether a query returns one record or a page of
// them.
type FlowProjectionShape string

// What [ProjectFlowQuery] can return.
const (
	// FlowProjectionRecord returns one Flow, for a query with run_id.
	FlowProjectionRecord FlowProjectionShape = "record"
	// FlowProjectionRecords returns a page, for a query with ORDER BY and
	// LIMIT.
	FlowProjectionRecords FlowProjectionShape = "records"
)

// FlowProjectionField is a field a query can return: one of the FlowRun or
// FlowEvent constants, or one made with [FlowAttributeProjection],
// [FlowStateMetaProjection] or [FlowEventFieldProjection].
type FlowProjectionField interface {
	flowProjection() (source string, selector string)
}

// FlowRunProjectionField is a field of a Flow that a query with FROM runs can
// return.
type FlowRunProjectionField string

// Fields that a query with FROM runs can return.
const (
	// FlowRunID is the id of the Flow. It comes back under the name "id".
	FlowRunID FlowRunProjectionField = "run_id"
	// FlowRunType is the type of the Flow, such as "order".
	FlowRunType FlowRunProjectionField = "type"
	// FlowRunState is the state of the Flow; "running" while a worker holds it.
	FlowRunState FlowRunProjectionField = "state"
	// FlowRunVersion goes up with each change of the Flow.
	FlowRunVersion FlowRunProjectionField = "version"
	// FlowRunPriority is the priority, 0 to 2.
	FlowRunPriority FlowRunProjectionField = "priority"
	// FlowRunPartitionKey is the partition of the Flow.
	FlowRunPartitionKey FlowRunProjectionField = "partition_key"
	// FlowRunCreatedAtMS is when the Flow was created, in milliseconds since
	// 1970.
	FlowRunCreatedAtMS FlowRunProjectionField = "created_at_ms"
	// FlowRunUpdatedAtMS is when it last changed.
	FlowRunUpdatedAtMS FlowRunProjectionField = "updated_at_ms"
	// FlowRunNextRunAtMS is when it may be claimed.
	FlowRunNextRunAtMS FlowRunProjectionField = "next_run_at_ms"
	// FlowRunLeaseDeadlineMS is when the lease of the worker runs out, or 0.
	FlowRunLeaseDeadlineMS FlowRunProjectionField = "lease_deadline_ms"
	// FlowRunAttempts is how many times it was tried again.
	FlowRunAttempts FlowRunProjectionField = "attempts"
	// FlowRunStateValue is the state a held Flow was claimed from, such as
	// "paid". It comes back under the name "run_state".
	FlowRunStateValue FlowRunProjectionField = "run_state"
	// FlowRunMaxActiveMS is how old the Flow may get before it fails, in
	// milliseconds.
	FlowRunMaxActiveMS FlowRunProjectionField = "max_active_ms"
	// FlowRunParentID is the Flow that started this one as a child.
	FlowRunParentID FlowRunProjectionField = "parent_flow_id"
	// FlowRunRootID is the first Flow of the family.
	FlowRunRootID FlowRunProjectionField = "root_flow_id"
	// FlowRunCorrelationID is the id the Flow shares with your logs or another
	// system.
	FlowRunCorrelationID FlowRunProjectionField = "correlation_id"
	// FlowRunAttributes are all attributes. For one of them use
	// [FlowAttributeProjection].
	FlowRunAttributes FlowRunProjectionField = "attributes"
	// FlowRunStateMeta is all metadata of the states. For one entry use
	// [FlowStateMetaProjection].
	FlowRunStateMeta FlowRunProjectionField = "state_meta"
)

func (field FlowRunProjectionField) flowProjection() (string, string) {
	return "runs", string(field)
}

// FlowEventProjectionField is a field of an event that a query with FROM events
// can return.
type FlowEventProjectionField string

// Fields that a query with FROM events can return.
const (
	// FlowEventID is the id of the event, "<milliseconds>-<version>".
	FlowEventID FlowEventProjectionField = "event_id"
	// FlowEventFields are all fields of the event. For one of them use
	// [FlowEventFieldProjection].
	FlowEventFields FlowEventProjectionField = "fields"
)

func (field FlowEventProjectionField) flowProjection() (string, string) {
	return "events", string(field)
}

type flowDynamicProjectionField struct {
	source   string
	selector string
}

func (field flowDynamicProjectionField) flowProjection() (string, string) {
	return field.source, field.selector
}

// FlowAttributeProjection returns the field for one attribute, by its name of 1
// to 64 bytes. Any name works, also with dots or quotes in it.
//
//	customer, err := ferricstore.FlowAttributeProjection("customer.id")
//	if err != nil {
//		return err
//	}
//	query, err := ferricstore.ProjectFlowQuery(
//		"FROM runs WHERE partition_key = @tenant ORDER BY updated_at_ms DESC LIMIT 10",
//		ferricstore.FlowProjectionRecords, ferricstore.FlowRunID, customer)
func FlowAttributeProjection(name string) (FlowProjectionField, error) {
	quoted, err := quoteFlowProjectionName(name, false)
	if err != nil {
		return nil, err
	}
	return flowDynamicProjectionField{source: "runs", selector: "attribute[" + quoted + "]"}, nil
}

// FlowStateMetaProjection returns the field for one entry of the metadata of a
// state, such as why an order failed.
//
//	reason, err := ferricstore.FlowStateMetaProjection("failed", "reason")
//	if err != nil {
//		return err
//	}
//	query, err := ferricstore.ProjectFlowQuery(
//		"FROM runs WHERE partition_key = @tenant AND state = 'failed' ORDER BY updated_at_ms DESC LIMIT 10",
//		ferricstore.FlowProjectionRecords, ferricstore.FlowRunID, reason)
func FlowStateMetaProjection(state, name string) (FlowProjectionField, error) {
	quotedState, err := quoteFlowProjectionName(state, true)
	if err != nil {
		return nil, err
	}
	quotedName, err := quoteFlowProjectionName(name, false)
	if err != nil {
		return nil, err
	}
	return flowDynamicProjectionField{
		source: "runs", selector: "state_meta[" + quotedState + "][" + quotedName + "]",
	}, nil
}

// FlowEventFieldProjection returns the field for one part of an event, such as
// "event", "state" or "worker". Use it with FROM events.
//
//	event, err := ferricstore.FlowEventFieldProjection("event")
//	if err != nil {
//		return err
//	}
//	query, err := ferricstore.ProjectFlowQuery(
//		"FROM events WHERE run_id = @id ORDER BY event_id ASC LIMIT 100",
//		ferricstore.FlowProjectionRecords, ferricstore.FlowEventID, event)
func FlowEventFieldProjection(name string) (FlowProjectionField, error) {
	quoted, err := quoteFlowProjectionName(name, false)
	if err != nil {
		return nil, err
	}
	return flowDynamicProjectionField{source: "events", selector: "fields[" + quoted + "]"}, nil
}

// ProjectFlowQuery adds the RETURN part to a query, so that it returns only the
// fields you need, 1 to 32 of them. Use it when names come from settings or
// from a user: it puts them into the query safely. For a fixed query write
// RETURN RECORDS (...) yourself.
//
//	query, err := ferricstore.ProjectFlowQuery(
//		"FROM runs WHERE partition_key = @tenant AND state = 'failed' ORDER BY updated_at_ms DESC LIMIT 25",
//		ferricstore.FlowProjectionRecords,
//		ferricstore.FlowRunID, ferricstore.FlowRunAttempts,
//	)
//	if err != nil {
//		return err
//	}
//	failed, err := client.FlowQuery(ctx, query, map[string]any{"tenant": "tenant-a"})
//
// query must start with FROM runs or FROM events and have no RETURN yet. A
// field of the other kind, or the same field twice, gives an error. Nothing is
// sent to the server.
func ProjectFlowQuery(query string, shape FlowProjectionShape, fields ...FlowProjectionField) (string, error) {
	if err := validateFlowQueryText(query); err != nil {
		return "", err
	}
	if shape != FlowProjectionRecord && shape != FlowProjectionRecords {
		return "", errors.New("flow query projection shape must be record or records")
	}
	if len(fields) == 0 || len(fields) > flowQueryMaxProjectionFields {
		return "", fmt.Errorf("flow query projection must contain 1..%d fields", flowQueryMaxProjectionFields)
	}
	source, err := projectedFlowQuerySource(query)
	if err != nil {
		return "", err
	}
	selectors := make([]string, 0, len(fields))
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		if field == nil {
			return "", errors.New("flow query projection accepts only projection fields")
		}
		fieldSource, selector, valid := validatedFlowProjection(field)
		if !valid || fieldSource != source {
			return "", fmt.Errorf("flow query projection field %q does not belong to %s", selector, source)
		}
		if _, exists := seen[selector]; exists {
			return "", errors.New("flow query projection contains a duplicate field")
		}
		seen[selector] = struct{}{}
		selectors = append(selectors, selector)
	}
	if containsFlowQueryReturn(query) {
		return "", errors.New("flow query already contains a RETURN clause")
	}

	base, err := stripOptionalFlowQueryTerminator(query)
	if err != nil {
		return "", err
	}
	projected := base + " RETURN " + strings.ToUpper(string(shape)) + " (" + strings.Join(selectors, ", ") + ")"
	if err := validateFlowQueryText(projected); err != nil {
		return "", err
	}
	return projected, nil
}

func stripOptionalFlowQueryTerminator(query string) (string, error) {
	trimmed := trimFlowQueryASCIIWhitespace(query)
	if !strings.HasSuffix(trimmed, ";") {
		return trimmed, nil
	}

	base := trimFlowQueryASCIIWhitespace(strings.TrimSuffix(trimmed, ";"))
	if strings.HasSuffix(base, ";") {
		return "", errors.New("flow query accepts at most one trailing semicolon")
	}
	return base, nil
}

func projectedFlowQuerySource(query string) (string, error) {
	query = trimFlowQueryASCIIWhitespaceStart(query)
	if len(query) < len("FROM") || !strings.EqualFold(query[:len("FROM")], "FROM") ||
		len(query) == len("FROM") || !isFlowQueryWhitespace(query[len("FROM")]) {
		return "", errors.New("projected Flow query must start with FROM runs or FROM events")
	}
	remainder := strings.TrimLeft(query[len("FROM"):], flowQueryASCIIWhitespace)
	end := strings.IndexAny(remainder, flowQueryASCIIWhitespace)
	if end < 0 {
		end = len(remainder)
	}
	source := strings.ToLower(remainder[:end])
	if source != "runs" && source != "events" {
		return "", errors.New("projected Flow query must start with FROM runs or FROM events")
	}
	return source, nil
}

func validatedFlowProjection(field FlowProjectionField) (string, string, bool) {
	source, selector := field.flowProjection()
	switch typed := field.(type) {
	case FlowRunProjectionField:
		switch typed {
		case FlowRunID, FlowRunType, FlowRunState, FlowRunVersion, FlowRunPriority,
			FlowRunPartitionKey, FlowRunCreatedAtMS, FlowRunUpdatedAtMS, FlowRunNextRunAtMS,
			FlowRunLeaseDeadlineMS, FlowRunAttempts, FlowRunStateValue, FlowRunMaxActiveMS,
			FlowRunParentID, FlowRunRootID, FlowRunCorrelationID, FlowRunAttributes,
			FlowRunStateMeta:
			return source, selector, true
		}
		return source, selector, false
	case FlowEventProjectionField:
		valid := typed == FlowEventID || typed == FlowEventFields
		return source, selector, valid
	case flowDynamicProjectionField:
		return source, selector, source == "runs" || source == "events"
	default:
		return source, selector, false
	}
}

func containsFlowQueryReturn(query string) bool {
	quoted := false
	for index := 0; index < len(query); {
		if query[index] == '\'' {
			if quoted && index+1 < len(query) && query[index+1] == '\'' {
				index += 2
				continue
			}
			quoted = !quoted
			index++
			continue
		}
		if !quoted && flowQueryWordStart(query[index]) {
			end := index + 1
			for end < len(query) && flowQueryWordContinue(query[end]) {
				end++
			}
			if strings.EqualFold(query[index:end], "RETURN") {
				return true
			}
			index = end
			continue
		}
		index++
	}
	return false
}

func flowQueryWordStart(value byte) bool {
	return value == '_' || value >= 'A' && value <= 'Z' || value >= 'a' && value <= 'z'
}

func flowQueryWordContinue(value byte) bool {
	return flowQueryWordStart(value) || value >= '0' && value <= '9'
}

func quoteFlowProjectionName(value string, allowPrivate bool) (string, error) {
	if !utf8.ValidString(value) || value == "" || len(value) > flowQueryMaxDynamicNameBytes ||
		!allowPrivate && strings.HasPrefix(value, "__") {
		return "", fmt.Errorf(
			"flow query projection metadata names must be 1..%d valid UTF-8 bytes",
			flowQueryMaxDynamicNameBytes,
		)
	}
	return "'" + strings.ReplaceAll(value, "'", "''") + "'", nil
}
