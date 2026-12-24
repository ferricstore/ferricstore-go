package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

const (
	flowQueryLanguageVersion   = "FQL1"
	flowQueryRequestContract   = "ferric.flow.query.request/v1"
	flowQueryResultContract    = "ferric.flow.query.result/v1"
	flowExplainContract        = "ferric.flow.explain/v1"
	flowQueryIndexesContract   = "ferric.flow.query.indexes/v1"
	flowQueryMaxBytes          = 16 * 1024
	flowQueryMaxParameters     = 64
	flowQueryMaxParameterName  = 128
	flowQueryMaxParameterValue = 65_535
)

// FlowQueryPage says whether more Flows match, and where the next page starts.
type FlowQueryPage struct {
	// HasMore is true when more records follow this page.
	HasMore bool
	// Cursor is where the next page starts. Send the same query again with
	// CURSOR @cursor before RETURN and this as the parameter "cursor". It lasts
	// five minutes on ferricstore2.
	Cursor string
}

// FlowQueryQuality says how far you can rely on an answer: ferricstore2 reads
// the records themselves, FerricStore an index that follows them.
type FlowQueryQuality struct {
	// Exactness is "authoritative" when the records themselves were read, and
	// "projected_exact" when it was an exact index of them.
	Exactness string
	// Freshness is "current" when every answered write is in the answer.
	// "projection_watermark" means that a write of the last moment may still be
	// missing.
	Freshness string
	// Coverage is "complete" when all matching Flows were considered.
	Coverage string
	// Pagination is "live_seek": pages read live records, so a Flow that
	// changes while you page can appear twice or not at all. It is empty for a
	// count.
	Pagination string
}

// FlowQueryUsage says what a query cost the server. Look at ScannedEntries
// first: when it is much higher than ResultRecords, the query reads far more
// than it returns. ferricstore2 leaves the counters 0 that it does not keep.
type FlowQueryUsage struct {
	// RangeSeeks is how many ranges of the index were read.
	RangeSeeks int64
	// RangePages is how many blocks those ranges had.
	RangePages int64
	// ScannedEntries is how many Flows or events were looked at.
	ScannedEntries int64
	// ScannedBytes is the size of what was looked at, in bytes.
	ScannedBytes int64
	// HydratedRecords is how many whole records were read because the index had
	// not all fields.
	HydratedRecords int64
	// ResidualChecks is how many conditions were tested on single Flows,
	// because the index could not.
	ResidualChecks int64
	// DuplicateEntries is how many Flows were found more than once and dropped,
	// as with IN.
	DuplicateEntries int64
	// ResultRecords is how many records the answer has.
	ResultRecords int64
	// ResponseBytes is the size of the answer in bytes.
	ResponseBytes int64
	// MemoryHighWaterBytes is the most memory the query used at once, in bytes.
	MemoryHighWaterBytes int64
	// WallTimeUS is how long the query ran, in microseconds.
	WallTimeUS int64
}

// FlowQueryResult is the answer to [Client.FlowQuery]. A query with RETURN
// COUNT fills Count, and every other one Records and Page.
type FlowQueryResult struct {
	// Version is the format of the answer, "ferric.flow.query.result/v1".
	Version string
	// Records are the Flows or events that match, each as a map of its fields.
	// The id of a Flow is under "id", also when you asked for run_id. Texts are
	// []byte. It is empty when nothing matches, and payloads are never in it:
	// read those with [Client.Get].
	Records []map[string]any
	// Page says whether more records follow; nil for a count.
	Page *FlowQueryPage
	// Count is how many Flows match, for a query with RETURN COUNT; otherwise
	// nil.
	Count *int64
	// Quality says how far you can rely on the answer.
	Quality FlowQueryQuality
	// Usage says what the query cost the server.
	Usage FlowQueryUsage
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// FlowExplainCapabilities lists what a plan needs from the server and whether
// the server has it. Few plans need anything.
type FlowExplainCapabilities struct {
	// Requested is what the plan needs.
	Requested []string
	// Available is the part of it that the server has.
	Available []string
	// Missing is the part the server lacks; empty when the query can run.
	Missing []string
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowExplainResult is the plan of a query, from [Client.FlowExplain] or
// [Client.FlowExplainAnalyze]. Values of the query are replaced by "redacted",
// so it can go into a ticket. The maps differ between servers: print them, and
// do not build on their keys.
type FlowExplainResult struct {
	// Version is the format of the plan, "ferric.flow.explain/v1".
	Version string
	// QueryFingerprint is the same for queries of the same form, whatever their
	// values. Use it to group them in logs.
	QueryFingerprint string
	// Status is "planned" after FlowExplain and "executed" after
	// FlowExplainAnalyze.
	Status string
	// Plan says how the query is answered. "constrained_dimensions" are the
	// conditions that choose what is read, and "residual_predicates" those
	// tested on each Flow after that. "order" is "native" when the page is read
	// in its order, and "bounded_top_k" when all matching Flows are read first.
	Plan map[string]any
	// Estimate is what the server expects the query to read.
	Estimate map[string]any
	// Stats says where the estimate comes from.
	Stats map[string]any
	// Quality says how far you could rely on the answer; nil when the plan does
	// not say.
	Quality *FlowQueryQuality
	// Bounds are the limits the server sets for this query, such as the most
	// records it returns.
	Bounds map[string]any
	// Pressure says whether the server is busy: "state" is "normal" when it is
	// not.
	Pressure map[string]any
	// Decision says which plan was chosen, and why.
	Decision map[string]any
	// Alternatives are the plans that were not chosen, with the reason.
	// ferricstore2 has one way to answer and leaves it empty.
	Alternatives []map[string]any
	// Capabilities lists what the plan needs from the server; nil when it needs
	// nothing special.
	Capabilities *FlowExplainCapabilities
	// Actual is what the query really cost, after FlowExplainAnalyze; nil after
	// FlowExplain.
	Actual *FlowQueryUsage
	// Diagnostic says why the server would refuse to run the plan; nil when it
	// would run. A query with a mistake gives an error instead.
	Diagnostic *FlowQueryError
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// FlowQueryErrorPosition is the place of a mistake in a query. All three
// numbers start at 1.
type FlowQueryErrorPosition struct {
	// Byte counts bytes from the start of the query.
	Byte int64
	// Line is the line of the query.
	Line int64
	// Column counts characters within the line.
	Column int64
}

// FlowQueryError is a query the server refused, with what is wrong and often
// how to fix it. Get it with [errors.As].
//
//	_, err := client.FlowQuery(ctx, "SELECT * FROM runs", nil)
//	var refused *ferricstore.FlowQueryError
//	if errors.As(err, &refused) {
//		fmt.Println(refused.Code) // invalid_syntax
//		fmt.Println(refused.Hint) // Use FROM runs|events WHERE ...
//	}
//
// It holds none of the values of your query, so it can go into a log. Sending
// the same query again does not help, unless Retryable is true.
type FlowQueryError struct {
	// Code names the mistake, such as "invalid_syntax",
	// "unsupported_query_shape", "missing_parameter" or "query_cursor_expired".
	// Decide on this, not on the texts, which can change.
	Code string
	// Message is the mistake in one line.
	Message string
	// Detail says what is wrong in this query. Older servers leave it empty for
	// some mistakes.
	Detail string
	// Hint says what to write instead. Older servers leave it empty for some
	// mistakes.
	Hint string
	// Retryable is true when the same query can work later, for example when
	// the server is busy now.
	Retryable bool
	// SafeToRetry is true when sending it again can do no harm.
	SafeToRetry bool
	// RetryAfterMS is how long to wait before that, in milliseconds, or 0.
	RetryAfterMS int64
	// Position is where in the query the mistake is; nil when it is not in one
	// place.
	Position *FlowQueryErrorPosition
	// Context has limits and names a program can use, such as
	// "supported_fields" or "missing_parameters". It is often empty.
	Context map[string]any
	cause   error
}

// Error returns the message with the code, the position, the detail and the
// hint, as far as the server sent them.
func (e *FlowQueryError) Error() string {
	if e == nil {
		return ""
	}
	var b strings.Builder
	if e.Message != "" {
		b.WriteString(e.Message)
		if e.Code != "" {
			b.WriteString(" [")
			b.WriteString(e.Code)
			b.WriteByte(']')
		}
	} else if e.Code != "" {
		b.WriteString(e.Code)
	}
	if e.Position != nil {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "(line %d, column %d, byte %d)", e.Position.Line, e.Position.Column, e.Position.Byte)
	}
	if e.Detail != "" {
		if b.Len() > 0 {
			b.WriteString(": ")
		}
		b.WriteString(e.Detail)
	}
	if e.Hint != "" {
		if b.Len() > 0 {
			if e.Detail != "" {
				last := e.Detail[len(e.Detail)-1]
				if last == '.' || last == '!' || last == '?' {
					b.WriteByte(' ')
				} else {
					b.WriteString("; ")
				}
			} else {
				b.WriteString(": ")
			}
		}
		b.WriteString("Hint: ")
		b.WriteString(e.Hint)
	}
	return b.String()
}

// Unwrap returns the error of the transport underneath, such as a [NativeError]
// or an [HTTPError].
func (e *FlowQueryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// FlowQueryIndexRegistry says which version of the list of indexes a report is
// about. Compare it with that of an earlier report to see whether an index was
// added, changed or removed.
type FlowQueryIndexRegistry struct {
	// Epoch goes up when the list is started anew.
	Epoch uint64
	// CatalogVersion goes up when an index is added, changed or removed.
	CatalogVersion uint64
}

// FlowQueryIndexServices says whether the parts of the server that keep the
// indexes work. Each is "ready" when all is well.
type FlowQueryIndexServices struct {
	// Registry is the part that knows the indexes.
	Registry string
	// LifecycleWorker is the part that builds and removes them.
	LifecycleWorker string
	// StatisticsStore is the part that keeps their statistics.
	StatisticsStore string
	// StatisticsWorker is the part that collects their statistics.
	StatisticsWorker string
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexField is one field of an index. Their order matters: an index
// helps a query that sets its first fields.
type FlowQueryIndexField struct {
	// Name is the field, such as "partition_key" or "state".
	Name string
	// Direction is "asc" or "desc".
	Direction string
	// Encoding is "hashed" for a field that can only be compared for equality,
	// and "ordered" for one that also has ranges and an order.
	Encoding string
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexFormat names the storage formats of an index. It matters only
// when you report a problem of the server.
type FlowQueryIndexFormat struct {
	// QueryRow is the format of the rows a query reads.
	QueryRow string
	// Key is the format of the keys of the index.
	Key string
	// Entry is the format of its entries.
	Entry string
	// Reverse is the format of the list that finds the entries of one Flow.
	Reverse string
	// Counter is the format of its counters; empty when it keeps none.
	Counter string
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexCoverage says for how much of the data an index is ready.
type FlowQueryIndexCoverage struct {
	// CompleteShards is how many parts of the data are done.
	CompleteShards uint64
	// TotalShards is how many parts there are.
	TotalShards uint64
	// Validation is "passed" once the index was compared with the records.
	Validation string
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexBuild says how far the building of an index is. Watch it after
// an upgrade that adds one.
type FlowQueryIndexBuild struct {
	// Scope is what is built, such as "catalog_build".
	Scope string
	// PhaseCounts is how many parts of the data are in each phase, such as
	// {"done": 16}.
	PhaseCounts map[string]uint64
	// CurrentPhases are the phases some part is in now.
	CurrentPhases []string
	// CompletedShards is how many parts of the data are done.
	CompletedShards uint64
	// TotalShards is how many parts there are.
	TotalShards uint64
	// ScannedRecords is how many Flows were read for it.
	ScannedRecords uint64
	// WrittenEntries is how many entries were written.
	WrittenEntries uint64
	// WrittenBytes is the size of those entries in bytes.
	WrittenBytes uint64
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexValidation says how the comparison of an index with the records
// went. A server does not use an index that failed it.
type FlowQueryIndexValidation struct {
	// Scope is what is compared, such as "catalog_build".
	Scope string
	// Status is "passed" when index and records agree.
	Status string
	// PhaseCounts is how many parts of the data are in each phase.
	PhaseCounts map[string]uint64
	// CurrentPhases are the phases some part is in now.
	CurrentPhases []string
	// CompletedShards is how many parts of the data are done.
	CompletedShards uint64
	// TotalShards is how many parts there are.
	TotalShards uint64
	// CheckedRecords is how many Flows were compared.
	CheckedRecords uint64
	// CheckedEntries is how many entries of the index were compared.
	CheckedEntries uint64
	// Mismatches is how many differed. Anything but 0 is a fault of the server:
	// report it.
	Mismatches uint64
	// FailureReason says why it failed, or is empty.
	FailureReason string
	// ValidatedAtMS is when it ended, in milliseconds since 1970; nil when it
	// has not.
	ValidatedAtMS *uint64
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexRetirement says how far the removal of an old index is. The
// numbers are nil for an index that stays.
type FlowQueryIndexRetirement struct {
	// Status is "not_applicable" for an index that is in use.
	Status string
	// PhaseCounts is how many parts of the data are in each phase.
	PhaseCounts map[string]uint64
	// CurrentPhases are the phases some part is in now.
	CurrentPhases []string
	// CompletedShards is how many parts of the data are done.
	CompletedShards *uint64
	// TotalShards is how many parts there are.
	TotalShards *uint64
	// DeletedEntries is how many entries were deleted.
	DeletedEntries *uint64
	// DeletedBytes is the size of those entries in bytes.
	DeletedBytes *uint64
	// RewrittenReverseRows is how many lists of the entries of one Flow were
	// written again without this index.
	RewrittenReverseRows *uint64
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexStatistics says how much the server knows about the data in an
// index. With old or missing statistics it may choose a slower plan, and the
// answers stay right.
type FlowQueryIndexStatistics struct {
	// Status is "missing", "stale" or "fresh".
	Status string
	// Samples is how many samples it has.
	Samples uint64
	// FreshSamples is how many of them are recent enough to be used.
	FreshSamples uint64
	// StaleSamples is how many are too old.
	StaleSamples uint64
	// FutureSamples is how many carry a time that has not come yet, which means
	// that a clock was changed.
	FutureSamples uint64
	// OldestCollectedAtMS is when the oldest sample was taken, in milliseconds
	// since 1970; nil without samples.
	OldestCollectedAtMS *uint64
	// NewestCollectedAtMS is when the newest sample was taken; nil without
	// samples.
	NewestCollectedAtMS *uint64
	// OldestAgeMS is how old the oldest sample is, in milliseconds; nil without
	// samples.
	OldestAgeMS *uint64
	// NewestAgeMS is how old the newest sample is, in milliseconds; nil without
	// samples.
	NewestAgeMS *uint64
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndex is one index that answers queries, with how it is built and
// kept.
type FlowQueryIndex struct {
	// ID is the name of the index, such as "flow_runs_tenant_state_updated".
	ID string
	// Version is the number of its present form.
	Version uint64
	// BuildID names this build of it.
	BuildID string
	// Source is what it holds: "runs" or "events".
	Source string
	// State is "active" when it is in use.
	State string
	// Queryable is true when queries may use it now.
	Queryable bool
	// Fields are its fields, in order.
	Fields []FlowQueryIndexField
	// Workloads are the server's names for the kinds of query it was made for.
	Workloads []string
	// CountPrefixes says for which first fields it keeps counts: 2 means that a
	// count by its first two fields reads one number.
	CountPrefixes []int64
	// CoveringFields are the fields it holds itself. A query that returns only
	// these reads no whole records.
	CoveringFields []string
	// Format names its storage formats.
	Format FlowQueryIndexFormat
	// Coverage says for how much of the data it is ready.
	Coverage FlowQueryIndexCoverage
	// Build says how far it is built.
	Build FlowQueryIndexBuild
	// Validation says how the comparison with the records went.
	Validation FlowQueryIndexValidation
	// Retirement says how far its removal is, when it is an old one.
	Retirement FlowQueryIndexRetirement
	// Statistics says how much the server knows about the data in it.
	Statistics FlowQueryIndexStatistics
	// Raw is what the server sent, for fields this type has no name for.
	Raw map[string]any
}

// FlowQueryIndexStatus is what [Client.FlowQueryIndexes] returns: the indexes
// and the parts of the server that keep them.
type FlowQueryIndexStatus struct {
	// ContractVersion is the format of the answer,
	// "ferric.flow.query.indexes/v1".
	ContractVersion string
	// ObservedAtMS is when the server looked, in milliseconds since 1970.
	ObservedAtMS uint64
	// StatisticsMaxAgeMS is the age at which a sample counts as too old, in
	// milliseconds.
	StatisticsMaxAgeMS uint64
	// Registry is the version of the list of indexes.
	Registry FlowQueryIndexRegistry
	// Services says whether the parts that keep the indexes work.
	Services FlowQueryIndexServices
	// Indexes are the indexes, or the one you named.
	Indexes []FlowQueryIndex
	// Raw is the whole answer of the server, for fields this type has no name
	// for.
	Raw map[string]any
}

// FlowQuery finds Flows by what they are: their type, state, times and
// attributes. Use it for dashboards and reports, and to find Flows whose ids
// you do not know. It never claims anything.
//
// The query is written in FQL1, which looks like SQL and is smaller: FROM runs
// or FROM events, conditions joined by AND, and what to return. Give what comes
// from a user as a parameter, @name in the query and "name" in params, and it
// can never change the query.
//
//	failed, err := client.FlowQuery(ctx, `
//		FROM runs
//		WHERE partition_key = @tenant AND type = 'order' AND state = 'failed'
//		ORDER BY updated_at_ms DESC LIMIT 25
//		RETURN RECORDS (run_id, attempts, updated_at_ms)`,
//		map[string]any{"tenant": "tenant-a"})
//	if err != nil {
//		return err
//	}
//	for _, order := range failed.Records {
//		fmt.Printf("%s failed after %v attempts\n", order["id"], order["attempts"])
//	}
//
// Count instead of listing:
//
//	waiting, err := client.FlowQuery(ctx,
//		"FROM runs WHERE partition_key = @tenant AND state = 'queued' RETURN COUNT",
//		map[string]any{"tenant": "tenant-a"})
//	if err != nil {
//		return err
//	}
//	fmt.Println(*waiting.Count, "waiting")
//
// A page or a count needs exactly one partition_key, a page also ORDER BY with
// a direction and LIMIT 1 to 100. For the next page add CURSOR @cursor before
// RETURN, with Page.Cursor as the parameter. A mistake in the query gives a
// [FlowQueryError]. On FerricStore a Flow is found a moment after it was
// written, on ferricstore2 at once.
//
// [Client.List] and [Client.Search] need no query text and cover the common
// cases, [Client.Get] reads one Flow with its payload, and [ProjectFlowQuery]
// writes the RETURN part for you. An EXPLAIN in front is refused: use
// [Client.FlowExplain].
func (c *Client) FlowQuery(ctx context.Context, query string, params map[string]any) (*FlowQueryResult, error) {
	if hasFlowExplainPrefix(query) {
		return nil, errors.New("FlowQuery does not accept EXPLAIN; use FlowExplain or FlowExplainAnalyze")
	}
	value, err := c.executeFlowQuery(ctx, query, params)
	if err != nil {
		return nil, err
	}
	return decodeFlowQueryResult(value)
}

// FlowExplain says how the server would answer a query, without running it. Use
// it before you put a query into a page that many people open: a plan with
// "residual_predicates" reads more Flows than it returns.
//
//	plan, err := client.FlowExplain(ctx, `
//		FROM runs
//		WHERE partition_key = @tenant AND type = 'order' AND attribute.region = 'eu'
//		ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`,
//		map[string]any{"tenant": "tenant-a"})
//	if err != nil {
//		return err
//	}
//	fmt.Println("tested on each Flow:", plan.Plan["residual_predicates"])
//
// Write the query without EXPLAIN, and without CURSOR. A query with a mistake
// gives a [FlowQueryError].
func (c *Client) FlowExplain(ctx context.Context, query string, params map[string]any) (*FlowExplainResult, error) {
	return c.flowExplain(ctx, "EXPLAIN ", query, params)
}

// FlowExplainAnalyze runs a query and returns its plan with what it really
// cost, without the records.
//
//	plan, err := client.FlowExplainAnalyze(ctx, `
//		FROM runs WHERE partition_key = @tenant AND state = 'failed'
//		ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`,
//		map[string]any{"tenant": "tenant-a"})
//	if err != nil {
//		return err
//	}
//	fmt.Printf("read %d to return %d\n", plan.Actual.ScannedEntries, plan.Actual.ResultRecords)
//
// It costs as much as the query itself. Write the query without EXPLAIN, and
// without CURSOR.
func (c *Client) FlowExplainAnalyze(ctx context.Context, query string, params map[string]any) (*FlowExplainResult, error) {
	return c.flowExplain(ctx, "EXPLAIN ANALYZE ", query, params)
}

func (c *Client) flowExplain(ctx context.Context, prefix, query string, params map[string]any) (*FlowExplainResult, error) {
	if err := validateFlowQueryText(query); err != nil {
		return nil, err
	}
	if hasFlowExplainPrefix(query) {
		return nil, errors.New("query already contains an EXPLAIN prefix")
	}
	query = prefix + query
	value, err := c.executeFlowQuery(ctx, query, params)
	if err != nil {
		return nil, err
	}
	return decodeFlowExplainResult(value)
}

func (c *Client) executeFlowQuery(ctx context.Context, query string, params map[string]any) (any, error) {
	prepared, err := prepareFlowQuery(query, params)
	if err != nil {
		return nil, err
	}
	var direct typedDirectCommand
	if exec, ok := c.exec.(flowQueryExecutor); ok {
		direct = func() (any, error) {
			return exec.executePreparedFlowQuery(ctx, prepared)
		}
	}
	value, _, err := c.typedCommandWithState(ctx, false, direct, prepared.commandArgs)
	if err != nil {
		return nil, wrapFlowQueryError(err)
	}
	return value, nil
}

// FlowQueryIndexes lists the indexes that answer queries, with their state, or
// only the one you name. Operators use it after an upgrade, to see whether a
// new index is ready.
//
//	status, err := client.FlowQueryIndexes(ctx)
//	if err != nil {
//		return err
//	}
//	for _, index := range status.Indexes {
//		fmt.Printf("%s: %s, %d of %d parts ready\n",
//			index.ID, index.State, index.Coverage.CompleteShards, index.Coverage.TotalShards)
//	}
//
// Give one name at most. A name that does not exist gives an error. The indexes
// come with the server; you cannot add your own.
func (c *Client) FlowQueryIndexes(ctx context.Context, indexIDs ...string) (*FlowQueryIndexStatus, error) {
	if len(indexIDs) > 1 {
		return nil, errors.New("FLOW.QUERY.INDEXES accepts at most one index id")
	}
	args := []any{"FLOW.QUERY.INDEXES"}
	if len(indexIDs) == 1 {
		indexID := indexIDs[0]
		if !validFlowQueryIndexID(indexID) {
			return nil, errors.New("query index id must be 1..64 ASCII letters, digits, '_', '-', ':', or '.'")
		}
		args = append(args, indexID)
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, wrapFlowQueryError(err)
	}
	expectedID := ""
	if len(indexIDs) == 1 {
		expectedID = indexIDs[0]
	}
	return decodeFlowQueryIndexStatus(value, expectedID)
}

func hasFlowExplainPrefix(query string) bool {
	query = trimFlowQueryASCIIWhitespaceStart(query)
	const keyword = "EXPLAIN"
	if len(query) < len(keyword) || !strings.EqualFold(query[:len(keyword)], keyword) {
		return false
	}
	return len(query) == len(keyword) || isFlowQueryWhitespace(query[len(keyword)])
}

func isFlowQueryWhitespace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\n' || value == '\r'
}

func validFlowQueryIndexID(indexID string) bool {
	if len(indexID) == 0 || len(indexID) > 64 {
		return false
	}
	for index := 0; index < len(indexID); index++ {
		value := indexID[index]
		if (value < 'a' || value > 'z') &&
			(value < 'A' || value > 'Z') &&
			(value < '0' || value > '9') &&
			value != '_' && value != '-' && value != ':' && value != '.' {
			return false
		}
	}
	return true
}
