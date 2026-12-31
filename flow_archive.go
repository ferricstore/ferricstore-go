package ferricstore

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	maxFlowArchiveClassBytes   = 32
	maxArchiveGetHistory       = 10_000
	maxArchiveListLimit        = 1_000
	defaultArchiveEraseTimeout = 60 * time.Second
)

// ArchiveStatusOptions configures [Client.ArchiveStatus].
//
//	status, err := client.ArchiveStatus(ctx, ferricstore.ArchiveStatusOptions{
//		Objects: true,
//	})
type ArchiveStatusOptions struct {
	// Objects asks the server to return the bucket object names of every stored
	// pack (two objects per pack), for backup reconciliation.
	Objects bool
}

// ArchiveClassStatus summarizes stored packs and waiting Flows for one archive
// class returned by [Client.ArchiveStatus].
type ArchiveClassStatus struct {
	// Class is the configured name of this archive class.
	Class string
	// Packs is the number of stored packs currently registered for this class.
	Packs int64
	// Flows is the total count of Flows recorded across stored packs in this
	// class; a Flow packed twice counts twice.
	Flows int64
	// Bytes is the compressed size of stored packs in the bucket, in bytes.
	Bytes int64
	// RawBytes is the uncompressed size of the stored Flows before packing, in
	// bytes.
	RawBytes int64
	// FinishedFromMS is the earliest finish timestamp across stored Flows in
	// this class in milliseconds since the Unix epoch, or nil if no packs exist.
	FinishedFromMS *int64
	// FinishedToMS is the latest finish timestamp across stored Flows in this
	// class in milliseconds since the Unix epoch, or nil if no packs exist.
	FinishedToMS *int64
	// Begun is the number of in-progress or abandoned pack uploads tracked for
	// this class.
	Begun int64
	// Waiting is the number of expired Flows currently waiting on the leader to
	// be packed into this class.
	Waiting int64
	// WaitingBytes is the disk size of Flows waiting to be packed, in bytes.
	WaitingBytes int64
	// WaitingSinceMS is when the oldest waiting Flow's retention ended, in
	// milliseconds since the Unix epoch, or nil when none wait.
	WaitingSinceMS *int64
	// Unreadable is the number of waiting Flows whose local cold files are
	// damaged and could not be packed.
	Unreadable int64
}

// ArchiveStatus is the server reply from [Client.ArchiveStatus].
type ArchiveStatus struct {
	// Configured reports whether this node has S3 archive storage configured.
	Configured bool
	// Classes holds per-class counts and backlog statistics for every known
	// archive class.
	Classes []ArchiveClassStatus
	// LastError is the most recent archive failure message, or empty once a
	// subsequent attempt succeeds.
	LastError string
	// LastErrorAtMS is when LastError occurred in milliseconds since the Unix
	// epoch, or nil when there is no error.
	LastErrorAtMS *int64
	// Objects lists the bucket object keys of every stored pack when requested
	// via Objects, or nil when not requested.
	Objects []string
}

// ArchiveUnreadablePack identifies a pack that could not be read during an
// archive lookup or listing and explains why.
type ArchiveUnreadablePack struct {
	// Pack is the UUIDv7 pack identifier that could not be read.
	Pack string
	// Why describes why the pack or its index could not be read.
	Why string
}

// ArchiveLocation tells where an archived Flow lives in S3 and reports any
// newer unreadable packs encountered during the search.
type ArchiveLocation struct {
	// Class is the archive class that stores this Flow's pack.
	Class string
	// Pack is the UUIDv7 pack identifier containing this Flow.
	Pack string
	// Unreadable lists newer packs that could not be read or whose data object
	// was deleted while locating this Flow.
	Unreadable []ArchiveUnreadablePack
}

// ArchivedFlow is a finished Flow returned by [Client.ArchiveGet] or
// [Client.ArchiveRestore], decoded with the client's [Codec] alongside its
// archive pack location and optional history events.
type ArchivedFlow struct {
	// FlowRecord holds the Flow's decoded record fields, payload, result,
	// error, and named values.
	FlowRecord
	// Archive identifies the archive class, pack UUID, and any unreadable packs
	// noticed while finding this Flow.
	Archive ArchiveLocation
	// History holds up to the requested number of most recent history events
	// returned by [Client.ArchiveGet], in the same [eventID, fieldsMap] shape
	// as [Client.History]; nil when History was not requested.
	History []any
}

// ArchiveGetOptions configures [Client.ArchiveGet].
//
//	archived, err := client.ArchiveGet(ctx, "invoice-7", ferricstore.ArchiveGetOptions{
//		PartitionKey: "acme",
//		History:      10,
//	})
type ArchiveGetOptions struct {
	// PartitionKey is the partition the Flow was created with; a Flow created
	// in a named partition is not found without it.
	PartitionKey string
	// FromMS restricts the search to runs that finished at or after this Unix
	// millisecond timestamp (inclusive).
	FromMS *int64
	// ToMS restricts the search to runs that finished at or before this Unix
	// millisecond timestamp (inclusive); use it to read an earlier run of a
	// reused id.
	ToMS *int64
	// History asks for the last N history events of the Flow, from 0 to 10,000.
	History int
	// MaxBytes omits any payload, result, error, or named value larger than
	// this byte limit and reports its size instead.
	MaxBytes *int64
}

// ArchiveListOptions configures [Client.ArchiveList] and
// [Client.IterArchiveList].
//
//	page, err := client.ArchiveList(ctx, "invoice", ferricstore.ArchiveListOptions{
//		PartitionKey: "acme",
//		State:        "completed",
//		Limit:        100,
//	})
type ArchiveListOptions struct {
	// PartitionKey limits results to Flows created in this partition; empty
	// lists all partitions.
	PartitionKey string
	// State limits results to Flows that finished in this state (such as
	// "completed", "failed", or "cancelled"); empty lists all states.
	State string
	// FromMS limits results to Flows that finished at or after this Unix
	// millisecond timestamp (inclusive).
	FromMS *int64
	// ToMS limits results to Flows that finished at or before this Unix
	// millisecond timestamp (inclusive).
	ToMS *int64
	// Limit is the maximum number of Flows to return in one page, from 1 to
	// 1,000; 0 uses the server default of 100.
	Limit int
	// Cursor resumes a listing from the opaque cursor returned by the previous
	// [ArchiveListPage].
	Cursor string
}

// ArchivedFlowSummary is one entry returned by [Client.ArchiveList] and
// [ArchiveListIterator].
type ArchivedFlowSummary struct {
	// ID is the Flow identifier.
	ID string
	// PartitionKey is the partition in which the Flow ran.
	PartitionKey string
	// Type is the Flow type name.
	Type string
	// State is the terminal state in which the Flow finished.
	State string
	// CreatedAtMS is when the Flow was created, in milliseconds since the Unix
	// epoch.
	CreatedAtMS int64
	// FinishedAtMS is when the Flow finished, in milliseconds since the Unix
	// epoch.
	FinishedAtMS int64
	// Version is the Flow version when it finished.
	Version int64
	// Class is the archive class holding this pack.
	Class string
	// Pack is the UUIDv7 pack identifier containing this entry.
	Pack string
}

// ArchiveListPage is one page of entries returned by [Client.ArchiveList].
// Keep paging while Cursor is non-empty, even if Flows is empty, because each
// call inspects a bounded number of packs.
type ArchiveListPage struct {
	// Flows lists the matching archived Flows from this page, newest pack first
	// and latest finished first within each pack.
	Flows []ArchivedFlowSummary
	// Cursor is the opaque pagination token for the next page, or empty when
	// all packs have been inspected.
	Cursor string
	// Unreadable lists pack indexes that could not be read while scanning this
	// page.
	Unreadable []ArchiveUnreadablePack
}

// ArchiveRestoreOptions configures [Client.ArchiveRestore].
//
//	restored, err := client.ArchiveRestore(ctx, "invoice-7", ferricstore.ArchiveRestoreOptions{
//		PartitionKey:   "acme",
//		RetentionTTLMS: ferricstore.Int64(86_400_000),
//	})
type ArchiveRestoreOptions struct {
	// PartitionKey is the partition the Flow was created with; a Flow created
	// in a named partition is not found without it.
	PartitionKey string
	// FromMS restricts the lookup to runs that finished at or after this Unix
	// millisecond timestamp (inclusive).
	FromMS *int64
	// ToMS restricts the lookup to runs that finished at or before this Unix
	// millisecond timestamp (inclusive); specify it to disambiguate when a
	// later run may live in an unreadable or deleted pack.
	ToMS *int64
	// RetentionTTLMS overrides how long the restored Flow stays on the node
	// from now, in positive milliseconds; nil keeps its original retention.
	RetentionTTLMS *int64
}

// ArchiveEraseOptions configures [Client.ArchiveErase].
//
//	erased, err := client.ArchiveErase(ctx, "invoice-7", ferricstore.ArchiveEraseOptions{
//		PartitionKey: "acme",
//	})
type ArchiveEraseOptions struct {
	// PartitionKey is the partition the Flow was created with; a Flow created
	// in a named partition is not found without it.
	PartitionKey string
	// FromMS restricts erasure to runs that finished at or after this Unix
	// millisecond timestamp (inclusive).
	FromMS *int64
	// ToMS restricts erasure to runs that finished at or before this Unix
	// millisecond timestamp (inclusive).
	ToMS *int64
}

// ArchiveEraseNodeState reports what the live node still holds of a Flow id
// after [Client.ArchiveErase] completes.
type ArchiveEraseNodeState string

// Possible live-node states returned in [ArchiveEraseResult].
const (
	// ArchiveEraseNodeNone means the node holds no Flow with this id.
	ArchiveEraseNodeNone ArchiveEraseNodeState = ""
	// ArchiveEraseNodeFinished means a finished Flow still waits out its
	// retention on the node and will not be archived when retention ends unless
	// modified.
	ArchiveEraseNodeFinished ArchiveEraseNodeState = "finished"
	// ArchiveEraseNodeRunning means a Flow with this id is currently running on
	// the node and will be archived when it ends unless erased afterward.
	ArchiveEraseNodeRunning ArchiveEraseNodeState = "running"
)

// ArchiveEraseResult reports how many archived Flow runs and packs were
// rewritten by [Client.ArchiveErase] and whether the live node still holds a
// Flow of that id.
type ArchiveEraseResult struct {
	// Flows is the number of archived Flow entries removed across rewritten
	// packs (more than 1 when the id was reused).
	Flows int64
	// Packs is the number of archive packs rewritten or removed.
	Packs int64
	// Node reports whether the live node still holds nothing, a finished Flow,
	// or a running Flow of this id.
	Node ArchiveEraseNodeState
}

// ArchiveStatus returns what is stored in the S3 archive, what waits to be
// packed on the leader, and the last archive error (FLOW.ARCHIVE.STATUS).
// Needs ferricstore2 0.2.18 or newer.
//
//	status, err := client.ArchiveStatus(ctx, ferricstore.ArchiveStatusOptions{})
//	if err != nil {
//		return err
//	}
//	fmt.Println("configured:", status.Configured, "classes:", len(status.Classes))
func (c *Client) ArchiveStatus(ctx context.Context, opt ArchiveStatusOptions) (ArchiveStatus, error) {
	args := []any{"FLOW.ARCHIVE.STATUS"}
	if opt.Objects {
		args = append(args, "OBJECTS", "true")
	}
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return ArchiveStatus{}, classifyArchiveError(err, false)
	}
	return decodeArchiveStatus(value)
}

// ArchiveGet reads one finished Flow from the S3 archive (FLOW.ARCHIVE.GET).
// It returns (nil, nil) only when the server explicitly answers null (no pack
// has the Flow); storage, thawing, unreadable-pack, and transport errors are
// always returned as non-nil errors. [Client.Get] never falls back to the
// archive automatically. Needs ferricstore2 0.2.18 or newer.
//
//	archived, err := client.ArchiveGet(ctx, "invoice-7", ferricstore.ArchiveGetOptions{
//		PartitionKey: "acme",
//		History:      5,
//	})
//	if err != nil {
//		return err
//	}
//	if archived != nil {
//		fmt.Println(archived.ID, archived.Archive.Class, archived.Archive.Pack)
//	}
func (c *Client) ArchiveGet(ctx context.Context, id string, opt ArchiveGetOptions) (*ArchivedFlow, error) {
	if err := validateArchiveGetOptions(id, opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.ARCHIVE.GET", id}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendInt64Ptr(&args, "FROM", opt.FromMS)
	appendInt64Ptr(&args, "TO", opt.ToMS)
	if opt.History > 0 {
		args = append(args, "HISTORY", opt.History)
	}
	appendInt64Ptr(&args, "MAXBYTES", opt.MaxBytes)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, classifyArchiveError(err, false)
	}
	if value == nil {
		return nil, nil
	}
	return decodeArchivedFlow(value, c.codec)
}

// ArchiveList returns one page of archived Flows of flowType by scanning pack
// indexes (FLOW.ARCHIVE.LIST). Keep calling with the returned Cursor until
// Cursor is empty, even if a page has zero Flows, or use
// [Client.IterArchiveList] to page and deduplicate automatically. Needs
// ferricstore2 0.2.18 or newer.
//
//	page, err := client.ArchiveList(ctx, "invoice", ferricstore.ArchiveListOptions{
//		PartitionKey: "acme",
//		Limit:        50,
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("flows:", len(page.Flows), "next cursor:", page.Cursor)
func (c *Client) ArchiveList(ctx context.Context, flowType string, opt ArchiveListOptions) (ArchiveListPage, error) {
	if err := validateArchiveListOptions(flowType, opt); err != nil {
		return ArchiveListPage{}, err
	}
	args := []any{"FLOW.ARCHIVE.LIST", flowType}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendOpt(&args, "STATE", opt.State)
	appendInt64Ptr(&args, "FROM", opt.FromMS)
	appendInt64Ptr(&args, "TO", opt.ToMS)
	if opt.Limit > 0 {
		args = append(args, "LIMIT", opt.Limit)
	}
	appendOpt(&args, "CURSOR", opt.Cursor)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return ArchiveListPage{}, classifyArchiveError(err, false)
	}
	return decodeArchiveListPage(value)
}

type archiveFlowDedupKey struct {
	partitionKey string
	id           string
	version      int64
}

// ArchiveListIterator streams archived Flows across all pages of
// [Client.ArchiveList], continuing across empty pages while Cursor is
// non-empty and deduplicating entries by (PartitionKey, ID, Version). Create
// one with [Client.IterArchiveList].
type ArchiveListIterator struct {
	client     *Client
	flowType   string
	baseOpt    ArchiveListOptions
	cursor     string
	started    bool
	done       bool
	buf        []ArchivedFlowSummary
	current    ArchivedFlowSummary
	seen       map[archiveFlowDedupKey]struct{}
	unreadable []ArchiveUnreadablePack
	err        error
}

// IterArchiveList returns an [ArchiveListIterator] that pages through
// [Client.ArchiveList] until Cursor is empty (even across empty pages with a
// non-empty cursor) and deduplicates entries by (PartitionKey, ID, Version).
//
//	iter := client.IterArchiveList("invoice", ferricstore.ArchiveListOptions{
//		PartitionKey: "acme",
//		Limit:        100,
//	})
//	for iter.Next(ctx) {
//		item := iter.Item()
//		fmt.Println(item.ID, item.State, item.Version)
//	}
//	if err := iter.Err(); err != nil {
//		return err
//	}
func (c *Client) IterArchiveList(flowType string, opt ArchiveListOptions) *ArchiveListIterator {
	return &ArchiveListIterator{
		client:   c,
		flowType: flowType,
		baseOpt:  opt,
		cursor:   opt.Cursor,
		seen:     make(map[archiveFlowDedupKey]struct{}),
	}
}

// Next advances the iterator to the next unique [ArchivedFlowSummary],
// fetching additional pages from the server as needed until Cursor is empty or
// an error occurs.
//
//	iter := client.IterArchiveList("invoice", ferricstore.ArchiveListOptions{})
//	for iter.Next(ctx) {
//		fmt.Println(iter.Item().ID)
//	}
//	return iter.Err()
func (it *ArchiveListIterator) Next(ctx context.Context) bool {
	if it == nil || it.done || it.err != nil {
		return false
	}
	for {
		for len(it.buf) > 0 {
			item := it.buf[0]
			it.buf = it.buf[1:]
			key := archiveFlowDedupKey{
				partitionKey: item.PartitionKey,
				id:           item.ID,
				version:      item.Version,
			}
			if _, duplicate := it.seen[key]; duplicate {
				continue
			}
			it.seen[key] = struct{}{}
			it.current = item
			return true
		}
		if it.started && it.cursor == "" {
			it.done = true
			return false
		}
		opt := it.baseOpt
		opt.Cursor = it.cursor
		prevCursor := it.cursor
		page, err := it.client.ArchiveList(ctx, it.flowType, opt)
		if err != nil {
			it.err = err
			it.done = true
			return false
		}
		if len(page.Unreadable) > 0 {
			it.unreadable = append(it.unreadable, page.Unreadable...)
		}
		if it.started && page.Cursor != "" && page.Cursor == prevCursor {
			it.err = errors.New("FLOW.ARCHIVE.LIST cursor did not advance")
			it.done = true
			return false
		}
		it.started = true
		it.cursor = page.Cursor
		it.buf = page.Flows
	}
}

// Item returns the current [ArchivedFlowSummary] after [ArchiveListIterator.Next]
// returns true.
func (it *ArchiveListIterator) Item() ArchivedFlowSummary {
	if it == nil {
		return ArchivedFlowSummary{}
	}
	return it.current
}

// Err returns the first error encountered during iteration, or nil when all
// pages were read cleanly.
func (it *ArchiveListIterator) Err() error {
	if it == nil {
		return nil
	}
	return it.err
}

// Unreadable returns a copy of every unreadable pack reported across all pages
// read so far by this iterator.
func (it *ArchiveListIterator) Unreadable() []ArchiveUnreadablePack {
	if it == nil || len(it.unreadable) == 0 {
		return []ArchiveUnreadablePack{}
	}
	return append([]ArchiveUnreadablePack(nil), it.unreadable...)
}

// ArchiveRestore brings one finished Flow back from S3 onto the node as a
// finished Flow so it can be queried or rewound (FLOW.ARCHIVE.RESTORE).
// Refusals are classified against [ErrArchiveAlreadyExists],
// [ErrArchiveNotFound], [ErrArchiveLaterRunUncertain], and [ErrArchiveBusy].
// Needs ferricstore2 0.2.18 or newer.
//
//	restored, err := client.ArchiveRestore(ctx, "invoice-7", ferricstore.ArchiveRestoreOptions{
//		PartitionKey:   "acme",
//		RetentionTTLMS: ferricstore.Int64(86_400_000),
//	})
//	if errors.Is(err, ferricstore.ErrArchiveAlreadyExists) {
//		return nil // already back on the node
//	}
//	if err != nil {
//		return err
//	}
//	fmt.Println("restored", restored.ID, "from pack", restored.Archive.Pack)
func (c *Client) ArchiveRestore(ctx context.Context, id string, opt ArchiveRestoreOptions) (*ArchivedFlow, error) {
	if err := validateArchiveRestoreOptions(id, opt); err != nil {
		return nil, err
	}
	args := []any{"FLOW.ARCHIVE.RESTORE", id}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendInt64Ptr(&args, "FROM", opt.FromMS)
	appendInt64Ptr(&args, "TO", opt.ToMS)
	appendInt64Ptr(&args, "RETENTION_TTL_MS", opt.RetentionTTLMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return nil, classifyArchiveError(err, true)
	}
	return decodeArchivedFlow(value, c.codec)
}

// ArchiveErase permanently removes a Flow from every archive pack that holds
// it by rewriting those packs without the Flow (FLOW.ARCHIVE.ERASE). When ctx
// has no deadline, a 60-second timeout is applied by default. Errors and
// timeouts are always returned and must never be treated as complete; retry
// once the underlying cause is resolved. Needs ferricstore2 0.2.18 or newer.
//
//	erased, err := client.ArchiveErase(ctx, "invoice-7", ferricstore.ArchiveEraseOptions{
//		PartitionKey: "acme",
//	})
//	if err != nil {
//		return err
//	}
//	fmt.Println("erased flows:", erased.Flows, "packs:", erased.Packs, "node:", erased.Node)
func (c *Client) ArchiveErase(ctx context.Context, id string, opt ArchiveEraseOptions) (ArchiveEraseResult, error) {
	if err := validateArchiveEraseOptions(id, opt); err != nil {
		return ArchiveEraseResult{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultArchiveEraseTimeout)
		defer cancel()
	}
	args := []any{"FLOW.ARCHIVE.ERASE", id}
	appendOpt(&args, "PARTITION", opt.PartitionKey)
	appendInt64Ptr(&args, "FROM", opt.FromMS)
	appendInt64Ptr(&args, "TO", opt.ToMS)
	value, err := c.typedReply(ctx, args...)
	if err != nil {
		return ArchiveEraseResult{}, classifyArchiveError(err, false)
	}
	return decodeArchiveEraseResult(value)
}

func validateArchiveTimeSpan(fromMS, toMS *int64) error {
	if fromMS != nil && *fromMS < 0 {
		return errors.New("flow archive FromMS must be non-negative")
	}
	if toMS != nil && *toMS < 0 {
		return errors.New("flow archive ToMS must be non-negative")
	}
	if fromMS != nil && toMS != nil && *fromMS > *toMS {
		return errors.New("flow archive FromMS must be <= ToMS")
	}
	return nil
}

func validateArchiveGetOptions(id string, opt ArchiveGetOptions) error {
	if err := validateRequiredText("flow id", id); err != nil {
		return err
	}
	if err := validateArchiveTimeSpan(opt.FromMS, opt.ToMS); err != nil {
		return err
	}
	if opt.History < 0 || opt.History > maxArchiveGetHistory {
		return fmt.Errorf("flow archive History must be between 0 and %d", maxArchiveGetHistory)
	}
	if opt.MaxBytes != nil && *opt.MaxBytes < 0 {
		return errors.New("flow archive MaxBytes must be non-negative")
	}
	return nil
}

func validateArchiveListOptions(flowType string, opt ArchiveListOptions) error {
	if err := validatePublicFlowType("flow type", flowType); err != nil {
		return err
	}
	if err := validateArchiveTimeSpan(opt.FromMS, opt.ToMS); err != nil {
		return err
	}
	if opt.Limit < 0 || opt.Limit > maxArchiveListLimit {
		return fmt.Errorf("flow archive Limit must be between 1 and %d", maxArchiveListLimit)
	}
	return nil
}

func validateArchiveRestoreOptions(id string, opt ArchiveRestoreOptions) error {
	if err := validateRequiredText("flow id", id); err != nil {
		return err
	}
	if err := validateArchiveTimeSpan(opt.FromMS, opt.ToMS); err != nil {
		return err
	}
	if opt.RetentionTTLMS != nil && *opt.RetentionTTLMS <= 0 {
		return errors.New("flow archive RetentionTTLMS must be positive")
	}
	return nil
}

func validateArchiveEraseOptions(id string, opt ArchiveEraseOptions) error {
	if err := validateRequiredText("flow id", id); err != nil {
		return err
	}
	return validateArchiveTimeSpan(opt.FromMS, opt.ToMS)
}
