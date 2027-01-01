# Keeping finished Flows in S3

When a finished Flow reaches the end of its retention window it is removed from
the node. Configuring an archive class on the type's policy keeps finished
Flows—along with their history and values—in compressed packs inside an S3
bucket before removing them from the node.

Needs `ferricstore2` (`v0.2.18` or newer) configured with
`FERRICSTORE_ARCHIVE_URL` and `FERRICSTORE_ARCHIVE_CLASSES`. Older servers are
refused locally with `ErrFlowArchiveUnsupported`.

## Enable archiving on a type policy

Set `Archive` on `PolicyOptions` (type-level only; 1 to 32 lowercase ASCII
letters, digits, or hyphens, excluding `"none"`). Leaving both `Archive` and
`ClearArchive` unset keeps any existing archive class unchanged.

```go
policy, err := client.SetPolicy(ctx, "invoice", ferricstore.PolicyOptions{
	Archive: "audit",
})
if err != nil {
	return err
}
fmt.Println("archive class:", policy.Archive)
```

To stop archiving a type without altering its other policy fields, set
`ClearArchive: true`:

```go
_, err := client.SetPolicy(ctx, "invoice", ferricstore.PolicyOptions{
	ClearArchive: true,
})
if err != nil {
	return err
}
```

## Read an archived Flow

`Client.Get` never looks in S3 so hot reads stay fast. Call `Client.ArchiveGet`
when a Flow may have aged out into S3. It returns `(nil, nil)` only when the
server confirms no pack contains the Flow; storage, thaw, or damaged-pack
failures are always returned as errors.

```go
archived, err := client.ArchiveGet(ctx, "invoice-7", ferricstore.ArchiveGetOptions{
	PartitionKey: "acme",
	History:      20,
})
if err != nil {
	return err
}
if archived != nil {
	fmt.Println(archived.ID, archived.State, archived.Archive.Class, archived.Archive.Pack)
}
```

## List and iterate archived Flows

`Client.ArchiveList` scans pack indexes and returns a page with an opaque
`Cursor`. Keep paging while `Cursor` is non-empty—even when a page has zero
entries—or use `Client.IterArchiveList`, which continues across empty pages,
deduplicates `(PartitionKey, ID, Version)` automatically, and collects any
unreadable pack indexes reported across pages in `iter.Unreadable()`:

```go
iter := client.IterArchiveList("invoice", ferricstore.ArchiveListOptions{
	PartitionKey: "acme",
	State:        "completed",
	Limit:        100,
})
for iter.Next(ctx) {
	item := iter.Item()
	fmt.Println(item.ID, item.Version, item.Pack)
}
if err := iter.Err(); err != nil {
	return err
}
```

## Restore a Flow to the node

`Client.ArchiveRestore` brings a finished Flow back onto the node so it can be
queried or rewound. Refusals match `ErrArchiveAlreadyExists`,
`ErrArchiveNotFound`, `ErrArchiveLaterRunUncertain`, and `ErrArchiveBusy`:

```go
restored, err := client.ArchiveRestore(ctx, "invoice-7", ferricstore.ArchiveRestoreOptions{
	PartitionKey:   "acme",
	RetentionTTLMS: ferricstore.Int64(86_400_000),
})
if errors.Is(err, ferricstore.ErrArchiveAlreadyExists) {
	return nil
}
if err != nil {
	return err
}
fmt.Println("restored", restored.ID, "from", restored.Archive.Pack)
```

## Inspect status and erase permanently

Check archive health and waiting backlogs with `Client.ArchiveStatus`, and
permanently rewrite packs to remove a Flow with `Client.ArchiveErase`. When
`ctx` has no deadline, `ArchiveErase` applies a 60-second timeout by default;
never treat an error or timeout as complete—retry once the underlying issue is
resolved.

```go
status, err := client.ArchiveStatus(ctx, ferricstore.ArchiveStatusOptions{})
if err != nil {
	return err
}
fmt.Println("configured:", status.Configured, "classes:", len(status.Classes))

erased, err := client.ArchiveErase(ctx, "invoice-7", ferricstore.ArchiveEraseOptions{
	PartitionKey: "acme",
})
if err != nil {
	return err
}
fmt.Println("erased flows:", erased.Flows, "packs:", erased.Packs, "node:", erased.Node)
```
