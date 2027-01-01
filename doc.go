// Package ferricstore hands out work that must not get lost, and is the Go
// client of the FerricStore and ferricstore2 servers.
//
// Use it when something has to be done after a request was answered, takes
// several steps, or has to survive a crash: send a mail, encode a video, charge
// and then ship an order, wait for a person. Your program says what has to be
// done, and your workers do it. The server remembers each piece of work, called
// a Flow: what it is, how far it has come, who works on it now, and what
// happened so far.
//
// # A first queue worker
//
// A queue is work of one step. One program, such as a web server, adds a job:
//
//	client := ferricstore.NewClient("127.0.0.1:6388",
//		ferricstore.WithCodec(ferricstore.JSONCodec{}))
//	defer client.Close()
//	emails := ferricstore.NewQueueClient(client).Queue("email")
//
//	_, err := emails.Enqueue(ctx, "receipt:order-1042",
//		map[string]any{"to": "ann@example.com"},
//		ferricstore.CreateOptions{Idempotent: ferricstore.Bool(true)})
//
// Another one, on as many machines as you like, does the jobs:
//
//	emails := ferricstore.NewQueueClient(client).Queue("email")
//	worker := emails.Worker("mailer-1", func(ctx context.Context, job ferricstore.FlowRecord) error {
//		mail := job.Payload.(map[string]any)
//		return sendEmail(ctx, mail["to"])
//	}, ferricstore.WorkerOptions{Concurrency: 16})
//	_, err := worker.RunForever(ctx, time.Second)
//
// A handler that returns nil is done with the job. After an error the job comes
// back later, three times unless a policy says otherwise. When a worker dies,
// another one gets its jobs once their lease, 30 seconds by default, is over.
// So a job can run twice: give the systems you call an idempotency key made of
// the job's ID.
//
// # The main types
//
//   - [Client] is the connection. Make one with [NewClient] or
//     [NewClientFromURL] and share it. Its own methods are the single Flow
//     commands, such as [Client.Create], [Client.ClaimDue] and
//     [Client.Complete], for a loop of your own.
//   - [Queue] and [QueueWorker] are for work of one step.
//   - [Workflow] and [WorkflowWorker] are for work of several steps, each a
//     state with a handler that says where to go next.
//   - [Codec] turns payloads into bytes. Use [JSONCodec] for maps and structs.
//   - [KeyValueStore], [HashStore] and the other stores hold ordinary data: a
//     cache, a counter, a leaderboard. They need the FerricStore server.
//
// # More than queues
//
//   - Wait for something outside with a state nobody claims and
//     [Client.Signal].
//   - Split work and join it again with [Client.SpawnChildren].
//   - Start work every night with [Client.ScheduleCreate].
//   - Stay within a budget with [Client.BudgetReserve], and let only so many
//     run at once with [Client.LimitLease].
//   - Ask a person first with [Client.ApprovalRequest].
//   - Do something outside once with [Client.EffectReserve].
//   - Get jobs the moment they are due with [Client.OpenPushSubscription].
//   - Share warm partitions across a pool of workers with
//     [Client.WorkerHeartbeat] and [WorkerPoolOptions].
//   - Archive expired Flows in S3 and read, list, restore, or erase them with
//     [Client.ArchiveGet], [Client.IterArchiveList], [Client.ArchiveRestore],
//     and [Client.ArchiveErase].
//   - List, count and look back with [Client.FlowQuery] and [Client.History].
//
// # Two servers
//
// FerricStore has Flows and key-value stores. ferricstore2 has only Flows, and
// also [QueueWorkerHandle.Drain], [Client.Release] and push subscriptions; it
// can run as a child process of your program. The comments say where a feature
// needs one of them or a certain version.
//
// # Errors
//
// A command that the server refused changed nothing. It is a [NativeError], or
// an [HTTPError] over HTTP, unless it has a type of its own such as
// [FlowQueryError]. After any other error, such as a timeout, the command may
// have run: [RequestDelivery] says what is known.
//
// # Guides
//
// The guides explain each subject from the beginning, with programs that run:
// https://github.com/ferricstore/ferricstore-go/blob/main/docs/README.md
package ferricstore
