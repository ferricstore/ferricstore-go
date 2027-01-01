# The API reference

What every function, option and field does, with an example for each function. Read it on
[pkg.go.dev](https://pkg.go.dev/github.com/ferricstore/ferricstore-go), or on your own
machine, for the version your program uses and without a network:

```bash
go doc github.com/ferricstore/ferricstore-go                  # the overview
go doc github.com/ferricstore/ferricstore-go.Client.Create    # one method
go doc github.com/ferricstore/ferricstore-go.CreateOptions    # a type with its fields
go doc -all github.com/ferricstore/ferricstore-go | less      # everything
```

Your editor shows the same text when you point at a name.

Where to begin:

| For | Look at |
|---|---|
| connecting | `NewClient`, `NewClientFromURL`, `NativeOptions`, `HTTPOption` |
| jobs of one step | `QueueClient`, `Queue`, `WorkerOptions`, `QueueWorkerHandle` |
| work of several steps | `WorkflowClient`, `Workflow`, `WorkflowContext`, `Outcome` |
| single Flow commands | `Client.Create`, `Client.ClaimDue`, `Client.Complete` and the options of each |
| worker pools | `Client.WorkerHeartbeat`, `Client.WorkerLeave`, `Client.ListWorkers`, `WorkerPoolOptions` |
| S3 archiving | `Client.ArchiveStatus`, `Client.ArchiveGet`, `Client.ArchiveList`, `Client.IterArchiveList`, `Client.ArchiveRestore`, `Client.ArchiveErase` |
| key-value data | `Client.KV`, `Client.Hash` and the other stores |
| any other command | `Client.Command` |

A method that has `Many` in its name does the same for a list in one request.
