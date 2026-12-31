# Guides

What the SDK can do, by task. Every guide opens with what it is used for and
shows an example that runs. The exact meaning of every function, option and
field is in the [API reference](https://pkg.go.dev/github.com/ferricstore/ferricstore-go).

**Start here**

| Guide | Read it to |
|---|---|
| [Quickstart](quickstart.md) | start a server and run your first queue worker, in five minutes |
| [Concepts](concepts.md) | learn the words: Flow, type, state, partition, lease, fencing token, attempts, priority |

**Doing work**

| Guide | Read it to |
|---|---|
| [Queue workers](queues.md) | send mails, encode videos, resize pictures: one step of work, done in the background |
| [Workflows and states](workflows.md) | charge, pack, ship: work of several steps, where each step happens once |
| [Retries and errors](retries.md) | decide what happens when a step fails, and read the errors of the client |
| [Payloads and values](values.md) | hand data to a worker and from step to step, small or many megabytes |
| [Children and fan-out](children.md) | split work into parts that run at the same time, and join them again |
| [Signals](signals.md) | wait for a payment, a person or a webhook without keeping a worker busy |
| [Schedules](schedules.md) | start work every night, every minute, or once next Tuesday |
| [Check a workflow](check.md) | find a state without a handler, or work that may be done twice, before you run it |
| [Push subscriptions](push.md) | get jobs the moment they are due, with the least waiting |

**Staying in control**

| Guide | Read it to |
|---|---|
| [Budgets, limits, circuits, approvals and effects](governance.md) | keep spending and outside calls within bounds, and ask a person first |
| [Queries](queries.md) | list, count and page through Flows |
| [History](history.md) | see what happened to one Flow, step by step |
| [Keeping finished Flows in S3](archive.md) | archive expired Flows to S3 packs, read, list, restore and erase them |

**Running it**

| Guide | Read it to |
|---|---|
| [Connections and configuration](configuration.md) | choose native TCP, HTTP or TLS; sign in; set timeouts, codecs and batching |
| [Security and temporary logins](security.md) | issue short-lived scoped logins, zero-config worker self-renewal, `OnLoginExpiring` and clock-skew handling |
| [An embedded node](embedded.md) | keep Flows on your program's own disk, with no server to install |
| [Production](production.md) | shut down cleanly, choose leases, make steps safe to repeat, watch it run |
| [Troubleshooting](troubleshooting.md) | start from the symptom: no jobs, work done twice, refused commands |

**About the SDK itself**

- [Working on the SDK](development.md): tools, tests and the gates of a release
- [How the SDK is designed](design.md)
- [The Go names of the Python SDK's functions](python-parity.md)
- [Reading the API reference on your machine](api.md)
- [Benchmarks](benchmark.md)
