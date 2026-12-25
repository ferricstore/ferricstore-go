# Children and fan-out

A video has forty scenes that forty workers can encode at once. An order has three
parcels from three warehouses. Children split such work: each part is a Flow of its
own, with its own lease, retries and history, and the parent goes on when all of
them are done. While it waits it holds no worker.

```go
package main

import (
	"context"
	"fmt"
	"log"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer func() { _ = client.Close() }()
	workflows := ferricstore.NewWorkflowClient(client)

	scene := workflows.Workflow("children-scene", "queued") // where children start
	scene.State("queued", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.CompleteWith(fmt.Sprintf("%s.mp4", w.Payload())), nil
	})

	film := workflows.Workflow("children-film", "split")
	film.State("split", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		scenes := []ferricstore.ChildSpec{
			{ID: w.ID() + ":scene-1", Type: "children-scene", Payload: "opening"},
			{ID: w.ID() + ":scene-2", Type: "children-scene", Payload: "ending"},
		}
		return ferricstore.WaitForChildren(scenes, ferricstore.WaitForChildrenOptions{
			GroupID:   "scenes",
			WaitState: "waiting_for_scenes", // no worker claims this one
			Success:   "join",               // where it goes when all are done
			Failure:   "scene_failed",       // where it goes when one failed
		}), nil
	})
	film.State("join", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		scenes, err := w.ChildResults(ctx, "scenes")
		if err != nil {
			return nil, err
		}
		for _, scene := range scenes.Children {
			fmt.Println("joining", scene.Result)
		}
		return ferricstore.CompleteWith("film.mp4"), nil
	})
	film.State("scene_failed", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
		return ferricstore.FailWith("a scene could not be encoded"), nil
	})

	if _, err := film.Start(ctx, "children-film-1", nil, ferricstore.CreateOptions{}); err != nil {
		log.Fatal(err)
	}

	// In real life these run for ever, on different machines.
	director := film.Worker("director-1", nil, ferricstore.WorkerOptions{})
	encoder := scene.Worker("encoder-1", nil, ferricstore.WorkerOptions{Concurrency: 8})
	for _, turn := range []*ferricstore.WorkflowWorker{director, encoder, encoder, director} {
		if _, err := turn.RunOnce(ctx); err != nil {
			log.Fatal(err)
		}
	}
}
```

It prints:

```text
joining opening.mp4
joining ending.mp4
```

Needs FerricStore 0.11.19 or newer, or `ferricstore2`.
[examples/fanout](../examples/fanout/main.go) is a longer program that also
handles a part that fails.

## What happens

1. The handler returns `WaitForChildren`. Creating the children and parking the
   parent in `WaitState` is one command, so a child cannot finish before the
   parent waits for it. That is why you return it, and do not call
   `SpawnChildren` and then a transition.
2. Workers claim the children by their type, like any other Flow. A child starts
   in the state `queued`, so a queue worker can do it. For a workflow whose first
   state is another one, set the `State` of the `ChildSpec`.
3. When the group is decided, the server moves the parent to `Success` or
   `Failure`, and a worker claims it there.
4. `ChildResults` reads what each child returned.

If the parent's worker dies before the command was stored, the handler runs again
and creates the same children: give them ids made of the parent's id, as above.

## Choosing when the parent goes on

| Option | What it says | Default |
|---|---|---|
| `Wait` | `"all"`: when every child is done. `"any"`: at the first one | `"all"` |
| `OnChildFailed` | `"ignore"` waits for the others and goes on to `Success`; else the parent goes to `Failure` at the first failed child | to `Failure` |
| `MaxActiveMS` | how long the children may take, in milliseconds | no limit |

Three translators answer; the first answer is enough:

```go
workflow.State("ask", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	var translators []ferricstore.ChildSpec
	for _, language := range []string{"it", "fr", "de"} {
		translators = append(translators, ferricstore.ChildSpec{
			ID: w.ID() + ":" + language, Type: "translate", Payload: language,
		})
	}
	return ferricstore.WaitForChildren(translators, ferricstore.WaitForChildrenOptions{
		GroupID: "translators", Wait: "any",
		WaitState: "waiting", Success: "publish", Failure: "nobody_answered",
	}), nil
})
```

## Reading the results

`ChildResults` returns the children in the order of their ids. Each has a
`Status`: `running`, `completed`, `failed` or `cancelled`, and a `Result` or an
`Error`. With `OnChildFailed: "ignore"` look at it before you use a result:

```go
workflow.State("join", func(ctx context.Context, w ferricstore.WorkflowContext) (ferricstore.Outcome, error) {
	pages, err := w.ChildResults(ctx, "pages")
	if err != nil {
		return nil, err
	}
	var missing []string
	for _, page := range pages.Children {
		if page.Status != "completed" {
			missing = append(missing, page.ID)
		}
	}
	return ferricstore.CompleteWith(map[string]any{"missing": missing}), nil
})
```

A parent can have several groups, one after the other or at once; the `GroupID`
tells them apart. Asking for a group that does not exist is an error.

Outside a workflow worker, use `Client.SpawnChildren` and `Client.ChildResults`,
and `Client.ByParent` to list the children of a Flow.

## Next

[Workflows](workflows.md) · [Signals](signals.md) · [Queries](queries.md)
